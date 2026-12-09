use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;

use datafusion::arrow::array::{RecordBatch, StringArray};
use datafusion::common::{Result, plan_err};
use datafusion::execution::TaskContext;
use futures::TryStreamExt;
use lakeserve_source::lakeprocedure::LakeProcedureInvocation;
use object_store::path::Path;
use url::Url;

use super::arguments::{optional_string, optional_string_map};
use super::expire_snapshots::statistics_files;
use super::reachable::{
    Missing, TableFiles, check_unencrypted, gc_enabled, optional_bool, optional_timestamp_ms,
};
use super::table::{ProcedureTable, load_current_metadata_file};
use crate::physical_plan::write_location::resolve_data_location_from_properties;
use crate::utils::{external_error, parse_absolute_url, url_to_object_path};

const THREE_DAYS_MS: i64 = 3 * 24 * 60 * 60 * 1000;

fn aliases(map: BTreeMap<String, String>) -> BTreeMap<String, String> {
    map.into_iter()
        .flat_map(|(names, canonical)| {
            names
                .split(',')
                .map(|name| (name.trim().to_string(), canonical.clone()))
                .collect::<Vec<_>>()
        })
        .collect()
}

struct Prefixes {
    schemes: BTreeMap<String, String>,
    authorities: BTreeMap<String, String>,
}

impl Prefixes {
    fn agrees(&self, valid: &Url, actual: &Url) -> bool {
        let equal = |map: &BTreeMap<String, String>, a: &str, b: &str| {
            map.get(a).map_or(a, String::as_str) == map.get(b).map_or(b, String::as_str)
        };
        equal(&self.schemes, valid.scheme(), actual.scheme())
            && (valid.authority().is_empty()
                || equal(&self.authorities, valid.authority(), actual.authority()))
    }
}

pub(super) async fn sweep(
    ctx: &TaskContext,
    table_url: &Url,
    table: &ProcedureTable,
    call: &LakeProcedureInvocation,
) -> Result<RecordBatch> {
    let older = optional_timestamp_ms(call, "older_than")?
        .unwrap_or_else(|| chrono::Utc::now().timestamp_millis() - THREE_DAYS_MS);
    let dry = optional_bool(call, "dry_run")?.unwrap_or(false);
    let mode = optional_string(call, "prefix_mismatch_mode")?
        .unwrap_or_else(|| "ERROR".into())
        .to_ascii_uppercase();
    if !matches!(mode.as_str(), "ERROR" | "IGNORE" | "DELETE") {
        return plan_err!(
            "Invalid prefix_mismatch_mode '{mode}': expected ERROR, IGNORE, or DELETE"
        );
    }
    let mut schemes = aliases(BTreeMap::from([("s3n,s3a".into(), "s3".into())]));
    schemes.extend(aliases(
        optional_string_map(call, "equal_schemes")?.unwrap_or_default(),
    ));
    let prefixes = Prefixes {
        schemes,
        authorities: aliases(optional_string_map(call, "equal_authorities")?.unwrap_or_default()),
    };
    let root = url_to_object_path(table_url)?;
    let location = match optional_string(call, "location")? {
        Some(raw) => table_url.join(&raw).map_err(external_error)?,
        None => table_url.clone(),
    };
    let prefix = url_to_object_path(&location)?;
    let (current, metadata) = load_current_metadata_file(
        ctx,
        table_url,
        &table.table_properties,
        table.lakehouse_table(),
    )
    .await?;
    crate::catalog_tables::check_base(ctx, &metadata, None)?;
    if !prefixes.agrees(&location, table_url)
        || (!prefix.prefix_matches(&root)
            && !prefix.prefix_matches(&url_to_object_path(
                &resolve_data_location_from_properties(&metadata.properties, table_url)?,
            )?))
    {
        return plan_err!("Orphan file location must be inside the table or its data directory");
    }
    if !gc_enabled(&metadata) {
        return plan_err!("Cannot remove orphan files when gc.enabled is false");
    }
    check_unencrypted(&metadata)?;
    let store = ctx
        .runtime_env()
        .object_store_registry
        .get_store(table_url)
        .map_err(external_error)?;
    let mut listed = store.list(Some(&prefix));
    let mut old = BTreeSet::new();
    while let Some(object) = listed.try_next().await? {
        if object.last_modified.timestamp_millis() < older
            && !object.location.filename().is_some_and(|name| {
                name == "version-hint.text"
                    || name.ends_with(".metadata.json")
                    || name.ends_with(".metadata.json.gz")
            })
        {
            old.insert(object.location);
        }
    }
    old.remove(&Path::from(current));
    if !old.is_empty() {
        let files = TableFiles::new(ctx, table_url, &metadata, None)?;
        let snapshots = metadata.snapshots.iter().collect::<Vec<_>>();
        let mut manifests = HashSet::new();
        let mut retained = Vec::new();
        let at = |raw: &str| {
            parse_absolute_url(raw)
                .filter(|url| prefixes.agrees(url, table_url))
                .map_or_else(
                    || raw.to_owned(),
                    |url| format!("{}{}", &table_url[..url::Position::BeforePath], url.path()),
                )
        };
        for list in files
            .snapshot_manifests_at(&snapshots, Missing::Fails, at)
            .await?
        {
            retained.extend(list.list);
            manifests.extend(list.manifests);
        }
        retained.extend(manifests.iter().cloned());
        retained.extend(
            files
                .live_files(
                    manifests.into_iter().map(|s| at(&s)).collect::<Vec<_>>(),
                    Missing::Fails,
                    None,
                )
                .await?
                .into_iter()
                .map(|(_, raw)| raw),
        );
        retained.extend(statistics_files(&metadata, |_| true).map(str::to_owned));
        retained.extend(
            metadata
                .metadata_log
                .iter()
                .map(|log| log.metadata_file.clone()),
        );
        let mut conflicts = HashSet::new();
        for raw in retained {
            if let Some(url) = parse_absolute_url(&raw) {
                let path = url_to_object_path(&url)?;
                if prefixes.agrees(&url, table_url) {
                    old.remove(&path);
                } else if old.contains(&path) {
                    conflicts.insert(path);
                }
            } else {
                for path in files.paths(&raw)? {
                    old.remove(&path);
                }
            }
        }
        for path in conflicts {
            if old.contains(&path) {
                match mode.as_str() {
                    "ERROR" => {
                        return plan_err!(
                            "Conflicting scheme or authority for {path}; configure equal_schemes or equal_authorities"
                        );
                    }
                    "IGNORE" => {
                        old.remove(&path);
                    }
                    _ => {}
                }
            }
        }
    }
    if !dry && !old.is_empty() {
        return plan_err!(
            "Cannot safely remove {} candidate orphan files: the catalog cannot fence writers that may publish these paths; use dry_run => true",
            old.len()
        );
    }
    let locations = old
        .into_iter()
        .map(|path| {
            let mut url = table_url.clone();
            url.set_path(&format!("/{path}"));
            url.to_string()
        })
        .collect::<Vec<_>>();
    Ok(RecordBatch::try_new(
        call.procedure.schema(),
        vec![Arc::new(StringArray::from(locations))],
    )?)
}
