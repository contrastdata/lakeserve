use std::collections::HashMap;

use datafusion_common::{DataFusionError, Result};
use object_store::path::Path as ObjectPath;
use serde::{Deserialize, Serialize};
use url::Url;

use crate::utils::transform::hash_bytes;

pub(crate) fn resolve_data_location_from_options_and_properties(
    write_data_path: Option<&str>,
    write_folder_storage_path: Option<&str>,
    properties: &HashMap<String, String>,
    table_url: &Url,
) -> Result<Url> {
    if let Some(data_location) = resolve_data_location_from_property_value(
        write_data_path.or(write_folder_storage_path),
        table_url,
    )? {
        return Ok(data_location);
    }
    resolve_data_location_from_properties(properties, table_url)
}

pub(crate) fn resolve_data_location_from_property_value(
    value: Option<&str>,
    table_url: &Url,
) -> Result<Option<Url>> {
    let Some(raw) = value.map(str::trim) else {
        return Ok(None);
    };
    if raw.is_empty() {
        return Ok(None);
    }

    let normalized_path = raw.replace('\\', "/");
    let mut data_url = match (
        crate::utils::parse_absolute_url(raw),
        crate::utils::file_url_from_absolute_path(&normalized_path),
    ) {
        (Some(property_url), _) => property_url,
        (None, Some(file_url)) => file_url,
        (None, None) => table_url.join(&normalized_path).map_err(|error| {
            DataFusionError::Plan(format!("Invalid Iceberg data path: {error}"))
        })?,
    };

    let schemes_are_compatible = data_url.scheme() == table_url.scheme()
        || matches!(
            (table_url.scheme(), data_url.scheme()),
            ("s3", "s3a") | ("s3a", "s3")
        );
    if !schemes_are_compatible || data_url.authority() != table_url.authority() {
        return Err(DataFusionError::Plan(format!(
            "Iceberg data path {data_url} must use the same object store as table location \
             {table_url}"
        )));
    }

    if !data_url.path().ends_with('/') {
        data_url.set_path(&format!("{}/", data_url.path()));
    }
    Ok(Some(data_url))
}

pub(crate) fn resolve_data_location_from_properties(
    properties: &HashMap<String, String>,
    table_url: &Url,
) -> Result<Url> {
    resolve_data_location_from_property_value(
        properties
            .get("write.data.path")
            .or_else(|| properties.get("write.folder-storage.path"))
            .map(String::as_str),
        table_url,
    )?
    .map_or_else(
        || {
            table_url.join("data/").map_err(|error| {
                DataFusionError::Plan(format!("Invalid default Iceberg data path: {error}"))
            })
        },
        Ok,
    )
}

/// Where a write puts its files below the data location: `write.object-storage.enabled` of the
/// table.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum FileLayout {
    /// A directory for each partition.
    #[default]
    Partitions,
    /// Directories named by a hash of the file's name, before those of its partition. An object
    /// store limits the requests for keys that start alike, so this spreads them.
    Hashed {
        /// Whether the directories of the partition follow.
        partition_paths: bool,
        /// The table's database and name, if tables may share the data location.
        table: Option<String>,
    },
}

impl FileLayout {
    pub(crate) fn from_properties(
        properties: &HashMap<String, String>,
        table_url: &Url,
        data_url: &Url,
    ) -> Result<Self> {
        let flag = |key: &str, default: bool| match properties.get(key) {
            None => Ok(default),
            Some(value) => value.trim().to_ascii_lowercase().parse().map_err(|_| {
                DataFusionError::Plan(format!(
                    "Invalid value for the table property {key}: {value}"
                ))
            }),
        };
        if !flag(OBJECT_STORAGE_ENABLED, false)? {
            return Ok(Self::Partitions);
        }
        if properties.contains_key(OBJECT_STORAGE_PATH) {
            return Err(DataFusionError::Plan(format!(
                "Property '{OBJECT_STORAGE_PATH}' has been deprecated and will be removed in 2.0, \
                 use 'write.data.path' instead."
            )));
        }
        let (table, data) = (table_url.path().trim_end_matches('/'), data_url.path());
        let apart = table_url.authority() != data_url.authority()
            || !data
                .strip_prefix(table)
                .is_some_and(|rest| rest.starts_with('/'));
        let mut names = table.rsplit('/');
        let name = names.next().unwrap_or_default();
        Ok(Self::Hashed {
            partition_paths: flag(OBJECT_STORAGE_PARTITIONED_PATHS, true)?,
            table: apart.then(|| {
                let table = match names.next() {
                    Some(database) if !database.is_empty() => format!("{database}/{name}"),
                    _ => name.to_string(),
                };
                // It only tells tables apart, so it can do without what URLs escape.
                table.replace('%', "_")
            }),
        })
    }

    /// The path of the file `name` of the partition directory `partition` below the data location.
    pub(crate) fn path(&self, partition: Option<&str>, name: &str) -> String {
        let partition = partition
            .map(|directory| directory.trim_matches('/'))
            .filter(|directory| !directory.is_empty());
        let in_partition = match partition {
            Some(directory) => format!("{directory}/{name}"),
            None => name.to_string(),
        };
        match self {
            Self::Partitions => in_partition,
            Self::Hashed {
                partition_paths,
                table,
            } => {
                let file = if *partition_paths {
                    in_partition
                } else {
                    name.to_string()
                };
                let hash = hash_directories(&file);
                match table {
                    Some(table) => format!("{hash}/{table}/{file}"),
                    None => format!("{hash}/{file}"),
                }
            }
        }
    }
}

const OBJECT_STORAGE_ENABLED: &str = "write.object-storage.enabled";
const OBJECT_STORAGE_PATH: &str = "write.object-storage.path";
const OBJECT_STORAGE_PARTITIONED_PATHS: &str = "write.object-storage.partitioned-paths";

/// The last 20 bits of the hash of `file` as four directories, those of Iceberg Java.
fn hash_directories(file: &str) -> String {
    let bits = format!("{:020b}", hash_bytes(file.as_bytes()) & 0xF_FFFF);
    format!(
        "{}/{}/{}/{}",
        &bits[..4],
        &bits[4..8],
        &bits[8..12],
        &bits[12..]
    )
}

/// The data location of a table, and where files go below it.
#[derive(Debug, Clone)]
pub(crate) struct DataLocation {
    pub(crate) url: Url,
    pub(crate) layout: FileLayout,
}

impl DataLocation {
    /// That of the table at `table_url` with `properties`.
    pub(crate) fn of_table(properties: &HashMap<String, String>, table_url: &Url) -> Result<Self> {
        let url = resolve_data_location_from_properties(properties, table_url)?;
        let layout = FileLayout::from_properties(properties, table_url, &url)?;
        Ok(Self { url, layout })
    }

    /// A path for a new Parquet file: that below the location, and that which manifests name.
    pub(crate) fn new_parquet_file(&self, prefix: &str) -> Result<(ObjectPath, String)> {
        self.new_file(&format!("{prefix}-{}.parquet", uuid::Uuid::new_v4()))
    }

    pub(crate) fn new_file(&self, name: &str) -> Result<(ObjectPath, String)> {
        let relative = self.layout.path(None, name);
        let path = ObjectPath::parse(&relative)?;
        Ok((path, manifest_file_path(&self.url, &relative)))
    }
}

impl From<Url> for DataLocation {
    fn from(url: Url) -> Self {
        Self {
            url,
            layout: FileLayout::default(),
        }
    }
}

fn manifest_file_path(data_url: &Url, relative_path: &str) -> String {
    data_url.join(&format!("./{relative_path}")).map_or_else(
        |_| format!("{}{relative_path}", data_url.as_str()),
        |url| url.to_string(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table_url() -> std::result::Result<Url, url::ParseError> {
        Url::parse("file:///tmp/iceberg/table/")
    }

    #[test]
    fn data_location_prefers_write_data_path_option()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let properties =
            HashMap::from([("write.data.path".to_string(), "property-data".to_string())]);
        let table_url = table_url()?;

        let actual = resolve_data_location_from_options_and_properties(
            Some("option-data"),
            Some("folder-data"),
            &properties,
            &table_url,
        )?;

        assert_eq!(
            actual,
            Url::parse("file:///tmp/iceberg/table/option-data/")?
        );
        Ok(())
    }

    #[test]
    fn data_location_uses_folder_storage_path_option_before_table_properties()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let properties =
            HashMap::from([("write.data.path".to_string(), "property-data".to_string())]);
        let table_url = table_url()?;

        let actual = resolve_data_location_from_options_and_properties(
            None,
            Some("folder-data"),
            &properties,
            &table_url,
        )?;

        assert_eq!(
            actual,
            Url::parse("file:///tmp/iceberg/table/folder-data/")?
        );
        Ok(())
    }

    #[test]
    fn data_location_falls_back_to_table_properties_then_default()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let table_url = table_url()?;
        let properties = HashMap::from([(
            "write.folder-storage.path".to_string(),
            "property-folder".to_string(),
        )]);

        let actual =
            resolve_data_location_from_options_and_properties(None, None, &properties, &table_url)?;
        assert_eq!(
            actual,
            Url::parse("file:///tmp/iceberg/table/property-folder/")?
        );

        let actual = resolve_data_location_from_options_and_properties(
            None,
            None,
            &HashMap::new(),
            &table_url,
        )?;
        assert_eq!(actual, Url::parse("file:///tmp/iceberg/table/data/")?);
        Ok(())
    }

    #[test]
    fn data_location_accepts_absolute_paths_outside_table_root()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let table_url = table_url()?;
        let actual = resolve_data_location_from_property_value(
            Some("file:///tmp/iceberg/external-data/"),
            &table_url,
        )?;

        assert_eq!(
            actual,
            Some(Url::parse("file:///tmp/iceberg/external-data/")?)
        );
        Ok(())
    }

    #[test]
    fn data_location_accepts_s3_scheme_aliases() -> std::result::Result<(), url::ParseError> {
        let table_url = Url::parse("s3://bucket/table/")?;
        let result =
            resolve_data_location_from_property_value(Some("s3a://bucket/data/"), &table_url);
        let expected = Url::parse("s3a://bucket/data/")?;

        assert!(matches!(result, Ok(Some(actual)) if actual == expected));
        Ok(())
    }

    #[test]
    fn data_location_rejects_different_object_store() -> std::result::Result<(), url::ParseError> {
        let table_url = Url::parse("s3://table-bucket/table/")?;
        let result =
            resolve_data_location_from_property_value(Some("s3://data-bucket/data/"), &table_url);

        assert!(
            matches!(result, Err(DataFusionError::Plan(message)) if message.contains("must use the same object store"))
        );
        Ok(())
    }

    fn layout(properties: &[(&str, &str)], data: &str) -> Result<FileLayout> {
        let url = |url: &str| Url::parse(url).map_err(|e| DataFusionError::External(Box::new(e)));
        let properties = properties
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect();
        FileLayout::from_properties(&properties, &url("file:///wh/d/l2/")?, &url(data)?)
    }

    #[test]
    fn hashed_paths_are_those_of_iceberg_java() -> Result<()> {
        // The paths that Spark 4.1.1 with Iceberg 1.11 gave these files.
        let enabled = (OBJECT_STORAGE_ENABLED, "true");
        let file = "00000-0-3c04fff9-a5b7-4c82-8270-ed60cacccc1a-0-00001.parquet";
        let inside = layout(&[enabled], "file:///wh/d/l2/data/")?;
        assert_eq!(
            inside.path(None, file),
            format!("0110/0001/1010/11011000/{file}")
        );

        let file = "00000-6-d6f02165-a1f6-4364-a299-61cdc97ec198-0-00001.parquet";
        let outside = layout(&[enabled], "file:///elsewhere/")?;
        assert_eq!(
            outside.path(Some("p=a+b%2Fc"), file),
            format!("1101/0110/1001/01001111/d/l2/p=a+b%2Fc/{file}")
        );

        let file = "00000-12-1d2a3b96-85d5-46d2-af2a-aff19c5038eb-0-00001.parquet";
        let without_partitions = layout(
            &[enabled, (OBJECT_STORAGE_PARTITIONED_PATHS, "false")],
            "file:///wh/d/l2/data/",
        )?;
        assert_eq!(
            without_partitions.path(Some("p=a+b%2Fc"), file),
            format!("1001/0100/0001/01101101/{file}")
        );
        Ok(())
    }

    #[test]
    fn files_go_to_partition_directories_unless_hashing_is_enabled() -> Result<()> {
        for properties in [&[][..], &[(OBJECT_STORAGE_ENABLED, "false")][..]] {
            let layout = layout(properties, "file:///wh/d/l2/data/")?;
            assert_eq!(layout.path(Some("p=1"), "a.parquet"), "p=1/a.parquet");
            assert_eq!(layout.path(Some(""), "a.parquet"), "a.parquet");
        }
        assert!(layout(&[(OBJECT_STORAGE_ENABLED, "yes")], "file:///wh/").is_err());
        let replaced = [
            (OBJECT_STORAGE_ENABLED, "true"),
            (OBJECT_STORAGE_PATH, "file:///x/"),
        ];
        assert!(layout(&replaced, "file:///wh/").is_err());
        Ok(())
    }
}
