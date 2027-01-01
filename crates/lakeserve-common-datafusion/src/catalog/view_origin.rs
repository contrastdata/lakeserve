//! What a stored view remembers of the session that created it, so that its query means the
//! same in every session. Catalogs keep it among the view's properties, under the names that
//! Spark gives them, which no statement shows.

use std::collections::BTreeMap;

use lakeserve_common::spec::ViewSchemaMode;
use serde::{Deserialize, Serialize};

const PREFIX: &str = "view.";
const SCHEMA_MODE: &str = "view.schemaMode";
const NAMESPACE: &str = "view.catalogAndNamespace.";
const NAMESPACE_COUNT: &str = "numParts";
const QUERY_COLUMNS: &str = "view.query.out.";
const QUERY_COLUMN_COUNT: &str = "numCols";
const SETTINGS: &str = "view.sqlConfig.";

/// See the module. What the catalog does not tell of a view, such as one that another engine
/// created, is empty.
#[derive(Debug, Clone, Default, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct ViewOrigin {
    pub schema_mode: ViewSchemaMode,
    /// The catalog and the namespace that its query's names without one are of.
    pub namespace: Vec<String>,
    /// The names of its query's columns, one for each column of the view.
    pub query_columns: Vec<String>,
    /// The settings that its query depends on.
    pub settings: Vec<(String, String)>,
}

impl ViewOrigin {
    /// Takes the view's record out of its properties.
    pub fn take_from(properties: &mut Vec<(String, String)>) -> Self {
        let mut record = BTreeMap::new();
        properties.retain(|(key, value)| {
            let recorded = key.starts_with(PREFIX);
            if recorded {
                record.insert(key.clone(), value.clone());
            }
            !recorded
        });
        let list = |prefix: &str, count: &str, item: &str| {
            let count = record.get(&format!("{prefix}{count}"));
            let count = count.and_then(|count| count.parse::<usize>().ok());
            let item = |index| record.get(&format!("{prefix}{item}.{index}")).cloned();
            (0..count.unwrap_or_default())
                .map(item)
                .collect::<Option<Vec<_>>>()
                .unwrap_or_default()
        };
        Self {
            schema_mode: record
                .get(SCHEMA_MODE)
                .and_then(|name| ViewSchemaMode::from_name(name))
                .unwrap_or_default(),
            namespace: list(NAMESPACE, NAMESPACE_COUNT, "part"),
            query_columns: list(QUERY_COLUMNS, QUERY_COLUMN_COUNT, "col"),
            settings: (record.iter())
                .filter_map(|(key, value)| {
                    Some((key.strip_prefix(SETTINGS)?.to_string(), value.clone()))
                })
                .collect(),
        }
    }

    /// The properties that keep the record.
    pub fn into_properties(self) -> Vec<(String, String)> {
        let Self {
            schema_mode,
            namespace,
            query_columns,
            settings,
        } = self;
        let mut properties = vec![(SCHEMA_MODE.to_string(), schema_mode.name().to_string())];
        let mut list = |prefix: &str, count: &str, item: &str, items: Vec<String>| {
            if items.is_empty() {
                return;
            }
            properties.push((format!("{prefix}{count}"), items.len().to_string()));
            let items = items.into_iter().enumerate();
            properties.extend(items.map(|(index, x)| (format!("{prefix}{item}.{index}"), x)));
        };
        list(NAMESPACE, NAMESPACE_COUNT, "part", namespace);
        list(QUERY_COLUMNS, QUERY_COLUMN_COUNT, "col", query_columns);
        let settings = settings.into_iter();
        properties.extend(settings.map(|(key, value)| (format!("{SETTINGS}{key}"), value)));
        properties
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn properties_keep_the_record() {
        let origin = ViewOrigin {
            schema_mode: ViewSchemaMode::TypeEvolution,
            namespace: vec!["c".to_string(), "a.b".to_string()],
            query_columns: (0..12).map(|index| format!("x{index}")).collect(),
            settings: vec![("spark.sql.ansi.enabled".to_string(), "false".to_string())],
        };
        let own = ("owner".to_string(), "me".to_string());
        let mut properties = origin.clone().into_properties();
        assert!(properties.iter().all(|(key, _)| key.starts_with(PREFIX)));
        properties.push(own.clone());
        assert_eq!(ViewOrigin::take_from(&mut properties), origin);
        assert_eq!(properties, [own]);
        assert_eq!(
            ViewOrigin::take_from(&mut properties),
            ViewOrigin::default()
        );
    }

    /// A list that lacks a part is as good as none.
    #[test]
    fn a_damaged_list_is_ignored() {
        let mut properties = vec![
            ("view.query.out.numCols".to_string(), "2".to_string()),
            ("view.query.out.col.0".to_string(), "a".to_string()),
        ];
        assert_eq!(
            ViewOrigin::take_from(&mut properties),
            ViewOrigin::default()
        );
    }
}
