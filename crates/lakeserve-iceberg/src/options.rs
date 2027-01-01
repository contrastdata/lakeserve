// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use datafusion::catalog::Session;
use datafusion::common::DataFusionError;
pub(crate) use lakeserve_data_source::options::{
    BuildPartialOptions, PartialOptions, ResolveOptions, parsers,
};
use lakeserve_source::datasource::OptionLayer;

use crate::error::{DataSourceError, DataSourceResult};

pub mod r#gen {
    include!(concat!(env!("OUT_DIR"), "/options/iceberg.rs"));
}

impl ResolveOptions for r#gen::IcebergReadOptions {
    fn resolve(_ctx: &dyn Session, options: Vec<OptionLayer>) -> DataSourceResult<Self> {
        let mut partial = r#gen::IcebergReadPartialOptions::initialize();
        for layer in options {
            partial.merge(layer.build_partial_options()?);
        }
        let options = partial.finalize()?;
        check_snapshot_selection(&options)?;
        Ok(options)
    }
}

/// Rejects `as-of-timestamp` together with another way of selecting the snapshot, as Iceberg's
/// Spark source rejects it together with `snapshot-id`.
fn check_snapshot_selection(options: &r#gen::IcebergReadOptions) -> DataSourceResult<()> {
    if options.as_of_timestamp.is_none() {
        return Ok(());
    }
    let other = if options.snapshot_id.is_some() {
        "snapshot-id"
    } else if options.use_ref.is_some() {
        "branch"
    } else if options.timestamp_as_of.is_some() {
        "timestampAsOf"
    } else {
        return Ok(());
    };
    Err(DataSourceError::DataFusion(DataFusionError::Plan(format!(
        "Cannot set both {other} and as-of-timestamp to select which table snapshot to scan"
    ))))
}

impl ResolveOptions for r#gen::IcebergWriteOptions {
    fn resolve(_ctx: &dyn Session, options: Vec<OptionLayer>) -> DataSourceResult<Self> {
        let mut partial = r#gen::IcebergWritePartialOptions::initialize();
        for layer in options {
            partial.merge(layer.build_partial_options()?);
        }
        partial.finalize()
    }
}

#[cfg(test)]
mod tests {
    use datafusion::prelude::SessionContext;

    use super::*;
    use crate::options::r#gen::{IcebergReadOptions, IcebergWriteOptions};

    fn option_list(items: &[(&str, &str)]) -> Vec<OptionLayer> {
        vec![OptionLayer::OptionList {
            items: items
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect(),
        }]
    }

    fn table_properties(items: &[(&str, &str)]) -> Vec<OptionLayer> {
        vec![OptionLayer::TablePropertyList {
            items: items
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect(),
        }]
    }

    fn read(layers: Vec<OptionLayer>) -> DataSourceResult<IcebergReadOptions> {
        IcebergReadOptions::resolve(&SessionContext::new().state(), layers)
    }

    fn write(layers: Vec<OptionLayer>) -> DataSourceResult<IcebergWriteOptions> {
        IcebergWriteOptions::resolve(&SessionContext::new().state(), layers)
    }

    fn rejected_key<T>(result: DataSourceResult<T>) -> Option<String> {
        match result {
            Err(DataSourceError::InvalidOption {
                key,
                cause: Some(_),
                ..
            }) => Some(key),
            _ => None,
        }
    }

    #[test]
    fn as_of_timestamp_selects_milliseconds_since_the_epoch() -> DataSourceResult<()> {
        let options = read(option_list(&[("as-of-timestamp", "1700000000123")]))?;
        assert_eq!(options.as_of_timestamp, Some(1_700_000_000_123));
        assert_eq!(options.snapshot_id, None);
        assert_eq!(options.timestamp_as_of, None);
        assert_eq!(read(vec![])?.as_of_timestamp, None);
        assert!(matches!(
            read(option_list(&[("as-of-timestamp", "2024-01-02")])),
            Err(DataSourceError::InvalidOption { key, cause: None, .. }) if key == "as-of-timestamp"
        ));
        Ok(())
    }

    #[test]
    fn as_of_timestamp_conflicts_with_other_snapshot_selectors() {
        for (key, value, named) in [
            ("snapshot-id", "1", "snapshot-id"),
            ("versionAsOf", "1", "snapshot-id"),
            ("branch", "main", "branch"),
            ("tag", "release", "branch"),
            ("timestampAsOf", "2024-01-02 03:04:05", "timestampAsOf"),
        ] {
            let result = read(option_list(&[
                ("as-of-timestamp", "1700000000000"),
                (key, value),
            ]));
            let error = result
                .err()
                .map(|error| error.to_string())
                .unwrap_or_default();
            assert!(
                error.contains(&format!(
                    "Cannot set both {named} and as-of-timestamp to select which table snapshot to scan"
                )),
                "{key}: {error}"
            );
        }
    }

    #[test]
    fn row_affecting_read_options_are_rejected() {
        for key in [
            "start-snapshot-id",
            "end-snapshot-id",
            "start-timestamp",
            "end-timestamp",
            "scan-task-set-id",
            "Start-Snapshot-Id",
        ] {
            assert_eq!(
                rejected_key(read(option_list(&[(key, "1")]))).as_deref(),
                Some(key)
            );
        }
    }

    #[test]
    fn write_options_that_change_the_write_are_rejected() {
        for key in ["rewritten-file-scan-task-set-id", "output-spec-id"] {
            assert_eq!(
                rejected_key(write(option_list(&[(key, "1")]))).as_deref(),
                Some(key)
            );
        }
    }

    #[test]
    fn snapshot_properties_of_all_layers_are_collected() -> DataSourceResult<()> {
        let options = write(vec![
            OptionLayer::OptionList {
                items: [("snapshot-property.a", "1"), ("snapshot-property.b", "1")]
                    .map(|(key, value)| (key.to_string(), value.to_string()))
                    .to_vec(),
            },
            OptionLayer::OptionList {
                items: [("Snapshot-Property.B", "2"), ("snapshot-property.c.d", "")]
                    .map(|(key, value)| (key.to_string(), value.to_string()))
                    .to_vec(),
            },
        ])?;
        let expected = [("a", "1"), ("b", "2"), ("c.d", "")];
        assert_eq!(
            options.snapshot_property,
            expected
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .into()
        );
        Ok(())
    }

    #[test]
    fn unknown_and_performance_options_are_ignored() -> DataSourceResult<()> {
        read(option_list(&[
            ("no-such-option", "x"),
            ("split-size", "1"),
            ("lookback", "1"),
            ("vectorization-enabled", "false"),
            ("streaming-skip-delete-snapshots", "true"),
        ]))?;
        write(option_list(&[
            ("no-such-option", "x"),
            ("snapshot-property", "x"),
            ("write-format", "orc"),
            ("check-nullability", "false"),
            ("delete-granularity", "partition"),
            ("advisory-partition-size", "1"),
        ]))?;
        Ok(())
    }

    #[test]
    fn table_properties_are_never_rejected() -> DataSourceResult<()> {
        read(table_properties(&[
            ("start-snapshot-id", "1"),
            ("as-of-timestamp", "1"),
        ]))?;
        write(table_properties(&[
            ("branch", "audit"),
            ("wap-id", "1"),
            ("snapshot-property.job-id", "1"),
            ("write.wap.enabled", "true"),
        ]))?;
        Ok(())
    }
}
