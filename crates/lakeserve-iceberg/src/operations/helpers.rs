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

use std::collections::BTreeMap;

use datafusion_common::{DataFusionError, Result};

use super::Transaction;
use crate::spec::manifest::ManifestMetadata;
use crate::spec::schema::visit_fields_bfs;
use crate::spec::types::{Literal, Type};
use crate::spec::{FormatVersion, ManifestContentType, PartitionSpec, Schema};

/// What a schema is checked for, which decides how the error says to raise the format version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchemaFor {
    /// A table that a `CREATE` or `REPLACE` statement defines.
    NewTable,
    /// A schema change of an existing table.
    ExistingTable,
}

/// Checks that `format_version` supports every type and initial default of `schema`, as
/// Iceberg Java's `Schema.checkCompatibility` does, with its error. A schema that needs a
/// later version fails rather than upgrading the table, since older readers cannot read a
/// table once it is upgraded.
pub fn check_schema_format_version(
    schema: &Schema,
    format_version: FormatVersion,
    schema_for: SchemaFor,
) -> Result<()> {
    if format_version >= FormatVersion::V3 {
        return Ok(());
    }
    // Ordered by field ID, as Iceberg Java orders them.
    let mut problems = BTreeMap::new();
    visit_fields_bfs(schema, |id, field| {
        let name = schema.name_by_field_id(id).unwrap_or(field.name.as_str());
        if let Type::Primitive(primitive) = field.field_type.as_ref()
            && primitive.requires_format_v3()
        {
            problems.insert(
                id,
                format!("Invalid type for {name}: {primitive} is not supported until v3"),
            );
        }
        if field
            .initial_default
            .as_ref()
            .is_some_and(|default| !matches!(default, Literal::Null))
        {
            problems.insert(
                id,
                format!(
                    "Invalid initial default for {name}: non-null default is not supported until v3"
                ),
            );
        }
    });
    if problems.is_empty() {
        return Ok(());
    }
    let version = format_version as i32;
    let problems = problems.into_values().collect::<Vec<_>>().join("\n- ");
    let hint = match schema_for {
        SchemaFor::NewTable => "create the table with TBLPROPERTIES ('format-version' = '3')",
        SchemaFor::ExistingTable => {
            "upgrade the table first with ALTER TABLE ... SET TBLPROPERTIES ('format-version' = '3')"
        }
    };
    Err(DataFusionError::Plan(format!(
        "Invalid schema for v{version}:\n- {problems}\nTo use these columns, {hint}."
    )))
}

impl Transaction {
    pub fn default_manifest_metadata(
        &self,
        schema: &Schema,
        partition_spec: &PartitionSpec,
        requested_format_version: FormatVersion,
    ) -> ManifestMetadata {
        ManifestMetadata::new(
            std::sync::Arc::new(schema.clone()),
            schema.schema_id(),
            partition_spec.clone(),
            requested_format_version,
            ManifestContentType::Data,
        )
    }
}
