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

use std::collections::{HashMap, HashSet};
use std::mem::discriminant;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Schema as ArrowSchema};
use datafusion_common::{DataFusionError, Result, plan_err};
use lakeserve_common_datafusion::variant::variant_storage_types_equivalent;

use crate::spec::schema::{Schema as IcebergSchema, SchemaBuilder};
use crate::spec::types::{ListType, MapType, NestedField, PrimitiveType, StructType, Type};
use crate::spec::{FormatVersion, Literal, TableMetadata};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchemaMode {
    /// Adds the input's new columns and widens types, ignoring narrower input types
    /// (the `mergeSchema` write option).
    Merge,
    /// Adds the input's new columns and changes columns to the input's types, failing unless each
    /// change is an Iceberg type promotion (MERGE WITH SCHEMA EVOLUTION).
    Evolve,
    Overwrite,
}

/// The type changes a schema merge accepts.
#[derive(Clone, Copy)]
enum TypeChanges<'a> {
    /// Only widenings; narrower input types are written as the table's.
    Widen,
    /// Whatever the input asks for, if Iceberg allows the promotion.
    Requested(&'a TableMetadata),
}

#[derive(Debug)]
pub struct SchemaEvolutionOutcome {
    pub iceberg_schema: IcebergSchema,
    pub arrow_schema: Arc<ArrowSchema>,
    pub changed: bool,
}

const UTC_ALIASES: &[&str] = &["UTC", "+00:00", "Etc/UTC", "Z"];

/// The primitive type `field`, at `path`, is promoted to, if Iceberg allows changing it to `to`
/// in a table of `format_version`.
pub(crate) fn validate_type_promotion<'t>(
    format_version: FormatVersion,
    field: &NestedField,
    path: &str,
    to: &'t Type,
) -> Result<&'t PrimitiveType> {
    let from = field.field_type.as_ref();
    let (Type::Primitive(from), Type::Primitive(to)) = (from, to) else {
        return plan_err!("Cannot change column type: {path}: {from} -> {to}");
    };
    if !from.can_promote_to(to, format_version) {
        return plan_err!("Cannot change column type: {path}: {from} -> {to}");
    }
    Ok(to)
}

pub(crate) fn promote_field_defaults(field: &mut NestedField, to: &PrimitiveType) -> Result<()> {
    for default in [&mut field.initial_default, &mut field.write_default]
        .into_iter()
        .flatten()
    {
        if let Literal::Primitive(value) = default {
            *value = to
                .promote_literal(value)
                .ok_or_else(|| {
                    DataFusionError::Plan(format!("Cannot promote Iceberg default to {to}"))
                })?
                .into_owned();
        }
    }
    Ok(())
}

pub struct SchemaEvolver;

impl SchemaEvolver {
    pub fn evolve(
        table_meta: &TableMetadata,
        input_schema: &ArrowSchema,
        mode: Option<SchemaMode>,
    ) -> Result<SchemaEvolutionOutcome> {
        use crate::datasource::type_converter::iceberg_schema_to_arrow;

        let current_schema = table_meta.current_schema().cloned().ok_or_else(|| {
            DataFusionError::Plan("No current schema in Iceberg table metadata".to_string())
        })?;

        match mode {
            Some(SchemaMode::Merge) => Self::merge_schema(
                table_meta,
                &current_schema,
                input_schema,
                TypeChanges::Widen,
            ),
            Some(SchemaMode::Evolve) => Self::merge_schema(
                table_meta,
                &current_schema,
                input_schema,
                TypeChanges::Requested(table_meta),
            ),
            Some(SchemaMode::Overwrite) => {
                Self::overwrite_schema(table_meta, &current_schema, input_schema)
            }
            None => {
                let arrow_schema = Arc::new(iceberg_schema_to_arrow(&current_schema)?);
                Self::validate_exact_schema(arrow_schema.as_ref(), &current_schema, input_schema)?;
                Ok(SchemaEvolutionOutcome {
                    iceberg_schema: current_schema,
                    arrow_schema,
                    changed: false,
                })
            }
        }
    }

    fn validate_exact_schema(
        table_schema: &ArrowSchema,
        iceberg_schema: &IcebergSchema,
        input_schema: &ArrowSchema,
    ) -> Result<()> {
        for field in input_schema.fields() {
            let table_field = table_schema.field_with_name(field.name()).map_err(|_| {
                DataFusionError::Plan(format!(
                    "Column '{}' not found in Iceberg table schema. Set mergeSchema=true to add columns or overwriteSchema=true to replace the schema.",
                    field.name()
                ))
            })?;
            if !Self::write_type_compatible(table_field, field, iceberg_schema) {
                return Err(DataFusionError::Plan(format!(
                    "Column '{}' has type {:?} in the table but {:?} in the input data. Set mergeSchema=true to allow schema evolution or overwriteSchema=true to replace the schema.",
                    field.name(),
                    table_field.data_type(),
                    field.data_type(),
                )));
            }
        }

        for field in table_schema.fields() {
            if input_schema.field_with_name(field.name()).is_ok() {
                continue;
            }

            let has_default = iceberg_schema
                .field_by_name(field.name())
                .and_then(|nested| nested.write_default.as_ref())
                .is_some();

            if !field.is_nullable() && !has_default {
                return Err(DataFusionError::Plan(format!(
                    "Column '{}' is required in the Iceberg table schema and must be present in the input data.",
                    field.name()
                )));
            }
        }

        Ok(())
    }

    fn write_type_compatible(table: &Field, input: &Field, iceberg: &IcebergSchema) -> bool {
        match (table.data_type(), input.data_type()) {
            (DataType::Struct(target), DataType::Struct(source)) => {
                source.iter().all(|field| {
                    target
                        .iter()
                        .any(|candidate| candidate.name() == field.name())
                }) && target.iter().all(|field| {
                    match source.iter().find(|source| source.name() == field.name()) {
                        Some(source) => Self::write_type_compatible(field, source, iceberg),
                        None => {
                            field.is_nullable()
                                || crate::datasource::type_converter::iceberg_field_id(field)
                                    .ok()
                                    .flatten()
                                    .and_then(|id| iceberg.field_by_id(id))
                                    .is_some_and(|field| {
                                        field.write_default.as_ref().is_some_and(|value| {
                                            !matches!(value, crate::spec::Literal::Null)
                                        })
                                    })
                        }
                    }
                })
            }
            (
                DataType::List(target) | DataType::LargeList(target),
                DataType::List(source) | DataType::LargeList(source),
            ) => Self::write_type_compatible(target, source, iceberg),
            (DataType::Map(target, _), DataType::Map(source, _)) => {
                Self::write_type_compatible(target, source, iceberg)
            }
            _ => {
                Self::field_types_equivalent(table.data_type(), input.data_type())
                    || Self::is_safe_write_cast(table.data_type(), input.data_type())
            }
        }
    }

    fn field_types_compatible(table_field: &Field, input_field: &Field) -> bool {
        variant_storage_types_equivalent(table_field.data_type(), input_field.data_type())
            || Self::field_types_equivalent(table_field.data_type(), input_field.data_type())
            || Self::is_allowed_type_promotion(table_field.data_type(), input_field.data_type())
            || Self::is_safe_write_cast(table_field.data_type(), input_field.data_type())
    }

    fn field_types_equivalent(table_type: &DataType, input_type: &DataType) -> bool {
        if table_type == input_type {
            return true;
        }
        if variant_storage_types_equivalent(table_type, input_type) {
            return true;
        }
        if Self::variable_width_types_equivalent(table_type, input_type) {
            return true;
        }

        matches!(
            (table_type, input_type),
            (
                DataType::Timestamp(table_unit, table_tz),
                DataType::Timestamp(input_unit, input_tz)
            ) if table_unit == input_unit
                && Self::timestamp_timezone_compatible(table_tz, input_tz)
        ) || Self::nested_types_equivalent(table_type, input_type)
    }

    fn field_has_default(field: &NestedField) -> bool {
        field.write_default.is_some()
    }

    fn types_share_shape(existing: &Type, candidate: &Type) -> bool {
        discriminant(existing) == discriminant(candidate)
    }

    fn is_allowed_type_promotion(table_type: &DataType, input_type: &DataType) -> bool {
        matches!(
            (table_type, input_type),
            (DataType::Int32, DataType::Int64) | (DataType::Float32, DataType::Float64)
        ) || Self::decimal_precision_expands(table_type, input_type)
    }

    /// Whether the writer casts `input_type` to `table_type` without losing a value. Iceberg has
    /// no 8- or 16-bit integers: a table holds them as `int` or `long`, which every value of a
    /// smaller signed or unsigned integer fits, as a write of `TINYINT` or `SMALLINT` rows, a
    /// `CREATE TABLE AS SELECT` of them in particular, brings.
    fn is_safe_write_cast(table_type: &DataType, input_type: &DataType) -> bool {
        matches!(
            (table_type, input_type),
            (DataType::Int64, DataType::Int32) | (DataType::Float64, DataType::Float32)
        ) || matches!(
            (table_type, input_type),
            (
                DataType::Int32 | DataType::Int64,
                DataType::Int8 | DataType::Int16 | DataType::UInt8 | DataType::UInt16
            ) | (DataType::Int64, DataType::UInt32)
        ) || (matches!(table_type, DataType::FixedSizeBinary(_))
            && Self::is_variable_binary(input_type))
            || Self::decimal_precision_contracts(table_type, input_type)
    }

    /// Whether both types hold strings, or both variable-length binary, in layouts the writer
    /// casts between (offsets of either width or views).
    fn variable_width_types_equivalent(table_type: &DataType, input_type: &DataType) -> bool {
        (table_type.is_string() && input_type.is_string())
            || (Self::is_variable_binary(table_type) && Self::is_variable_binary(input_type))
    }

    fn is_variable_binary(data_type: &DataType) -> bool {
        data_type.is_binary() && !matches!(data_type, DataType::FixedSizeBinary(_))
    }

    fn decimal_precision_expands(table_type: &DataType, input_type: &DataType) -> bool {
        match (table_type, input_type) {
            (DataType::Decimal128(old_p, old_s), DataType::Decimal128(new_p, new_s))
                if new_s == old_s && new_p >= old_p =>
            {
                true
            }
            (DataType::Decimal128(old_p, old_s), DataType::Decimal256(new_p, new_s))
                if new_s == old_s && new_p >= old_p =>
            {
                true
            }
            (DataType::Decimal256(old_p, old_s), DataType::Decimal256(new_p, new_s))
                if new_s == old_s && new_p >= old_p =>
            {
                true
            }
            _ => false,
        }
    }

    fn decimal_precision_contracts(table_type: &DataType, input_type: &DataType) -> bool {
        match (table_type, input_type) {
            (DataType::Decimal128(table_p, table_s), DataType::Decimal128(input_p, input_s))
                if table_s == input_s && table_p >= input_p =>
            {
                true
            }
            (DataType::Decimal256(table_p, table_s), DataType::Decimal256(input_p, input_s))
                if table_s == input_s && table_p >= input_p =>
            {
                true
            }
            (DataType::Decimal256(table_p, table_s), DataType::Decimal128(input_p, input_s))
                if table_s == input_s && table_p >= input_p =>
            {
                true
            }
            _ => false,
        }
    }

    fn nested_types_equivalent(table_type: &DataType, input_type: &DataType) -> bool {
        if table_type == input_type {
            return true;
        }
        if Self::variable_width_types_equivalent(table_type, input_type) {
            return true;
        }
        if let (
            DataType::Timestamp(table_unit, table_tz),
            DataType::Timestamp(input_unit, input_tz),
        ) = (table_type, input_type)
            && table_unit == input_unit
            && Self::timestamp_timezone_compatible(table_tz, input_tz)
        {
            return true;
        }
        match (table_type, input_type) {
            (DataType::Struct(table_fields), DataType::Struct(input_fields)) => {
                if table_fields.len() != input_fields.len() {
                    return false;
                }
                table_fields.iter().zip(input_fields.iter()).all(|(t, i)| {
                    t.name() == i.name()
                        && Self::nested_types_equivalent(t.data_type(), i.data_type())
                })
            }
            (
                DataType::List(table_child)
                | DataType::ListView(table_child)
                | DataType::LargeList(table_child)
                | DataType::LargeListView(table_child),
                DataType::List(input_child)
                | DataType::ListView(input_child)
                | DataType::LargeList(input_child)
                | DataType::LargeListView(input_child),
            ) => Self::nested_types_equivalent(table_child.data_type(), input_child.data_type()),
            (
                DataType::Map(table_entries, table_sorted),
                DataType::Map(input_entries, input_sorted),
            ) => {
                if table_sorted != input_sorted {
                    return false;
                }
                if let (DataType::Struct(table_fields), DataType::Struct(input_fields)) =
                    (table_entries.data_type(), input_entries.data_type())
                {
                    if table_fields.len() != input_fields.len() {
                        return false;
                    }
                    table_fields.iter().zip(input_fields.iter()).all(|(t, i)| {
                        t.name() == i.name()
                            && Self::nested_types_equivalent(t.data_type(), i.data_type())
                    })
                } else {
                    false
                }
            }
            _ => false,
        }
    }

    fn timestamp_timezone_compatible(
        table_tz: &Option<std::sync::Arc<str>>,
        input_tz: &Option<std::sync::Arc<str>>,
    ) -> bool {
        match (table_tz.as_deref(), input_tz.as_deref()) {
            (None, None) => true,
            (Some(a), Some(b)) => Self::tz_alias_eq(a, b),
            (None, Some(tz)) | (Some(tz), None) => Self::is_utc_alias(tz),
        }
    }

    fn tz_alias_eq(lhs: &str, rhs: &str) -> bool {
        lhs == rhs || (Self::is_utc_alias(lhs) && Self::is_utc_alias(rhs))
    }

    fn is_utc_alias(tz: &str) -> bool {
        UTC_ALIASES
            .iter()
            .any(|alias| alias.eq_ignore_ascii_case(tz.trim()))
    }

    fn merge_schema(
        table_meta: &TableMetadata,
        current_schema: &IcebergSchema,
        input_schema: &ArrowSchema,
        type_changes: TypeChanges<'_>,
    ) -> Result<SchemaEvolutionOutcome> {
        use crate::datasource::type_converter::iceberg_schema_to_arrow;

        let current_arrow = Arc::new(iceberg_schema_to_arrow(current_schema)?);
        let mut next_field_id = table_meta.last_column_id + 1;
        let mut merged_fields: Vec<Arc<NestedField>> =
            Vec::with_capacity(current_schema.fields().len() + input_schema.fields().len());
        let mut changed = false;

        for existing in current_schema.fields() {
            // FIXME: Consider implementing case-insensitive matching like SchemaUpdate in Iceberg.
            match input_schema.field_with_name(&existing.name) {
                Ok(candidate) => {
                    let (merged_field, field_changed) = Self::merge_field(
                        existing.as_ref(),
                        candidate,
                        &existing.name,
                        type_changes,
                        &mut next_field_id,
                    )?;
                    changed |= field_changed;
                    merged_fields.push(Arc::new(merged_field));
                }
                Err(_) => {
                    if existing.required && !Self::field_has_default(existing) {
                        return Err(DataFusionError::Plan(format!(
                            "Column '{}' is required in the Iceberg table schema and must be present in the input data.",
                            existing.name
                        )));
                    }
                    merged_fields.push(Arc::clone(existing));
                }
            }
        }

        for field in input_schema.fields() {
            if current_schema.field_by_name(field.name()).is_none() {
                let new_field = Self::build_field_from_arrow(field, &mut next_field_id)?;
                merged_fields.push(Arc::new(new_field));
                changed = true;
            }
        }

        if !changed {
            return Ok(SchemaEvolutionOutcome {
                iceberg_schema: current_schema.clone(),
                arrow_schema: current_arrow,
                changed: false,
            });
        }

        let mut builder = IcebergSchema::builder()
            .with_schema_id(Self::next_schema_id(table_meta))
            .with_fields(merged_fields);
        let identifiers: Vec<i32> = current_schema.identifier_field_ids().collect();
        if !identifiers.is_empty() {
            builder = builder.with_identifier_field_ids(identifiers);
        }
        let new_schema = builder
            .build()
            .map_err(|e| DataFusionError::Plan(format!("Failed to build merged schema: {e}")))?;
        Self::validate_partition_spec_sources(table_meta, &new_schema)?;
        let arrow_schema = Arc::new(iceberg_schema_to_arrow(&new_schema)?);
        Ok(SchemaEvolutionOutcome {
            iceberg_schema: new_schema,
            arrow_schema,
            changed: true,
        })
    }

    fn merge_field(
        existing: &NestedField,
        input_field: &Field,
        path: &str,
        type_changes: TypeChanges<'_>,
        next_field_id: &mut i32,
    ) -> Result<(NestedField, bool)> {
        use crate::datasource::type_converter::{arrow_type_to_iceberg, iceberg_field_to_arrow};

        let mut updated = existing.clone();
        let mut field_changed = false;

        if existing.required
            && input_field.is_nullable()
            && matches!(type_changes, TypeChanges::Widen)
        {
            updated.required = false;
            field_changed = true;
        }

        match (&*existing.field_type, input_field.data_type()) {
            (Type::Struct(existing_struct), DataType::Struct(input_fields)) => {
                let (struct_type, changed) = Self::merge_struct(
                    existing_struct,
                    input_fields,
                    path,
                    type_changes,
                    next_field_id,
                )?;
                if changed {
                    updated.field_type = Box::new(Type::Struct(struct_type));
                }
                Ok((updated, field_changed || changed))
            }
            (
                Type::List(existing_list),
                DataType::List(child)
                | DataType::ListView(child)
                | DataType::LargeList(child)
                | DataType::LargeListView(child),
            ) => {
                let (element_field, element_changed) = Self::merge_field(
                    existing_list.element_field.as_ref(),
                    child,
                    &format!("{path}.element"),
                    type_changes,
                    next_field_id,
                )?;
                if element_changed {
                    updated.field_type =
                        Box::new(Type::List(ListType::new(Arc::new(element_field))));
                }
                Ok((updated, field_changed || element_changed))
            }
            (Type::Map(existing_map), DataType::Map(entries, _)) => {
                let DataType::Struct(entry_fields) = entries.data_type() else {
                    return Err(DataFusionError::Plan(
                        "Iceberg map entries must be struct types".to_string(),
                    ));
                };
                if entry_fields.len() != 2 {
                    return Err(DataFusionError::Plan(format!(
                        "Iceberg map entries must have exactly 2 fields, found {}",
                        entry_fields.len()
                    )));
                }
                let (merged_key, key_changed) = Self::merge_field(
                    existing_map.key_field.as_ref(),
                    &entry_fields[0],
                    &format!("{path}.key"),
                    type_changes,
                    next_field_id,
                )?;
                if key_changed {
                    return Err(DataFusionError::Plan(
                        "Schema evolution for map keys is not allowed; use overwriteSchema=true to replace the schema."
                            .to_string(),
                    ));
                }
                let (merged_value, value_changed) = Self::merge_field(
                    existing_map.value_field.as_ref(),
                    &entry_fields[1],
                    &format!("{path}.value"),
                    type_changes,
                    next_field_id,
                )?;
                if value_changed {
                    updated.field_type = Box::new(Type::Map(MapType::new(
                        Arc::new(merged_key),
                        Arc::new(merged_value),
                    )));
                }
                Ok((updated, field_changed || value_changed))
            }
            _ => {
                let existing_arrow = iceberg_field_to_arrow(existing)?;
                if let TypeChanges::Requested(table_meta) = type_changes {
                    if Self::field_types_equivalent(
                        existing_arrow.data_type(),
                        input_field.data_type(),
                    ) {
                        return Ok((updated, field_changed));
                    }
                    let requested = arrow_type_to_iceberg(input_field.data_type())?;
                    if requested == *existing.field_type {
                        return plan_err!(
                            "Cannot change column type: {path}: {} -> {}",
                            existing.field_type,
                            input_field.data_type()
                        );
                    }
                    let to = validate_type_promotion(
                        table_meta.format_version,
                        existing,
                        path,
                        &requested,
                    )?;
                    promote_field_defaults(&mut updated, to)?;
                    updated.field_type = Box::new(requested);
                    return Ok((updated, true));
                }
                if !Self::field_types_compatible(&existing_arrow, input_field) {
                    return Err(DataFusionError::Plan(format!(
                        "Column '{}' has type {:?} in the table but {:?} in the input data. Set mergeSchema=true to allow schema evolution or overwriteSchema=true to replace the schema.",
                        existing.name,
                        existing_arrow.data_type(),
                        input_field.data_type(),
                    )));
                }
                if Self::is_allowed_type_promotion(
                    existing_arrow.data_type(),
                    input_field.data_type(),
                ) {
                    let requested = arrow_type_to_iceberg(input_field.data_type())?;
                    if let Type::Primitive(to) = &requested {
                        promote_field_defaults(&mut updated, to)?;
                    }
                    updated.field_type = Box::new(requested);
                    field_changed = true;
                }
                Ok((updated, field_changed))
            }
        }
    }

    fn merge_struct(
        existing_struct: &StructType,
        input_fields: &[FieldRef],
        path: &str,
        type_changes: TypeChanges<'_>,
        next_field_id: &mut i32,
    ) -> Result<(StructType, bool)> {
        // FIXME: This lookup map is case-sensitive.
        let mut existing_pool: HashMap<String, Arc<NestedField>> = HashMap::new();
        for field in existing_struct.fields() {
            existing_pool.insert(field.name.clone(), Arc::clone(field));
        }

        let mut changed = false;
        let mut merged_children =
            Vec::with_capacity(existing_struct.fields().len().max(input_fields.len()));

        // Fields come in the input's order.
        for input_field in input_fields {
            match existing_pool.remove(input_field.name()) {
                Some(existing_field) => {
                    // An existing field is merged, keeping its ID.
                    let (merged_field, field_changed) = Self::merge_field(
                        existing_field.as_ref(),
                        input_field,
                        &format!("{path}.{}", existing_field.name),
                        type_changes,
                        next_field_id,
                    )?;
                    changed |= field_changed;
                    merged_children.push(Arc::new(merged_field));
                }
                _ => {
                    // A field the table lacks is new: a rename cannot be told apart from it
                    // here, and is done with `ALTER TABLE ... RENAME COLUMN` instead.
                    let new_field = Self::build_field_from_arrow(input_field, next_field_id)?;
                    merged_children.push(Arc::new(new_field));
                    changed = true;
                }
            }
        }

        // Fields of the table that the input omits are kept, at the end.
        for remaining_field in existing_pool.values() {
            if remaining_field.required && !Self::field_has_default(remaining_field) {
                return Err(DataFusionError::Plan(format!(
                    "Column '{}' is required in the Iceberg schema and must be present in the input data.",
                    remaining_field.name
                )));
            }
            merged_children.push(Arc::clone(remaining_field));
        }

        Ok((StructType::new(merged_children), changed))
    }

    fn build_field_from_arrow(field: &Field, next_field_id: &mut i32) -> Result<NestedField> {
        use crate::datasource::type_converter::arrow_field_to_iceberg;

        let mut iceberg_field = arrow_field_to_iceberg(field)?;

        if iceberg_field.required && iceberg_field.initial_default.is_none() {
            iceberg_field.required = false;
        }

        iceberg_field.id = *next_field_id;
        *next_field_id += 1;
        Self::assign_nested_ids(&mut iceberg_field, next_field_id);
        Ok(iceberg_field)
    }

    fn assign_nested_ids(field: &mut NestedField, next_field_id: &mut i32) {
        Self::assign_type_ids(field.field_type.as_mut(), next_field_id);
    }

    pub fn assign_schema_field_ids(schema: &IcebergSchema) -> Result<IcebergSchema> {
        Self::assign_schema_field_ids_starting_at(schema, 1)
    }

    pub fn assign_replacement_schema_ids(
        schema: &IcebergSchema,
        metadata: &TableMetadata,
    ) -> Result<IcebergSchema> {
        let current = metadata
            .current_schema()
            .ok_or_else(|| DataFusionError::Plan("Missing current Iceberg schema".to_string()))?;
        let mut next_field_id = metadata.last_column_id + 1;
        let mut fields = Vec::with_capacity(schema.fields().len());
        for field in schema.fields() {
            let mut field = field.as_ref().clone();
            if let Some(existing) = current.field_by_name(&field.name) {
                field.id = existing.id;
                Self::reuse_nested_ids_from_existing(existing, &mut field, &mut next_field_id)?;
            } else {
                Self::reassign_ids_recursive(&mut field, &mut next_field_id);
            }
            fields.push(Arc::new(field));
        }
        if let Some(existing) = metadata.schemas.iter().find(|existing| {
            existing.fields() == fields.as_slice() && existing.identifier_field_ids().len() == 0
        }) {
            return Ok(existing.clone());
        }
        IcebergSchema::builder()
            .with_schema_id(Self::next_schema_id(metadata))
            .with_fields(fields)
            .build()
            .map_err(|error| {
                DataFusionError::Plan(format!("Failed to assign Iceberg field ids: {error}"))
            })
    }

    pub fn assign_schema_field_ids_starting_at(
        schema: &IcebergSchema,
        mut next_field_id: i32,
    ) -> Result<IcebergSchema> {
        let new_fields = Self::assign_field_ids(schema.fields(), &mut next_field_id);
        IcebergSchema::builder()
            .with_fields(new_fields)
            .build()
            .map_err(|e| DataFusionError::Plan(format!("Failed to assign Iceberg field ids: {e}")))
    }

    fn reassign_ids_recursive(field: &mut NestedField, next_field_id: &mut i32) {
        field.id = *next_field_id;
        *next_field_id += 1;
        Self::assign_nested_ids(field, next_field_id);
    }

    fn assign_field_ids(
        fields: &[Arc<NestedField>],
        next_field_id: &mut i32,
    ) -> Vec<Arc<NestedField>> {
        // Allocate sibling IDs before visiting their children.
        let mut fields = fields
            .iter()
            .map(|field| {
                let mut field = field.as_ref().clone();
                field.id = *next_field_id;
                *next_field_id += 1;
                field
            })
            .collect::<Vec<_>>();
        for field in &mut fields {
            Self::assign_nested_ids(field, next_field_id);
        }
        fields.into_iter().map(Arc::new).collect()
    }

    fn assign_type_ids(ty: &mut Type, next_field_id: &mut i32) {
        match ty {
            Type::Struct(struct_type) => {
                let updated_fields = Self::assign_field_ids(struct_type.fields(), next_field_id);
                *ty = Type::Struct(StructType::new(updated_fields));
            }
            Type::List(list_type) => {
                let mut element = list_type.element_field.as_ref().clone();
                element.id = *next_field_id;
                *next_field_id += 1;
                Self::assign_nested_ids(&mut element, next_field_id);
                *ty = Type::List(ListType::new(Arc::new(element)));
            }
            Type::Map(map_type) => {
                let mut key = map_type.key_field.as_ref().clone();
                key.id = *next_field_id;
                *next_field_id += 1;

                let mut value = map_type.value_field.as_ref().clone();
                value.id = *next_field_id;
                *next_field_id += 1;
                Self::assign_nested_ids(&mut key, next_field_id);
                Self::assign_nested_ids(&mut value, next_field_id);

                *ty = Type::Map(MapType::new(Arc::new(key), Arc::new(value)));
            }
            Type::Primitive(_) => {}
        }
    }

    fn reuse_nested_ids_from_existing(
        existing: &NestedField,
        candidate: &mut NestedField,
        next_field_id: &mut i32,
    ) -> Result<()> {
        match (&*existing.field_type, candidate.field_type.as_mut()) {
            (Type::Struct(existing_struct), Type::Struct(candidate_struct)) => {
                let mut updated_fields = Vec::with_capacity(candidate_struct.fields().len());
                for child in candidate_struct.fields() {
                    let mut new_child = child.as_ref().clone();
                    if let Some(existing_child) = existing_struct.field_by_name(&new_child.name) {
                        new_child.id = existing_child.id;
                        Self::reuse_nested_ids_from_existing(
                            existing_child.as_ref(),
                            &mut new_child,
                            next_field_id,
                        )?;
                    } else {
                        new_child.id = *next_field_id;
                        *next_field_id += 1;
                        Self::assign_nested_ids(&mut new_child, next_field_id);
                    }
                    updated_fields.push(Arc::new(new_child));
                }
                *candidate.field_type = Type::Struct(StructType::new(updated_fields));
            }
            (Type::List(existing_list), Type::List(candidate_list)) => {
                let mut new_child = candidate_list.element_field.as_ref().clone();
                new_child.id = existing_list.element_field.id;
                Self::reuse_nested_ids_from_existing(
                    existing_list.element_field.as_ref(),
                    &mut new_child,
                    next_field_id,
                )?;
                *candidate.field_type = Type::List(ListType::new(Arc::new(new_child)));
            }
            (Type::Map(existing_map), Type::Map(candidate_map)) => {
                let mut new_key = candidate_map.key_field.as_ref().clone();
                if Self::types_share_shape(
                    existing_map.key_field.field_type.as_ref(),
                    new_key.field_type.as_ref(),
                ) {
                    new_key.id = existing_map.key_field.id;
                    Self::reuse_nested_ids_from_existing(
                        existing_map.key_field.as_ref(),
                        &mut new_key,
                        next_field_id,
                    )?;
                } else {
                    new_key.id = *next_field_id;
                    *next_field_id += 1;
                    Self::assign_nested_ids(&mut new_key, next_field_id);
                }

                let mut new_value = candidate_map.value_field.as_ref().clone();
                if Self::types_share_shape(
                    existing_map.value_field.field_type.as_ref(),
                    new_value.field_type.as_ref(),
                ) {
                    new_value.id = existing_map.value_field.id;
                    Self::reuse_nested_ids_from_existing(
                        existing_map.value_field.as_ref(),
                        &mut new_value,
                        next_field_id,
                    )?;
                } else {
                    new_value.id = *next_field_id;
                    *next_field_id += 1;
                    Self::assign_nested_ids(&mut new_value, next_field_id);
                }

                *candidate.field_type =
                    Type::Map(MapType::new(Arc::new(new_key), Arc::new(new_value)));
            }
            _ => Self::assign_nested_ids(candidate, next_field_id),
        }
        Ok(())
    }

    fn validate_partition_spec_sources(
        table_meta: &TableMetadata,
        schema: &IcebergSchema,
    ) -> Result<()> {
        if let Some(spec) = table_meta.default_partition_spec() {
            for field in spec.fields() {
                if schema.field_by_id(field.source_id).is_none() {
                    return Err(DataFusionError::Plan(format!(
                        "Partition field '{}' references missing column id {} in the new schema. Include the column or update the partition spec before writing.",
                        field.name, field.source_id
                    )));
                }
            }
        }
        Ok(())
    }

    fn overwrite_schema(
        table_meta: &TableMetadata,
        current_schema: &IcebergSchema,
        input_schema: &ArrowSchema,
    ) -> Result<SchemaEvolutionOutcome> {
        use crate::datasource::type_converter::{arrow_field_to_iceberg, iceberg_schema_to_arrow};

        let mut identifier_names = HashSet::new();
        for id in current_schema.identifier_field_ids() {
            if let Some(name) = current_schema.name_by_field_id(id) {
                identifier_names.insert(name.to_string());
            }
        }

        let mut next_field_id = table_meta.last_column_id + 1;
        let mut new_fields = Vec::new();

        for field in input_schema.fields() {
            let mut nested = arrow_field_to_iceberg(field).map_err(|e| {
                DataFusionError::Plan(format!(
                    "Failed to convert column '{}' to an Iceberg type: {e}",
                    field.name()
                ))
            })?;
            let existing_field = current_schema.field_by_name(field.name());
            let field_id = if let Some(existing) = existing_field {
                existing.id
            } else {
                let id = next_field_id;
                next_field_id += 1;
                id
            };
            nested.id = field_id;
            if let Some(existing) = existing_field {
                Self::reuse_nested_ids_from_existing(
                    existing.as_ref(),
                    &mut nested,
                    &mut next_field_id,
                )?;
            } else {
                Self::assign_nested_ids(&mut nested, &mut next_field_id);
            }
            new_fields.push(Arc::new(nested));
        }

        let struct_view = StructType::new(new_fields.clone());
        let (name_to_id, _) = SchemaBuilder::build_name_indexes(&struct_view);
        let id_to_field = SchemaBuilder::build_id_to_field_index(&struct_view);
        let mut identifier_ids = Vec::new();
        for identifier in &identifier_names {
            let Some(id) = name_to_id.get(identifier) else {
                return Err(DataFusionError::Plan(format!(
                    "Identifier field '{identifier}' is missing from the overwrite schema. Provide all identifier columns or drop the identifier before overwriting."
                )));
            };

            if let Some(field) = id_to_field.get(id) {
                if !field.required {
                    return Err(DataFusionError::Plan(format!(
                        "Cannot overwrite table: Identifier field '{}' must be required, but input schema defines it as optional.",
                        identifier
                    )));
                }

                match field.field_type.as_ref() {
                    Type::Primitive(p) => {
                        if matches!(p, PrimitiveType::Float | PrimitiveType::Double) {
                            return Err(DataFusionError::Plan(format!(
                                "Cannot overwrite table: Identifier field '{}' cannot be type Float or Double.",
                                identifier
                            )));
                        }
                    }
                    _ => {
                        return Err(DataFusionError::Plan(format!(
                            "Cannot overwrite table: Identifier field '{}' must be a primitive type.",
                            identifier
                        )));
                    }
                }
            }

            identifier_ids.push(*id);
        }

        let mut builder = IcebergSchema::builder()
            .with_schema_id(Self::next_schema_id(table_meta))
            .with_fields(new_fields);
        if !identifier_ids.is_empty() {
            builder = builder.with_identifier_field_ids(identifier_ids);
        }
        let new_schema = builder.build().map_err(|e| {
            DataFusionError::Plan(format!("Failed to build overwritten schema: {e}"))
        })?;
        Self::validate_partition_spec_sources(table_meta, &new_schema)?;
        let arrow_schema = Arc::new(iceberg_schema_to_arrow(&new_schema)?);
        Ok(SchemaEvolutionOutcome {
            iceberg_schema: new_schema,
            arrow_schema,
            changed: true,
        })
    }

    fn next_schema_id(table_meta: &TableMetadata) -> i32 {
        table_meta
            .schemas
            .iter()
            .map(|s| s.schema_id())
            .max()
            .unwrap_or(0)
            + 1
    }
}

/// The schema of a table made for the rows of a query: all its columns are optional, as in Spark.
pub(crate) fn optional_schema(schema: &IcebergSchema) -> Result<IcebergSchema> {
    let fields = schema.fields().iter();
    IcebergSchema::builder()
        .with_fields(fields.map(|field| Arc::new(optional_field(field))))
        .build()
        .map_err(|e| DataFusionError::Plan(format!("invalid Iceberg schema: {e}")))
}

/// Makes a field and its nested fields optional, except map keys, which Iceberg requires.
fn optional_field(field: &NestedField) -> NestedField {
    let field_type = match field.field_type.as_ref() {
        Type::Struct(struct_type) => Type::Struct(StructType::new(
            struct_type
                .fields()
                .iter()
                .map(|field| Arc::new(optional_field(field)))
                .collect(),
        )),
        Type::List(list) => {
            Type::List(ListType::new(Arc::new(optional_field(&list.element_field))))
        }
        Type::Map(map) => Type::Map(MapType::new(
            Arc::clone(&map.key_field),
            Arc::new(optional_field(&map.value_field)),
        )),
        Type::Primitive(_) => field.field_type.as_ref().clone(),
    };
    NestedField {
        required: false,
        field_type: Box::new(field_type),
        ..field.clone()
    }
}

#[cfg(test)]
mod tests;
