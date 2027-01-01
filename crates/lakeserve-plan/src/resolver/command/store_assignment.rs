//! Spark's store assignment: which types a write accepts for a table column, or `DataFrame.to` for
//! a schema, and how the values are converted.

use std::sync::Arc;

use datafusion::functions::core::get_field;
use datafusion_common::arrow::datatypes::{DataType, Field, FieldRef, Fields};
use datafusion_common::{DFSchemaRef, ScalarValue};
use datafusion_expr::expr::{HigherOrderFunction, Lambda, LambdaVariable};
use datafusion_expr::{Expr, ExprSchemable, HigherOrderUDF, ScalarUDF, cast, lit, when};
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::session::plan::PlanService;
use lakeserve_common_datafusion::type_name::spark_sql_type;
use lakeserve_common_datafusion::variant::is_variant_storage_type;
use lakeserve_function::scalar::array::spark_array_transform::SparkArrayTransform;
use lakeserve_function::scalar::map::spark_transform_keys::SparkTransformKeys;
use lakeserve_function::scalar::map::spark_transform_values::SparkTransformValues;
use lakeserve_function::scalar::misc::raise_error::RaiseError;
use lakeserve_function::scalar::spark_cast::SparkCastMode;
use lakeserve_function::scalar::spark_struct_rename::SparkStructRename;
use lakeserve_function::scalar::struct_function::StructFunction;

use crate::config::StoreAssignmentPolicy;
use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::expression::unresolved_field;

mod types;
pub(super) use types::store_assignment_compatible;
use types::{
    ansi_store_assignment_compatible, is_nested_type, is_numeric_type, list_element_field,
    map_fields, strict_store_assignment_compatible,
};

/// How the fields of a written struct are matched to the fields of a table's struct.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FieldMatch {
    Position,
    /// By position, as for an INSERT with a column list, which reports missing fields as
    /// missing data.
    PositionInColumnList,
    Name,
}

/// What values are converted for.
#[derive(Debug, Clone, Copy)]
enum Assignment<'a> {
    /// The columns of a table, under the session's store assignment policy.
    Table { name: &'a str, fields: FieldMatch },
    /// The columns of a schema. Fields are matched by name: those that the values lack are NULL,
    /// and those that the schema lacks are left out.
    Schema,
}

impl Assignment<'_> {
    /// The error of a field at `path` whose name more than one field of the values has.
    fn ambiguous(&self, path: &[String], matches: usize) -> PlanError {
        match self {
            Assignment::Table { name, .. } => incompatible(
                name,
                "AMBIGUOUS_COLUMN_NAME",
                format!(
                    "Ambiguous column name {} in the input data.",
                    quote_path(path)
                ),
            ),
            Assignment::Schema => PlanError::condition(
                "AMBIGUOUS_COLUMN_OR_FIELD",
                &[("name", &quote_path(path)), ("n", &matches.to_string())],
            ),
        }
    }

    /// The error of a field that the fields of the values at `path`, `source`, lack.
    fn missing(&self, field: &str, path: &[String], source: &Fields) -> PlanError {
        match self {
            Assignment::Table { name, .. } => incompatible(
                name,
                "CANNOT_FIND_DATA",
                format!(
                    "Cannot find data for the output column {}.",
                    quote_path(&[path, &[field.to_string()]].concat())
                ),
            ),
            Assignment::Schema => {
                let names = source.iter().map(|field| vec![field.name().clone()]);
                unresolved_field(field, path, names.collect())
            }
        }
    }
}

impl PlanResolver<'_> {
    /// Converts a value written to the column `column` of `table` as Spark's table output
    /// resolution does under the session's store assignment policy.
    pub(super) fn store_assign(
        &self,
        expr: Expr,
        column: &Field,
        fields: FieldMatch,
        table: &str,
        schema: &DFSchemaRef,
    ) -> PlanResult<Expr> {
        let to = Assignment::Table {
            name: table,
            fields,
        };
        let path = [column.name().clone()];
        let source = expr.to_field(schema)?.1;
        if self.config.store_assignment_policy != StoreAssignmentPolicy::Legacy
            && (source.data_type() != column.data_type() || !have_same_units(&source, column))
            && !(is_variant_storage_type(source.data_type())
                && is_variant_storage_type(column.data_type()))
        {
            self.check_store_assignment(&source, column, to, &path)?;
        }
        self.assign_field(expr, column, to, schema, &path)
    }

    /// The column of `source` for each field of `target`, as `DataFrame.to` finds them by name.
    /// It is `None` for a field to be NULL.
    pub(in crate::resolver) fn match_schema(
        &self,
        source: &Fields,
        target: &Fields,
    ) -> PlanResult<Vec<Option<usize>>> {
        let pairs = self.match_struct_fields(source, target, Assignment::Schema, &[])?;
        let columns = pairs.into_iter().map(|(from, to)| {
            let Some(from) = from else {
                return Ok(None);
            };
            self.check_store_assignment(from, to, Assignment::Schema, &[from.name().clone()])?;
            Ok(source.iter().position(|field| std::ptr::eq(field, from)))
        });
        columns.collect()
    }

    /// Converts a value to a field of a schema that [`Self::match_schema`] accepts for it.
    pub(in crate::resolver) fn assign_to_schema(
        &self,
        expr: Expr,
        field: &Field,
        schema: &DFSchemaRef,
    ) -> PlanResult<Expr> {
        let path = [field.name().clone()];
        let value = self.assign_field(expr, field, Assignment::Schema, schema, &path)?;
        Self::make_nullable_if_needed(value, field, schema)
    }

    fn assign_field(
        &self,
        expr: Expr,
        column: &Field,
        to: Assignment,
        schema: &DFSchemaRef,
        path: &[String],
    ) -> PlanResult<Expr> {
        let source_field = expr.to_field(schema)?.1;
        let source = source_field.data_type().clone();
        let target = column.data_type();
        let policy = match to {
            Assignment::Table { .. } => self.config.store_assignment_policy,
            Assignment::Schema => StoreAssignmentPolicy::Ansi,
        };
        let value = if source == *target && have_same_units(&source_field, column) {
            expr.clone()
        } else if is_variant_storage_type(&source) && is_variant_storage_type(target) {
            cast(expr.clone(), target.clone())
        } else if policy == StoreAssignmentPolicy::Legacy {
            self.cast_value(expr.clone(), column, SparkCastMode::Legacy, schema)?
        } else {
            if is_nested_type(&source) && is_nested_type(target) {
                self.assign_nested(expr.clone(), column, to, schema, path)?
            } else if matches!(to, Assignment::Table { .. })
                && policy == StoreAssignmentPolicy::Ansi
                && is_numeric_type(&source)
                && is_numeric_type(target)
                && !strict_store_assignment_compatible(&source, target)
            {
                let value = self.cast_value(expr.clone(), column, SparkCastMode::Null, schema)?;
                let message = format!(
                    "[CAST_OVERFLOW_IN_TABLE_INSERT] Fail to assign a value of {} type to the {} \
                     type column or variable {} due to an overflow. Use `try_cast` on the input \
                     value to tolerate overflow and return NULL instead.",
                    self.sql_type(&source)?,
                    self.sql_type(target)?,
                    quote_path(path)
                );
                when(
                    expr.clone().is_not_null().and(value.clone().is_null()),
                    raise(message),
                )
                .otherwise(value)?
            } else {
                self.cast_value(expr.clone(), column, SparkCastMode::Fail, schema)?
            }
        };
        // The NULLs of a value are an error of its type when it is converted to a schema.
        if column.is_nullable() || matches!(to, Assignment::Schema) || !value.nullable(schema)? {
            return Ok(value);
        }
        let message = format!(
            "[NOT_NULL_ASSERT_VIOLATION] NULL value appeared in non-nullable field: {}.",
            quote_path(path)
        );
        Ok(when(value.clone().is_null(), raise(message)).otherwise(value)?)
    }

    fn assign_nested(
        &self,
        expr: Expr,
        column: &Field,
        to: Assignment,
        schema: &DFSchemaRef,
        path: &[String],
    ) -> PlanResult<Expr> {
        let source_field = expr.to_field(schema)?.1;
        let source = source_field.data_type().clone();
        let target = column.data_type();
        let child = |name: &str| [path, &[name.to_string()]].concat();
        let value = if let (DataType::Struct(source), DataType::Struct(target)) = (&source, target)
        {
            let pairs = self.match_struct_fields(source, target, to, path)?;
            let unique_fields = source
                .iter()
                .enumerate()
                .map(|(i, field)| {
                    Arc::new(
                        field
                            .as_ref()
                            .clone()
                            .with_name(format!("__store_field_{i}")),
                    )
                })
                .collect::<Fields>();
            let renamed = ScalarUDF::from(SparkStructRename::new(DataType::Struct(unique_fields)))
                .call(vec![expr.clone()]);
            let values = pairs
                .into_iter()
                .map(|(source_field, target_field)| {
                    let Some(source_field) = source_field else {
                        let null = ScalarValue::try_new_null(target_field.data_type())?;
                        return Ok(lit(null));
                    };
                    let index = source
                        .iter()
                        .position(|field| std::ptr::eq(field, source_field))
                        .ok_or_else(|| PlanError::internal("missing store assignment field"))?;
                    let value = get_field()
                        .call(vec![renamed.clone(), lit(format!("__store_field_{index}"))]);
                    self.assign_field(value, target_field, to, schema, &child(target_field.name()))
                })
                .collect::<PlanResult<Vec<_>>>()?;
            let names = target.iter().map(|field| field.name().clone()).collect();
            let value = ScalarUDF::from(StructFunction::new(names)).call(values);
            // The fields already hold the target types and were checked for nulls one by one:
            // the struct takes the target's fields, including non-null ones, which a cast from
            // nullable fields refuses.
            let value = ScalarUDF::from(SparkStructRename::new(column.data_type().clone()))
                .call(vec![value]);
            if matches!(to, Assignment::Schema) && !expr.nullable(schema)? {
                return Ok(value);
            }
            when(
                expr.clone().is_null(),
                lit(ScalarValue::try_new_null(column.data_type())?),
            )
            .otherwise(value)?
        } else if let (Some(source), Some(target)) =
            (list_element_field(&source), list_element_field(target))
        {
            let parameter = format!("__store_element_{}", path.len());
            let variable =
                Expr::LambdaVariable(LambdaVariable::new(parameter.clone(), Some(source.clone())));
            let body = self.assign_field(variable, target, to, schema, &child("element"))?;
            let input = cast(expr.clone(), DataType::List(source.clone()));
            Expr::HigherOrderFunction(HigherOrderFunction::new(
                Arc::new(HigherOrderUDF::new_from_impl(SparkArrayTransform::new())),
                vec![input, Expr::Lambda(Lambda::new(vec![parameter], body))],
            ))
        } else if let (Some((source_key, source_value)), Some((target_key, target_value))) =
            (map_fields(&source), map_fields(target))
        {
            let key_name = format!("__store_key_{}", path.len());
            let value_name = format!("__store_value_{}", path.len());
            let key = Expr::LambdaVariable(LambdaVariable::new(
                key_name.clone(),
                Some(Arc::new(source_key.clone())),
            ));
            let key = self.assign_field(key, target_key, to, schema, &child("key"))?;
            let value = Expr::HigherOrderFunction(HigherOrderFunction::new(
                Arc::new(HigherOrderUDF::new_from_impl(SparkTransformKeys::new(
                    false,
                ))),
                vec![
                    expr.clone(),
                    Expr::Lambda(Lambda::new(vec![key_name.clone(), value_name.clone()], key)),
                ],
            ));
            let variable = Expr::LambdaVariable(LambdaVariable::new(
                value_name.clone(),
                Some(Arc::new(source_value.clone())),
            ));
            let body = self.assign_field(variable, target_value, to, schema, &child("value"))?;
            Expr::HigherOrderFunction(HigherOrderFunction::new(
                Arc::new(HigherOrderUDF::new_from_impl(SparkTransformValues::new())),
                vec![
                    value,
                    Expr::Lambda(Lambda::new(vec![key_name, value_name], body)),
                ],
            ))
        } else {
            return Err(self.cannot_safely_cast(&source_field, column, to, path));
        };
        if matches!(target, DataType::Map(_, _)) {
            // The keys and values already hold the target types and were checked for nulls one
            // by one: the map takes the target's fields, including a non-null value, which a cast
            // from a nullable value refuses since DataFusion 56 casts the structs in maps by name.
            return Ok(ScalarUDF::from(SparkStructRename::new(target.clone())).call(vec![value]));
        }
        Ok(cast(value, target.clone()))
    }

    /// Checks that a value of the type of `source` can be stored in the field `target` at `path`.
    fn check_store_assignment(
        &self,
        source: &Field,
        target: &Field,
        to: Assignment,
        path: &[String],
    ) -> PlanResult<()> {
        let child = |name: &str| [path, &[name.to_string()]].concat();
        let lacks_null = |source: &Field, target: &Field| {
            matches!(to, Assignment::Schema) && source.is_nullable() && !target.is_nullable()
        };
        let refused = |condition, name| {
            let path = quote_path(path);
            PlanError::condition(condition, &[(name, &path)])
        };
        if lacks_null(source, target) {
            return Err(refused("NULLABLE_COLUMN_OR_FIELD", "name"));
        }
        let (source_field, target_field) = (source, target);
        let (source, target) = (plain_type(source), plain_type(target));
        if source == &DataType::Null {
            return Ok(());
        }
        if let (Some(source), Some(target)) =
            (list_element_field(source), list_element_field(target))
        {
            if lacks_null(source, target) {
                let condition = "NOT_NULL_CONSTRAINT_VIOLATION.ARRAY_ELEMENT";
                return Err(refused(condition, "columnPath"));
            }
            return self.check_store_assignment(source, target, to, &child("element"));
        }
        if let (Some((source_key, source_value)), Some((target_key, target_value))) =
            (map_fields(source), map_fields(target))
        {
            if lacks_null(source_value, target_value) {
                let condition = "NOT_NULL_CONSTRAINT_VIOLATION.MAP_VALUE";
                return Err(refused(condition, "columnPath"));
            }
            self.check_store_assignment(source_key, target_key, to, &child("key"))?;
            return self.check_store_assignment(source_value, target_value, to, &child("value"));
        }
        if let (DataType::Struct(source_fields), DataType::Struct(target_fields)) = (source, target)
        {
            for (source_field, target_field) in
                self.match_struct_fields(source_fields, target_fields, to, path)?
            {
                let Some(source_field) = source_field else {
                    continue;
                };
                let name = match to {
                    Assignment::Table { .. } => target_field.name(),
                    Assignment::Schema => source_field.name(),
                };
                self.check_store_assignment(source_field, target_field, to, &child(name))?;
            }
            return Ok(());
        }
        let compatible = !is_nested_type(source)
            && !is_nested_type(target)
            && match (to, self.config.store_assignment_policy) {
                (Assignment::Schema, _) => ansi_store_assignment_compatible(source, target),
                (_, StoreAssignmentPolicy::Strict) => {
                    strict_store_assignment_compatible(source, target)
                }
                // Only ANSI mode's rules, which are its own, refuse an interval of other units.
                _ => {
                    ansi_store_assignment_compatible(source, target)
                        && have_same_units(source_field, target_field)
                }
            };
        if compatible {
            Ok(())
        } else {
            Err(self.cannot_safely_cast(source_field, target_field, to, path))
        }
    }

    /// Pairs the fields of a written struct with the target struct's fields they are stored in.
    fn match_struct_fields<'a>(
        &self,
        source: &'a Fields,
        target: &'a Fields,
        to: Assignment,
        path: &[String],
    ) -> PlanResult<Vec<(Option<&'a FieldRef>, &'a FieldRef)>> {
        let names = |fields: &[FieldRef]| {
            quote_names(&fields.iter().map(|f| f.name().clone()).collect::<Vec<_>>())
        };
        let (table, fields) = match to {
            Assignment::Table { name, fields } => (name, fields),
            Assignment::Schema => return self.match_fields_by_name(source, target, to, path),
        };
        let extra_fields = |extra: &[FieldRef]| {
            incompatible(
                table,
                "EXTRA_STRUCT_FIELDS",
                format!(
                    "Cannot write extra fields {} to the struct {}.",
                    names(extra),
                    quote_path(path)
                ),
            )
        };
        match fields {
            FieldMatch::Position | FieldMatch::PositionInColumnList => {
                if source.len() < target.len() {
                    if fields == FieldMatch::PositionInColumnList {
                        return Err(to.missing(target[source.len()].name(), path, source));
                    }
                    return Err(incompatible(
                        table,
                        "STRUCT_MISSING_FIELDS",
                        format!(
                            "Struct {} missing fields: {}.",
                            quote_path(path),
                            names(&target[source.len()..])
                        ),
                    ));
                }
                if source.len() > target.len() {
                    return Err(extra_fields(&source[target.len()..]));
                }
                Ok(source.iter().map(Some).zip(target.iter()).collect())
            }
            FieldMatch::Name => {
                let pairs = self.match_fields_by_name(source, target, to, path)?;
                let extra = source
                    .iter()
                    .filter(|field| !target.iter().any(|t| self.is_same_field(field, t)))
                    .cloned()
                    .collect::<Vec<_>>();
                if extra.is_empty() {
                    Ok(pairs)
                } else {
                    Err(extra_fields(&extra))
                }
            }
        }
    }

    fn is_same_field(&self, a: &FieldRef, b: &FieldRef) -> bool {
        self.merge_name_key(a.name()) == self.merge_name_key(b.name())
    }

    /// The field of `source` with the name of each field of `target`. Only a schema may have
    /// fields that `source` lacks.
    fn match_fields_by_name<'a>(
        &self,
        source: &'a Fields,
        target: &'a Fields,
        to: Assignment,
        path: &[String],
    ) -> PlanResult<Vec<(Option<&'a FieldRef>, &'a FieldRef)>> {
        let pairs = target.iter().map(|target_field| {
            let matches = source
                .iter()
                .filter(|source_field| self.is_same_field(source_field, target_field))
                .collect::<Vec<_>>();
            match matches.as_slice() {
                [] if matches!(to, Assignment::Schema) && target_field.is_nullable() => {
                    Ok((None, target_field))
                }
                [] => Err(to.missing(target_field.name(), path, source)),
                [source_field] => Ok((Some(*source_field), target_field)),
                more => {
                    let path = [path, &[target_field.name().clone()]].concat();
                    Err(to.ambiguous(&path, more.len()))
                }
            }
        });
        pairs.collect()
    }

    fn cannot_safely_cast(
        &self,
        source: &Field,
        target: &Field,
        to: Assignment,
        path: &[String],
    ) -> PlanError {
        let [source, target] =
            [source, target].map(|field| format!("\"{}\"", spark_sql_type(field)));
        let path = quote_path(path);
        match to {
            Assignment::Table { name, .. } => incompatible(
                name,
                "CANNOT_SAFELY_CAST",
                format!("Cannot safely cast {path} {source} to {target}."),
            ),
            Assignment::Schema => PlanError::condition(
                "INVALID_COLUMN_OR_FIELD_DATA_TYPE",
                &[
                    ("name", &path),
                    ("type", &source),
                    ("expectedType", &target),
                ],
            ),
        }
    }

    /// A type as Spark's error messages name it, quoted: `"INT"`, `"DECIMAL(2,1)"`.
    pub(in crate::resolver) fn sql_type(&self, data_type: &DataType) -> PlanResult<String> {
        let name = self
            .ctx
            .extension::<PlanService>()?
            .plan_formatter()
            .data_type_to_simple_string(data_type)?;
        Ok(format!("\"{}\"", name.to_ascii_uppercase()))
    }
}

/// The type of the values of `field`.
/// Whether the fields are not intervals of different units, as INTERVAL DAY and INTERVAL HOUR.
fn have_same_units(source: &Field, target: &Field) -> bool {
    source.data_type() != target.data_type()
        || !matches!(
            target.data_type(),
            DataType::Duration(_) | DataType::Interval(_)
        )
        || spark_sql_type(source) == spark_sql_type(target)
}

fn plain_type(field: &Field) -> &DataType {
    match field.data_type() {
        DataType::Dictionary(_, values) => values,
        other => other,
    }
}

fn raise(message: String) -> Expr {
    ScalarUDF::from(RaiseError::new()).call(vec![lit(message)])
}

fn incompatible(table: &str, condition: &str, detail: String) -> PlanError {
    PlanError::AnalysisError(format!(
        "[INCOMPATIBLE_DATA_FOR_TABLE.{condition}] Cannot write incompatible data for the table \
         {table}: {detail}"
    ))
}

/// The error of a write whose query has more or fewer columns than it writes.
pub(super) fn arity_mismatch(
    table: &str,
    table_columns: &[String],
    data_columns: &[String],
) -> PlanError {
    let (condition, reason) = if data_columns.len() > table_columns.len() {
        ("TOO_MANY_DATA_COLUMNS", "too many")
    } else {
        ("NOT_ENOUGH_DATA_COLUMNS", "not enough")
    };
    PlanError::AnalysisError(format!(
        "[INSERT_COLUMN_ARITY_MISMATCH.{condition}] Cannot write to {table}, the reason is \
         {reason} data columns:\nTable columns: {}.\nData columns: {}.",
        quote_names(table_columns),
        quote_names(data_columns)
    ))
}

/// The error of a write by name whose query has columns the table does not have.
pub(super) fn extra_columns(table: &str, columns: &[String]) -> PlanError {
    incompatible(
        table,
        "EXTRA_COLUMNS",
        format!("Cannot write extra columns {}.", quote_names(columns)),
    )
}

/// The error of a write by name whose query lacks a column that must be written.
pub(super) fn cannot_find_data(table: &str, column: &str) -> PlanError {
    incompatible(
        table,
        "CANNOT_FIND_DATA",
        format!(
            "Cannot find data for the output column {}.",
            quote_identifier(column)
        ),
    )
}

fn quote_names(names: &[String]) -> String {
    names
        .iter()
        .map(|name| quote_identifier(name))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Quotes an identifier as Spark's error messages do.
pub(in crate::resolver) fn quote_identifier(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

fn quote_path(path: &[String]) -> String {
    path.iter()
        .map(|name| quote_identifier(name))
        .collect::<Vec<_>>()
        .join(".")
}
