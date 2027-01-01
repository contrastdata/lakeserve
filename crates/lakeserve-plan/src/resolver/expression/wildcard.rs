use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, VecDeque};

use arrow::datatypes::DataType;
use datafusion_common::DFSchemaRef;
use datafusion_expr::expr::ScalarFunction;
use datafusion_expr::sql::{Ident, ObjectName, ObjectNamePart};
use datafusion_expr::{EmptyRelation, LogicalPlan, ScalarUDF, col, expr, lit};
use datafusion_functions::core::get_field;
use lakeserve_common::spec;
use lakeserve_common_datafusion::utils::items::ItemTaker;
use lakeserve_function::scalar::multi_expr::MultiExpr;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::expression::NamedExpr;
use crate::resolver::expression::attribute::qualifier_matches;
use crate::resolver::expression::unresolved::{
    ambiguous_dataframe_column, unresolved_dataframe_column,
};
use crate::resolver::state::PlanResolverState;

/// Whether an expression is a star of all the columns, or of the columns of a relation.
pub(super) fn is_star(expr: &expr::Expr) -> bool {
    #[expect(deprecated)]
    let star = matches!(expr, expr::Expr::Wildcard { .. });
    star
}

impl PlanResolver<'_> {
    pub(super) async fn resolve_expression_wildcard(
        &self,
        target: Option<spec::ObjectName>,
        plan_id: Option<i64>,
        wildcard_options: spec::WildcardOptions,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let schema = &Self::local_schema(schema, state);
        if let Some(plan_id) = plan_id {
            return Self::resolve_dataframe_star(plan_id, schema, state);
        }
        match target {
            Some(target) if wildcard_options == Default::default() => {
                self.resolve_wildcard_or_nested_field_wildcard(&target, schema, state)
            }
            _ => {
                let qualifier = target
                    .map(|x| self.resolve_table_reference(&x))
                    .transpose()?;
                let options = self
                    .resolve_wildcard_options(wildcard_options, schema, state)
                    .await?;
                Ok(NamedExpr::new(
                    vec!["*".to_string()],
                    #[expect(deprecated)]
                    expr::Expr::Wildcard {
                        qualifier,
                        options: Box::new(options),
                    },
                ))
            }
        }
    }

    /// The columns of the DataFrame, as `df["*"]`, all of which the input must still have.
    fn resolve_dataframe_star(
        plan_id: i64,
        schema: &DFSchemaRef,
        state: &PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        // Spark names the star so in its errors.
        const STAR: &str = "\"unresolveddataframestar()\"";
        let unresolved = || unresolved_dataframe_column(STAR);
        let output = state.get_plan_schema(plan_id).ok_or_else(unresolved)?;
        let mut columns = BTreeMap::new();
        for (qualifier, field) in schema.iter() {
            let info = state.get_field_info(field.name())?;
            let Some(&position) = info.plan_columns().get(&plan_id) else {
                continue;
            };
            match columns.entry(position) {
                Entry::Vacant(entry) => {
                    entry.insert((info, col((qualifier, field))));
                }
                // A join by keys has the key as a hidden column too.
                Entry::Occupied(mut entry) => {
                    let (other, _) = entry.get();
                    if other.origin() != info.origin() && other.is_hidden() == info.is_hidden() {
                        return Err(ambiguous_dataframe_column(STAR));
                    }
                    if other.is_hidden() && !info.is_hidden() {
                        entry.insert((info, col((qualifier, field))));
                    }
                }
            }
        }
        let mut names = vec![];
        let mut expressions = vec![];
        for (position, field) in output.fields().iter().enumerate() {
            if state.get_field_info(field.name())?.is_hidden() {
                continue;
            }
            let (info, column) = columns.remove(&position).ok_or_else(unresolved)?;
            names.push(info.name().to_string());
            expressions.push(column);
        }
        Ok(NamedExpr::new(
            names,
            ScalarUDF::from(MultiExpr::new()).call(expressions),
        ))
    }

    /// The columns that a resolved star stands for, or the expression itself if it is no star.
    pub(super) fn expand_star(
        &self,
        named: NamedExpr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<NamedExpr>> {
        let named = if is_star(&named.expr) {
            let input = LogicalPlan::EmptyRelation(EmptyRelation {
                produce_one_row: false,
                schema: Self::local_schema(schema, state),
            });
            self.rewrite_wildcard(input, vec![named], state)?.1
        } else {
            vec![named]
        };
        self.rewrite_multi_expr(named)
    }

    fn resolve_wildcard_or_nested_field_wildcard(
        &self,
        name: &spec::ObjectName,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        for (q, remaining) in Self::generate_qualified_wildcard_candidates(name.parts()) {
            if remaining.is_empty() {
                let in_input = schema.iter().any(|(qualifier, _)| {
                    qualifier_matches(q.as_ref(), qualifier, self.config.case_sensitive, state)
                });
                let in_outer = state.get_outer_query_schema().is_some_and(|outer_schema| {
                    outer_schema.iter().any(|(qualifier, _)| {
                        qualifier_matches(q.as_ref(), qualifier, self.config.case_sensitive, state)
                    })
                });
                if in_input
                    && schema.iter().any(|(qualifier, _)| {
                        qualifier.is_some_and(|qualifier| state.is_multipart_relation(qualifier))
                            && qualifier_matches(
                                q.as_ref(),
                                qualifier,
                                self.config.case_sensitive,
                                state,
                            )
                    })
                {
                    let (names, expressions) = schema
                        .iter()
                        .filter_map(|(qualifier, field)| {
                            let info = state.get_field_info(field.name()).ok()?;
                            (!info.is_hidden()
                                && qualifier_matches(
                                    q.as_ref(),
                                    qualifier,
                                    self.config.case_sensitive,
                                    state,
                                ))
                            .then(|| (info.name().to_string(), col((qualifier, field))))
                        })
                        .unzip();
                    return Ok(NamedExpr::new(
                        names,
                        ScalarUDF::from(MultiExpr::new()).call(expressions),
                    ));
                }
                if in_input || in_outer {
                    return Ok(NamedExpr::new(
                        vec!["*".to_string()],
                        #[expect(deprecated)]
                        expr::Expr::Wildcard {
                            qualifier: Some(self.resolve_table_reference(name)?),
                            options: Default::default(),
                        },
                    ));
                }
            }
        }

        let candidates = Self::generate_qualified_wildcard_candidates(name.parts())
            .into_iter()
            .flat_map(|(q, name)| match name {
                [] => vec![],
                [column, inner @ ..] => schema
                    .iter()
                    .filter_map(|(qualifier, field)| {
                        let Ok(info) = state.get_field_info(field.name()) else {
                            return None;
                        };
                        if qualifier_matches(
                            q.as_ref(),
                            qualifier,
                            self.config.case_sensitive,
                            state,
                        ) && info.matches(column.as_ref(), None)
                        {
                            Self::resolve_nested_field_wildcard(
                                col((qualifier, field)),
                                field.data_type(),
                                inner,
                            )
                        } else {
                            None
                        }
                    })
                    .collect(),
            })
            .collect::<Vec<_>>();
        candidates
            .one()
            .map_err(|_| PlanError::AnalysisError(format!("cannot resolve wildcard: {name:?}")))
    }

    fn resolve_nested_field_wildcard<T: AsRef<str>>(
        expr: expr::Expr,
        data_type: &DataType,
        inner: &[T],
    ) -> Option<NamedExpr> {
        let DataType::Struct(fields) = data_type else {
            return None;
        };
        match inner {
            [] => {
                let (names, exprs) = fields
                    .iter()
                    .map(|field| {
                        let name = field.name().to_string();
                        let args = vec![expr.clone(), lit(name.clone())];
                        (
                            name,
                            expr::Expr::ScalarFunction(ScalarFunction::new_udf(get_field(), args)),
                        )
                    })
                    .unzip();
                Some(NamedExpr::new(
                    names,
                    ScalarUDF::from(MultiExpr::new()).call(exprs),
                ))
            }
            [name, remaining @ ..] => fields
                .iter()
                .find(|x| x.name().eq_ignore_ascii_case(name.as_ref()))
                .and_then(|field| {
                    let args = vec![expr, lit(field.name().to_string())];
                    let expr =
                        expr::Expr::ScalarFunction(ScalarFunction::new_udf(get_field(), args));
                    Self::resolve_nested_field_wildcard(expr, field.data_type(), remaining)
                }),
        }
    }

    async fn resolve_wildcard_options(
        &self,
        wildcard_options: spec::WildcardOptions,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<expr::WildcardOptions> {
        fn make_ident(value: impl Into<String>) -> Ident {
            Ident {
                value: value.into(),
                quote_style: None,
                span: String::new(),
            }
        }

        fn make_object_name(value: impl Into<String>) -> ObjectName {
            ObjectName(vec![ObjectNamePart::Identifier(make_ident(value))])
        }

        let ilike = wildcard_options
            .ilike_pattern
            .map(|x| expr::IlikeSelectItem { pattern: x });
        let exclude = wildcard_options
            .exclude_columns
            .map(|x| {
                let exclude = if x.len() > 1 {
                    expr::ExcludeSelectItem::Multiple(x.into_iter().map(make_object_name).collect())
                } else if let Some(x) = x.into_iter().next() {
                    expr::ExcludeSelectItem::Single(make_object_name(x))
                } else {
                    return Err(PlanError::invalid(
                        "exclude columns must have at least one column",
                    ));
                };
                Ok(exclude)
            })
            .transpose()?;
        let except = wildcard_options
            .except_columns
            .map(|names| {
                let x = names
                    .into_iter()
                    .map(|name| {
                        self.resolve_one_column(schema, name.as_ref(), state)
                            .map(|column| column.name)
                    })
                    .collect::<PlanResult<Vec<_>>>()?;
                let except = if x.len() > 1 {
                    let mut deque = VecDeque::from(x);
                    let first_element = deque.pop_front().ok_or_else(|| {
                        PlanError::invalid("except columns must have at least one column")
                    })?;
                    let additional_elements = deque.into_iter().map(make_ident).collect();
                    expr::ExceptSelectItem {
                        first_element: make_ident(first_element),
                        additional_elements,
                    }
                } else if let Some(x) = x.into_iter().next() {
                    expr::ExceptSelectItem {
                        first_element: make_ident(x),
                        additional_elements: vec![],
                    }
                } else {
                    return Err(PlanError::invalid(
                        "except columns must have at least one column",
                    ));
                };
                Ok(except)
            })
            .transpose()?;
        let replace = match wildcard_options.replace_columns {
            Some(x) => {
                let mut items = Vec::with_capacity(x.len());
                let mut planned_expressions = Vec::with_capacity(x.len());
                for elem in x.into_iter() {
                    self.resolve_one_column(schema, elem.column_name.as_ref(), state)?;
                    let expression = self
                        .resolve_expression(*elem.expression, schema, state)
                        .await?;
                    let item = expr::ReplaceSelectElement {
                        expr: expression.to_string(),
                        column_name: make_ident(elem.column_name),
                        as_keyword: elem.as_keyword,
                    };
                    items.push(item);
                    planned_expressions.push(expression);
                }
                Some(expr::PlannedReplaceSelectItem {
                    items,
                    planned_expressions,
                })
            }
            None => None,
        };
        let rename = wildcard_options
            .rename_columns
            .map(|x| {
                let rename = if x.len() > 1 {
                    expr::RenameSelectItem::Multiple(
                        x.into_iter()
                            .map(|x| {
                                format!(
                                    "{} AS {}",
                                    String::from(x.identifier),
                                    String::from(x.alias)
                                )
                            })
                            .collect(),
                    )
                } else if let Some(x) = x.into_iter().next() {
                    expr::RenameSelectItem::Single(format!(
                        "{} AS {}",
                        String::from(x.identifier),
                        String::from(x.alias)
                    ))
                } else {
                    return Err(PlanError::invalid(
                        "exclude columns must have at least one column",
                    ));
                };
                Ok(rename)
            })
            .transpose()?;
        Ok(expr::WildcardOptions {
            ilike,
            exclude,
            except,
            replace,
            rename,
        })
    }

    fn generate_qualified_wildcard_candidates<T: AsRef<str>>(
        name: &[T],
    ) -> Vec<(Option<Vec<String>>, &[T])> {
        (0..=name.len())
            .map(|index| {
                let qualifier = (index > 0).then(|| {
                    name[..index]
                        .iter()
                        .map(|part| part.as_ref().to_string())
                        .collect()
                });
                (qualifier, &name[index..])
            })
            .collect()
    }
}
