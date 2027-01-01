use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

use datafusion_common::arrow::datatypes::{Field, FieldRef};
use datafusion_common::{DFSchema, DFSchemaRef, HashMap, HashSet, TableReference};
use datafusion_expr::{Expr, LogicalPlan, TableSource};
use lakeserve_common::error_condition::quoted_name;
use lakeserve_common::spec;
use lakeserve_common_datafusion::catalog::{TableStatus, ViewRead};
use lakeserve_source::datasource::OptionLayer;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::expression::NamedExpr;
use crate::resolver::inputs::PlanInputs;
use crate::resolver::query::{
    CteInfo, CteKind, CteName, MissingInputBoundaries, MissingInputResolution,
};

/// Which names stand for a field.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Visibility {
    /// Its own, and `*`.
    Visible,
    /// Its own, if it is qualified or no visible field has it. The field is left out of the
    /// final logical plan: it is helpful for filtering or sorting plans using columns
    /// of its child plans (e.g. a key column of the left/right plans in an outer join).
    Hidden,
    /// Its own, if no visible field has it. Unlike a hidden field, it is one of a table that is
    /// not in the table's data, such as the file of a row, and an alias of the table names it
    /// as the table's others.
    Metadata,
}

/// The DataFrames that have a column, by their plan IDs, and its position in the output of each.
pub(super) type PlanColumns = BTreeMap<i64, usize>;

/// The field information for fields in the logical plan.
#[derive(Debug, Clone)]
pub(super) struct FieldInfo {
    /// The DataFrames, if any, whose columns `df["name"]` can be this field.
    plan_columns: PlanColumns,
    /// Attribute identity, preserved by identity projections.
    origin: usize,
    /// The user-facing name of the field.
    name: String,
    visibility: Visibility,
}

impl FieldInfo {
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the attribute identity, shared by the identity projections of the field.
    pub fn origin(&self) -> usize {
        self.origin
    }

    pub fn plan_columns(&self) -> &PlanColumns {
        &self.plan_columns
    }

    pub fn visibility(&self) -> Visibility {
        self.visibility
    }

    /// Whether the field is not one of the output that `*` stands for.
    pub fn is_hidden(&self) -> bool {
        self.visibility != Visibility::Visible
    }

    pub fn is_metadata(&self) -> bool {
        self.visibility == Visibility::Metadata
    }

    pub fn matches(&self, name: &str, plan_id: Option<i64>) -> bool {
        self.name.eq_ignore_ascii_case(name)
            && match plan_id {
                Some(plan_id) => self.plan_columns.contains_key(&plan_id),
                None => true,
            }
    }
}

#[derive(Debug, Clone, Default)]
pub(super) struct PlanResolverStateConfig {
    pub arrow_allow_large_var_types: bool,
    /// Keep source columns in COUNT arguments while resolving SQL PIVOT aggregates.
    /// Implicit pivot grouping needs those references before the aggregate is rewritten.
    pub preserve_count_argument_columns: bool,
}

/// What the names of the session's variables stand for in a statement.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) enum SessionVariableUse {
    /// Their values as the statement is resolved.
    #[default]
    Values,
    /// The values that they have as the plan is run, for a plan that is kept: a temporary view.
    References,
}

#[derive(Debug, Default)]
pub(super) enum AggregateState {
    Lateral {
        projections: Vec<NamedExpr>,
    },
    /// The expressions in the `GROUP BY` clause is being resolved.
    Grouping {
        projections: Vec<NamedExpr>,
    },
    /// The expressions in the `HAVING` clause is being resolved.
    Having {
        projections: Vec<NamedExpr>,
        grouping: Vec<NamedExpr>,
    },
    /// There is no aggregate being resolved.
    #[default]
    None,
}

#[derive(Debug)]
pub(super) struct PlanResolverState {
    /// The catalog entries of the tables that a read-only query reads by name, looked up
    /// together before it resolves, by the names it reads them by. The first read of a name
    /// takes its entry.
    pub(super) catalog_entries:
        HashMap<Vec<String>, lakeserve_catalog::error::CatalogResult<TableStatus>>,
    pub(super) read_only_query: bool,
    /// The names in the statement, in lower case, that may be those of metadata columns.
    metadata_columns: std::collections::HashSet<String>,
    /// What the query reads, if its plan may be kept.
    pub(super) inputs: Option<PlanInputs>,
    /// What the query reads that its tables may have changed the next time, if it is that of a
    /// temporary view.
    pub(super) view_reads: Option<Vec<ViewRead>>,
    next_id: usize,
    next_lateral_id: usize,
    next_origin: usize,
    /// Multipart relation names represented by opaque DataFusion qualifiers.
    relation_names: HashMap<TableReference, Vec<String>>,
    /// A map from the generated opaque field ID to field information.
    fields: HashMap<String, FieldInfo>,
    /// The columns of the schema that names were last resolved against, by name.
    root_names: Option<RootNames>,
    /// An output schema of each DataFrame plan ID, for checking references against it.
    plan_schemas: HashMap<i64, DFSchemaRef>,
    /// The plan IDs in `plan_schemas`, in the order of their resolution.
    resolved_plans: Vec<i64>,
    /// The inputs of the join whose condition is being resolved.
    join_inputs: Option<JoinInputs>,
    /// The outer query schema for the current subquery.
    outer_query_schema: Option<DFSchemaRef>,
    /// The schemas of the queries that enclose the outer query, the outermost first.
    enclosing_query_schemas: Vec<DFSchemaRef>,
    /// The type-checking schema and ordered name-resolution schemas for expressions
    /// that can recover missing inputs (e.g. a filter predicate).
    missing_input_resolution: Option<MissingInputResolution>,
    /// Outputs whose descendants cannot participate in missing-reference resolution.
    missing_input_boundaries: MissingInputBoundaries,
    /// The staleness that the session allows the tables that the statement reads, if the
    /// statement is a query: a statement that writes reads its tables as they are.
    max_staleness: Option<std::time::Duration>,
    /// The aggregate state for the current query.
    aggregate_state: AggregateState,
    /// The subqueries resolved so far in the aggregate being resolved, if any, with their plans.
    aggregate_subqueries: Option<Vec<(spec::QueryPlan, LogicalPlan)>>,
    /// The CTEs for the current query.
    ctes: HashMap<CteName, Arc<CteInfo>>,
    /// Output attributes of the CTE definitions referenced so far; later references renew them.
    cte_reference_origins: HashSet<usize>,
    /// Output attributes of the parameter views referenced so far, including renewed ones.
    parameter_view_origins: HashSet<usize>,
    /// Unresolved subquery references from a WithRelations node, keyed by plan_id.
    subquery_references: HashMap<i64, spec::QueryPlan>,
    config: PlanResolverStateConfig,
    /// What a name of a session variable stands for.
    pub(super) session_variables: SessionVariableUse,
    /// The persistent object that the statement creates: its kind, and its name as error messages
    /// have it.
    pub(super) created: Option<(&'static str, String)>,
    /// The names in full of the SQL functions whose bodies are being resolved, in lower case.
    pub(super) sql_functions: Vec<String>,
    /// The parameters of the statement, which stand for their values wherever it has their markers.
    parameters: Parameters,
    /// Stack of in-scope lambda parameter frames (innermost last).
    /// Each frame holds the declared parameter names of one enclosing lambda
    /// function, along with the parameter field when the enclosing
    /// higher-order function provides it.
    lambda_param_scopes: Vec<Vec<(String, Option<FieldRef>)>>,
    /// The named windows defined in the current query, keyed by window name.
    windows: std::collections::HashMap<String, spec::Window>,
    /// See [`Self::view_namespace`].
    view_namespace: Vec<String>,
    /// The expressions of each grouping with grouping sets in the order they were written, by the
    /// grouping of its aggregate, which has them in another order.
    written_groupings: HashMap<Vec<Expr>, Vec<Expr>>,
    /// The table sources resolved so far, shared by repeated references to a table.
    table_sources: TableSources,
    /// The catalog entry each table resolved to first in the statement, by the catalog, database
    /// and name the catalog gave it, which its later references reuse under any spelling: a
    /// table that another session commits to while the statement resolves must not be read at
    /// two snapshots, as a self-join would otherwise read it.
    table_statuses: HashMap<TableIdentity, Arc<TableStatus>>,
    /// The identity of the table each name used in the statement resolved to.
    table_names: HashMap<Vec<String>, TableIdentity>,
}

/// The columns of a schema by the names of their fields, so that resolving the names of a wide
/// select list does not walk the schema for each.
#[derive(Debug)]
struct RootNames {
    /// Holds the schema, so that no other takes its address.
    schema: DFSchemaRef,
    /// The positions of the fields of each name in lower case, once a second name asks.
    positions: Option<HashMap<String, Vec<usize>>>,
}

type TableIdentity = (Option<String>, Vec<String>, String);

type TableSourceKey = (Vec<String>, Vec<OptionLayer>);

/// Table sources keyed by catalog table name and read options, so that every reference
/// to a table in one query reads the same snapshot and can be recognized as such.
#[derive(Default)]
struct TableSources(HashMap<TableSourceKey, Arc<dyn TableSource>>);

impl std::fmt::Debug for TableSources {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_set().entries(self.0.keys()).finish()
    }
}

impl Default for PlanResolverState {
    fn default() -> Self {
        Self::new()
    }
}

impl PlanResolverState {
    pub fn new() -> Self {
        Self {
            catalog_entries: HashMap::new(),
            table_statuses: HashMap::new(),
            table_names: HashMap::new(),
            read_only_query: false,
            metadata_columns: Default::default(),
            inputs: None,
            view_reads: None,
            next_id: 0,
            next_lateral_id: 0,
            next_origin: 0,
            relation_names: HashMap::new(),
            fields: HashMap::new(),
            root_names: None,
            plan_schemas: HashMap::new(),
            resolved_plans: vec![],
            join_inputs: None,
            outer_query_schema: None,
            enclosing_query_schemas: vec![],
            missing_input_resolution: None,
            missing_input_boundaries: MissingInputBoundaries::default(),
            max_staleness: None,
            aggregate_state: AggregateState::default(),
            aggregate_subqueries: None,
            ctes: HashMap::new(),
            cte_reference_origins: HashSet::new(),
            parameter_view_origins: HashSet::new(),
            subquery_references: HashMap::new(),
            config: PlanResolverStateConfig::default(),
            session_variables: SessionVariableUse::default(),
            created: None,
            sql_functions: vec![],
            parameters: Parameters::default(),
            lambda_param_scopes: Vec::new(),
            windows: std::collections::HashMap::new(),
            view_namespace: vec![],
            written_groupings: HashMap::new(),
            table_sources: TableSources::default(),
        }
    }

    pub fn max_staleness(&self) -> Option<std::time::Duration> {
        self.max_staleness
    }

    pub fn set_max_staleness(&mut self, max_staleness: Option<std::time::Duration>) {
        self.max_staleness = max_staleness;
    }

    pub fn register_relation_name(&mut self, name: Vec<String>) -> TableReference {
        let reference = TableReference::bare(format!("#relation:{}", uuid::Uuid::new_v4()));
        self.relation_names.insert(reference.clone(), name);
        reference
    }

    pub fn relation_name<'a>(&'a self, reference: &'a TableReference) -> Vec<&'a str> {
        if let Some(name) = self.relation_names.get(reference) {
            return name.iter().map(String::as_str).collect();
        }
        match reference {
            TableReference::Bare { table } => vec![table],
            TableReference::Partial { schema, table } => vec![schema, table],
            TableReference::Full {
                catalog,
                schema,
                table,
            } => vec![catalog, schema, table],
        }
    }

    pub fn is_multipart_relation(&self, reference: &TableReference) -> bool {
        self.relation_names.contains_key(reference)
    }

    pub fn next_field_id(&mut self) -> String {
        let id = self.next_id;
        self.next_id += 1;
        format!("#{id}")
    }

    /// Reserve a typed lateral binding without consuming output field IDs.
    /// Most select lists never use these bindings, so keep their namespace separate.
    pub fn register_lateral_field(&mut self, source: Option<&str>) -> PlanResult<String> {
        let (origin, plan_columns) = match source {
            Some(source) => {
                let info = self.get_field_info(source)?;
                (info.origin, info.plan_columns.clone())
            }
            None => (self.next_origin(), PlanColumns::new()),
        };
        let field_id = format!("#lateral{}", self.next_lateral_id);
        self.next_lateral_id += 1;
        self.fields.insert(
            field_id.clone(),
            FieldInfo {
                plan_columns,
                origin,
                name: String::new(),
                // Temporary bindings must not participate in wildcard expansion.
                visibility: Visibility::Hidden,
            },
        );
        Ok(field_id)
    }

    /// Returns a new attribute identity.
    pub fn next_origin(&mut self) -> usize {
        let origin = self.next_origin;
        self.next_origin += 1;
        origin
    }

    fn register_field_info(&mut self, name: impl Into<String>, visibility: Visibility) -> String {
        let origin = self.next_origin();
        self.register_field_with_origin(name.into(), visibility, origin, PlanColumns::new())
    }

    /// Registers a field of the attribute identity and returns its generated field ID.
    pub fn register_field_with_origin(
        &mut self,
        name: String,
        visibility: Visibility,
        origin: usize,
        plan_columns: PlanColumns,
    ) -> String {
        let field_id = self.next_field_id();
        let info = FieldInfo {
            plan_columns,
            origin,
            name,
            visibility,
        };
        self.fields.insert(field_id.clone(), info);
        field_id
    }

    /// Registers a field and returns a generated opaque string ID for the field.
    /// The field ID is unique within the plan resolver state.
    /// No assumption should be made about the format of the field ID.
    pub fn register_field_name(&mut self, name: impl Into<String>) -> String {
        self.register_field_info(name, Visibility::Visible)
    }

    /// Registers a hidden field and returns a generated opaque string ID for the field.
    /// This is similar to [`Self::register_field_name`] but the field is marked as hidden.
    pub fn register_hidden_field_name(&mut self, name: impl Into<String>) -> String {
        self.register_field_info(name, Visibility::Hidden)
    }

    /// Registers a metadata column of a table and returns a generated opaque string ID for it.
    pub fn register_metadata_field_name(&mut self, name: impl Into<String>) -> String {
        self.register_field_info(name, Visibility::Metadata)
    }

    /// Notes the names that `names` may stand for metadata columns of the tables read from now on.
    pub fn mention_metadata_columns(&mut self, names: impl IntoIterator<Item = String>) {
        self.metadata_columns.extend(names);
    }

    /// Has only the metadata columns `names` of the tables read from now on, and returns those
    /// that were mentioned before.
    pub fn replace_metadata_columns(
        &mut self,
        names: std::collections::HashSet<String>,
    ) -> std::collections::HashSet<String> {
        std::mem::replace(&mut self.metadata_columns, names)
    }

    /// The names in the statement that may be those of metadata columns, in lower case.
    pub fn metadata_columns(&self) -> &std::collections::HashSet<String> {
        &self.metadata_columns
    }

    /// Sets the display name of a materialized field, registering an internal field
    /// when it becomes referenceable (e.g. an unnested `window` grouping column).
    pub fn set_field_name(&mut self, field_id: &str, name: impl Into<String>) {
        let name = name.into();
        self.root_names = None;
        if let Some(info) = self.fields.get_mut(field_id) {
            info.name = name;
        } else {
            let info = FieldInfo {
                plan_columns: PlanColumns::new(),
                origin: self.next_origin(),
                name,
                visibility: Visibility::Visible,
            };
            self.fields.insert(field_id.to_string(), info);
        }
    }

    pub fn register_field(&mut self, field: impl AsRef<Field>) -> String {
        self.register_field_info(field.as_ref().name(), Visibility::Visible)
    }

    /// Registers each field and returns unique internal names to avoid column name collisions.
    pub fn register_fields(
        &mut self,
        fields: impl IntoIterator<Item = impl AsRef<Field>>,
    ) -> Vec<String> {
        fields
            .into_iter()
            .map(|field| self.register_field(field))
            .collect()
    }

    /// Registers each name and returns unique internal IDs, like `register_fields` but for plain strings.
    pub fn register_field_names(
        &mut self,
        names: impl IntoIterator<Item = impl Into<String>>,
    ) -> Vec<String> {
        names
            .into_iter()
            .map(|name| self.register_field_name(name))
            .collect()
    }

    pub fn clear_plan_columns(&mut self, field_id: &str) -> PlanResult<()> {
        let field_info = self
            .fields
            .get_mut(field_id)
            .ok_or_else(|| PlanError::internal(format!("unknown field: {field_id}")))?;
        field_info.plan_columns.clear();
        Ok(())
    }

    /// Notes that the field is a column of these DataFrames too.
    pub fn add_plan_columns(
        &mut self,
        field_id: &str,
        plan_columns: impl IntoIterator<Item = (i64, usize)>,
    ) -> PlanResult<()> {
        let field_info = self
            .fields
            .get_mut(field_id)
            .ok_or_else(|| PlanError::internal(format!("unknown field: {field_id}")))?;
        field_info.plan_columns.extend(plan_columns);
        Ok(())
    }

    pub fn register_plan_schema(&mut self, schema: &DFSchemaRef, plan_id: i64) -> PlanResult<()> {
        // Every instance has the same output names. Keep one to resolve roots against.
        if !self.plan_schemas.contains_key(&plan_id) {
            self.plan_schemas.insert(plan_id, Arc::clone(schema));
            self.resolved_plans.push(plan_id);
        }
        for (position, field) in schema.fields().iter().enumerate() {
            self.add_plan_columns(field.name(), [(plan_id, position)])?;
        }
        Ok(())
    }

    /// The number of the DataFrames that are resolved so far, for [`Self::forget_plans`].
    pub fn resolved_plans(&self) -> usize {
        self.resolved_plans.len()
    }

    /// Forgets the DataFrames resolved after the first `count` ones. No column of an operation
    /// above them can be theirs.
    pub fn forget_plans(&mut self, count: usize) {
        for plan_id in self.resolved_plans.drain(count..) {
            self.plan_schemas.remove(&plan_id);
        }
    }

    pub fn get_plan_schema(&self, plan_id: i64) -> Option<&DFSchemaRef> {
        self.plan_schemas.get(&plan_id)
    }

    pub fn get_field_info(&self, field_id: &str) -> PlanResult<&FieldInfo> {
        self.fields
            .get(field_id)
            .ok_or_else(|| PlanError::internal(format!("unknown field: {field_id}")))
    }

    /// Prepares [`Self::root_positions`] for a name to resolve against `schema`. A select list
    /// resolves each of its names against one schema, so the second name indexes it.
    pub fn index_root_names(&mut self, schema: &DFSchemaRef) {
        match &mut self.root_names {
            Some(names) if Arc::ptr_eq(&names.schema, schema) => {
                if names.positions.is_none() {
                    let mut positions: HashMap<String, Vec<usize>> = HashMap::new();
                    for (position, field) in schema.fields().iter().enumerate() {
                        if let Some(info) = self.fields.get(field.name()) {
                            positions
                                .entry(info.name.to_ascii_lowercase())
                                .or_default()
                                .push(position);
                        }
                    }
                    names.positions = Some(positions);
                }
            }
            names => {
                *names = Some(RootNames {
                    schema: Arc::clone(schema),
                    positions: None,
                });
            }
        }
    }

    /// The positions in `schema` of the fields named `root` but for its ASCII case, in order, or
    /// `None` if the schema is not indexed.
    pub fn root_positions(&self, schema: &DFSchema, root: &str) -> Option<&[usize]> {
        let names = self.root_names.as_ref()?;
        if !std::ptr::eq(names.schema.as_ref(), schema) {
            return None;
        }
        let positions = names.positions.as_ref()?.get(&root.to_ascii_lowercase());
        Some(positions.map_or(&[], Vec::as_slice))
    }

    pub fn get_outer_query_schema(&self) -> Option<&DFSchemaRef> {
        self.outer_query_schema.as_ref()
    }

    /// The schemas of the queries that enclose the outer query, the nearest first.
    pub fn get_enclosing_query_schemas(&self) -> impl Iterator<Item = &DFSchemaRef> {
        self.enclosing_query_schemas.iter().rev()
    }

    /// Whether `position` of the joined `schema` is a column that `df["name"]` cannot be in the
    /// condition of the join: if the DataFrame itself is an input of the join, the column is that
    /// input's, and not one that the other input has from the same DataFrame.
    pub fn is_of_other_join_input(&self, schema: &DFSchema, position: usize, plan_id: i64) -> bool {
        let Some(join) = &self.join_inputs else {
            return false;
        };
        if !std::ptr::eq(Arc::as_ptr(&join.schema), schema) {
            return false;
        }
        let mut direct = join.inputs.iter().filter(|(id, _)| *id == Some(plan_id));
        match (direct.next(), direct.next()) {
            (Some((_, columns)), None) => !columns.contains(&position),
            _ => false,
        }
    }

    /// Returns the missing-input resolution whose type-checking schema is `schema`.
    pub fn missing_input(&self, schema: &DFSchemaRef) -> Option<&MissingInputResolution> {
        self.missing_input_resolution
            .as_ref()
            .filter(|input| input.applies_to(schema))
    }

    pub fn missing_input_mut(
        &mut self,
        schema: &DFSchemaRef,
    ) -> Option<&mut MissingInputResolution> {
        self.missing_input_resolution
            .as_mut()
            .filter(|input| input.applies_to(schema))
    }

    /// Returns the registered missing-input boundaries.
    pub fn missing_input_boundaries(&self) -> &MissingInputBoundaries {
        &self.missing_input_boundaries
    }

    pub fn register_missing_input_boundary(&mut self, plan: &LogicalPlan) {
        self.missing_input_boundaries.register(plan);
    }

    pub fn enter_missing_input_scope(
        &mut self,
        resolution: MissingInputResolution,
    ) -> MissingInputScope<'_> {
        let previous = self.missing_input_resolution.replace(resolution);
        MissingInputScope {
            state: self,
            previous,
        }
    }

    /// Resolves the condition of a join of `inputs`, the plan IDs and the columns in `schema`.
    pub fn enter_join_condition_scope(
        &mut self,
        schema: DFSchemaRef,
        inputs: [(Option<i64>, Range<usize>); 2],
    ) -> JoinConditionScope<'_> {
        let previous = self.join_inputs.replace(JoinInputs { schema, inputs });
        JoinConditionScope {
            state: self,
            previous,
        }
    }

    pub fn get_lateral_projections(&self) -> &[NamedExpr] {
        match &self.aggregate_state {
            AggregateState::Lateral { projections } => projections,
            _ => &[],
        }
    }

    pub fn set_written_grouping(&mut self, group_exprs: Vec<Expr>, written: Vec<Expr>) {
        self.written_groupings.insert(group_exprs, written);
    }

    pub fn get_written_grouping(&self, group_exprs: &[Expr]) -> Option<&[Expr]> {
        self.written_groupings.get(group_exprs).map(Vec::as_slice)
    }

    pub fn get_projections_for_grouping(&self) -> &[NamedExpr] {
        match &self.aggregate_state {
            AggregateState::Grouping { projections } => projections.as_ref(),
            _ => &[],
        }
    }

    pub fn get_projections_for_having(&self) -> &[NamedExpr] {
        match &self.aggregate_state {
            AggregateState::Having { projections, .. } => projections.as_ref(),
            _ => &[],
        }
    }

    pub fn get_grouping_for_having(&self) -> &[NamedExpr] {
        match &self.aggregate_state {
            AggregateState::Having { grouping, .. } => grouping.as_ref(),
            _ => &[],
        }
    }

    /// Refuses that a persistent object, which other sessions can use, uses something that only
    /// this one has: the `kind` called `name`.
    pub(super) fn check_persistent(&self, kind: &str, name: &str) -> PlanResult<()> {
        let Some((created_kind, created)) = &self.created else {
            return Ok(());
        };
        Err(PlanError::condition(
            "INVALID_TEMP_OBJ_REFERENCE",
            &[
                ("objName", created),
                ("obj", created_kind),
                ("tempObjName", &quoted_name(&[name])),
                ("tempObj", kind),
            ],
        ))
    }

    /// The catalog and the namespace that the names of tables are of in the query of a view that
    /// tells them; elsewhere they are of the session's, and none is given.
    pub(super) fn view_namespace(&self) -> &[String] {
        &self.view_namespace
    }

    pub(super) fn set_view_namespace(&mut self, namespace: Vec<String>) {
        self.view_namespace = namespace;
    }

    /// Forgets, until the scope ends, the names that the statement gives to what is in reach at
    /// this place: a view or a function sees none of them.
    pub fn enter_own_scope(&mut self) -> OwnScope<'_> {
        let mut names = Names::default();
        names.swap(self);
        OwnScope { state: self, names }
    }

    pub fn enter_query_scope(&mut self, schema: DFSchemaRef) -> QueryScope<'_> {
        QueryScope::new(self, schema)
    }

    pub fn enter_aggregate_scope(&mut self, aggregate_state: AggregateState) -> AggregateScope<'_> {
        AggregateScope::new(self, aggregate_state)
    }

    /// Resolves each subquery of an aggregate's expressions once, so that the same subquery in a
    /// projection and in the grouping is the same plan and the projection reads the grouping's
    /// value; resolved twice, its fields would get different IDs.
    pub fn enter_aggregate_subquery_scope(&mut self) -> AggregateSubqueryScope<'_> {
        AggregateSubqueryScope::new(self)
    }

    /// The plan of `subquery` if the aggregate being resolved has resolved it already.
    pub fn aggregate_subquery(&self, subquery: &spec::QueryPlan) -> Option<LogicalPlan> {
        self.aggregate_subqueries
            .as_ref()?
            .iter()
            .find(|(resolved, _)| resolved == subquery)
            .map(|(_, plan)| plan.clone())
    }

    /// Whether an aggregate is being resolved whose subqueries resolve once.
    pub fn resolves_aggregate_subqueries_once(&self) -> bool {
        self.aggregate_subqueries.is_some()
    }

    /// Records the plan of a subquery of the aggregate being resolved.
    pub fn add_aggregate_subquery(&mut self, subquery: spec::QueryPlan, plan: LogicalPlan) {
        if let Some(subqueries) = &mut self.aggregate_subqueries {
            subqueries.push((subquery, plan));
        }
    }

    pub fn enter_cte_scope(&mut self) -> CteScope<'_> {
        CteScope::new(self)
    }

    pub fn has_table_source(&self, reference: &[String]) -> bool {
        self.table_names.contains_key(reference)
            || self
                .table_sources
                .0
                .keys()
                .any(|(name, _)| name == reference)
    }

    /// The catalog entry that `reference` resolved to earlier in the statement, if it did.
    pub(super) fn pinned_table_status(&self, reference: &[String]) -> Option<Arc<TableStatus>> {
        let identity = self.table_names.get(reference)?;
        self.table_statuses.get(identity).cloned()
    }

    /// The catalog entry to read `reference` by: the first that its table resolved to in the
    /// statement, under whatever name, which `status` is if it is the first.
    pub(super) fn pin_table_status(
        &mut self,
        reference: &[String],
        status: TableStatus,
    ) -> Arc<TableStatus> {
        let identity = (
            status.catalog.clone(),
            status.database.clone(),
            status.name.clone(),
        );
        self.table_names
            .insert(reference.to_vec(), identity.clone());
        self.table_statuses
            .entry(identity)
            .or_insert_with(|| Arc::new(status))
            .clone()
    }

    pub fn get_table_source(&self, key: &TableSourceKey) -> Option<Arc<dyn TableSource>> {
        self.table_sources.0.get(key).cloned()
    }

    pub fn insert_table_source(&mut self, key: TableSourceKey, source: Arc<dyn TableSource>) {
        self.table_sources.0.insert(key, source);
    }

    pub fn get_cte(&self, name: &CteName) -> Option<Arc<CteInfo>> {
        self.ctes.get(name).cloned()
    }

    pub fn insert_cte(
        &mut self,
        name: CteName,
        plan: LogicalPlan,
        kind: CteKind,
    ) -> PlanResult<()> {
        let cte = CteInfo::try_new(plan, kind, self)?;
        self.ctes.insert(name, Arc::new(cte));
        Ok(())
    }

    /// Defines the CTE `name` as `cte`.
    pub(super) fn insert_cte_info(&mut self, name: CteName, cte: CteInfo) {
        self.ctes.insert(name, Arc::new(cte));
    }

    pub fn ctes(&self) -> impl Iterator<Item = &Arc<CteInfo>> {
        self.ctes.values()
    }

    /// Returns the output attributes of the CTE definitions referenced so far.
    pub fn cte_reference_origins_mut(&mut self) -> &mut HashSet<usize> {
        &mut self.cte_reference_origins
    }

    /// Returns the output attributes of the parameter views referenced so far,
    /// including renewed ones.
    pub fn parameter_view_origins_mut(&mut self) -> &mut HashSet<usize> {
        &mut self.parameter_view_origins
    }

    /// Registers a field of the same attribute as the source field.
    pub fn register_identity_field(&mut self, name: String, source: &str) -> PlanResult<String> {
        let source = self.get_field_info(source)?;
        let (origin, plan_columns) = (source.origin, source.plan_columns.clone());
        Ok(self.register_field_with_origin(name, Visibility::Visible, origin, plan_columns))
    }

    /// Returns a subquery reference plan from state by plan_id.
    pub fn get_subquery_reference(&self, plan_id: i64) -> Option<spec::QueryPlan> {
        self.subquery_references.get(&plan_id).cloned()
    }

    /// Stores a subquery reference plan in state, returning the previous value if any.
    pub fn insert_subquery_reference(
        &mut self,
        plan_id: i64,
        plan: spec::QueryPlan,
    ) -> Option<spec::QueryPlan> {
        self.subquery_references.insert(plan_id, plan)
    }

    pub fn enter_with_relations_scope(&mut self) -> WithRelationsScope<'_> {
        WithRelationsScope::new(self)
    }

    pub fn enter_config_scope(&mut self) -> ConfigScope<'_> {
        ConfigScope::new(self)
    }

    pub fn set_windows(
        &mut self,
        windows: std::collections::HashMap<String, spec::Window>,
    ) -> std::collections::HashMap<String, spec::Window> {
        std::mem::replace(&mut self.windows, windows)
    }

    pub fn get_window(&self, name: &str) -> Option<&spec::Window> {
        self.windows.get(name)
    }

    pub fn config(&self) -> &PlanResolverStateConfig {
        &self.config
    }

    pub fn config_mut(&mut self) -> &mut PlanResolverStateConfig {
        &mut self.config
    }

    /// The value of the parameter of a marker such as `:name` or `$1`.
    pub fn get_parameter(&self, marker: &str) -> Option<&NamedExpr> {
        let name = marker.get(1..)?;
        self.parameters.named.get(name).or_else(|| {
            let position = name.parse::<usize>().ok()?;
            self.parameters.positional.get(position.checked_sub(1)?)
        })
    }

    /// Enters a scope where the given lambda function parameters are in scope.
    /// The frame is popped when the scope is dropped.
    pub fn enter_lambda_scope(
        &mut self,
        params: Vec<(String, Option<FieldRef>)>,
    ) -> LambdaScope<'_> {
        LambdaScope::new(self, params)
    }

    /// Resolves a name against the in-scope lambda parameters, innermost first.
    /// Returns the declared spelling of the parameter so that the emitted
    /// lambda variable matches the lambda parameter list exactly, along with
    /// the parameter field if known.
    pub fn resolve_lambda_parameter(&self, name: &str) -> Option<(&str, Option<&FieldRef>)> {
        self.lambda_param_scopes
            .iter()
            .rev()
            .find_map(|frame| frame.iter().find(|(p, _)| p.eq_ignore_ascii_case(name)))
            .map(|(p, f)| (p.as_str(), f.as_ref()))
    }

    pub fn in_lambda_scope(&self) -> bool {
        !self.lambda_param_scopes.is_empty()
    }

    /// Enters a scope of a statement with parameters.
    /// The previous parameters are restored when the scope is dropped.
    pub fn enter_parameters_scope(&mut self, parameters: Parameters) -> ParametersScope<'_> {
        let previous = std::mem::replace(&mut self.parameters, parameters);
        ParametersScope {
            state: self,
            previous,
        }
    }
}

/// The values of the parameters of a statement, all of them literals.
#[derive(Debug, Default)]
pub(crate) struct Parameters {
    pub(crate) positional: Vec<NamedExpr>,
    pub(crate) named: HashMap<String, NamedExpr>,
}

pub(crate) struct ParametersScope<'a> {
    state: &'a mut PlanResolverState,
    previous: Parameters,
}

impl ParametersScope<'_> {
    pub(crate) fn state(&mut self) -> &mut PlanResolverState {
        self.state
    }
}

impl Drop for ParametersScope<'_> {
    fn drop(&mut self) {
        self.state.parameters = std::mem::take(&mut self.previous);
    }
}

/// The joined schema, and the plan ID and the columns of each input of the join.
#[derive(Debug)]
struct JoinInputs {
    schema: DFSchemaRef,
    inputs: [(Option<i64>, Range<usize>); 2],
}

pub(crate) struct JoinConditionScope<'a> {
    state: &'a mut PlanResolverState,
    previous: Option<JoinInputs>,
}

impl JoinConditionScope<'_> {
    pub(crate) fn state(&mut self) -> &mut PlanResolverState {
        self.state
    }
}

impl Drop for JoinConditionScope<'_> {
    fn drop(&mut self) {
        self.state.join_inputs = self.previous.take();
    }
}

pub(crate) struct MissingInputScope<'a> {
    state: &'a mut PlanResolverState,
    previous: Option<MissingInputResolution>,
}

impl MissingInputScope<'_> {
    pub(crate) fn state(&mut self) -> &mut PlanResolverState {
        self.state
    }
}

impl Drop for MissingInputScope<'_> {
    fn drop(&mut self) {
        self.state.missing_input_resolution = self.previous.take();
    }
}

/// The names in reach at some place of a statement.
#[derive(Default)]
struct Names {
    outer_query_schema: Option<DFSchemaRef>,
    enclosing_query_schemas: Vec<DFSchemaRef>,
    missing_input_resolution: Option<MissingInputResolution>,
    aggregate_state: AggregateState,
    aggregate_subqueries: Option<Vec<(spec::QueryPlan, LogicalPlan)>>,
    ctes: HashMap<CteName, Arc<CteInfo>>,
    subquery_references: HashMap<i64, spec::QueryPlan>,
    config: PlanResolverStateConfig,
    parameters: Parameters,
    lambda_param_scopes: Vec<Vec<(String, Option<FieldRef>)>>,
    windows: std::collections::HashMap<String, spec::Window>,
    view_namespace: Vec<String>,
}

impl Names {
    fn swap(&mut self, state: &mut PlanResolverState) {
        use std::mem::swap;
        swap(&mut self.outer_query_schema, &mut state.outer_query_schema);
        swap(
            &mut self.enclosing_query_schemas,
            &mut state.enclosing_query_schemas,
        );
        swap(
            &mut self.missing_input_resolution,
            &mut state.missing_input_resolution,
        );
        swap(&mut self.aggregate_state, &mut state.aggregate_state);
        swap(
            &mut self.aggregate_subqueries,
            &mut state.aggregate_subqueries,
        );
        swap(&mut self.ctes, &mut state.ctes);
        swap(
            &mut self.subquery_references,
            &mut state.subquery_references,
        );
        swap(&mut self.config, &mut state.config);
        swap(&mut self.parameters, &mut state.parameters);
        swap(
            &mut self.lambda_param_scopes,
            &mut state.lambda_param_scopes,
        );
        swap(&mut self.windows, &mut state.windows);
        swap(&mut self.view_namespace, &mut state.view_namespace);
    }
}

pub(crate) struct OwnScope<'a> {
    state: &'a mut PlanResolverState,
    names: Names,
}

impl OwnScope<'_> {
    pub(crate) fn state(&mut self) -> &mut PlanResolverState {
        self.state
    }
}

impl Drop for OwnScope<'_> {
    fn drop(&mut self) {
        self.names.swap(self.state);
    }
}

pub(crate) struct QueryScope<'a> {
    state: &'a mut PlanResolverState,
    previous_outer_query_schema: Option<DFSchemaRef>,
    previous_aggregate_state: AggregateState,
    previous_aggregate_subqueries: Option<Vec<(spec::QueryPlan, LogicalPlan)>>,
}

impl<'a> QueryScope<'a> {
    fn new(state: &'a mut PlanResolverState, schema: DFSchemaRef) -> Self {
        // Subqueries cannot recover missing local inputs solely for correlation.
        // TODO: Resolve the filter's local references before its subqueries so that
        // directly recovered inputs become visible to correlation in either order.
        let schema = PlanResolver::local_schema(&schema, state);
        let previous_outer_query_schema = state.outer_query_schema.replace(schema);
        if let Some(previous) = &previous_outer_query_schema {
            state.enclosing_query_schemas.push(Arc::clone(previous));
        }
        // Select aliases and grouping bindings belong to their own query scope, and so do the
        // subqueries of an aggregate: the same text correlates with another query here.
        let previous_aggregate_state = std::mem::take(&mut state.aggregate_state);
        let previous_aggregate_subqueries = state.aggregate_subqueries.take();
        Self {
            state,
            previous_outer_query_schema,
            previous_aggregate_state,
            previous_aggregate_subqueries,
        }
    }

    pub(crate) fn state(&mut self) -> &mut PlanResolverState {
        self.state
    }
}

impl Drop for QueryScope<'_> {
    fn drop(&mut self) {
        if self.previous_outer_query_schema.is_some() {
            self.state.enclosing_query_schemas.pop();
        }
        self.state.outer_query_schema = self.previous_outer_query_schema.take();
        self.state.aggregate_state = std::mem::take(&mut self.previous_aggregate_state);
        self.state.aggregate_subqueries = self.previous_aggregate_subqueries.take();
    }
}

pub(crate) struct AggregateSubqueryScope<'a> {
    state: &'a mut PlanResolverState,
    previous: Option<Vec<(spec::QueryPlan, LogicalPlan)>>,
}

impl<'a> AggregateSubqueryScope<'a> {
    fn new(state: &'a mut PlanResolverState) -> Self {
        let previous = state.aggregate_subqueries.replace(vec![]);
        Self { state, previous }
    }

    pub(crate) fn state(&mut self) -> &mut PlanResolverState {
        self.state
    }
}

impl Drop for AggregateSubqueryScope<'_> {
    fn drop(&mut self) {
        self.state.aggregate_subqueries = self.previous.take();
    }
}

pub(crate) struct AggregateScope<'a> {
    state: &'a mut PlanResolverState,
    previous_aggregate_state: AggregateState,
}

impl<'a> AggregateScope<'a> {
    fn new(state: &'a mut PlanResolverState, aggregate_state: AggregateState) -> Self {
        let previous_aggregate_state =
            std::mem::replace(&mut state.aggregate_state, aggregate_state);
        Self {
            state,
            previous_aggregate_state,
        }
    }

    pub(crate) fn state(&mut self) -> &mut PlanResolverState {
        self.state
    }
}

impl Drop for AggregateScope<'_> {
    fn drop(&mut self) {
        self.state.aggregate_state = std::mem::take(&mut self.previous_aggregate_state);
    }
}

pub(crate) struct CteScope<'a> {
    state: &'a mut PlanResolverState,
    previous_ctes: HashMap<CteName, Arc<CteInfo>>,
}

impl<'a> CteScope<'a> {
    fn new(state: &'a mut PlanResolverState) -> Self {
        let previous_ctes = state.ctes.clone();
        Self {
            state,
            previous_ctes,
        }
    }

    pub(crate) fn state(&mut self) -> &mut PlanResolverState {
        self.state
    }
}

impl Drop for CteScope<'_> {
    fn drop(&mut self) {
        self.state.ctes = std::mem::take(&mut self.previous_ctes);
    }
}

pub(crate) struct ConfigScope<'a> {
    state: &'a mut PlanResolverState,
    previous_config: PlanResolverStateConfig,
}

impl<'a> ConfigScope<'a> {
    fn new(state: &'a mut PlanResolverState) -> Self {
        let previous_config = state.config.clone();
        Self {
            state,
            previous_config,
        }
    }

    pub(crate) fn state(&mut self) -> &mut PlanResolverState {
        self.state
    }
}

impl Drop for ConfigScope<'_> {
    fn drop(&mut self) {
        self.state.config = std::mem::take(&mut self.previous_config);
    }
}

/// Scope for the parameter names of a lambda function being resolved.
pub(crate) struct LambdaScope<'a> {
    state: &'a mut PlanResolverState,
}

impl<'a> LambdaScope<'a> {
    fn new(state: &'a mut PlanResolverState, params: Vec<(String, Option<FieldRef>)>) -> Self {
        state.lambda_param_scopes.push(params);
        Self { state }
    }

    pub(crate) fn state(&mut self) -> &mut PlanResolverState {
        self.state
    }
}

impl Drop for LambdaScope<'_> {
    fn drop(&mut self) {
        self.state.lambda_param_scopes.pop();
    }
}

/// Scope for WithRelations subquery references.
pub(crate) struct WithRelationsScope<'a> {
    state: &'a mut PlanResolverState,
    previous_subquery_references: HashMap<i64, spec::QueryPlan>,
}

impl<'a> WithRelationsScope<'a> {
    fn new(state: &'a mut PlanResolverState) -> Self {
        let previous_subquery_references = std::mem::take(&mut state.subquery_references);
        Self {
            state,
            previous_subquery_references,
        }
    }

    pub(crate) fn state(&mut self) -> &mut PlanResolverState {
        self.state
    }
}

impl Drop for WithRelationsScope<'_> {
    fn drop(&mut self) {
        self.state.subquery_references = std::mem::take(&mut self.previous_subquery_references);
    }
}

#[cfg(test)]
mod tests {
    use datafusion_common::arrow::datatypes::{DataType, Schema};

    use super::*;

    #[test]
    fn root_names_are_found_whatever_their_case_and_follow_a_rename() -> PlanResult<()> {
        let mut state = PlanResolverState::new();
        let ids = state.register_field_names(["URL", "url", "Title"]);
        let fields = ids
            .iter()
            .map(|id| Field::new(id, DataType::Utf8, true))
            .collect::<Vec<_>>();
        let schema = Arc::new(DFSchema::try_from(Schema::new(fields))?);
        // One name does not pay for an index.
        state.index_root_names(&schema);
        assert_eq!(state.root_positions(&schema, "url"), None);
        state.index_root_names(&schema);
        assert_eq!(state.root_positions(&schema, "Url"), Some(&[0, 1][..]));
        assert_eq!(state.root_positions(&schema, "absent"), Some(&[][..]));
        // Another schema is not the one indexed, even an equal one.
        let other = Arc::new(schema.as_ref().clone());
        assert_eq!(state.root_positions(&other, "url"), None);
        state.set_field_name(&ids[2], "url");
        assert_eq!(state.root_positions(&schema, "url"), None);
        state.index_root_names(&schema);
        state.index_root_names(&schema);
        assert_eq!(state.root_positions(&schema, "url"), Some(&[0, 1, 2][..]));
        Ok(())
    }
}
