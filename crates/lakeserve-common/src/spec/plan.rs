use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::error::CommonError;
use crate::spec::data_type::Schema;
use crate::spec::expression::{
    CommonInlineUserDefinedFunction, CommonInlineUserDefinedTableFunction, Expr, MAX_NESTED_CHAIN,
    ObjectName, SortOrder,
};
use crate::spec::literal::Literal;
use crate::spec::{DataType, Identifier, SqlFunction, Window};
use crate::stack::grow;

/// Unresolved logical plan node for Lakeserve.
/// As a starting point, the definition matches the structure of the `Relation` message
/// in the Spark Connect protocol, but enum variants are added to include write commands
/// and plan analysis requests in Spark Connect. There are additional variants to
/// represent SQL constructs that are not part of the Spark Connect protocol.
///
/// For the plan nodes originating from the `Relation` message, there are a few minor differences.
///   1. We do not support raw SQL plan/expression strings as a plan node. Such SQL strings
///      should be parsed before creating the plan node.
///   2. We do not support schema strings or field metadata JSON strings. Such strings
///      should be parsed before creating the schema used in the plan node.
///   3. We use "schema" instead of "data type" in the plan node. The "schema" consists of
///      a list of named fields, each with a data type. In contrast, the Spark Connect
///      protocol does not have the concept of a schema, and instead uses a struct data type
///      whenever a schema is needed.
///   4. We do not use abbreviations (e.g. "exprs", "cols", "func", "db", "temp") in names.
///   5. We use Pascal Case for acronyms (e.g. "Na", "Df", "Udf") in enum variant names.
///   6. Some names are modified for naming consistency.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum Plan {
    Query(QueryPlan),
    Command(CommandPlan),
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueryPlan {
    #[serde(flatten)]
    pub node: QueryNode,
    pub plan_id: Option<i64>,
}

// As derived, but on a stack that grows: one level of a statement is several nested nodes.

impl fmt::Debug for QueryPlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        grow(|| {
            f.debug_struct("QueryPlan")
                .field("node", &self.node)
                .field("plan_id", &self.plan_id)
                .finish()
        })
    }
}

impl Clone for QueryPlan {
    fn clone(&self) -> Self {
        grow(|| Self {
            node: self.node.clone(),
            plan_id: self.plan_id,
        })
    }
}

impl PartialEq for QueryPlan {
    fn eq(&self, other: &Self) -> bool {
        grow(|| self.node == other.node && self.plan_id == other.plan_id)
    }
}

impl QueryPlan {
    pub fn new(node: QueryNode) -> Self {
        Self {
            node,
            plan_id: None,
        }
    }

    /// The rows of all `inputs`, which are not empty: `(a UNION ALL b) UNION ALL c`.
    pub fn union_all(inputs: Vec<QueryPlan>) -> Self {
        if inputs.len() > MAX_NESTED_CHAIN {
            return Self::new(QueryNode::UnionAll { inputs });
        }
        inputs
            .into_iter()
            .reduce(|left, right| {
                Self::new(QueryNode::SetOperation(SetOperation::union_all(
                    left, right,
                )))
            })
            .unwrap_or_else(|| {
                Self::new(QueryNode::Empty {
                    produce_one_row: false,
                })
            })
    }
}

/// A CTE of a `WITH` clause.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommonTableExpression {
    pub name: Identifier,
    pub query: QueryPlan,
    /// `MAX RECURSION LEVEL`, which only a `WITH RECURSIVE` clause has.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_recursion_level: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommandPlan {
    #[serde(flatten)]
    pub node: CommandNode,
    pub plan_id: Option<i64>,
}

impl CommandPlan {
    pub fn new(node: CommandNode) -> Self {
        Self {
            node,
            plan_id: None,
        }
    }

    /// Whether the command is known to leave its session as it was, so that a new session would
    /// serve the next statement as well: one that writes the rows of a table, explains or
    /// describes. Any other command counts as changing its session, also if it does not.
    pub fn leaves_session_unchanged(&self) -> bool {
        matches!(
            self.node,
            CommandNode::InsertInto { .. }
                | CommandNode::MultiInsert { .. }
                | CommandNode::MergeInto(_)
                | CommandNode::Update { .. }
                | CommandNode::Delete { .. }
                | CommandNode::Explain { .. }
                | CommandNode::DescribeQuery { .. }
                | CommandNode::DescribeTable { .. }
                | CommandNode::ShowCreateTable { .. }
                | CommandNode::ShowDatabases { .. }
                | CommandNode::ShowCatalogs { .. }
                | CommandNode::ShowTables { .. }
                | CommandNode::ShowViews { .. }
                | CommandNode::ShowColumns { .. }
                | CommandNode::ShowPartitions { .. }
        )
    }

    /// Whether the command is run for its effect alone, so that its result in Spark has neither
    /// columns nor rows. `EXECUTE IMMEDIATE` does not tell, as its statement is not known.
    pub fn has_no_result(&self) -> bool {
        match &self.node {
            CommandNode::WithRelations { root, .. } => root.has_no_result(),
            CommandNode::WithParameters { input, .. } => input.has_no_result(),
            CommandNode::AlterDatabase { .. }
            | CommandNode::AlterPartitions { .. }
            | CommandNode::AlterTable { .. }
            | CommandNode::AlterView { .. }
            | CommandNode::CacheTable { .. }
            | CommandNode::ClearCache
            | CommandNode::CommentOnCatalog { .. }
            | CommandNode::CommentOnColumn { .. }
            | CommandNode::CommentOnDatabase { .. }
            | CommandNode::CommentOnTable { .. }
            | CommandNode::CreateCatalog { .. }
            | CommandNode::CreateDatabase { .. }
            | CommandNode::CreateIndex { .. }
            | CommandNode::CreateTable { .. }
            | CommandNode::CreateTableAsSelect { .. }
            | CommandNode::CreateTableLike { .. }
            | CommandNode::CreateTemporaryView { .. }
            | CommandNode::CreateView { .. }
            | CommandNode::Delete { .. }
            | CommandNode::DropDatabase { .. }
            | CommandNode::CreateFunction { .. }
            | CommandNode::CreateTemporaryFunction { .. }
            | CommandNode::DropFunction { .. }
            | CommandNode::DropIndex { .. }
            | CommandNode::DropTable { .. }
            | CommandNode::DropTemporaryView { .. }
            | CommandNode::DropView { .. }
            | CommandNode::InsertInto { .. }
            | CommandNode::InsertOverwriteDirectory { .. }
            | CommandNode::LoadData { .. }
            | CommandNode::MergeInto(_)
            | CommandNode::MultiInsert { .. }
            | CommandNode::RecoverPartitions { .. }
            | CommandNode::RefreshByPath { .. }
            | CommandNode::RefreshFunction { .. }
            | CommandNode::RefreshTable { .. }
            | CommandNode::RegisterFunction(_)
            | CommandNode::RegisterTableFunction(_)
            | CommandNode::SetCurrentCatalog { .. }
            | CommandNode::SetCurrentDatabase { .. }
            | CommandNode::TruncateTable { .. }
            | CommandNode::UncacheTable { .. }
            | CommandNode::Update { .. }
            | CommandNode::Write(_)
            | CommandNode::WriteTo(_) => true,
            _ => false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum QueryNode {
    Read {
        #[serde(flatten)]
        read_type: ReadType,
        is_streaming: bool,
    },
    Project {
        input: Option<Box<QueryPlan>>,
        expressions: Vec<Expr>,
        /// The clause of a `|>`, which cannot have an aggregate function.
        pipe: Option<PipeClause>,
    },
    /// The input of a `|>` operator, which sees no columns but the input's own.
    PipeInput {
        input: Box<QueryPlan>,
    },
    Filter {
        input: Box<QueryPlan>,
        condition: Expr,
    },
    Join(Join),
    AsOfJoin(Box<AsOfJoin>),
    NearestByJoin(NearestByJoin),
    SetOperation(SetOperation),
    /// The inputs of a long chain of `UNION ALL`, joined from the left as `(a UNION ALL b) UNION
    /// ALL c`: in a list, as whatever recurses over a statement takes stack for each level.
    UnionAll {
        inputs: Vec<QueryPlan>,
    },
    Sort {
        input: Box<QueryPlan>,
        order: Vec<SortOrder>,
        is_global: bool,
    },
    Limit {
        input: Box<QueryPlan>,
        skip: Option<Expr>,
        limit: Option<Expr>,
    },
    Aggregate(Aggregate),
    LocalRelation {
        data: Option<Vec<u8>>,
        schema: Option<Schema>,
    },
    Sample(Sample),
    TableSample {
        input: Box<QueryPlan>,
        sample: TableSample,
    },
    Deduplicate(Deduplicate),
    Range(Range),
    SubqueryAlias {
        input: Box<QueryPlan>,
        alias: Identifier,
        qualifier: Vec<Identifier>,
    },
    Repartition {
        input: Box<QueryPlan>,
        num_partitions: usize,
        shuffle: bool,
    },
    ToDf {
        input: Box<QueryPlan>,
        column_names: Vec<Identifier>,
    },
    WithColumnsRenamed {
        input: Box<QueryPlan>,
        rename_columns_map: Vec<(Identifier, Identifier)>,
    },
    Drop {
        input: Box<QueryPlan>,
        columns: Vec<Expr>,
        column_names: Vec<Identifier>,
    },
    Tail {
        input: Box<QueryPlan>,
        limit: Expr,
    },
    WithColumns {
        input: Box<QueryPlan>,
        aliases: Vec<Expr>,
    },
    Hint {
        input: Box<QueryPlan>,
        name: String,
        parameters: Vec<Expr>,
    },
    Pivot(Pivot),
    Unpivot(Unpivot),
    ToSchema {
        input: Box<QueryPlan>,
        schema: Schema,
    },
    RepartitionByExpression {
        input: Box<QueryPlan>,
        keys: RepartitionKeys,
        num_partitions: Option<usize>,
    },
    /// Hive's script transformation (`SELECT TRANSFORM ... USING 'script'`).
    ScriptTransformation {
        input: Box<QueryPlan>,
        expressions: Vec<Expr>,
        script: String,
    },
    /// A user function applied to each partition. It belongs to Python UDF support, which is a work
    /// in progress and not reachable from any public API: see [`crate::unsupported`].
    MapPartitions {
        input: Box<QueryPlan>,
        function: CommonInlineUserDefinedFunction,
        is_barrier: bool,
    },
    CollectMetrics {
        input: Box<QueryPlan>,
        name: String,
        metrics: Vec<Expr>,
    },
    Parse(Parse),
    /// A row for each column, and a column for each row (`df.transpose`).
    Transpose(Transpose),
    /// A user function applied to each group. It belongs to Python UDF support, which is a work in
    /// progress and not reachable from any public API: see [`crate::unsupported`].
    GroupMap(GroupMap),
    /// A user function applied to each pair of cogroups. It belongs to Python UDF support, which is
    /// a work in progress and not reachable from any public API: see [`crate::unsupported`].
    CoGroupMap(CoGroupMap),
    WithWatermark(WithWatermark),
    /// A pandas function applied to each group with state. It belongs to Python UDF support, which
    /// is a work in progress and not reachable from any public API: see [`crate::unsupported`].
    ApplyInPandasWithState(ApplyInPandasWithState),
    CachedLocalRelation {
        hash: String,
    },
    CachedRemoteRelation {
        relation_id: String,
    },
    /// A UDTF that a client ships with a request. It belongs to Python UDF support, which is a work
    /// in progress and not reachable from any public API: see [`crate::unsupported`].
    CommonInlineUserDefinedTableFunction(CommonInlineUserDefinedTableFunction),
    // NA operations
    FillNa {
        input: Box<QueryPlan>,
        columns: Vec<Identifier>,
        values: Vec<Expr>,
    },
    DropNa {
        input: Box<QueryPlan>,
        columns: Vec<Identifier>,
        min_non_nulls: Option<usize>,
    },
    Replace {
        input: Box<QueryPlan>,
        columns: Vec<Identifier>,
        replacements: Vec<Replacement>,
    },
    // stat operations
    StatSummary {
        input: Box<QueryPlan>,
        statistics: Vec<String>,
    },
    StatDescribe {
        input: Box<QueryPlan>,
        columns: Vec<Identifier>,
    },
    StatCrosstab {
        input: Box<QueryPlan>,
        left_column: Identifier,
        right_column: Identifier,
    },
    StatCov {
        input: Box<QueryPlan>,
        left_column: Identifier,
        right_column: Identifier,
    },
    StatCorr {
        input: Box<QueryPlan>,
        left_column: Identifier,
        right_column: Identifier,
        method: String,
    },
    StatApproxQuantile {
        input: Box<QueryPlan>,
        columns: Vec<Identifier>,
        probabilities: Vec<f64>,
        relative_error: f64,
    },
    StatFreqItems {
        input: Box<QueryPlan>,
        columns: Vec<Identifier>,
        support: Option<f64>,
    },
    StatSampleBy {
        input: Box<QueryPlan>,
        column: Expr,
        fractions: Vec<Fraction>,
        seed: Option<i64>,
    },
    // extensions
    Empty {
        produce_one_row: bool,
    },
    WithParameters {
        input: Box<QueryPlan>,
        positional_arguments: Vec<Expr>,
        named_arguments: Vec<(String, Expr)>,
    },
    Values(Vec<Vec<Expr>>),
    TableAlias {
        input: Box<QueryPlan>,
        name: Identifier,
        columns: Vec<Identifier>,
    },
    WithCtes {
        input: Box<QueryPlan>,
        recursive: bool,
        ctes: Vec<CommonTableExpression>,
    },
    NamedWindows {
        input: Box<QueryPlan>,
        windows: Vec<(Identifier, Window)>,
    },
    /// A relation that wraps a root plan with referenced subquery plans.
    WithRelations {
        root: Box<QueryPlan>,
        references: Vec<QueryPlan>,
    },
    LateralView {
        input: Option<Box<QueryPlan>>,
        function: ObjectName,
        arguments: Vec<Expr>,
        named_arguments: Vec<(Identifier, Expr)>,
        table_alias: Option<ObjectName>,
        column_aliases: Option<Vec<Identifier>>,
        outer: bool,
    },
    LateralJoin {
        left: Box<QueryPlan>,
        right: Box<QueryPlan>,
        join_condition: Option<Expr>,
        join_type: JoinType,
    },
}

/// What `SET VARIABLE` gives its variables.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SessionVariableValues {
    /// A value for each.
    Expressions(Vec<Expr>),
    /// The columns of the only row of a query, or nulls if it has none.
    Query(Box<QueryPlan>),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum CommandNode {
    ShowString(ShowString),
    HtmlString(HtmlString),
    /// A command wrapped with referenced subquery plans (similar to QueryNode::WithRelations).
    /// This is used when a command references DataFrames passed as named arguments
    /// (e.g., `spark.sql("MERGE INTO t USING {df}", df=dataframe)`).
    WithRelations {
        root: Box<CommandPlan>,
        references: Vec<QueryPlan>,
    },
    CallProcedure {
        procedure: ObjectName,
        arguments: Vec<Expr>,
        named_arguments: Vec<(Identifier, Expr)>,
    },
    // catalog operations
    CurrentDatabase,
    SetCurrentDatabase {
        database: ObjectName,
    },
    ListDatabases {
        qualifier: Option<ObjectName>,
        pattern: Option<String>,
    },
    ListCatalogs {
        pattern: Option<String>,
    },
    ShowTableProperties {
        table: ObjectName,
        property: Option<String>,
    },
    ShowDatabases {
        qualifier: Option<ObjectName>,
        pattern: Option<String>,
    },
    ShowCatalogs {
        pattern: Option<String>,
    },
    ShowTables {
        database: Option<ObjectName>,
        pattern: Option<String>,
    },
    ShowViews {
        database: Option<ObjectName>,
        pattern: Option<String>,
    },
    ShowColumns {
        table: ObjectName,
    },
    ShowTableExtended {
        database: Option<ObjectName>,
        pattern: String,
    },
    ShowFunctions {
        database: Option<ObjectName>,
        pattern: Option<String>,
        show_user_functions: bool,
        show_system_functions: bool,
    },
    ListTables {
        database: Option<ObjectName>,
        pattern: Option<String>,
    },
    ListViews {
        database: Option<ObjectName>,
        pattern: Option<String>,
    },
    ListFunctions {
        database: Option<ObjectName>,
        pattern: Option<String>,
    },
    ListColumns {
        table: ObjectName,
    },
    GetDatabase {
        database: ObjectName,
    },
    GetTable {
        table: ObjectName,
    },
    GetFunction {
        function: ObjectName,
    },
    DatabaseExists {
        database: ObjectName,
    },
    TableExists {
        table: ObjectName,
    },
    FunctionExists {
        function: ObjectName,
    },
    CreateTable {
        table: ObjectName,
        #[serde(flatten)]
        definition: TableDefinition,
    },
    /// `CREATE TABLE ... LIKE source`.
    CreateTableLike {
        table: ObjectName,
        source: ObjectName,
        definition: TableDefinition,
    },
    CreateTableAsSelect {
        table: ObjectName,
        #[serde(flatten)]
        definition: TableDefinition,
        /// The query for `CREATE TABLE ... AS SELECT ...` (CTAS) statements.
        query: Box<QueryPlan>,
    },
    /// `ALTER TABLE ... PARTITION`.
    AlterPartitions {
        table: ObjectName,
        operation: PartitionOperation,
    },
    /// The statement is named in errors.
    RecoverPartitions {
        table: ObjectName,
        statement: String,
    },
    ShowPartitions {
        table: ObjectName,
        /// The values of some partition columns, to show only partitions that have them.
        partition: PartitionValues,
    },
    IsCached {
        table: ObjectName,
    },
    CacheTable {
        table: ObjectName,
        lazy: bool,
        storage_level: Option<StorageLevel>,
        query: Option<Box<QueryPlan>>,
    },
    UncacheTable {
        table: ObjectName,
        if_exists: bool,
    },
    ClearCache,
    RefreshTable {
        table: ObjectName,
    },
    RefreshByPath {
        path: String,
    },
    CurrentCatalog,
    SetCurrentCatalog {
        catalog: Identifier,
    },
    CreateCatalog {
        catalog: Identifier,
        #[serde(flatten)]
        definition: CatalogDefinition,
    },
    // commands
    CreateDatabase {
        database: ObjectName,
        #[serde(flatten)]
        definition: DatabaseDefinition,
    },
    AlterDatabase {
        database: ObjectName,
        operation: AlterDatabaseOperation,
    },
    /// `SHOW CURRENT NAMESPACE`.
    ShowCurrentNamespace,
    DropDatabase {
        database: ObjectName,
        if_exists: bool,
        cascade: bool,
    },
    /// Registers a UDF that a client ships. It belongs to Python UDF support, which is a work in
    /// progress and not reachable from any public API: see [`crate::unsupported`].
    RegisterFunction(CommonInlineUserDefinedFunction),
    /// Registers a UDTF that a client ships. It belongs to Python UDF support, which is a work in
    /// progress and not reachable from any public API: see [`crate::unsupported`].
    RegisterTableFunction(CommonInlineUserDefinedTableFunction),
    RefreshFunction {
        function: ObjectName,
    },
    /// Creates a function in a catalog.
    CreateFunction {
        name: ObjectName,
        function: SqlFunction,
        /// The statement as the catalog keeps it, without the database in the name.
        definition: String,
        replace: bool,
        if_not_exists: bool,
    },
    CreateTemporaryFunction {
        function: SqlFunction,
        replace: bool,
    },
    DropFunction {
        function: ObjectName,
        if_exists: bool,
        is_temporary: bool,
    },
    DropTable {
        table: ObjectName,
        if_exists: bool,
        purge: bool,
    },
    CreateIndex {
        table: ObjectName,
        index: Identifier,
        columns: Vec<ObjectName>,
        if_not_exists: bool,
    },
    MaterializeIndex {
        table: ObjectName,
        index: Identifier,
        predicate: Option<String>,
        max_files: Option<i64>,
    },
    DropIndex {
        table: ObjectName,
        index: Identifier,
        if_exists: bool,
    },
    TruncateTable {
        table: ObjectName,
        /// The values of some partition columns, to empty only partitions that have them.
        partition: PartitionValues,
    },
    CreateView {
        view: ObjectName,
        #[serde(flatten)]
        definition: ViewDefinition,
    },
    /// Drop a view or a temporary view.
    DropView {
        view: ObjectName,
        if_exists: bool,
    },
    CreateTemporaryView {
        view: Identifier,
        is_global: bool,
        #[serde(flatten)]
        definition: TemporaryViewDefinition,
    },
    DropTemporaryView {
        view: Identifier,
        is_global: bool,
        if_exists: bool,
    },
    RemoteCheckpoint {
        relation_id: String,
        input: Box<QueryPlan>,
    },
    Write(Write),
    WriteTo(WriteTo),
    Explain {
        mode: ExplainMode,
        input: Box<Plan>,
    },
    InsertInto {
        input: Box<QueryPlan>,
        table: ObjectName,
        mode: InsertMode,
        partition: Vec<(Identifier, Option<Expr>)>,
        if_not_exists: bool,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        options: Vec<(String, String)>,
    },
    /// The inserts of `FROM t INSERT INTO a SELECT ... INSERT INTO b SELECT ...`, in order.
    MultiInsert {
        inserts: Vec<CommandNode>,
    },
    InsertOverwriteDirectory {
        input: Box<QueryPlan>,
        local: bool,
        location: Option<String>,
        file_format: Option<TableFileFormat>,
        row_format: Option<TableRowFormat>,
        options: Vec<(String, String)>,
    },
    MergeInto(MergeInto),
    SetVariable {
        variable: String,
        value: String,
    },
    /// `DECLARE VARIABLE`: variables of the session, each with the value and the default `default`.
    /// Runs the statement that `statement` is the text of. Its row goes to the variables, if there are
    /// any.
    ExecuteImmediate {
        statement: Expr,
        variables: Option<Vec<ObjectName>>,
        /// The values of the parameters, those with a name as [`Expr::Alias`].
        arguments: Vec<Expr>,
    },
    /// A command whose expressions have parameters, like [`QueryNode::WithParameters`].
    WithParameters {
        input: Box<CommandPlan>,
        positional_arguments: Vec<Expr>,
        named_arguments: Vec<(String, Expr)>,
    },
    DeclareSessionVariables {
        names: Vec<ObjectName>,
        replace: bool,
        /// The type of the default, if it is not given.
        data_type: Option<DataType>,
        default: Option<Expr>,
    },
    /// `SET VARIABLE`
    SetSessionVariables {
        names: Vec<ObjectName>,
        values: SessionVariableValues,
    },
    /// `DROP TEMPORARY VARIABLE`
    DropSessionVariable {
        name: ObjectName,
        if_exists: bool,
    },
    /// `RESET <variable>`, or `RESET` for all variables when `variable` is `None`.
    /// The value of a setting, or all settings that the session changed.
    ShowVariables {
        variable: Option<String>,
    },
    ResetVariable {
        variable: Option<String>,
    },
    Update {
        table: ObjectName,
        table_alias: Option<Identifier>,
        assignments: Vec<(ObjectName, Expr)>,
        condition: Option<ExprWithSource>,
    },
    Delete {
        table: ObjectName,
        table_alias: Option<Identifier>,
        condition: Option<ExprWithSource>,
    },
    AlterTable {
        table: ObjectName,
        if_exists: bool,
        operation: AlterTableOperation,
    },
    AlterView {
        view: ObjectName,
        if_exists: bool,
        operation: AlterViewOperation,
    },
    LoadData {
        local: bool,
        location: String,
        table: ObjectName,
        overwrite: bool,
        partition: Vec<(Identifier, Option<Expr>)>,
    },
    AnalyzeTable {
        table: ObjectName,
        partition: Vec<(Identifier, Option<Expr>)>,
        /// Whether the statement computes column statistics (`FOR COLUMNS` or `FOR ALL
        /// COLUMNS`), of `columns` or, if none are named, of all; without, table statistics.
        for_columns: bool,
        columns: Vec<ObjectName>,
        no_scan: bool,
    },
    AnalyzeTables {
        from: Option<ObjectName>,
        no_scan: bool,
    },
    DescribeQuery {
        query: Box<QueryPlan>,
    },
    ShowCreateTable {
        table: ObjectName,
    },
    DescribeFunction {
        function: ObjectName,
        extended: bool,
    },
    DescribeCatalog {
        catalog: ObjectName,
        extended: bool,
    },
    DescribeDatabase {
        database: ObjectName,
        extended: bool,
    },
    DescribeTable {
        table: ObjectName,
        extended: bool,
        partition: Vec<(Identifier, Option<Expr>)>,
        column: Option<ObjectName>,
    },
    CommentOnCatalog {
        catalog: ObjectName,
        value: Option<String>,
    },
    CommentOnDatabase {
        database: ObjectName,
        value: Option<String>,
    },
    CommentOnTable {
        table: ObjectName,
        value: Option<String>,
    },
    CommentOnColumn {
        column: ObjectName,
        value: Option<String>,
    },
    ShowIndexes {
        table: ObjectName,
        #[serde(default)]
        extended: bool,
        #[serde(default)]
        verify: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MergeInto {
    pub target: ObjectName,
    pub target_alias: Option<Identifier>,
    pub source: MergeSource,
    pub on_condition: ExprWithSource,
    pub clauses: Vec<MergeClause>,
    pub with_schema_evolution: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MergeSource {
    Table {
        name: ObjectName,
        alias: Option<Identifier>,
    },
    Query {
        input: Box<QueryPlan>,
        alias: Option<Identifier>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MergeClause {
    Matched(MergeMatchedClause),
    NotMatchedBySource(MergeNotMatchedBySourceClause),
    NotMatchedByTarget(MergeNotMatchedByTargetClause),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MergeMatchedClause {
    pub condition: Option<ExprWithSource>,
    pub action: MergeMatchedAction,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MergeMatchedAction {
    Delete,
    UpdateAll,
    UpdateSet(Vec<(ObjectName, Expr)>),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MergeNotMatchedBySourceClause {
    pub condition: Option<ExprWithSource>,
    pub action: MergeNotMatchedBySourceAction,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MergeNotMatchedBySourceAction {
    Delete,
    UpdateSet(Vec<(ObjectName, Expr)>),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MergeNotMatchedByTargetClause {
    pub condition: Option<ExprWithSource>,
    pub action: MergeNotMatchedByTargetAction,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MergeNotMatchedByTargetAction {
    InsertAll,
    InsertColumns {
        columns: Vec<ObjectName>,
        values: Vec<Expr>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum ReadType {
    NamedTable(Box<ReadNamedTable>),
    Udtf(Box<ReadUdtf>),
    DataSource(Box<ReadDataSource>),
    DynamicTable(Box<ReadDynamicTable>),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReadNamedTable {
    pub name: ObjectName,
    pub temporal: Option<TableTemporal>,
    pub sample: Option<TableSample>,
    pub options: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReadDynamicTable {
    pub name: Expr,
    pub sample: Option<TableSample>,
    pub options: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum TableTemporal {
    Version { value: Expr },
    Timestamp { value: Expr },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TableSample {
    pub method: TableSampleMethod,
    pub seed: Option<i64>,
    /// `TABLESAMPLE SYSTEM`: the sample takes blocks of the table's files instead of rows.
    pub system: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum TableSampleMethod {
    Percent {
        value: Box<Expr>,
    },
    Bucket {
        numerator: usize,
        denominator: usize,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReadUdtf {
    pub name: ObjectName,
    pub arguments: Vec<Expr>,
    pub named_arguments: Vec<(Identifier, Expr)>,
    pub options: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReadDataSource {
    pub format: Option<String>,
    pub schema: Option<Schema>,
    pub options: Vec<(String, String)>,
    pub paths: Vec<String>,
    pub predicates: Vec<Expr>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Join {
    pub left: Box<QueryPlan>,
    pub right: Box<QueryPlan>,
    pub join_type: JoinType,
    pub join_criteria: Option<JoinCriteria>,
    pub join_data_type: Option<JoinDataType>,
}

/// A join of each row with the one row of the other side that is nearest by a column.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AsOfJoin {
    pub left: Box<QueryPlan>,
    pub right: Box<QueryPlan>,
    pub left_as_of: Expr,
    pub right_as_of: Expr,
    pub criteria: Option<JoinCriteria>,
    /// Whether a row without a match has a row too.
    pub is_outer: bool,
    /// The greatest distance of a match.
    pub tolerance: Option<Expr>,
    pub allow_exact_matches: bool,
    pub direction: AsOfDirection,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum AsOfDirection {
    Backward,
    Forward,
    Nearest,
}

/// A join of each row with the first rows of the other side by a ranking.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NearestByJoin {
    pub left: Box<QueryPlan>,
    pub right: Box<QueryPlan>,
    pub ranking: Expr,
    pub num_results: i32,
    /// Whether a row without a match has a row too.
    pub is_outer: bool,
    /// Whether the least value is the best.
    pub smallest_first: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SetOperation {
    pub left: Box<QueryPlan>,
    pub right: Box<QueryPlan>,
    pub set_op_type: SetOpType,
    pub is_all: bool,
    pub by_name: bool,
    pub allow_missing_columns: bool,
}

impl SetOperation {
    /// `left UNION ALL right`.
    pub fn union_all(left: QueryPlan, right: QueryPlan) -> Self {
        Self {
            left: Box::new(left),
            right: Box::new(right),
            set_op_type: SetOpType::Union,
            is_all: true,
            by_name: false,
            allow_missing_columns: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Aggregate {
    pub input: Box<QueryPlan>,
    pub grouping: Vec<Expr>,
    /// The sets of `GROUP BY a, b GROUPING SETS ((a), ())`, by which the rows are grouped. The
    /// `grouping` expressions are then the columns of the grouping, NULL in the sets without them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grouping_sets: Option<Vec<Vec<Expr>>>,
    pub aggregate: Vec<Expr>,
    pub having: Option<Expr>,
    /// Whether the grouping expressions should be added to the projection.
    pub with_grouping_expressions: bool,
    /// Whether this is a `|> AGGREGATE`. The first of its aggregate expressions are the grouping
    /// expressions, in which a number is the position of an input column. The others have to have an
    /// aggregate function.
    pub is_pipe: bool,
}

/// A clause of a `|>` that computes columns.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum PipeClause {
    Select,
    Extend,
    Set,
}

impl PipeClause {
    pub fn name(self) -> &'static str {
        match self {
            Self::Select => "SELECT",
            Self::Extend => "EXTEND",
            Self::Set => "SET",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Sample {
    pub input: Box<QueryPlan>,
    pub lower_bound: f64,
    pub upper_bound: f64,
    pub with_replacement: bool,
    pub seed: Option<i64>,
    pub deterministic_order: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Deduplicate {
    pub input: Box<QueryPlan>,
    pub column_names: Vec<Identifier>,
    pub all_columns_as_keys: bool,
    pub within_watermark: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Range {
    pub start: Option<i64>,
    pub end: i64,
    pub step: i64,
    pub num_partitions: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ShowString {
    pub input: Box<QueryPlan>,
    pub num_rows: usize,
    pub truncate: usize,
    pub vertical: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Pivot {
    pub input: Box<QueryPlan>,
    /// The group-by columns for the pivot operation, set for the DataFrame API (possibly
    /// empty). When `None` (for SQL statements), all the remaining columns are included.
    pub grouping: Option<Vec<Expr>>,
    pub aggregate: Vec<Expr>,
    pub columns: Vec<Expr>,
    pub values: Vec<PivotValue>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PivotValue {
    /// The value expressions for a single pivot output column. Each is a foldable expression
    /// (a literal, typed literal such as `DATE'...'`, or a cast) that the resolver evaluates to a
    /// scalar. A single-element list is the common case; multiple elements form a struct pivot.
    pub values: Vec<Expr>,
    pub alias: Option<Identifier>,
}

/// What decides the partition of a row that a query repartitions.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum RepartitionKeys {
    /// The hash of the keys.
    Hash(Vec<Expr>),
    /// The range that the keys are in, of as many ranges with about as many rows each. The
    /// partitions are in the order of the keys.
    Range(Vec<SortOrder>),
    /// The number of the partition, an INT. It is taken modulo the number of partitions.
    PartitionId(Box<Expr>),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Unpivot {
    pub input: Box<QueryPlan>,
    /// When `ids` is [None] (for SQL statements), all remaining columns are included.
    /// When `ids` is [Some] (for the DataFrame API), only the specified columns are included.
    pub ids: Option<Vec<Expr>>,
    pub values: Option<Vec<UnpivotValue>>,
    pub variable_column_name: Identifier,
    pub value_column_names: Vec<Identifier>,
    pub include_nulls: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UnpivotValue {
    pub columns: Vec<Expr>,
    pub alias: Option<Identifier>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Transpose {
    pub input: Box<QueryPlan>,
    /// The column whose values are the names of the new columns, or the first one.
    pub index: Option<Expr>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Parse {
    pub input: Box<QueryPlan>,
    pub format: ParseFormat,
    pub schema: Option<Schema>,
    pub options: Vec<(String, String)>,
}

/// A user function applied to each group. It belongs to Python UDF support, which is a work in
/// progress and not reachable from any public API: see [`crate::unsupported`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupMap {
    pub input: Box<QueryPlan>,
    pub grouping_expressions: Vec<Expr>,
    pub function: CommonInlineUserDefinedFunction,
    pub sorting_expressions: Vec<Expr>,
    pub initial_input: Option<Box<QueryPlan>>,
    pub initial_grouping_expressions: Vec<Expr>,
    pub is_map_groups_with_state: Option<bool>,
    pub output_mode: Option<String>,
    pub timeout_conf: Option<String>,
    pub state_schema: Option<Schema>,
    pub transform_with_state_info: Option<TransformWithStateInfo>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TransformWithStateInfo {
    pub time_mode: String,
    pub event_time_column_name: Option<Identifier>,
    pub output_schema: Option<Schema>,
}

/// A user function applied to each pair of cogroups. It belongs to Python UDF support, which is a
/// work in progress and not reachable from any public API: see [`crate::unsupported`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CoGroupMap {
    pub input: Box<QueryPlan>,
    pub input_grouping_expressions: Vec<Expr>,
    pub other: Box<QueryPlan>,
    pub other_grouping_expressions: Vec<Expr>,
    pub function: CommonInlineUserDefinedFunction,
    pub input_sorting_expressions: Vec<Expr>,
    pub other_sorting_expressions: Vec<Expr>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WithWatermark {
    pub input: Box<QueryPlan>,
    pub event_time: String,
    pub delay_threshold: String,
}

/// A pandas function applied to each group with state. It belongs to Python UDF support, which is a
/// work in progress and not reachable from any public API: see [`crate::unsupported`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApplyInPandasWithState {
    pub input: Box<QueryPlan>,
    pub grouping_expressions: Vec<Expr>,
    pub function: CommonInlineUserDefinedFunction,
    pub output_schema: Schema,
    pub state_schema: Schema,
    pub output_mode: String,
    pub timeout_conf: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HtmlString {
    pub input: Box<QueryPlan>,
    pub num_rows: usize,
    pub truncate: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TableDefinition {
    /// Whether the table is explicitly marked as external.
    /// The table may still be considered external semantically
    /// when the location or path is specified, even when this field is `false`.
    pub external: bool,
    pub columns: Vec<TableColumnDefinition>,
    pub comment: Option<String>,
    pub constraints: Vec<TableConstraint>,
    pub location: Option<String>,
    pub file_format: Option<TableFileFormat>,
    pub row_format: Option<TableRowFormat>,
    pub partition_by: Vec<PartitionColumn>,
    pub sort_by: Vec<SortOrder>,
    pub bucket_by: Option<SaveBucketBy>,
    pub cluster_by: Vec<ObjectName>,
    pub mode: CreateTableMode,
    pub options: Vec<(String, String)>,
    pub properties: Vec<(String, String)>,
}

#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum CreateTableMode {
    #[default]
    Create,
    CreateIfNotExists,
    CreateOrReplace,
    Replace,
}

impl CreateTableMode {
    pub fn ignore_if_exists(self) -> bool {
        matches!(self, Self::CreateIfNotExists)
    }

    pub fn is_replace(self) -> bool {
        matches!(self, Self::CreateOrReplace | Self::Replace)
    }

    pub fn replace_requires_existing(self) -> bool {
        matches!(self, Self::Replace)
    }
}

/// A column reference or typed column definition used in a `PARTITIONED BY` clause.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "variant")]
pub enum PartitionColumn {
    /// A partition expression, such as a column reference or transform function.
    Expression(Expr),
    /// A typed partition column definition, e.g. `col_name data_type` in Hive-style
    /// `PARTITIONED BY (col_name data_type)` syntax.
    Definition(TableColumnDefinition),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TableColumnDefinition {
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
    pub comment: Option<String>,
    /// An optional SQL expression string for the default value.
    pub default: Option<String>,
    /// An optional SQL expression string to calculate the generated value.
    pub generated_always_as: Option<String>,
    /// Identity column metadata.
    pub identity: Option<TableColumnIdentity>,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TableColumnIdentity {
    pub start: Option<i64>,
    pub step: Option<i64>,
    pub allow_explicit_insert: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum AlterDatabaseOperation {
    SetLocation { location: String },
    SetProperties { properties: Vec<(String, String)> },
    UnsetProperties { keys: Vec<String> },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DatabaseDefinition {
    pub if_not_exists: bool,
    pub comment: Option<String>,
    pub location: Option<String>,
    pub properties: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CatalogDefinition {
    pub options: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ViewDefinition {
    /// The corresponding SQL query that defines the view.
    pub definition: String,
    pub input: Box<QueryPlan>,
    pub columns: Option<Vec<ViewColumnDefinition>>,
    pub if_not_exists: bool,
    pub replace: bool,
    pub comment: Option<String>,
    pub properties: Vec<(String, String)>,
    /// The mode of its `WITH SCHEMA` clause.
    pub schema_mode: Option<ViewSchemaMode>,
}

/// What a view does when the columns of its query are no longer those it was created with.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ViewSchemaMode {
    /// A column may only have become one that its type holds exactly.
    Binding,
    /// A column is cast to its type.
    #[default]
    Compensation,
    /// A column takes the type that it has now.
    TypeEvolution,
    /// The view has the columns that its query has now.
    Evolution,
}

impl ViewSchemaMode {
    const ALL: [Self; 4] = [
        Self::Binding,
        Self::Compensation,
        Self::TypeEvolution,
        Self::Evolution,
    ];

    /// The mode as `WITH SCHEMA` names it.
    pub fn name(self) -> &'static str {
        match self {
            Self::Binding => "BINDING",
            Self::Compensation => "COMPENSATION",
            Self::TypeEvolution => "TYPE EVOLUTION",
            Self::Evolution => "EVOLUTION",
        }
    }

    /// The mode that [`Self::name`] names.
    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|mode| mode.name() == name)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ViewColumnDefinition {
    pub name: String,
    pub comment: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TemporaryViewDefinition {
    pub input: Box<QueryPlan>,
    pub columns: Option<Vec<ViewColumnDefinition>>,
    pub if_not_exists: bool,
    pub replace: bool,
    pub comment: Option<String>,
    pub properties: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Write {
    pub input: Box<QueryPlan>,
    pub source: Option<String>,
    pub save_type: SaveType,
    pub mode: Option<SaveMode>,
    pub sort_columns: Vec<SortOrder>,
    pub partitioning_columns: Vec<Expr>,
    pub clustering_columns: Vec<Identifier>,
    pub bucket_by: Option<SaveBucketBy>,
    pub options: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum SaveType {
    Path(String),
    Sink,
    Table {
        table: ObjectName,
        save_method: TableSaveMethod,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum TableSaveMethod {
    SaveAsTable,
    InsertInto,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SaveBucketBy {
    pub bucket_column_names: Vec<Identifier>,
    pub num_buckets: usize,
}

#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SaveMode {
    Append,
    Overwrite,
    #[default]
    ErrorIfExists,
    IgnoreIfExists,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WriteTo {
    pub input: Box<QueryPlan>,
    pub provider: Option<String>,
    pub table: ObjectName,
    pub mode: WriteToMode,
    pub partitioning_columns: Vec<Expr>,
    pub clustering_columns: Vec<Identifier>,
    pub options: Vec<(String, String)>,
    pub table_properties: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum WriteToMode {
    Append,
    Create,
    CreateOrReplace,
    Overwrite { condition: Box<Expr> },
    OverwritePartitions,
    Replace,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum InsertMode {
    InsertByPosition {
        overwrite: bool,
    },
    InsertByName {
        overwrite: bool,
    },
    InsertByColumns {
        columns: Vec<Identifier>,
        overwrite: bool,
    },
    Replace {
        condition: Box<ExprWithSource>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        by_name: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum JoinType {
    Inner,
    FullOuter,
    LeftOuter,
    RightOuter,
    LeftSemi,
    RightSemi,
    LeftAnti,
    RightAnti,
    Cross,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum JoinCriteria {
    Natural,
    On(Expr),
    Using(Vec<Identifier>),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JoinDataType {
    pub is_left_struct: bool,
    pub is_right_struct: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SetOpType {
    Intersect,
    Union,
    Except,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ParseFormat {
    Unspecified,
    Csv,
    Json,
    Xml,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Fraction {
    pub stratum: Literal,
    pub fraction: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Replacement {
    pub old_value: Literal,
    pub new_value: Literal,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageLevel {
    pub use_disk: bool,
    pub use_memory: bool,
    pub use_off_heap: bool,
    pub deserialized: bool,
    pub replication: usize,
}

impl StorageLevel {
    /// The level of what is not cached.
    pub const NONE: Self = Self {
        use_disk: false,
        use_memory: false,
        use_off_heap: false,
        deserialized: false,
        replication: 1,
    };

    /// The level of what is cached without a level: `MEMORY_AND_DISK`.
    pub const DEFAULT: Self = Self {
        use_disk: true,
        use_memory: true,
        use_off_heap: false,
        deserialized: true,
        replication: 1,
    };
}

impl FromStr for StorageLevel {
    type Err = CommonError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_uppercase().as_str() {
            "NONE" => Ok(Self::NONE),
            "DISK_ONLY" => Ok(Self {
                use_disk: true,
                use_memory: false,
                use_off_heap: false,
                deserialized: false,
                replication: 1,
            }),
            "DISK_ONLY_2" => Ok(Self {
                use_disk: true,
                use_memory: false,
                use_off_heap: false,
                deserialized: false,
                replication: 2,
            }),
            "DISK_ONLY_3" => Ok(Self {
                use_disk: true,
                use_memory: false,
                use_off_heap: false,
                deserialized: false,
                replication: 3,
            }),
            "MEMORY_ONLY" => Ok(Self {
                use_disk: false,
                use_memory: true,
                use_off_heap: false,
                deserialized: true,
                replication: 1,
            }),
            "MEMORY_ONLY_2" => Ok(Self {
                use_disk: false,
                use_memory: true,
                use_off_heap: false,
                deserialized: true,
                replication: 2,
            }),
            "MEMORY_ONLY_SER" => Ok(Self {
                use_disk: false,
                use_memory: true,
                use_off_heap: false,
                deserialized: false,
                replication: 1,
            }),
            "MEMORY_ONLY_SER_2" => Ok(Self {
                use_disk: false,
                use_memory: true,
                use_off_heap: false,
                deserialized: false,
                replication: 2,
            }),
            "MEMORY_AND_DISK" => Ok(Self::DEFAULT),
            "MEMORY_AND_DISK_2" => Ok(Self {
                use_disk: true,
                use_memory: true,
                use_off_heap: false,
                deserialized: true,
                replication: 2,
            }),
            "MEMORY_AND_DISK_SER" => Ok(Self {
                use_disk: true,
                use_memory: true,
                use_off_heap: false,
                deserialized: false,
                replication: 1,
            }),
            "MEMORY_AND_DISK_SER_2" => Ok(Self {
                use_disk: true,
                use_memory: true,
                use_off_heap: false,
                deserialized: false,
                replication: 2,
            }),
            "OFF_HEAP" => Ok(Self {
                use_disk: true,
                use_memory: true,
                use_off_heap: true,
                deserialized: false,
                replication: 1,
            }),
            _ => Err(CommonError::invalid(format!("storage level: {s}"))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum TableConstraint {
    Unique {
        name: Option<Identifier>,
        columns: Vec<Identifier>,
    },
    PrimaryKey {
        name: Option<Identifier>,
        columns: Vec<Identifier>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum TableFileFormat {
    General {
        format: String,
    },
    Table {
        input_format: String,
        output_format: String,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum TableRowFormat {
    Serde {
        name: String,
        properties: Vec<(String, String)>,
    },
    Delimited {
        fields_terminated_by: Option<String>,
        fields_escaped_by: Option<String>,
        collection_items_terminated_by: Option<String>,
        map_keys_terminated_by: Option<String>,
        lines_terminated_by: Option<String>,
        null_defined_as: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ExplainMode {
    Unspecified,
    Simple,
    Analyze,
    Verbose,
    Extended,
    Codegen,
    Cost,
    Formatted,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum AlterTableOperation {
    AlterSnapshotReference {
        operation: super::SnapshotReferenceOperation,
    },
    AlterIdentifierFields {
        names: Vec<ObjectName>,
        drop: bool,
    },
    AlterPartitionSpec {
        add: Option<(Expr, Option<String>)>,
        drop: Option<Expr>,
    },
    SetWriteOrder {
        order: Vec<SortOrder>,
        distribution: Option<String>,
    },
    SetLocation {
        location: String,
    },
    RenameTable {
        name: ObjectName,
    },
    Unknown,
    ReplaceColumns {
        columns: Vec<super::ColumnChange>,
    },
    AlterColumns {
        changes: Vec<super::ColumnChange>,
    },
    SetTableProperties {
        properties: Vec<(String, String)>,
    },
    UnsetTableProperties {
        keys: Vec<String>,
    },
    AlterColumnDefault {
        name: ObjectName,
        default: Option<String>,
    },
    DropCheckConstraint {
        name: Identifier,
        if_exists: bool,
    },
    AddCheckConstraint {
        name: Identifier,
        expression: ExprWithSource,
    },
    // TODO: add all the alter table operations
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum AlterViewOperation {
    /// `ALTER VIEW ... AS query`, with the text of the query.
    Query {
        definition: String,
        input: Box<QueryPlan>,
    },
    Rename {
        name: ObjectName,
    },
    SetProperties {
        properties: Vec<(String, String)>,
    },
    UnsetProperties {
        keys: Vec<String>,
    },
    SetSchemaMode {
        mode: ViewSchemaMode,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Delete {
    pub table: ObjectName,
    pub table_alias: Option<Identifier>,
    pub condition: Option<ExprWithSource>,
}

/// The values that a `PARTITION` clause gives for partition columns.
pub type PartitionValues = Vec<(Identifier, Option<Expr>)>;

/// What `ALTER TABLE` does to partitions.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum PartitionOperation {
    Add {
        /// The partitions, each with its location if that is given.
        partitions: Vec<(PartitionValues, Option<String>)>,
    },
    Drop {
        partitions: Vec<PartitionValues>,
        if_exists: bool,
    },
    Rename {
        from: PartitionValues,
        to: PartitionValues,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExprWithSource {
    pub expr: Expr,
    /// An optional SQL source string for information purposes.
    /// This source string may not be syntactically correct, or
    /// may not be an exact representation of the expression
    /// if the expression is not created from SQL.
    pub source: Option<String>,
}
