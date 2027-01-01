use chumsky::Parser;
use chumsky::extra::ParserExtra;
use chumsky::input::{Input, ValueInput};
use chumsky::label::LabelError;
use chumsky::prelude::end;
use either::Either;
use lakeserve_sql_macro::{TreeParser, TreeSyntax, TreeText};

use crate::ast;
use crate::ast::config::{ConfigValue, config_assignment};
use crate::ast::data_type::DataType;
use crate::ast::expression::{
    BooleanLiteral, Expr, FunctionArgumentList, IntervalExpr, OrderDirection,
};
use crate::ast::identifier::{Ident, ObjectName, table_ident};
use crate::ast::keywords;
use crate::ast::keywords::{
    Add, After, All, Alter, Always, Analyze, And, As, Binding, Buckets, By, Cache, Call, Cascade,
    Catalog, Catalogs, Change, Check, Clear, Cluster, Clustered, Codegen, Collation, Collection,
    Column, Columns, Comment, Compensation, Compute, Constraint, Contains, Cost, Create, Current,
    Data, Database, Databases, Dbproperties, Declare, Default, Defined, Definer, Delete, Delimited,
    Desc, Describe, Deterministic, Directory, Distributed, Drop, Escaped, Evolution, Execute,
    Exists, Explain, Extended, External, Fields, Fileformat, First, For, Format, Formatted, From,
    Function, Functions, Generated, Global, Identity, If, Immediate, In, Increment, Index, Indexes,
    Inpath, Inputformat, Insert, Interval, Into, Invoker, Is, Items, Keys, Language, Lazy, Like,
    Limit, Lines, Load, Local, Location, Map, Matched, Materialize, Merge, Msck, Name, Namespace,
    Namespaces, Noscan, Not, Null, On, Options, Or, Outputformat, Overwrite, Partition,
    Partitioned, Partitions, Properties, Purge, Reads, Recover, Refresh, Rename, Repair, Replace,
    Reset, Restrict, Return, Returns, Row, Schema, Schemas, Security, Serde, Serdeproperties, Set,
    Show, Sorted, Source, Sql, Start, Statistics, Stored, System, Table, Tables, Target,
    Tblproperties, Temp, Temporary, Terminated, Then, Time, To, Truncate, Type, Uncache, Unset,
    Update, Use, User, Using, Values, Var, Variable, Verbose, Verify, View, Views, When, With,
    Zone,
};
use crate::ast::literal::{IntegerLiteral, NumberLiteral, StringLiteral};
use crate::ast::operator::{
    Ampersand, Asterisk, Caret, Colon, Comma, DoubleEquals, DoubleGreaterThan, DoubleLessThan,
    DoubleVerticalBar, Equals, ExclamationMark, GreaterThan, GreaterThanEquals, LeftParenthesis,
    LessThan, LessThanEquals, LessThanGreaterThan, Minus, NotEquals, Percent, Period, Plus,
    RightParenthesis, Semicolon, Slash, Spaceship, Tilde, TripleGreaterThan, VerticalBar,
};
use crate::ast::query::{
    AliasClause, FromFirstBody, IdentList, NamedExpr, Query, QueryModifier, TableOptionsClause,
    WhereClause, WithClause,
};
use crate::ast::source::{SourceQuery, Sourced};
use crate::combinator::{boxed, compose, sequence, unit};
use crate::common::Sequence;
use crate::options::ParserOptions;
use crate::span::TokenSpan;
use crate::token::{Token, TokenLabel};
use crate::tree::TreeParser;

/// One of the inserts after a FROM, which selects from it.
#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct InsertBranch {
    pub insert: Insert,
    pub into_or_overwrite: Either<Into, Overwrite>,
    pub table: Option<Table>,
    pub name: ObjectName,
    #[parser(function = |_, o| boxed(unit(o)).or_not())]
    pub options: Option<Box<TableOptionsClause>>,
    #[parser(function = |e, o| compose(e, o))]
    pub partition: Option<PartitionClause>,
    pub if_not_exists: Option<(If, Not, Exists)>,
    pub columns: Option<Either<(By, Name), IdentList>>,
    #[parser(function = |e, o| compose(e, o))]
    pub body: FromFirstBody,
    #[parser(function = |e, o| compose(e, o))]
    pub modifiers: Vec<QueryModifier>,
}

/// Parse a statement terminator: a semicolon or the end of input.
pub(crate) fn statement_end<'a, I, E>(
    options: &'a ParserOptions,
) -> impl Parser<'a, I, (), E> + Clone
where
    I: Input<'a, Token = Token<'a>> + ValueInput<'a>,
    I::Span: std::convert::Into<TokenSpan> + Clone,
    E: ParserExtra<'a, I> + 'a,
    E::Error: LabelError<'a, I, TokenLabel>,
{
    Semicolon::parser((), options).ignored().or(end())
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Statement, Query, Expr, DataType)", label = TokenLabel::Statement)]
pub enum Statement {
    /// A query, or the inserts that follow it if it is only a FROM, as in Hive's
    /// `FROM t INSERT INTO a SELECT ... INSERT INTO b SELECT ...`.
    Query(
        #[parser(function = |(_, q, _, _), _| q)] Query,
        #[parser(function = |(_, _, e, _), o| compose(e, o))] Vec<InsertBranch>,
    ),
    CallProcedure {
        call: Call,
        name: ObjectName,
        #[parser(function = |(_, _, e, _), o| compose(e, o))]
        arguments: FunctionArgumentList,
    },
    SetCatalog {
        set: Set,
        catalog: Catalog,
        name: Either<Ident, StringLiteral>,
    },
    UseCatalog {
        r#use: Use,
        catalog: Catalog,
        name: Ident,
    },
    // Spark makes the keyword optional: `USE db` sets the current database.
    UseDatabase {
        r#use: Use,
        database: Option<DatabaseKeyword>,
        name: ObjectName,
    },
    CreateDatabase {
        create: Create,
        database: DatabaseKeyword,
        if_not_exists: Option<(If, Not, Exists)>,
        name: ObjectName,
        clauses: Vec<CreateDatabaseClause>,
    },
    AlterDatabase {
        alter: Alter,
        database: DatabaseKeyword,
        name: ObjectName,
        operation: AlterDatabaseOperation,
    },
    DropDatabase {
        drop: Drop,
        database: DatabaseKeyword,
        if_exists: Option<(If, Exists)>,
        name: ObjectName,
        specifier: Option<Either<Restrict, Cascade>>,
    },
    ShowDatabases {
        show: Show,
        databases: DatabasesKeyword,
        from: Option<(Either<From, In>, ObjectName)>,
        like: Option<(Option<Like>, StringLiteral)>,
    },
    ShowCurrentNamespace {
        show: Show,
        current: Current,
        namespace: DatabaseKeyword,
    },
    ShowCatalogs {
        show: Show,
        catalogs: Catalogs,
        like: Option<(Option<Like>, StringLiteral)>,
    },
    CreateTable {
        create: Create,
        or_replace: Option<(Or, Replace)>,
        temporary: Option<Either<Temp, Temporary>>,
        external: Option<External>,
        table: Table,
        if_not_exists: Option<(If, Not, Exists)>,
        name: ObjectName,
        #[parser(function = |(_, _, e, d), o| compose((e, d), o))]
        columns: Option<ColumnDefinitionList>,
        like: Option<(Like, ObjectName)>,
        using: Option<(Using, Ident)>,
        #[parser(function = |(_, q, e, d), o| compose((e, q, d), o))]
        clauses: Vec<CreateTableClause>,
        #[parser(function = |(_, q, _, _), o| compose(q, o))]
        r#as: Option<AsQueryClause>,
    },
    ReplaceTable {
        replace: Replace,
        external: Option<External>,
        table: Table,
        name: ObjectName,
        #[parser(function = |(_, _, e, d), o| compose((e, d), o))]
        columns: Option<ColumnDefinitionList>,
        using: Option<(Using, Ident)>,
        #[parser(function = |(_, q, e, d), o| compose((e, q, d), o))]
        clauses: Vec<CreateTableClause>,
        #[parser(function = |(_, q, _, _), o| compose(q, o))]
        r#as: Option<AsQueryClause>,
    },
    RefreshTable {
        refresh: Refresh,
        table: Table,
        name: ObjectName,
    },
    RepairTable {
        msck: Option<Msck>,
        repair: Repair,
        table: Table,
        name: ObjectName,
        action: Option<(RepairTableAction, Partitions)>,
    },
    RefreshByPath {
        refresh: Refresh,
        path: StringLiteral,
    },
    MaterializeIndex {
        alter: Alter,
        table: Table,
        table_name: ObjectName,
        materialize: Materialize,
        index: Index,
        name: Ident,
        #[parser(function = |(_, _, e, _), o| compose(e, o))]
        r#where: Option<WhereClause>,
        limit: Option<(Limit, IntegerLiteral)>,
    },
    AlterTable {
        alter: Alter,
        table: Table,
        name: ObjectName,
        #[parser(function = |(_, _, e, d), o| compose((e, d), o))]
        operation: AlterTableOperation,
    },
    DropTable {
        drop: Drop,
        table: Table,
        if_exists: Option<(If, Exists)>,
        name: ObjectName,
        purge: Option<Purge>,
    },
    CreateIndex {
        create: Create,
        index: Index,
        if_not_exists: Option<(If, Not, Exists)>,
        name: Ident,
        on: On,
        table: Option<Table>,
        table_name: ObjectName,
        // Keep both omissions for the analyzer to suggest the required USING clause.
        using: Option<(Using, Option<Ident>)>,
        left: LeftParenthesis,
        columns: Sequence<IndexColumn, Comma>,
        right: RightParenthesis,
        options: Option<(Options, PropertyList)>,
    },
    DropIndex {
        drop: Drop,
        index: Index,
        if_exists: Option<(If, Exists)>,
        name: Ident,
        on: On,
        table: Option<Table>,
        table_name: ObjectName,
    },
    ShowIndexes {
        show: Show,
        indexes: Indexes,
        extended: Option<(Extended, Option<Verify>)>,
        from: Either<From, On>,
        table_name: ObjectName,
    },
    TruncateTable {
        truncate: Truncate,
        table: Table,
        name: ObjectName,
        #[parser(function = |(_, _, e, _), o| compose(e, o))]
        partition: Option<PartitionClause>,
    },
    ShowTableProperties {
        show: Show,
        tblproperties: Tblproperties,
        name: ObjectName,
        property: Option<(LeftParenthesis, PropertyKey, RightParenthesis)>,
    },
    ShowTables {
        show: Show,
        tables: Tables,
        from: Option<(Either<From, In>, ObjectName)>,
        like: Option<(Option<Like>, StringLiteral)>,
    },
    ShowPartitions {
        show: Show,
        partitions: Partitions,
        name: ObjectName,
        #[parser(function = |(_, _, e, _), o| compose(e, o))]
        partition: Option<PartitionClause>,
    },
    ShowTableExtended {
        show: Show,
        table: Table,
        extended: Extended,
        from: Option<(Either<From, In>, ObjectName)>,
        like: (Like, StringLiteral),
    },
    ShowCreateTable {
        show: Show,
        create: Create,
        table: Table,
        name: ObjectName,
        as_serde: Option<(As, Serde)>,
    },
    ShowColumns {
        show: Show,
        columns: Columns,
        table: (Either<From, In>, ObjectName),
        database: Option<(Either<From, In>, ObjectName)>,
    },
    CreateView {
        create: Create,
        or_replace: Option<(Or, Replace)>,
        #[parser(function = |(_, q, _, d), o| compose((q, d), o))]
        definition: CreateViewDefinition,
    },
    AlterView {
        alter: Alter,
        view: View,
        name: ObjectName,
        #[parser(function = |(_, q, e, _), o| compose((q, e), o))]
        operation: AlterViewOperation,
    },
    DropView {
        drop: Drop,
        view: View,
        if_exists: Option<(If, Exists)>,
        name: ObjectName,
    },
    ShowViews {
        show: Show,
        views: Views,
        from: Option<(Either<From, In>, ObjectName)>,
        like: Option<(Option<Like>, StringLiteral)>,
    },
    RefreshFunction {
        refresh: Refresh,
        function: Function,
        name: ObjectName,
    },
    CreateFunction {
        create: Create,
        or_replace: Option<(Or, Replace)>,
        temporary: Option<Either<Temp, Temporary>>,
        function: Function,
        if_not_exists: Option<(If, Not, Exists)>,
        name: ObjectName,
        #[parser(function = |(_, q, e, d), o| compose(compose((q, e, d), o), o))]
        definition: Sourced<FunctionDefinition>,
    },
    DropFunction {
        drop: Drop,
        temporary: Option<Either<Temp, Temporary>>,
        function: Either<Function, Functions>,
        if_exists: Option<(If, Exists)>,
        name: ObjectName,
    },
    ShowFunctions {
        show: Show,
        scope: Option<ShowFunctionScope>,
        functions: Functions,
        clause: Option<ShowFunctionsClause>,
    },
    Explain {
        explain: Explain,
        format: Option<ExplainFormat>,
        #[parser(function = |(s, _, _, _), _| boxed(s))]
        statement: Box<Statement>,
    },
    InsertOverwriteDirectory {
        #[parser(function = |(_, q, _, _), o| compose(q, o))]
        with: Option<WithClause>,
        insert: Insert,
        overwrite: Overwrite,
        local: Option<Local>,
        directory: Directory,
        destination: InsertDirectoryDestination,
        #[parser(function = |(_, q, _, _), _| q)]
        query: Query,
    },
    InsertIntoAndReplace {
        #[parser(function = |(_, q, _, _), o| compose(q, o))]
        with: Option<WithClause>,
        insert: Insert,
        into: Into,
        table: Option<Table>,
        name: ObjectName,
        #[parser(function = |_, o| boxed(unit(o)).or_not())]
        options: Option<Box<TableOptionsClause>>,
        by_name: Option<(By, Name)>,
        replace: Replace,
        #[parser(function = |(_, _, e, _), o| compose(e, o))]
        r#where: WhereClause,
        #[parser(function = |(_, q, _, _), _| q)]
        query: Query,
    },
    InsertInto {
        #[parser(function = |(_, q, _, _), o| compose(q, o))]
        with: Option<WithClause>,
        insert: Insert,
        into_or_overwrite: Either<Into, Overwrite>,
        table: Option<Table>,
        name: ObjectName,
        #[parser(function = |_, o| boxed(unit(o)).or_not())]
        options: Option<Box<TableOptionsClause>>,
        #[parser(function = |(_, _, e, _), o| compose(e, o))]
        partition: Option<PartitionClause>,
        if_not_exists: Option<(If, Not, Exists)>,
        columns: Option<Either<(By, Name), IdentList>>,
        #[parser(function = |(_, q, _, _), _| q)]
        query: Query,
    },
    MergeInto {
        merge: Merge,
        with_schema_evolution: Option<(With, Schema, Evolution)>,
        into: Into,
        target: ObjectName,
        alias: Option<AliasClause>,
        #[parser(function = |(_, q, _, _), o| boxed(unit(o).then(compose(q, o))))]
        using: Box<(Using, MergeSource)>,
        #[parser(function = |(_, _, e, _), o| boxed(unit(o).then(e)))]
        on: Box<(On, Expr)>,
        #[parser(function = |(_, _, e, _), o| compose(e, o))]
        r#match: Vec<MergeMatchClause>,
    },
    Update {
        update: Update,
        name: ObjectName,
        alias: Option<UpdateTableAlias>,
        #[parser(function = |(_, _, e, _), o| compose(e, o))]
        set: SetClause,
        #[parser(function = |(_, _, e, _), o| compose(e, o))]
        r#where: Option<WhereClause>,
    },
    Delete {
        delete: Delete,
        from: From,
        name: ObjectName,
        alias: Option<DeleteTableAlias>,
        #[parser(function = |(_, _, e, _), o| compose(e, o))]
        r#where: Option<WhereClause>,
    },
    LoadData {
        load_data: (Load, Data),
        local: Option<Local>,
        path: (Inpath, StringLiteral),
        overwrite: Option<Overwrite>,
        into_table: (Into, Table),
        name: ObjectName,
        #[parser(function = |(_, _, e, _), o| compose(e, o))]
        partition: Option<PartitionClause>,
    },
    CacheTable {
        cache: Cache,
        lazy: Option<Lazy>,
        table: Table,
        name: ObjectName,
        options: Option<(Options, PropertyList)>,
        #[parser(function = |(_, q, _, _), o| compose(q, o))]
        r#as: Option<AsQueryClause>,
    },
    UncacheTable {
        uncache: Uncache,
        table: Table,
        if_exists: Option<(If, Exists)>,
        name: ObjectName,
    },
    ClearCache {
        clear: Clear,
        cache: Cache,
    },
    // `SET TIME ZONE` must be defined before `SET <property>`, since the latter
    // would otherwise match `SET TIME` and leave `ZONE` unparsed.
    SetTimeZone {
        set: (Set, Time, Zone),
        #[parser(function = |(_, _, e, _), o| compose(e, o))]
        timezone: TimeZoneValue,
    },
    /// `EXECUTE IMMEDIATE statement [INTO a, b] [USING value [AS name], ...]`
    ExecuteImmediate {
        execute: Execute,
        immediate: Immediate,
        #[parser(function = |(_, _, e, _), _| e)]
        statement: Expr,
        into: Option<(Into, Sequence<ObjectName, Comma>)>,
        #[parser(function = |(_, _, e, _), o| unit(o).then(
            sequence(compose((e, unit(o)), o), unit(o))
        ).or_not())]
        using: Option<(Using, Sequence<NamedExpr, Comma>)>,
    },
    /// `DECLARE [OR REPLACE] [VARIABLE] a, b [type] [DEFAULT value]`
    DeclareVariables {
        declare: Declare,
        or_replace: Option<(Or, Replace)>,
        variable: Option<Either<Variable, Var>>,
        names: Sequence<ObjectName, Comma>,
        #[parser(function = |(_, _, _, d), o| compose(d, o))]
        data_type: Option<DataType>,
        #[parser(function = |(_, _, e, _), o| unit(o).then(e).or_not())]
        default: Option<(Either<Default, Equals>, Expr)>,
    },
    // Before the properties, which can have a key named `VARIABLE`.
    SetVariables {
        set: Set,
        variable: Either<Variable, Var>,
        #[parser(function = |(_, q, e, _), o| compose((q, e), o))]
        values: SetVariablesClause,
    },
    DropVariable {
        drop: Drop,
        temporary: Either<Temp, Temporary>,
        variable: Either<Variable, Var>,
        if_exists: Option<(If, Exists)>,
        name: ObjectName,
    },
    SetProperty {
        set: Set,
        property: Option<SetPropertyKeyValue>,
    },
    ResetProperty {
        reset: Reset,
        key: Option<ConfigKey>,
        // Anything after the key is kept only to report the statement as malformed like Spark.
        rest: Option<ConfigValue>,
    },
    AnalyzeTable {
        analyze: (Analyze, Table),
        name: ObjectName,
        #[parser(function = |(_, _, e, _), o| compose(e, o))]
        partition: Option<PartitionClause>,
        compute: (Compute, Statistics),
        modifier: Option<AnalyzeTableModifier>,
    },
    AnalyzeTables {
        analyze: (Analyze, Tables),
        from: Option<(Either<From, In>, ObjectName)>,
        compute: (Compute, Statistics),
        no_scan: Option<Noscan>,
    },
    Describe {
        describe: Either<Desc, Describe>,
        #[parser(function = |(_, q, e, _), o| compose((q, e), o))]
        item: DescribeItem,
    },
    CommentOnCatalog {
        comment: (Comment, On, Catalog),
        name: ObjectName,
        is: Is,
        value: CommentValue,
    },
    CommentOnDatabase {
        comment: (Comment, On, DatabaseKeyword),
        name: ObjectName,
        is: Is,
        value: CommentValue,
    },
    CommentOnTable {
        comment: (Comment, On, Table),
        name: ObjectName,
        is: Is,
        value: CommentValue,
    },
    CommentOnColumn {
        comment: (Comment, On, Column),
        name: ObjectName,
        is: Is,
        value: CommentValue,
    },
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum ExplainFormat {
    Extended(Extended),
    Codegen(Codegen),
    Cost(Cost),
    Formatted(Formatted),
    Analyze(Analyze),
    Verbose(Verbose),
}

/// A column of `CREATE INDEX`, with its options.
#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub struct IndexColumn {
    pub name: ObjectName,
    pub options: Option<(Options, PropertyList)>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub struct PropertyList {
    pub left: LeftParenthesis,
    pub properties: Sequence<PropertyKeyValue, Comma>,
    pub right: RightParenthesis,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub struct PropertyKeyList {
    pub left: LeftParenthesis,
    pub properties: Sequence<PropertyKey, Comma>,
    pub right: RightParenthesis,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub enum TimeZoneValue {
    Local(Local),
    Literal(StringLiteral),
    Interval(
        Interval,
        #[parser(function = |e, o| boxed(compose(e, o)))] Box<IntervalExpr>,
    ),
}

/// The key and the optional value of `SET <key> [= <value>]`.
/// Unlike a table property, the value is raw text or a backtick-quoted string.
#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub struct SetPropertyKeyValue {
    pub key: ConfigKey,
    #[parser(function = |_, o| config_assignment(o).or_not())]
    pub value: Option<(Equals, ConfigValue)>,
    // Preserve malformed tails so the analyzer can return Spark's SET syntax error.
    pub rest: Option<ConfigValue>,
}

/// The key of `SET` and `RESET`, whose parts are separated by periods and colons, such as
/// `hiveconf:my.key`.
#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum ConfigKey {
    Name(Sequence<Ident, Either<Period, Colon>>),
    Literal(StringLiteral),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub struct PropertyKeyValue {
    pub key: PropertyKey,
    pub value: Option<(Option<Equals>, PropertyValue)>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum PropertyKey {
    Name(ObjectName),
    Literal(StringLiteral),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum PropertyValue {
    String(StringLiteral),
    Number(Option<Either<Plus, Minus>>, NumberLiteral),
    Boolean(BooleanLiteral),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum AlterDatabaseOperation {
    SetProperties(Set, Either<Dbproperties, Properties>, PropertyList),
    UnsetProperties(
        Unset,
        Either<Dbproperties, Properties>,
        Option<(If, Exists)>,
        PropertyKeyList,
    ),
    SetLocation(Set, Location, StringLiteral),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Query")]
pub struct AsQueryClause {
    pub r#as: Option<As>,
    #[parser(function = |q, _| q)]
    pub query: Query,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub struct ViewUsingClause {
    pub using: Using,
    pub format: Ident,
    pub options: Option<(Options, PropertyList)>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub struct TemporaryViewClause {
    pub global: Option<Global>,
    pub temporary: Either<Temp, Temporary>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Query, DataType)")]
pub enum CreateViewDefinition {
    Query {
        temporary: Option<TemporaryViewClause>,
        view: View,
        if_not_exists: Option<(If, Not, Exists)>,
        name: ObjectName,
        #[parser(function = |(_, d), o| compose(d, o))]
        columns: Option<ViewColumnList>,
        clauses: Vec<CreateViewClause>,
        r#as: As,
        #[parser(function = |(q, _), o| compose(q, o))]
        query: SourceQuery,
    },
    Using {
        temporary: TemporaryViewClause,
        view: View,
        name: ObjectName,
        #[parser(function = |(_, d), o| compose(d, o))]
        columns: Option<ViewColumnList>,
        using: ViewUsingClause,
    },
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Expr, DataType)")]
pub struct ColumnDefinitionList {
    pub left: LeftParenthesis,
    #[parser(function = |(e, d), o| sequence(compose((e, d), o), unit(o)))]
    pub columns: Sequence<ColumnDefinition, Comma>,
    pub right: RightParenthesis,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Expr, DataType)")]
pub struct ColumnDefinition {
    pub name: Ident,
    #[parser(function = |(_, d), _| d)]
    pub data_type: DataType,
    #[parser(function = |(e, _), o| compose(e, o))]
    pub options: Vec<ColumnDefinitionOption>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub enum ColumnDefinitionOption {
    NotNull(Not, Null),
    Default(Default, #[parser(function = |e, _| e)] Expr),
    GeneratedAlwaysIdentity(
        Generated,
        Always,
        As,
        Identity,
        Option<TableColumnIdentityOptions>,
    ),
    GeneratedByDefaultIdentity(
        Generated,
        By,
        Default,
        As,
        Identity,
        Option<TableColumnIdentityOptions>,
    ),
    Generated(
        Generated,
        Always,
        As,
        LeftParenthesis,
        #[parser(function = |e, _| e)] Expr,
        RightParenthesis,
    ),
    Comment(Comment, StringLiteral),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub struct TableColumnIdentityOptions {
    pub left: LeftParenthesis,
    pub options: Vec<TableColumnIdentityOption>,
    pub right: RightParenthesis,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum TableColumnIdentityOption {
    StartWith(Start, With, Option<Either<Plus, Minus>>, NumberLiteral),
    IncrementBy(Increment, By, Option<Either<Plus, Minus>>, NumberLiteral),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "DataType")]
pub struct ColumnTypeDefinition {
    pub name: Ident,
    pub colon: Option<Colon>,
    #[parser(function = |d, _| d)]
    pub data_type: DataType,
    pub not_null: Option<(Not, Null)>,
    pub comment: Option<(Comment, StringLiteral)>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Expr, Query, DataType)")]
pub enum PartitionByItem {
    /// Hive-style typed partition column definition: `col_name <data_type>`
    ColumnDefinition(#[parser(function = |(_, _, d), o| compose(d, o))] ColumnTypeDefinition),
    /// DataSource partition expression: `years(ts)`, `bucket(16, b)`, `ts`, ...
    Expression(#[parser(function = |(e, q, d), o| compose((e, q, d), o))] Expr),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Expr, Query, DataType)")]
pub struct PartitionByList {
    pub left: LeftParenthesis,
    #[parser(function = |(e, q, d), o| sequence(compose((e, q, d), o), unit(o)))]
    pub columns: Sequence<PartitionByItem, Comma>,
    pub right: RightParenthesis,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct PartitionClause {
    pub partition: Partition,
    #[parser(function = |e, o| compose(e, o))]
    pub values: PartitionValueList,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct PartitionValue {
    pub column: Ident,
    #[parser(function = |e, o| unit(o).then(e).or_not())]
    pub value: Option<(Equals, Expr)>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct PartitionValueList {
    pub left: LeftParenthesis,
    #[parser(function = |e, o| sequence(compose(e, o), unit(o)))]
    pub values: Sequence<PartitionValue, Comma>,
    pub right: RightParenthesis,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum CreateDatabaseClause {
    Comment(Comment, StringLiteral),
    Location(Location, StringLiteral),
    Properties(With, Either<Dbproperties, Properties>, PropertyList),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum DatabaseKeyword {
    Database(Database),
    Schema(Schema),
    Namespace(Namespace),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum ShowFunctionScope {
    All(All),
    User(User),
    System(System),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum ShowFunctionsClause {
    NamespacePattern(Either<From, In>, ObjectName, Like, StringLiteral),
    Namespace(Either<From, In>, ObjectName),
    Pattern(Option<Like>, ShowFunctionsPattern),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum ShowFunctionsPattern {
    String(StringLiteral),
    Name(ObjectName),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum DatabasesKeyword {
    Databases(Databases),
    Schemas(Schemas),
    Namespaces(Namespaces),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Expr, Query, DataType)")]
pub enum CreateTableClause {
    /// The `PARTITIONED BY` clause for table.
    PartitionedBy(
        Partitioned,
        By,
        #[parser(function = |(e, q, d), o| compose((e, q, d), o))] PartitionByList,
    ),
    /// The `CLUSTERED BY ... SORTED BY ... INTO ... BUCKETS` clause for table.
    /// In Flink, `DISTRIBUTED BY ... INTO ... BUCKETS` seems to have a similar semantic.
    ClusteredBy(
        Either<Clustered, Distributed>,
        By,
        IdentList,
        #[parser(function = |(e, q, d), o| compose((e, q, d), o).or_not())]
        Option<SortColumnClause>,
        Into,
        IntegerLiteral,
        Buckets,
    ),
    /// The `CLUSTER BY ...` clause introduced in Spark 4.0.
    ClusterBy(
        Cluster,
        By,
        LeftParenthesis,
        Sequence<ObjectName, Comma>,
        RightParenthesis,
    ),
    RowFormat(Row, Format, RowFormat),
    StoredAs(Stored, As, FileFormat),
    Location(Location, StringLiteral),
    Comment(Comment, StringLiteral),
    Options(Options, PropertyList),
    Properties(Tblproperties, PropertyList),
    DefaultCollation(Default, Collation, Ident),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Expr, Query, DataType)")]
pub struct SortColumnClause {
    pub sorted: Sorted,
    pub by: By,
    #[parser(function = |(e, q, d), o| compose((e, q, d), o))]
    pub columns: SortColumnList,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Expr, Query, DataType)")]
pub struct SortColumnList {
    pub left: LeftParenthesis,
    #[parser(function = |(e, q, d), o| sequence(compose((e, q, d), o), unit(o)))]
    pub columns: Sequence<SortColumn, Comma>,
    pub right: RightParenthesis,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Expr, Query, DataType)")]
pub struct SortColumn {
    #[parser(function = |(e, q, d), o| compose((e, q, d), o))]
    pub column: Expr,
    pub direction: Option<OrderDirection>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum RowFormat {
    Serde {
        serde: Serde,
        name: StringLiteral,
        properties: Option<(With, Serdeproperties, PropertyList)>,
    },
    Delimited {
        delimited: Delimited,
        clauses: Vec<RowFormatDelimitedClause>,
    },
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum RowFormatDelimitedClause {
    Fields(
        Fields,
        Terminated,
        By,
        StringLiteral,
        Option<(Escaped, By, StringLiteral)>,
    ),
    CollectionItems(Collection, Items, Terminated, By, StringLiteral),
    MapKeys(Map, Keys, Terminated, By, StringLiteral),
    Lines(Lines, Terminated, By, StringLiteral),
    Null(Null, Defined, As, StringLiteral),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum FileFormat {
    Table(Inputformat, StringLiteral, Outputformat, StringLiteral),
    General(Ident),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum CreateViewClause {
    Comment(Comment, StringLiteral),
    Properties(Tblproperties, PropertyList),
    Schema(With, Schema, ViewSchemaMode),
}

/// What a view does when the columns of its query change.
#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum ViewSchemaMode {
    Binding(Binding),
    Compensation(Compensation),
    TypeEvolution(Type, Evolution),
    Evolution(Evolution),
}

/// What follows the name in `CREATE FUNCTION`.
#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Query, Expr, DataType)")]
pub struct FunctionDefinition {
    pub left: LeftParenthesis,
    #[parser(function = |(_, e, d), o| sequence(compose((e, d), o), unit(o)).or_not())]
    pub parameters: Option<Sequence<FunctionParameter, Comma>>,
    pub right: RightParenthesis,
    #[parser(function = |(_, _, d), o| unit(o).then(compose(d, o)).or_not())]
    pub returns: Option<(Returns, FunctionReturns)>,
    pub clauses: Vec<FunctionClause>,
    pub r#return: Return,
    #[parser(function = |(q, e, _), o| compose((q, e), o))]
    pub body: FunctionBody,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Expr, DataType)")]
pub struct FunctionParameter {
    pub name: Ident,
    #[parser(function = |(_, d), _| d)]
    pub data_type: DataType,
    pub not_null: Option<(Not, Null)>,
    #[parser(function = |(e, _), o| unit(o).then(compose(e, o)).or_not())]
    pub default: Option<(Default, Sourced<Expr>)>,
    pub comment: Option<(Comment, StringLiteral)>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "DataType")]
pub enum FunctionReturns {
    Table {
        table: Table,
        #[parser(function = |d, o| compose(d, o))]
        columns: Option<ViewColumnList>,
    },
    Scalar(#[parser(function = |d, _| d)] DataType),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum FunctionClause {
    Comment(Comment, StringLiteral),
    Language(Language, Ident),
    Deterministic(Option<Not>, Deterministic),
    Contains(Contains, Sql),
    Reads(Reads, Sql, Data),
    Security(Sql, Security, Either<Definer, Invoker>),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Query, Expr)")]
pub enum FunctionBody {
    /// `(SELECT 1) + 1` starts as a query does and is none.
    Query(
        #[parser(function = |(q, _), o| compose(q, o).then_ignore(statement_end(o).rewind()))]
        SourceQuery,
    ),
    Expr(#[parser(function = |(_, e), o| compose(e, o))] Sourced<Expr>),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "DataType")]
pub struct ViewColumnList {
    pub left: LeftParenthesis,
    #[parser(function = |d, o| sequence(compose(d, o), unit(o)))]
    pub columns: Sequence<ViewColumn, Comma>,
    pub right: RightParenthesis,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "DataType")]
pub struct ViewColumn {
    pub name: Ident,
    #[parser(function = |d, o| compose(d, o))]
    pub data_type: Option<DataType>,
    pub not_null: Option<(Not, Null)>,
    pub comment: Option<(Comment, StringLiteral)>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub enum TableWriteSpec {
    Distributed {
        distributed: Distributed,
        by: By,
        partition: Partition,
    },
    Ordered {
        locally: Option<crate::ast::keywords::Locally>,
        ordered: crate::ast::keywords::Ordered,
        by: By,
        #[parser(function = |e, o| compose(e, o))]
        columns: TableWriteOrderList,
    },
    Unordered(crate::ast::keywords::Unordered),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub enum TableWriteOrderList {
    Delimited {
        left: LeftParenthesis,
        #[parser(function = |e, o| sequence(compose(e, o), unit(o)))]
        columns: Sequence<crate::ast::expression::OrderByExpr, Comma>,
        right: RightParenthesis,
    },
    NotDelimited {
        #[parser(function = |e, o| sequence(compose(e, o), unit(o)))]
        columns: Sequence<crate::ast::expression::OrderByExpr, Comma>,
    },
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum SnapshotReferenceCreateAction {
    Create(Create, Option<(Or, Replace)>),
    Replace(Replace),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum SnapshotReferenceKind {
    Branch(crate::ast::keywords::Branch),
    Tag(crate::ast::keywords::Tag),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum ReferenceTimeUnit {
    Days(crate::ast::keywords::Days),
    Hours(crate::ast::keywords::Hours),
    Minutes(crate::ast::keywords::Minutes),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub struct ReferenceDuration {
    pub value: IntegerLiteral,
    pub unit: ReferenceTimeUnit,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum ReferenceSnapshotRetention {
    Count(
        IntegerLiteral,
        crate::ast::keywords::Snapshots,
        Option<ReferenceDuration>,
    ),
    Age(ReferenceDuration),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Expr, DataType)")]
pub enum AlterTableOperation {
    CreateSnapshotReference {
        action: SnapshotReferenceCreateAction,
        kind: SnapshotReferenceKind,
        if_not_exists: Option<(If, Not, Exists)>,
        name: Ident,
        version: Option<(
            As,
            crate::ast::keywords::Of,
            crate::ast::keywords::Version,
            IntegerLiteral,
        )>,
        retain: Option<(crate::ast::keywords::Retain, ReferenceDuration)>,
        retention: Option<(
            With,
            crate::ast::keywords::Snapshot,
            crate::ast::keywords::Retention,
            ReferenceSnapshotRetention,
        )>,
    },
    DropSnapshotReference {
        drop: Drop,
        kind: SnapshotReferenceKind,
        if_exists: Option<(If, Exists)>,
        name: Ident,
    },
    SetIdentifierFields {
        set: Set,
        identifier: crate::ast::keywords::Identifier,
        fields: Fields,
        names: Sequence<ObjectName, Comma>,
    },
    DropIdentifierFields {
        drop: Drop,
        identifier: crate::ast::keywords::Identifier,
        fields: Fields,
        names: Sequence<ObjectName, Comma>,
    },
    AddPartitionField {
        add: Add,
        partition: Partition,
        field: crate::ast::keywords::Field,
        #[parser(function = |(e, _), _| e)]
        transform: Expr,
        name: Option<(As, Ident)>,
    },
    DropPartitionField {
        drop: Drop,
        partition: Partition,
        field: crate::ast::keywords::Field,
        #[parser(function = |(e, _), _| e)]
        transform: Expr,
    },
    ReplacePartitionField {
        replace: Replace,
        partition: Partition,
        field: crate::ast::keywords::Field,
        #[parser(function = |(e, _), _| e)]
        old: Expr,
        with: With,
        #[parser(function = |(e, _), _| boxed(e))]
        new: Box<Expr>,
        name: Option<(As, Ident)>,
    },
    Write {
        write: crate::ast::keywords::Write,
        #[parser(function = |(e, _), o| compose(e, o))]
        specifications: Vec<TableWriteSpec>,
    },
    RenameTable {
        rename: Rename,
        to: To,
        name: ObjectName,
    },
    RenamePartition {
        #[parser(function = |(e, _), o| compose(e, o))]
        old: PartitionClause,
        rename: Rename,
        to: To,
        #[parser(function = |(e, _), o| compose(e, o))]
        new: PartitionClause,
    },
    AddColumns {
        add: Add,
        columns: Either<Column, Columns>,
        #[parser(function = |(e, d), o| compose((e, d), o))]
        items: ColumnAlterationList,
    },
    AddConstraint {
        add: Add,
        constraint: Constraint,
        name: Ident,
        check: Check,
        left: LeftParenthesis,
        #[parser(function = |(e, _), _| e)]
        expression: Expr,
        right: RightParenthesis,
    },
    DropConstraint {
        drop: Drop,
        constraint: Constraint,
        if_exists: Option<(If, Exists)>,
        name: Ident,
    },
    DropColumns {
        drop: Drop,
        columns: Either<Column, Columns>,
        if_exists: Option<(If, Exists)>,
        names: ColumnDropList,
    },
    RenameColumn {
        rename: (Rename, Column),
        old: ObjectName,
        to: To,
        new: ObjectName,
    },
    AlterColumn {
        alter: Either<Alter, Change>,
        column: Option<Column>,
        name: ObjectName,
        #[parser(function = |(e, d), o| compose((e, d), o))]
        operation: AlterColumnOperation,
    },
    /// Hive's form, which repeats the name of the column and describes all of it.
    ChangeColumn {
        change: Change,
        column: Option<Column>,
        name: ObjectName,
        new_name: Ident,
        #[parser(function = |(_, d), _| d)]
        data_type: DataType,
        #[parser(function = |(e, _), o| compose(e, o))]
        options: Vec<ColumnAlterationOption>,
    },
    ReplaceColumns {
        replace: Replace,
        columns: Either<Column, Columns>,
        #[parser(function = |(e, d), o| compose((e, d), o))]
        items: ColumnAlterationList,
    },
    AddPartitions {
        add: Add,
        if_not_exists: Option<(If, Not, Exists)>,
        #[parser(function = |(e, _), o| compose(e, o))]
        partitions: Vec<AddedPartition>,
    },
    DropPartitions {
        drop: Drop,
        if_exists: Option<(If, Exists)>,
        #[parser(function = |(e, _), o| sequence(compose(e, o), unit(o)))]
        partitions: Sequence<PartitionClause, Comma>,
        purge: Option<Purge>,
    },
    SetTableProperties {
        set: Set,
        table_properties: Tblproperties,
        properties: PropertyList,
    },
    DefaultCollation {
        default: Default,
        collation: Collation,
        name: Ident,
    },
    UnsetTableProperties {
        unset: Unset,
        table_properties: Tblproperties,
        if_exists: Option<(If, Exists)>,
        properties: PropertyKeyList,
    },
    SetFileFormat {
        #[parser(function = |(e, _), o| compose(e, o))]
        partition: Option<PartitionClause>,
        set: Set,
        file_format: Fileformat,
        format: FileFormat,
    },
    SetLocation {
        #[parser(function = |(e, _), o| compose(e, o))]
        partition: Option<PartitionClause>,
        set: Set,
        location: Location,
        value: StringLiteral,
    },
    RecoverPartitions {
        recover: Recover,
        partitions: Partitions,
    },
}

/// A partition of `ALTER TABLE ... ADD`, and where its files are if not in its own directory.
#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct AddedPartition {
    #[parser(function = |e, o| compose(e, o))]
    pub partition: PartitionClause,
    pub location: Option<(Location, StringLiteral)>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Query, Expr)")]
pub enum AlterViewOperation {
    RenameView {
        rename: Rename,
        to: To,
        name: ObjectName,
    },
    SetViewProperties {
        set: Set,
        table_properties: Tblproperties,
        properties: PropertyList,
    },
    UnsetViewProperties {
        unset: Unset,
        table_properties: Tblproperties,
        if_exists: Option<(If, Exists)>,
        properties: PropertyKeyList,
    },
    SetSchemaMode(With, Schema, ViewSchemaMode),
    Query(
        Option<As>,
        #[parser(function = |(q, _), o| compose(q, o))] SourceQuery,
    ),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Expr, DataType)")]
pub enum AlterColumnOperation {
    Type(Type, #[parser(function = |(_, d), _| d)] DataType),
    Comment(Comment, StringLiteral),
    SetNotNull(Set, Not, Null),
    DropNotNull(Drop, Not, Null),
    Position(ColumnPosition),
    SetDefault(Set, Default, #[parser(function = |(e, _), _| e)] Expr),
    DropDefault(Drop, Default),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Expr, DataType)")]
pub enum ColumnAlterationList {
    Delimited {
        left: LeftParenthesis,
        #[parser(function = |(e, d), o| sequence(compose((e, d), o), unit(o)))]
        columns: Sequence<ColumnAlteration, Comma>,
        right: RightParenthesis,
    },
    NotDelimited {
        #[parser(function = |(e, d), o| sequence(compose((e, d), o), unit(o)))]
        columns: Sequence<ColumnAlteration, Comma>,
    },
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Expr, DataType)")]
pub struct ColumnAlteration {
    pub name: ObjectName,
    #[parser(function = |(_, d), _| d)]
    pub data_type: DataType,
    #[parser(function = |(e, _), o| compose(e, o))]
    pub options: Vec<ColumnAlterationOption>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub enum ColumnAlterationOption {
    NotNull(Not, Null),
    Default(Default, #[parser(function = |e, _| e)] Expr),
    Comment(Comment, StringLiteral),
    Position(ColumnPosition),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum ColumnPosition {
    First(First),
    After(After, ObjectName),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum ColumnDropList {
    Delimited {
        left: LeftParenthesis,
        columns: Sequence<ObjectName, Comma>,
        right: RightParenthesis,
    },
    NotDelimited {
        columns: Sequence<ObjectName, Comma>,
    },
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum InsertDirectoryDestination {
    Spark {
        path: Option<StringLiteral>,
        using: (Using, Ident),
        #[parser(function = |(), o| boxed(unit(o)).or_not())]
        options: Option<Box<(Options, PropertyList)>>,
    },
    Hive {
        path: StringLiteral,
        #[parser(function = |(), o| boxed(unit(o)).or_not())]
        row_format: Option<Box<(Row, Format, RowFormat)>>,
        #[parser(function = |(), o| boxed(unit(o)).or_not())]
        stored_as: Option<Box<(Stored, As, FileFormat)>>,
    },
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Query")]
pub enum MergeSource {
    Table {
        name: ObjectName,
        alias: Option<AliasClause>,
    },
    Query {
        left: LeftParenthesis,
        #[parser(function = |q, _| q)]
        query: Query,
        right: RightParenthesis,
        alias: Option<AliasClause>,
    },
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub enum MergeMatchClause {
    Matched {
        when: When,
        matched: Matched,
        #[parser(function = |e, o| unit(o).then(e).or_not())]
        condition: Option<(And, Expr)>,
        then: Then,
        #[parser(function = |e, o| compose(e, o))]
        action: MergeMatchedAction,
    },
    NotMatchedBySource {
        when: When,
        not: Either<Not, ExclamationMark>,
        matched: Matched,
        by_source: (By, Source),
        #[parser(function = |e, o| unit(o).then(e).or_not())]
        condition: Option<(And, Expr)>,
        then: Then,
        #[parser(function = |e, o| compose(e, o))]
        action: MergeNotMatchedBySourceAction,
    },
    NotMatchedByTarget {
        when: When,
        not: Either<Not, ExclamationMark>,
        matched: Matched,
        by_target: Option<(By, Target)>,
        #[parser(function = |e, o| unit(o).then(e).or_not())]
        condition: Option<(And, Expr)>,
        then: Then,
        #[parser(function = |e, o| compose(e, o))]
        action: MergeNotMatchedByTargetAction,
    },
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub enum MergeMatchedAction {
    Delete(Delete),
    UpdateAll(Update, Set, Asterisk),
    Update(
        Update,
        Set,
        #[parser(function = |e, o| compose(e, o))] AssignmentList,
    ),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub enum MergeNotMatchedBySourceAction {
    Delete(Delete),
    Update(
        Update,
        Set,
        #[parser(function = |e, o| compose(e, o))] AssignmentList,
    ),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub enum MergeNotMatchedByTargetAction {
    InsertAll(Insert, Asterisk),
    Insert {
        insert: Insert,
        left: LeftParenthesis,
        columns: Sequence<ObjectName, Comma>,
        right: RightParenthesis,
        values: Values,
        #[parser(function = |e, o| sequence(e, unit(o)))]
        expressions: Sequence<Expr, Comma>,
    },
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub struct UpdateTableAlias {
    pub r#as: Option<As>,
    #[parser(function = |(), o| table_ident(o))]
    pub table: Ident,
    pub columns: Option<IdentList>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct SetClause {
    pub set: Set,
    #[parser(function = |e, o| compose(e, o))]
    pub assignments: AssignmentList,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub enum AssignmentList {
    Delimited {
        left: LeftParenthesis,
        #[parser(function = |a, o| sequence(compose(a, o), unit(o)))]
        assignments: Sequence<Assignment, Comma>,
        right: RightParenthesis,
    },
    NotDelimited {
        #[parser(function = |a, o| sequence(compose(a, o), unit(o)))]
        assignments: Sequence<Assignment, Comma>,
    },
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct Assignment {
    pub target: ObjectName,
    pub equals: Equals,
    #[parser(function = |e, _| e)]
    pub value: Expr,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Query, Expr)")]
pub enum SetVariablesClause {
    /// `(a, b) = (SELECT ...)`
    Query {
        left: LeftParenthesis,
        names: Sequence<ObjectName, Comma>,
        right: RightParenthesis,
        equals: Equals,
        query_left: LeftParenthesis,
        #[parser(function = |(q, _), _| boxed(q))]
        query: Box<Query>,
        query_right: RightParenthesis,
    },
    /// `a = 1, b = 2`
    Assignments(
        #[parser(function = |(_, e), o| sequence(compose(e, o), unit(o)))]
        Sequence<Assignment, Comma>,
    ),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub struct DeleteTableAlias {
    pub r#as: Option<As>,
    #[parser(function = |(), o| table_ident(o))]
    pub table: Ident,
    pub columns: Option<IdentList>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum RepairTableAction {
    Add(Add),
    Drop(Drop),
    Sync(keywords::Sync),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum AnalyzeTableModifier {
    NoScan(Noscan),
    ForAllColumns(For, All, Columns),
    ForColumns(For, Columns, Sequence<ObjectName, Comma>),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Query, Expr)")]
pub enum DescribeItem {
    Function {
        function: Function,
        extended: Option<Extended>,
        item: DescribeFunctionName,
    },
    Catalog {
        catalog: Catalog,
        extended: Option<Extended>,
        item: ObjectName,
    },
    Database {
        database: DatabaseKeyword,
        extended: Option<Extended>,
        item: ObjectName,
    },
    // Prefer a complete table description, matching Spark when both forms are valid.
    // Check the statement boundary before committing so query prefixes can fall through.
    Table {
        #[parser(backtrack)]
        table: Option<Table>,
        #[parser(backtrack)]
        extended: Option<Either<Extended, Formatted>>,
        name: ObjectName,
        #[parser(function = |(_, e), o| compose(e, o))]
        partition: Option<PartitionClause>,
        // Numeric literals are word tokens in Lakeserve, but DESCRIBE SELECT 1 is a query.
        #[parser(function = |_, o| unit(o)
            .and_is(NumberLiteral::parser((), o).not()))]
        column: Option<ObjectName>,
        #[parser(function = |_, o| statement_end(o).rewind())]
        end: (),
    },
    Query {
        query: Option<ast::keywords::Query>,
        #[parser(function = |(q, _), _| q)]
        item: Query,
    },
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum DescribeFunctionName {
    Name(ObjectName),
    String(StringLiteral),
    TripleGreaterThan(TripleGreaterThan),
    DoubleVerticalBar(DoubleVerticalBar),
    DoubleGreaterThan(DoubleGreaterThan),
    DoubleLessThan(DoubleLessThan),
    GreaterThanEquals(GreaterThanEquals),
    LessThanEquals(LessThanEquals),
    LessThanGreaterThan(LessThanGreaterThan),
    Spaceship(Spaceship),
    NotEquals(NotEquals),
    DoubleEquals(DoubleEquals),
    ExclamationMark(ExclamationMark),
    GreaterThan(GreaterThan),
    LessThan(LessThan),
    Plus(Plus),
    Minus(Minus),
    Asterisk(Asterisk),
    Slash(Slash),
    Percent(Percent),
    Ampersand(Ampersand),
    VerticalBar(VerticalBar),
    Caret(Caret),
    Tilde(Tilde),
    Equals(Equals),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum CommentValue {
    NotNull(StringLiteral),
    Null(Null),
}
