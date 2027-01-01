use chumsky::extra::ParserExtra;
use chumsky::input::{Input, ValueInput};
use chumsky::label::LabelError;
use chumsky::pratt::{infix, left};
use chumsky::prelude::choice;
use chumsky::{IterParser, Parser};
use either::Either;
use lakeserve_sql_macro::{TreeParser, TreeSyntax, TreeText};

use crate::ast::expression::{
    DuplicateTreatment, Expr, FunctionArgument, GroupingExpr, GroupingSet, OrderByExpr, WindowSpec,
};
use crate::ast::identifier::{
    Ident, ObjectName, column_ident, object_name, table_ident, watermark_ident,
};
use crate::ast::keywords::{
    Aggregate, All, Anti, As, Bernoulli, Bucket, By, Cluster, Cross, Cube, Delay, Distinct,
    Distribute, Drop, Except, Exclude, Extend, For, Format, From, Full, Group, Grouping, Having,
    Identifier, In, Include, Inner, Intersect, Join, Lateral, Left, Level, Limit, Max, Minus, Name,
    Natural, Nulls, Of, Offset, On, Order, Out, Outer, Partition, Percent, Pivot, Recordreader,
    Recordwriter, Recursion, Recursive, Repeatable, Right, Rollup, Row, Rows, Select, Semi, Set,
    Sets, Sort, System, SystemTime, SystemVersion, Table, Tablesample, Timestamp, Transform, Union,
    Unpivot, Using, Values, Version, View, Watermark, Where, Window, With,
};
use crate::ast::literal::{IntegerLiteral, StringLiteral};
use crate::ast::operator::{
    Comma, Equals, HintEnd, HintStart, LeftParenthesis, Pipe, RightParenthesis,
};
use crate::ast::statement::{PropertyList, RowFormat};
use crate::combinator::{boxed, compose, either_or, sequence, unit};
use crate::common::Sequence;
use crate::options::ParserOptions;
use crate::span::TokenSpan;
use crate::token::{Token, TokenLabel};
use crate::tree::TreeParser;

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Query, Expr, TableWithJoins)", label = TokenLabel::Query)]
pub struct Query {
    #[parser(function = |(q, _, _), o| compose(q, o))]
    pub with: Option<WithClause>,
    #[parser(function = |(q, e, t), o| boxed(compose((q, e, t), o)))]
    pub body: Box<QueryBody>,
    #[parser(function = |(q, e, t), o| unit(o).then(compose((q, e, t), o)).repeated().collect())]
    pub pipes: Vec<(Pipe, PipeOperator)>,
    #[parser(function = |(_, e, _), o| compose(e, o))]
    pub modifiers: Vec<QueryModifier>,
}

/// What follows a `|>`: an operator on the rows of the query before it.
#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Query, Expr, TableWithJoins)")]
pub enum PipeOperator {
    Select(
        #[parser(function = |(_, e, _), o| boxed(compose(e, o)))] Box<SelectClause>,
        #[parser(function = |(_, e, _), o| compose(e, o).or_not())] Option<WindowClause>,
    ),
    Extend(
        Extend,
        #[parser(function = |(_, e, _), o| sequence(compose((e, column_ident(o)), o), unit(o)))]
        Sequence<NamedExpr, Comma>,
    ),
    Set(
        Set,
        #[parser(function = |(_, e, _), o| sequence(compose(e, o), unit(o)))]
        Sequence<PipeAssignment, Comma>,
    ),
    Drop(Drop, Sequence<Ident, Comma>),
    As(As, Ident),
    Where(#[parser(function = |(_, e, _), o| compose(e, o))] WhereClause),
    Pivot(#[parser(function = |(_, e, _), o| boxed(compose(e, o)))] Box<PivotClause>),
    Unpivot(#[parser(function = |_, o| boxed(unit(o)))] Box<UnpivotClause>),
    Sample(#[parser(function = |(_, e, _), o| boxed(compose(e, o)))] Box<TableSampleClause>),
    Join(#[parser(function = |(q, e, t), o| boxed(compose((q, e, t), o)))] Box<TableJoin>),
    SetOperation(
        SetOperator,
        Option<SetQuantifier>,
        #[parser(function = |(q, e, t), o| boxed(compose((q, e, t), o)))] Box<QueryTerm>,
    ),
    /// `AGGREGATE GROUP BY ...`
    GroupBy(
        Aggregate,
        #[parser(function = |(_, e, _), o| compose(e, o))] PipeGroupByClause,
    ),
    Aggregate(
        Aggregate,
        #[parser(function = |(_, e, _), o| sequence(compose((e, column_ident(o)), o), unit(o)))]
        Sequence<NamedExpr, Comma>,
        #[parser(function = |(_, e, _), o| compose(e, o).or_not())] Option<PipeGroupByClause>,
    ),
    Modifiers(#[parser(function = |(_, e, _), o| boxed(compose(e, o)))] Box<PipeModifiers>),
}

/// `column = value` of `|> SET`.
#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct PipeAssignment {
    pub column: ObjectName,
    pub equals: Equals,
    #[parser(function = |e, _| e)]
    pub value: Expr,
}

/// `GROUP BY`, whose expressions `|> AGGREGATE` can name.
#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct PipeGroupByClause {
    pub group_by: (Group, By),
    #[parser(function = |e, o| sequence(compose((e, column_ident(o)), o), unit(o)))]
    pub expressions: Sequence<NamedExpr, Comma>,
}

/// The clauses after a query that a `|>` can have, in Spark's order: another of the same after them
/// is one of the whole query.
#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct PipeModifiers {
    #[parser(function = |e, o| compose(e, o).or_not())]
    pub order_by: Option<OrderByClause>,
    #[parser(function = |e, o| compose(e, o).or_not())]
    pub cluster_by: Option<ClusterByClause>,
    #[parser(function = |e, o| compose(e, o).or_not())]
    pub distribute_by: Option<DistributeByClause>,
    #[parser(function = |e, o| compose(e, o).or_not())]
    pub sort_by: Option<SortByClause>,
    #[parser(function = |e, o| compose(e, o).or_not())]
    pub limit: Option<LimitClause>,
    #[parser(function = |e, o| compose(e, o).or_not())]
    pub offset: Option<OffsetClause>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub enum QueryModifier {
    Window(#[parser(function = |e, o| compose(e, o))] WindowClause),
    OrderBy(#[parser(function = |e, o| compose(e, o))] OrderByClause),
    SortBy(#[parser(function = |e, o| compose(e, o))] SortByClause),
    ClusterBy(#[parser(function = |e, o| compose(e, o))] ClusterByClause),
    DistributeBy(#[parser(function = |e, o| compose(e, o))] DistributeByClause),
    Limit(#[parser(function = |e, o| compose(e, o))] LimitClause),
    Offset(#[parser(function = |e, o| compose(e, o))] OffsetClause),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Query")]
pub struct WithClause {
    pub with: With,
    pub recursive: Option<Recursive>,
    #[parser(function = |q, o| sequence(compose(q, o), unit(o)))]
    pub ctes: Sequence<NamedQuery, Comma>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Query")]
pub struct NamedQuery {
    pub name: Ident,
    pub columns: Option<IdentList>,
    pub max_recursion_level: Option<(Max, Recursion, Level, IntegerLiteral)>,
    pub r#as: Option<As>,
    pub left: LeftParenthesis,
    #[parser(function = |q, _| q)]
    pub query: Query,
    pub right: RightParenthesis,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub struct IdentList {
    pub left: LeftParenthesis,
    pub names: Sequence<Ident, Comma>,
    pub right: RightParenthesis,
}

#[derive(Debug, Clone, TreeSyntax, TreeText)]
pub enum QueryBody {
    Term(Box<QueryTerm>),
    SetOperation {
        left: Box<QueryBody>,
        operator: SetOperator,
        quantifier: Option<SetQuantifier>,
        right: Box<QueryBody>,
    },
}

impl<'a, I, E, P1, P2, P3> TreeParser<'a, I, E, (P1, P2, P3)> for QueryBody
where
    I: Input<'a, Token = Token<'a>> + ValueInput<'a>,
    I::Span: Into<TokenSpan> + Clone,
    E: ParserExtra<'a, I> + 'a,
    E::Error: LabelError<'a, I, TokenLabel>,
    P1: Parser<'a, I, Query, E> + Clone + 'a,
    P2: Parser<'a, I, Expr, E> + Clone + 'a,
    P3: Parser<'a, I, TableWithJoins, E> + Clone + 'a,
{
    fn parser(
        (query, expr, table_with_joins): (P1, P2, P3),
        options: &'a ParserOptions,
    ) -> impl Parser<'a, I, Self, E> + Clone {
        let quantifier = SetQuantifier::parser((), options).or_not();
        let term = QueryTerm::parser((query, expr, table_with_joins), options)
            .map(|t| QueryBody::Term(Box::new(t)));
        term.pratt((
            infix(
                left(2),
                Intersect::parser((), options)
                    .map(SetOperator::Intersect)
                    .then(quantifier.clone()),
                |left, (operator, quantifier), right, _| QueryBody::SetOperation {
                    left: Box::new(left),
                    operator,
                    quantifier,
                    right: Box::new(right),
                },
            ),
            infix(
                left(1),
                choice((
                    Union::parser((), options).map(SetOperator::Union),
                    Except::parser((), options).map(SetOperator::Except),
                    Minus::parser((), options).map(SetOperator::Minus),
                ))
                .then(quantifier),
                |left, (operator, quantifier), right, _| QueryBody::SetOperation {
                    left: Box::new(left),
                    operator,
                    quantifier,
                    right: Box::new(right),
                },
            ),
        ))
    }
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum SetOperator {
    Union(Union),
    Except(Except),
    Minus(Minus),
    Intersect(Intersect),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum SetQuantifier {
    Distinct(Distinct),
    DistinctByName(Distinct, By, Name),
    All(All),
    AllByName(All, By, Name),
    ByName(By, Name),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Query, Expr, TableWithJoins)")]
pub enum QueryTerm {
    Transform(
        #[parser(function = |(q, e, t), o| boxed(compose((q, e, t), o)))] Box<QueryTransform>,
    ),
    Select(#[parser(function = |(q, e, t), o| boxed(compose((q, e, t), o)))] Box<QuerySelect>),
    Table(Table, ObjectName),
    Values(#[parser(function = |(_, e, _), o| compose(e, o))] ValuesClause),
    Nested(
        LeftParenthesis,
        #[parser(function = |(q, _, _), _| q)] Query,
        RightParenthesis,
    ),
    FromFirst(
        #[parser(function = |(q, e, t), o| boxed(compose((q, e, t), o)))] Box<QueryFromFirst>,
    ),
}

/// Hive's `SELECT TRANSFORM (...) [ROW FORMAT ...] USING 'script' [AS ...] [ROW FORMAT ...]`,
/// which pipes the rows through a script.
#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Query, Expr, TableWithJoins)")]
pub struct QueryTransform {
    pub select: Select,
    pub transform: Transform,
    pub left: LeftParenthesis,
    #[parser(function = |(_, e, _), o| sequence(e, unit(o)))]
    pub expressions: Sequence<Expr, Comma>,
    pub right: RightParenthesis,
    pub input_format: Option<(Row, Format, RowFormat)>,
    pub record_writer: Option<(Recordwriter, StringLiteral)>,
    pub using: Using,
    pub script: StringLiteral,
    pub output: Option<TransformOutput>,
    pub output_format: Option<(Row, Format, RowFormat)>,
    pub record_reader: Option<(Recordreader, StringLiteral)>,
    #[parser(function = |(_, _, t), o| compose(t, o))]
    pub from: Option<FromClause>,
    #[parser(function = |(_, e, _), o| compose(e, o))]
    pub lateral_views: Vec<LateralViewClause>,
    #[parser(function = |(_, e, _), o| compose(e, o))]
    pub r#where: Option<WhereClause>,
}

/// The output columns of a script transformation.
#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum TransformOutput {
    Parenthesized(As, IdentList),
    Names(As, Sequence<Ident, Comma>),
}

/// Hive's `FROM t SELECT ...`, a SELECT after its FROM, where `FROM t` alone selects all columns.
#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Query, Expr, TableWithJoins)")]
pub struct QueryFromFirst {
    #[parser(function = |(_, _, t), o| compose(t, o))]
    pub from: FromClause,
    #[parser(function = |(_, e, _), o| compose(e, o))]
    pub lateral_views: Vec<LateralViewClause>,
    #[parser(function = |(_, e, _), o| compose(e, o).or_not())]
    pub body: Option<FromFirstBody>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct FromFirstBody {
    #[parser(function = |e, o| compose(e, o))]
    pub select: SelectClause,
    #[parser(function = |e, o| compose(e, o))]
    pub lateral_views: Vec<LateralViewClause>,
    #[parser(function = |e, o| compose(e, o))]
    pub r#where: Option<WhereClause>,
    #[parser(function = |e, o| compose(e, o))]
    pub group_by: Option<GroupByClause>,
    #[parser(function = |e, o| compose(e, o))]
    pub having: Option<HavingClause>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Query, Expr, TableWithJoins)")]
pub struct QuerySelect {
    #[parser(function = |(_, e, _), o| compose(e, o))]
    pub select: SelectClause,
    #[parser(function = |(_, _, t), o| compose(t, o))]
    pub from: Option<FromClause>,
    #[parser(function = |(_, e, _), o| compose(e, o))]
    pub lateral_views: Vec<LateralViewClause>,
    #[parser(function = |(_, e, _), o| compose(e, o))]
    pub r#where: Option<WhereClause>,
    #[parser(function = |(_, e, _), o| compose(e, o))]
    pub group_by: Option<GroupByClause>,
    #[parser(function = |(_, e, _), o| compose(e, o))]
    pub having: Option<HavingClause>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct ValuesClause {
    pub values: Values,
    #[parser(function = |e, o| sequence(e, unit(o)))]
    pub expressions: Sequence<Expr, Comma>,
    pub alias: Option<AliasClause>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum AliasClause {
    Table {
        r#as: Option<As>,
        #[parser(function = |(), o| table_ident(o))]
        table: Ident,
        columns: Option<IdentList>,
    },
    /// Only names for the columns, as in `VALUES (1, 2) AS (a, b)`.
    Columns { r#as: As, columns: IdentList },
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct SelectClause {
    pub select: Select,
    #[parser(function = |e, o| compose(e, o))]
    pub hints: Vec<HintClause>,
    pub quantifier: Option<DuplicateTreatment>,
    #[parser(function = |e, o| sequence(compose((e, column_ident(o)), o), unit(o)))]
    pub projection: Sequence<NamedExpr, Comma>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct HintClause {
    pub start: HintStart,
    #[parser(function = |e, o| sequence(compose(e, o), unit(o).or_not()))]
    pub items: Sequence<HintItem, Option<Comma>>,
    pub end: HintEnd,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct HintItem {
    pub name: Ident,
    #[parser(function = |e, o| compose(e, o))]
    pub parameters: Option<HintParameters>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct HintParameters {
    pub left: LeftParenthesis,
    #[parser(function = |e, o| sequence(e, unit(o)))]
    pub items: Sequence<Expr, Comma>,
    pub right: RightParenthesis,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Expr, Ident)")]
pub struct NamedExpr {
    #[parser(function = |(e, _), _| e)]
    pub expr: Expr,
    // The restricted `Ident` parser passed as a dependency only applies when the `AS`
    // keyword is omitted: keywords are restricted as implicit column aliases to keep
    // parsing unambiguous (e.g. so that `CASE WHEN a THEN b END` does not parse `b END`
    // as an aliased expression). With an explicit `AS` there is no ambiguity, so the
    // default `Ident` parser is used and Spark queries such as `SELECT 1 AS end` are
    // accepted. An identifier list is always parsed by the default `Ident` parser since
    // it is inside parentheses where no ambiguity arises.
    #[parser(function = |(_, i), o| choice((
        unit(o).then(either_or(unit(o), unit(o))).map(|(r#as, alias)| (Some(r#as), alias)),
        either_or(i, unit(o)).map(|alias| (None, alias)),
    )).or_not())]
    pub alias: Option<(Option<As>, Either<Ident, IdentList>)>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct NamedExprList {
    pub left: LeftParenthesis,
    // We do not need to restrict the alias identifier since the named expression
    // is inside the parentheses so there will be no ambiguity even if `AS` is left out.
    #[parser(function = |e, o| sequence(compose((e, unit(o)), o), unit(o)))]
    pub items: Sequence<NamedExpr, Comma>,
    pub right: RightParenthesis,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "TableWithJoins")]
pub struct FromClause {
    pub from: From,
    #[parser(function = |t, o| sequence(t, unit(o)))]
    pub tables: Sequence<TableWithJoins, Comma>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Query, Expr, TableWithJoins)")]
pub struct TableWithJoins {
    pub lateral: Option<Lateral>,
    #[parser(function = |(q, e, t), o| compose((q, e, t), o))]
    pub table: TableFactor,
    #[parser(function = |(q, e, t), o| compose((q, e, t), o))]
    pub extensions: Vec<TableExtension>,
}

/// What follows a table and its alias, and reads all of the `FROM` item before it.
#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Query, Expr, TableWithJoins)")]
pub enum TableExtension {
    Join(#[parser(function = |(q, e, t), o| boxed(compose((q, e, t), o)))] Box<TableJoin>),
    Modifier(
        #[parser(function = |(_, e, _), o| boxed(compose(e, o)))] Box<TableModifier>,
        Option<AliasClause>,
    ),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Query, Expr, TableWithJoins)")]
pub enum TableFactor {
    Values {
        #[parser(function = |(_, e, _), o| compose(e, o))]
        values: ValuesClause,
        alias: Option<AliasClause>,
    },
    Query {
        left: LeftParenthesis,
        #[parser(function = |(q, _, _), _| q)]
        query: Query,
        right: RightParenthesis,
        #[parser(function = |(_, e, _), o| boxed(compose(e, o)).or_not())]
        sample: Option<Box<TableSampleClause>>,
        #[parser(function = |(_, e, _), o| compose(e, o))]
        modifiers: Vec<TableModifier>,
        alias: Option<AliasClause>,
    },
    Nested {
        left: LeftParenthesis,
        #[parser(function = |(_, _, t), _| boxed(t))]
        table: Box<TableWithJoins>,
        right: RightParenthesis,
        #[parser(function = |(_, e, _), o| compose(e, o))]
        modifiers: Vec<TableModifier>,
        alias: Option<AliasClause>,
    },
    Identifier {
        identifier: Identifier,
        left: LeftParenthesis,
        #[parser(function = |(_, e, _), _| e)]
        expr: Expr,
        right: RightParenthesis,
        #[parser(function = |(_, e, _), o| compose(e, o))]
        modifiers: Vec<TableModifier>,
        alias: Option<AliasClause>,
    },
    TableFunction {
        #[parser(function = |(_, e, _), o| compose(e, o))]
        function: TableFunction,
        #[parser(function = |(_, e, _), o| compose(e, o))]
        modifiers: Vec<TableModifier>,
        alias: Option<AliasClause>,
    },
    Name {
        name: ObjectName,
        #[parser(function = |(_, e, _), o| boxed(compose(e, o)).or_not())]
        temporal: Option<Box<TemporalClause>>,
        #[parser(function = |(_, _, _), o| boxed(unit(o)).or_not())]
        options: Option<Box<TableOptionsClause>>,
        #[parser(function = |(_, e, _), o| boxed(compose(e, o)).or_not())]
        sample: Option<Box<TableSampleClause>>,
        #[parser(function = |(_, e, _), o| compose(e, o))]
        modifiers: Vec<TableModifier>,
        alias: Option<AliasClause>,
    },
    /// Files named by a path or a glob, such as `'data/*.parquet'`, read in the format that
    /// their extension names.
    File {
        path: StringLiteral,
        alias: Option<AliasClause>,
    },
}

/// `WITH (key = value, ...)` after the name of a table: the options of one read of it or insert
/// into it.
#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub struct TableOptionsClause {
    pub with: With,
    pub options: PropertyList,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub enum TemporalClause {
    Version {
        r#for: Option<For>,
        version: Either<SystemVersion, Version>,
        as_of: Option<(As, Of)>,
        #[parser(function = |e, _| e)]
        value: Expr,
    },
    Timestamp {
        r#for: Option<For>,
        timestamp: Either<SystemTime, Timestamp>,
        as_of: Option<(As, Of)>,
        #[parser(function = |e, _| e)]
        value: Expr,
    },
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct TableSampleClause {
    pub sample: Tablesample,
    pub kind: Option<TableSampleKind>,
    pub left: LeftParenthesis,
    #[parser(function = |e, o| compose(e, o))]
    pub method: TableSampleMethod,
    pub right: RightParenthesis,
    pub repeatable: Option<TableSampleRepeatable>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum TableSampleKind {
    System(System),
    Bernoulli(Bernoulli),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub enum TableSampleMethod {
    Percent {
        #[parser(function = |e, _| e)]
        value: Expr,
        percent: Percent,
    },
    Rows {
        #[parser(function = |e, _| e)]
        value: Expr,
        rows: Rows,
    },
    Buckets {
        bucket: Bucket,
        numerator: IntegerLiteral,
        out_of: (Out, Of),
        denominator: IntegerLiteral,
    },
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub struct TableSampleRepeatable {
    pub repeatable: Repeatable,
    pub left: LeftParenthesis,
    pub seed: IntegerLiteral,
    pub right: RightParenthesis,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub enum TableModifier {
    Pivot(#[parser(function = |e, o| compose(e, o))] PivotClause),
    Unpivot(UnpivotClause),
    Watermark(#[parser(function = |e, o| boxed(compose(e, o)))] Box<WatermarkClause>),
}

/// `WATERMARK event_time [AS name] DELAY OF interval`: the event time of a streaming relation.
#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct WatermarkClause {
    pub watermark: Watermark,
    #[parser(function = |e, o| compose((e, watermark_ident(o)), o))]
    pub event_time: NamedExpr,
    pub delay: (Delay, Of),
    #[parser(function = |e, _| e)]
    pub threshold: Expr,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct PivotClause {
    pub pivot: Pivot,
    pub left: LeftParenthesis,
    #[parser(function = |e, o| sequence(compose((e, column_ident(o)), o), unit(o)))]
    pub aggregates: Sequence<NamedExpr, Comma>,
    pub r#for: For,
    pub columns: Either<Ident, IdentList>,
    pub r#in: In,
    #[parser(function = |e, o| compose(e, o))]
    pub values: NamedExprList,
    pub right: RightParenthesis,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub struct UnpivotClause {
    pub unpivot: Unpivot,
    pub nulls: Option<UnpivotNulls>,
    pub left: LeftParenthesis,
    pub columns: UnpivotColumns,
    pub right: RightParenthesis,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum UnpivotNulls {
    IncludeNulls(Include, Nulls),
    ExcludeNulls(Exclude, Nulls),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum UnpivotColumns {
    SingleValue {
        values: Ident,
        r#for: For,
        name: Ident,
        r#in: In,
        left: LeftParenthesis,
        #[expect(clippy::type_complexity)]
        columns: Sequence<(ObjectName, Option<(Option<As>, Ident)>), Comma>,
        right: RightParenthesis,
    },
    MultiValue {
        values: IdentList,
        r#for: For,
        name: Ident,
        r#in: In,
        left: LeftParenthesis,
        #[expect(clippy::type_complexity)]
        columns: Sequence<(UnpivotColumnSet, Option<(Option<As>, Ident)>), Comma>,
        right: RightParenthesis,
    },
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub struct UnpivotColumnSet {
    pub left: LeftParenthesis,
    pub names: Sequence<ObjectName, Comma>,
    pub right: RightParenthesis,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct TableFunction {
    pub name: ObjectName,
    pub left: LeftParenthesis,
    #[parser(function = |e, o| sequence(compose(e, o), unit(o)).or_not())]
    pub arguments: Option<Sequence<FunctionArgument, Comma>>,
    pub right: RightParenthesis,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "(Query, Expr, TableWithJoins)")]
pub struct TableJoin {
    // The join criteria must be absent for natural joins.
    // But we defer the enforcement of this to later stages of SQL analysis.
    pub natural: Option<Natural>,
    pub operator: Option<JoinOperator>,
    pub join: Join,
    pub lateral: Option<Lateral>,
    #[parser(function = |(q, e, t), o| compose((q, e, t), o))]
    pub other: TableFactor,
    #[parser(function = |(_, e, _), o| compose(e, o))]
    pub criteria: Option<JoinCriteria>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
pub enum JoinOperator {
    Inner(Inner),
    Cross(Cross),
    Outer(Outer),
    Semi(Semi),
    Anti(Anti),
    LeftOuter(Left, Outer),
    LeftSemi(Left, Semi),
    LeftAnti(Left, Anti),
    Left(Left),
    RightOuter(Right, Outer),
    RightSemi(Right, Semi),
    RightAnti(Right, Anti),
    Right(Right),
    FullOuter(Full, Outer),
    Full(Full),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub enum JoinCriteria {
    On(On, #[parser(function = |e, _| e)] Expr),
    Using(Using, IdentList),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct LateralViewClause {
    pub lateral_view: (Lateral, View),
    pub outer: Option<Outer>,
    pub function: ObjectName,
    pub left: LeftParenthesis,
    #[parser(function = |e, o| sequence(compose(e, o), unit(o)).or_not())]
    pub arguments: Option<Sequence<FunctionArgument, Comma>>,
    pub right: RightParenthesis,
    // FIXME: When both the table alias and the `AS` keyword are omitted,
    //   the column aliases cannot be parsed correctly.
    #[parser(function = |_, o| object_name(table_ident(o), o).or_not())]
    pub table: Option<ObjectName>,
    #[parser(function = |_, o| unit(o).then(sequence(column_ident(o), unit(o))).or_not())]
    pub columns: Option<(Option<As>, Sequence<Ident, Comma>)>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct WhereClause {
    pub r#where: Where,
    #[parser(function = |e, _| e)]
    pub condition: Expr,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct GroupByClause {
    pub group_by: (Group, By),
    #[parser(function = |e, o| sequence(compose(e, o), unit(o)))]
    pub expressions: Sequence<GroupingExpr, Comma>,
    #[parser(function = |e, o| compose(e, o).or_not())]
    pub modifier: Option<GroupByModifier>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub enum GroupByModifier {
    WithRollup(With, Rollup),
    WithCube(With, Cube),
    /// Hive's `GROUP BY a, b GROUPING SETS (...)`.
    GroupingSets(
        Grouping,
        Sets,
        LeftParenthesis,
        #[parser(function = |e, o| sequence(compose(e, o), unit(o)))] Sequence<GroupingSet, Comma>,
        RightParenthesis,
    ),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct HavingClause {
    pub having: Having,
    #[parser(function = |e, _| e)]
    pub condition: Expr,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct WindowClause {
    pub window: Window,
    #[parser(function = |e, o| sequence(compose(e, o), unit(o)))]
    pub items: Sequence<NamedWindow, Comma>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct NamedWindow {
    pub name: Ident,
    pub r#as: As,
    #[parser(function = |e, o| compose(e, o))]
    pub window: WindowSpec,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct OrderByClause {
    pub order_by: (Order, By),
    #[parser(function = |e, o| sequence(compose(e, o), unit(o)))]
    pub items: Sequence<OrderByExpr, Comma>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct SortByClause {
    pub sort_by: (Sort, By),
    #[parser(function = |e, o| sequence(compose(e, o), unit(o)))]
    pub items: Sequence<OrderByExpr, Comma>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct ClusterByClause {
    pub cluster_by: (Cluster, By),
    #[parser(function = |e, o| sequence(e, unit(o)))]
    pub items: Sequence<Expr, Comma>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct PartitionByClause {
    pub partition_by: (Partition, By),
    #[parser(function = |e, o| sequence(e, unit(o)))]
    pub items: Sequence<Expr, Comma>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct DistributeByClause {
    pub distribute_by: (Distribute, By),
    #[parser(function = |e, o| sequence(e, unit(o)))]
    pub items: Sequence<Expr, Comma>,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct LimitClause {
    pub limit: Limit,
    #[parser(function = |e, o| compose(e, o))]
    pub value: LimitValue,
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub enum LimitValue {
    All(All),
    Value(#[parser(function = |e, _| boxed(e))] Box<Expr>),
}

#[derive(Debug, Clone, TreeParser, TreeSyntax, TreeText)]
#[parser(dependency = "Expr")]
pub struct OffsetClause {
    pub offset: Offset,
    #[parser(function = |e, _| e)]
    pub value: Expr,
}
