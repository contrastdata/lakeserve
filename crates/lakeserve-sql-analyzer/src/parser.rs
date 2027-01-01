use std::marker::PhantomData;
use std::sync::LazyLock;

use chumsky::input::{Input, MappedInput};
use chumsky::span::SimpleSpan;
use chumsky::{Boxed, Parser};
use lakeserve_common::spec;
use lakeserve_common::stack::grow;
use lakeserve_sql_parser::ast::data_type::DataType;
use lakeserve_sql_parser::ast::expression::{Expr, IntervalLiteral, OrderByExpr};
use lakeserve_sql_parser::ast::identifier::{ObjectName, QualifiedWildcard};
use lakeserve_sql_parser::ast::query::NamedExpr;
use lakeserve_sql_parser::ast::statement::Statement;
use lakeserve_sql_parser::lexer::create_lexer;
use lakeserve_sql_parser::options::ParserOptions;
use lakeserve_sql_parser::parser::{
    create_data_type_parser, create_expression_parser, create_interval_literal_parser,
    create_named_expression_parser, create_object_name_parser, create_parser,
    create_qualified_wildcard_parser, create_sort_order_parser,
};
use lakeserve_sql_parser::token::{Punctuation, Token};

use crate::error::{SqlError, SqlResult};
use crate::expression::from_ast_expression;
use crate::literal::datetime::{
    DateValue, TimeValue, TimestampValue, create_date_parser, create_time_parser,
    create_timestamp_parser,
};
use crate::literal::interval::{IntervalValue, parse_unqualified_interval_string};
use crate::nesting::room_to_parse;

/// The tokens of an input as the parsers read them.
type Tokens<'a> = MappedInput<
    'a,
    Token<'a>,
    SimpleSpan,
    &'a [(Token<'a>, SimpleSpan)],
    fn(&'a (Token<'a>, SimpleSpan)) -> (&'a Token<'a>, &'a SimpleSpan),
>;

fn map_parser_input<'a>((t, s): &'a (Token<'a>, SimpleSpan)) -> (&'a Token<'a>, &'a SimpleSpan) {
    (t, s)
}

/// The options of every parser here: Spark's defaults.
static OPTIONS: LazyLock<ParserOptions> = LazyLock::new(ParserOptions::default);

// Every input is lexed and parsed first without error tracking (`chumsky::extra::Default`):
// collecting rich errors at each alternative costs several times the parse itself, and only a
// failed input needs them, so a failure is lexed or parsed again for its errors.
//
// Those first parsers are built once per thread and kept ([`Cached`]): building the grammar of a
// statement takes about twenty times as long as parsing `SELECT 1` with it, and a server parses
// each query's text on whichever of its threads runs the request.

/// A family of parsers, one for each lifetime of the input they read.
trait Family {
    type Of<'a>;
}

/// A parser of `F`, built for inputs that live for `'static` and lent for inputs of any lifetime,
/// as `chumsky::cache::Cache` does in chumsky's 1.0 alphas, which this version of chumsky lacks.
struct Cached<F: Family>(F::Of<'static>);

impl<F: Family> Cached<F> {
    fn get<'a>(&self) -> &F::Of<'a> {
        // SAFETY: each parser kept here is built by a function generic over the lifetime of its
        // input, from `OPTIONS`, which lives for `'static`, and from nothing else borrowed: the
        // function cannot tell which lifetime it was built for, so the parser is valid for any.
        // Lifetimes do not change the layout of a type. A parser holds no state between parses.
        unsafe { &*(&raw const self.0).cast::<F::Of<'a>>() }
    }
}

/// The lexer.
struct Lexer;

impl Family for Lexer {
    type Of<'a> = Boxed<'a, 'a, &'a str, Vec<(Token<'a>, SimpleSpan)>, chumsky::extra::Default>;
}

/// The parser of an `O` from tokens.
struct Grammar<O>(PhantomData<O>);

impl<O: 'static> Family for Grammar<O> {
    type Of<'a> = Boxed<'a, 'a, Tokens<'a>, O, chumsky::extra::Default>;
}

thread_local! {
    static LEXER: Cached<Lexer> =
        Cached(create_lexer::<_, chumsky::extra::Default>(&OPTIONS).boxed());
}

fn tokenize(input: &str) -> SqlResult<Vec<(Token<'_>, SimpleSpan)>> {
    if let Ok(tokens) = LEXER.with(|lexer| lexer.get().parse(input).into_result()) {
        return Ok(tokens);
    }
    let lexer = create_lexer::<_, chumsky::extra::Err<chumsky::error::Rich<_, _>>>(&OPTIONS);
    let tokens = lexer.parse(input).into_result();
    tokens.map_err(|errors| SqlError::syntax(input, errors))
}

macro_rules! parse {
    ($input:ident, $parser:ident, $output:ty $(,)?) => {{
        thread_local! {
            static GRAMMAR: Cached<Grammar<$output>> =
                Cached($parser::<_, chumsky::extra::Default>(&OPTIONS).boxed());
        }
        let length = $input.len();
        let tokens = tokenize($input)?;
        let input = || -> Tokens<'_> {
            tokens
                .as_slice()
                .map((length..length).into(), map_parser_input)
        };
        let room = room_to_parse(tokens.iter().map(|(token, _)| token))?;
        room.run(
            || match GRAMMAR.with(|grammar| grammar.get().parse(input()).into_result()) {
                Ok(output) => Ok(output),
                Err(_) => $parser::<_, chumsky::extra::Err<chumsky::error::Rich<_, _>>>(&OPTIONS)
                    .parse(input())
                    .into_result()
                    .map_err(|errors| SqlError::syntax($input, errors)),
            },
        )
    }};
}

macro_rules! parse_simple {
    ($input:ident, $parser:ident $(,)?) => {{
        match $parser::<chumsky::extra::Default>()
            .parse($input)
            .into_result()
        {
            Ok(output) => Ok(output),
            Err(_) => $parser::<chumsky::extra::Err<chumsky::error::Rich<_, _>>>()
                .parse($input)
                .into_result()
                .map_err(SqlError::parser),
        }
    }};
}

pub fn rewrite_positional_parameter_markers(s: &str) -> SqlResult<(String, usize)> {
    let tokens = tokenize(s)?;

    let mut output = String::with_capacity(s.len());
    let mut last = 0;
    let mut count = 0;
    for (token, span) in tokens {
        if matches!(token, Token::Punctuation(Punctuation::QuestionMark)) {
            count += 1;
            output.push_str(&s[last..span.start]);
            output.push('$');
            output.push_str(&count.to_string());
            last = span.end;
        }
    }
    output.push_str(&s[last..]);
    Ok((output, count))
}

pub fn parse_data_type(s: &str) -> SqlResult<DataType> {
    parse!(s, create_data_type_parser, DataType)
}

pub fn parse_expression(s: &str) -> SqlResult<Expr> {
    parse!(s, create_expression_parser, Expr)
}

pub fn parse_sort_order(s: &str) -> SqlResult<Vec<spec::SortOrder>> {
    parse!(s, create_sort_order_parser, Vec<OrderByExpr>)?
        .into_iter()
        .map(crate::expression::from_ast_order_by)
        .collect()
}

/// Ignores SQL comments and decodes string literals for native configuration settings.
pub fn parse_native_config_value(s: &str) -> SqlResult<String> {
    let tokens = tokenize(s)?;
    let mut value = String::with_capacity(s.len());
    let mut last = 0;
    for (token, span) in tokens {
        if matches!(
            token,
            Token::SingleLineComment { .. } | Token::MultiLineComment { .. }
        ) {
            value.push_str(&s[last..span.start]);
            last = span.end;
        }
    }
    value.push_str(&s[last..]);
    match parse_expression(&value).and_then(from_ast_expression) {
        Ok(spec::Expr::Literal(spec::Literal::Utf8 { value: Some(value) })) => Ok(value),
        _ => Ok(value.trim().to_string()),
    }
}

pub fn parse_statements(s: &str) -> SqlResult<Vec<Statement>> {
    parse!(s, create_parser, Vec<Statement>)
}

/// A statement of a script that [`split_statements`] split, as its text, and the words it names
/// outside strings and comments.
pub struct ScriptStatement {
    pub text: String,
    words: Vec<String>,
}

impl ScriptStatement {
    /// Whether the statement has `word` as a word of its own, in any case: a name or a keyword,
    /// but not text in a string, a quoted identifier or a comment.
    pub fn names(&self, word: &str) -> bool {
        self.words.iter().any(|w| w.eq_ignore_ascii_case(word))
    }
}

/// The statements of the script `s`, split at each `;` between tokens, as the parser lexes them,
/// so that a `;` in a string of any style or in a comment does not end one. Statements of only
/// spaces and comments are left out. A script that does not lex is one statement, for the parser
/// to tell what is wrong with it.
pub fn split_statements(s: &str) -> Vec<ScriptStatement> {
    let Ok(tokens) = tokenize(s) else {
        let text = s.trim().to_string();
        return if text.is_empty() {
            vec![]
        } else {
            vec![ScriptStatement {
                text,
                words: vec![],
            }]
        };
    };
    // The span of each statement, from the token after a `;` to the next `;` or the end, and
    // whether it holds more than spaces and comments.
    let mut statements = Vec::new();
    let mut current = ScriptStatement {
        text: String::new(),
        words: vec![],
    };
    let (mut start, mut substantial) = (0, false);
    let ends = tokens
        .iter()
        .map(|(token, span)| (Some(token), span.start, span.end))
        .chain(std::iter::once((None, s.len(), s.len())));
    for (token, at, after) in ends {
        match token {
            Some(Token::Punctuation(Punctuation::Semicolon)) | None => {
                if substantial {
                    current.text = s[start..at].trim().to_string();
                    statements.push(std::mem::replace(
                        &mut current,
                        ScriptStatement {
                            text: String::new(),
                            words: vec![],
                        },
                    ));
                } else {
                    current.words.clear();
                }
                (start, substantial) = (after, false);
            }
            Some(Token::Word { raw, .. }) => {
                current.words.push((*raw).to_string());
                substantial = true;
            }
            Some(token) if token.is_whitespace() => {}
            Some(_) => substantial = true,
        }
    }
    statements
}

/// Fails if `s` is not exactly one statement.
pub fn check_one_statement(s: &str) -> SqlResult<()> {
    let statement = parse_one_statement(s)?;
    // It may nest deeply, and dropping it recurses.
    grow(|| drop(statement));
    Ok(())
}

/// Parses a SQL string containing exactly one statement into an AST.
pub fn parse_one_statement(s: &str) -> SqlResult<Statement> {
    let mut plan = parse_statements(s)?;
    match (plan.pop(), plan.is_empty()) {
        (Some(x), true) => Ok(x),
        last => {
            grow(|| drop((last, plan)));
            Err(SqlError::invalid("expected one statement"))
        }
    }
}

pub fn parse_object_name(s: &str) -> SqlResult<ObjectName> {
    parse!(s, create_object_name_parser, ObjectName)
}

pub fn parse_qualified_wildcard(s: &str) -> SqlResult<QualifiedWildcard> {
    parse!(s, create_qualified_wildcard_parser, QualifiedWildcard)
}

pub fn parse_named_expression(s: &str) -> SqlResult<NamedExpr> {
    parse!(s, create_named_expression_parser, NamedExpr)
}

pub(crate) fn parse_interval_literal(s: &str) -> SqlResult<IntervalLiteral> {
    parse!(s, create_interval_literal_parser, IntervalLiteral)
}

pub fn parse_interval(s: &str) -> SqlResult<IntervalValue> {
    parse_unqualified_interval_string(s, false)
}

pub fn parse_date(s: &str) -> SqlResult<DateValue> {
    parse_simple!(s, create_date_parser)
}

pub fn parse_timestamp(s: &str) -> SqlResult<TimestampValue<'_>> {
    parse_simple!(s, create_timestamp_parser)
}

pub fn parse_time(s: &str) -> SqlResult<TimeValue> {
    parse_simple!(s, create_time_parser)
}

#[cfg(test)]
mod split_tests {
    use super::split_statements;

    fn texts(sql: &str) -> Vec<String> {
        split_statements(sql).into_iter().map(|s| s.text).collect()
    }

    #[test]
    fn scripts_split_at_semicolons_between_tokens() {
        assert_eq!(
            texts(
                "SELECT 'a;b', \"c;d\", `e;f` FROM t; -- one; two\nSELECT 1 /* ; */;\n\n;  -- end"
            ),
            vec![
                "SELECT 'a;b', \"c;d\", `e;f` FROM t",
                "-- one; two\nSELECT 1 /* ; */",
            ]
        );
        assert_eq!(
            texts(r"SELECT 'it\'s; fine'"),
            vec![r"SELECT 'it\'s; fine'"]
        );
        assert_eq!(
            texts("SELECT 'it''s; fine'; SELECT 3"),
            vec!["SELECT 'it''s; fine'", "SELECT 3"]
        );
        assert_eq!(
            texts("SELECT $x$ a; b $x$; SELECT r'c\\'; SELECT 2"),
            vec!["SELECT $x$ a; b $x$", r"SELECT r'c\'", "SELECT 2"]
        );
        assert_eq!(
            texts("SELECT 'unterminated; x"),
            vec!["SELECT 'unterminated; x"]
        );
        assert!(texts(" ; -- only a comment\n").is_empty());
    }

    #[test]
    fn statements_name_words_outside_strings_and_comments() {
        let statements = split_statements("SELECT * FROM STDIN; SELECT 'stdin' -- stdin\n");
        assert!(statements[0].names("stdin"));
        assert!(!statements[1].names("stdin"));
        assert!(!split_statements("SELECT * FROM my_stdin")[0].names("stdin"));
    }
}

#[cfg(test)]
mod tests {
    use lakeserve_sql_parser::ast::query::Query;
    use lakeserve_sql_parser::ast::statement::{DescribeItem, Statement};
    use lakeserve_sql_parser::tree::TreeText;

    use crate::error::SqlResult;
    use crate::parser::{parse_one_statement, parse_statements};

    #[test]
    fn test_parse() -> SqlResult<()> {
        let sql = "/* */ ; SELECT 1;;; SELECT 2";
        let tree = parse_statements(sql)?;
        assert!(matches!(
            tree.as_slice(),
            [
                Statement::Query(Query { .. }, _),
                Statement::Query(Query { .. }, _),
            ]
        ));
        Ok(())
    }

    /// The grammars a thread keeps parse inputs that live for less than they do, one after the
    /// other, on that thread and on others, and a failed parse still tells what is wrong.
    #[test]
    fn test_kept_grammars_parse_inputs_of_any_lifetime() -> SqlResult<()> {
        let texts = |sql: &str| -> SqlResult<String> {
            // An input that ends before the next parse, as a request's text does.
            let owned = sql.to_string();
            Ok(parse_one_statement(&owned)?.text())
        };
        let expected = [
            (
                "SELECT a FROM t WHERE b = 'x'",
                "SELECT a FROM t WHERE b = 'x' ",
            ),
            ("describe  t", "DESCRIBE t "),
            ("SELECT 1", "SELECT 1 "),
        ];
        let threads: Vec<_> = (0..4)
            .map(|_| {
                std::thread::spawn(move || -> SqlResult<()> {
                    for _ in 0..3 {
                        for (sql, text) in expected {
                            assert_eq!(texts(sql)?, text);
                        }
                        let error = parse_one_statement("SELECT FROM WHERE").map(|_| ());
                        assert!(
                            error
                                .as_ref()
                                .is_err_and(|e| e.to_string().contains("Syntax error")),
                            "{error:?}"
                        );
                    }
                    Ok(())
                })
            })
            .collect();
        for thread in threads {
            #[expect(clippy::unwrap_used)]
            thread.join().unwrap()?;
        }
        Ok(())
    }

    #[test]
    fn test_hint_requires_parameters_inside_parentheses() {
        for hint in ["REPARTITION", "COALESCE", "UNKNOWN_HINT"] {
            let sql = format!("SELECT /*+ {hint}() */ 1");
            assert!(parse_one_statement(&sql).is_err(), "{sql}");
        }
        assert!(parse_one_statement("SELECT /*+ REPARTITION */ 1").is_ok());
    }

    #[test]
    fn test_unparse() -> SqlResult<()> {
        let hint_sql = "SELECT /*+ REPARTITION ( 3 , id ) , COALESCE ( 2 ) */ id FROM t ";
        assert_eq!(parse_one_statement(hint_sql)?.text(), hint_sql);
        assert_eq!(
            parse_one_statement("/* */ SELECT 1+1")?.text(),
            "SELECT 1 + 1 "
        );
        assert_eq!(
            parse_one_statement("Select  2*3 +(4*5)AS a, b '\\x01', $1,? -- comment")?.text(),
            "SELECT 2 * 3 + ( 4 * 5 ) AS a , b '\\x01' , $1 , ? "
        );
        assert_eq!(
            parse_one_statement("SELECT foo(0), cast(1L as decimal(10, -1)) FROM a.b")?.text(),
            "SELECT foo ( 0 ) , CAST ( 1L AS DECIMAL ( 10 , -1 ) ) FROM a . b "
        );
        assert_eq!(
            parse_one_statement("SELECT U&\"a#2014b#+002014c\"   UESCAPE '#'")?.text(),
            "SELECT U&\"a#2014b#+002014c\" UESCAPE '#' "
        );
        assert_eq!(
            parse_one_statement("SET k=` a;b``c `")?.text(),
            "SET k = ` a;b``c ` "
        );
        Ok(())
    }

    #[test]
    fn test_unparse_quoted_identifiers() -> SqlResult<()> {
        use crate::statement::from_ast_statement;

        for (sql, expected) in [
            (
                "select `source rows`.`a.b` as `out-put`, 'it\\'s a string' as `select` \
                 from `db name`.`table``name` as `source rows`",
                "SELECT `source rows` . `a.b` AS `out-put` , 'it\\'s a string' AS `select` \
                 FROM `db name` . `table``name` AS `source rows` ",
            ),
            (
                "SELECT `part-key`,`part``key`,`select`,`123`,`café name` FROM `weird table`",
                "SELECT `part-key` , `part``key` , `select` , `123` , `café name` FROM `weird table` ",
            ),
            (
                "CREATE VIEW `saved view` AS SELECT `part key` AS `out.name`, \
                 'it\\'s a string' AS `quoted``literal` FROM `source table` WHERE `part key`>0",
                // A view keeps the text of its query.
                "CREATE VIEW `saved view` AS SELECT `part key` AS `out.name`, \
                 'it\\'s a string' AS `quoted``literal` FROM `source table` WHERE `part key`>0 ",
            ),
        ] {
            let statement = parse_one_statement(sql)?;
            let text = statement.text();
            assert_eq!(text, expected);
            assert_eq!(
                from_ast_statement(parse_one_statement(&text)?)?,
                from_ast_statement(statement)?,
                "{sql}"
            );
        }
        Ok(())
    }

    #[test]
    fn test_call_procedure() -> SqlResult<()> {
        let statement = parse_one_statement(
            "CALL spark_catalog.system.rollback_to_snapshot(table => 'events', snapshot_id => 42)",
        )?;
        assert!(matches!(statement, Statement::CallProcedure { .. }));
        assert_eq!(
            statement.text(),
            "CALL spark_catalog . system . rollback_to_snapshot ( table => 'events' , snapshot_id => 42 ) "
        );
        Ok(())
    }

    #[test]
    fn test_describe_table_and_query_disambiguation() -> SqlResult<()> {
        for sql in [
            "DESCRIBE t",
            "DESC default.t",
            "DESCRIBE TABLE t",
            "DESCRIBE table",
            "DESCRIBE table.t",
            "DESCRIBE TABLE table",
            "DESCRIBE TABLE table.t",
            "DESCRIBE EXTENDED t",
            "DESCRIBE TABLE FORMATTED t",
            "DESCRIBE FORMATTED t PARTITION (p = 1) c",
            "DESCRIBE formatted",
            "DESCRIBE TABLE formatted",
            "DESCRIBE TABLE formatted.t",
            "DESCRIBE TABLE formatted PARTITION (p = 1)",
            "DESCRIBE TABLE extended",
            "DESCRIBE TABLE extended.t",
            "DESCRIBE TABLE extended PARTITION (p = 1)",
            "DESCRIBE SELECT a",
            "DESCRIBE SELECT 1m",
            "DESCRIBE SELECT `1`",
            "DESCRIBE VALUES x",
            "DESCRIBE QUERY t",
            "DESCRIBE `query`",
        ] {
            assert!(
                matches!(
                    parse_one_statement(sql)?,
                    Statement::Describe {
                        item: DescribeItem::Table { .. },
                        ..
                    }
                ),
                "{sql}"
            );
        }
        for sql in [
            "DESCRIBE SELECT 1",
            "DESCRIBE SELECT 1L",
            "DESCRIBE SELECT 1.2",
            "DESCRIBE SELECT a FROM t",
            "DESCRIBE TABLE t ORDER BY a",
            "DESCRIBE VALUES (1)",
            "DESCRIBE VALUES 1",
            "DESCRIBE (SELECT 1)",
            "DESCRIBE WITH s AS (SELECT 1) SELECT * FROM s",
            "DESCRIBE QUERY SELECT a",
            "DESCRIBE QUERY SELECT a FROM t",
            "DESCRIBE QUERY TABLE t",
            "DESCRIBE QUERY WITH s AS (SELECT 1) SELECT * FROM s",
        ] {
            assert!(
                matches!(
                    parse_one_statement(sql)?,
                    Statement::Describe {
                        item: DescribeItem::Query { .. },
                        ..
                    }
                ),
                "{sql}"
            );
        }
        for sql in [
            "DESCRIBE SELECT a FROM",
            "DESCRIBE t c unexpected",
            "DESCRIBE QUERY SELECT 1 unexpected trailing",
        ] {
            assert!(parse_one_statement(sql).is_err(), "{sql}");
        }
        Ok(())
    }

    #[test]
    fn test_describe_statement_boundaries() -> SqlResult<()> {
        let statements = parse_statements(
            "DESCRIBE SELECT a /* table and column */; \
             DESCRIBE SELECT a FROM t /* query */; \
             EXPLAIN DESCRIBE SELECT a FROM t; SELECT 1",
        )?;
        assert!(matches!(
            statements.as_slice(),
            [
                Statement::Describe {
                    item: DescribeItem::Table { .. },
                    ..
                },
                Statement::Describe {
                    item: DescribeItem::Query { .. },
                    ..
                },
                Statement::Explain { .. },
                Statement::Query(..),
            ]
        ));
        assert!(matches!(
            parse_one_statement("EXPLAIN DESCRIBE SELECT a FROM t")?,
            Statement::Explain { statement, .. }
                if matches!(statement.as_ref(), Statement::Describe {
                    item: DescribeItem::Query { .. },
                    ..
                })
        ));
        Ok(())
    }

    #[test]
    fn test_insert_with_ctes() -> SqlResult<()> {
        let statement = parse_one_statement(
            "WITH s AS (SELECT 1 AS x) INSERT INTO t \
             WITH s AS (SELECT 2 AS x) SELECT x FROM s",
        )?;
        assert!(matches!(
            statement,
            Statement::InsertInto {
                with: Some(_),
                query: Query { with: Some(_), .. },
                ..
            }
        ));
        for sql in [
            "WITH s AS (SELECT 1 AS x) INSERT OVERWRITE TABLE t (x) SELECT x FROM s",
            "WITH s AS (SELECT 1 AS x) INSERT INTO t BY NAME SELECT x FROM s",
            "WITH s AS (SELECT 1 AS x) INSERT INTO t PARTITION (p = 1) SELECT x FROM s",
        ] {
            assert!(
                matches!(
                    parse_one_statement(sql)?,
                    Statement::InsertInto { with: Some(_), .. }
                ),
                "{sql}"
            );
        }
        for sql in [
            "WITH s AS (SELECT 1 AS x) INSERT INTO t REPLACE WHERE x = 1 SELECT x FROM s",
            "WITH s AS (SELECT 1 AS x) INSERT INTO t BY NAME REPLACE WHERE x = 1 SELECT x FROM s",
        ] {
            assert!(
                matches!(
                    parse_one_statement(sql)?,
                    Statement::InsertIntoAndReplace { with: Some(_), .. }
                ),
                "{sql}"
            );
        }
        assert!(matches!(
            parse_one_statement(
                "WITH s AS (SELECT 1 AS x) INSERT OVERWRITE DIRECTORY '/tmp/t' USING parquet SELECT x FROM s"
            )?,
            Statement::InsertOverwriteDirectory { with: Some(_), .. }
        ));
        Ok(())
    }

    #[test]
    fn test_create_temporary_table_is_rejected() -> SqlResult<()> {
        use crate::statement::from_ast_statement;

        const AS_QUERY: &str = "invalid argument: [_LEGACY_ERROR_TEMP_0035] Operation not allowed: \
            CREATE TEMPORARY TABLE ... AS ..., use CREATE TEMPORARY VIEW instead.";
        const IF_NOT_EXISTS: &str = "invalid argument: [INVALID_STATEMENT_OR_CLAUSE] The statement \
            or clause: CREATE TEMPORARY TABLE ... IF NOT EXISTS is not valid.";
        const NO_PROVIDER: &str = "invalid argument: CREATE TEMPORARY TABLE without a provider \
            is not allowed, use CREATE TEMPORARY VIEW instead";
        for (sql, expected) in [
            ("CREATE TEMPORARY TABLE t (a INT)", NO_PROVIDER),
            ("CREATE TEMP TABLE t (a INT)", NO_PROVIDER),
            (
                "CREATE TEMPORARY TABLE IF NOT EXISTS t (a INT)",
                IF_NOT_EXISTS,
            ),
            ("CREATE OR REPLACE TEMPORARY TABLE t (a INT)", NO_PROVIDER),
            (
                "CREATE TEMPORARY EXTERNAL TABLE t (a INT) LOCATION '/tmp/t'",
                NO_PROVIDER,
            ),
            ("CREATE TEMPORARY TABLE t LIKE s", NO_PROVIDER),
            ("CREATE TEMPORARY TABLE t AS SELECT 1 AS a", AS_QUERY),
            (
                "CREATE TEMP TABLE t USING parquet AS SELECT 1 AS a",
                AS_QUERY,
            ),
            (
                "CREATE OR REPLACE TEMPORARY TABLE t USING parquet AS SELECT 1 AS a",
                AS_QUERY,
            ),
        ] {
            let error = from_ast_statement(parse_one_statement(sql)?)
                .err()
                .map(|e| e.to_string());
            assert_eq!(error.as_deref(), Some(expected), "{sql}");
        }
        Ok(())
    }

    #[test]
    fn test_create_table_without_temporary() -> SqlResult<()> {
        use lakeserve_common::spec;

        use crate::statement::from_ast_statement;

        for sql in [
            "CREATE TABLE t (a INT)",
            "CREATE TABLE IF NOT EXISTS t (a INT) USING parquet",
            "CREATE OR REPLACE TABLE t (a INT) USING parquet OPTIONS (path '/tmp/t')",
            "CREATE EXTERNAL TABLE t (a INT) USING parquet LOCATION '/tmp/t'",
            "REPLACE TABLE t (a INT) USING parquet",
        ] {
            assert!(
                matches!(
                    from_ast_statement(parse_one_statement(sql)?)?,
                    spec::Plan::Command(spec::CommandPlan {
                        node: spec::CommandNode::CreateTable { .. },
                        ..
                    })
                ),
                "{sql}"
            );
        }
        for sql in [
            "CREATE TABLE t AS SELECT 1 AS a",
            "CREATE OR REPLACE TABLE t USING parquet AS SELECT 1 AS a",
            "REPLACE TABLE t USING parquet AS SELECT 1 AS a",
        ] {
            assert!(
                matches!(
                    from_ast_statement(parse_one_statement(sql)?)?,
                    spec::Plan::Command(spec::CommandPlan {
                        node: spec::CommandNode::CreateTableAsSelect { .. },
                        ..
                    })
                ),
                "{sql}"
            );
        }
        Ok(())
    }

    #[test]
    fn test_the_key_of_a_setting_has_colons() -> SqlResult<()> {
        use crate::statement::from_ast_statement;

        for (sql, key, value) in [
            ("SET hiveconf:some.var = 5", "hiveconf:some.var", Some("5")),
            ("SET a:b:c", "a:b:c", None),
        ] {
            let statement = from_ast_statement(parse_one_statement(sql)?)?;
            let text = format!("{statement:?}");
            assert!(text.contains(key), "{text}");
            assert!(value.is_none_or(|value| text.contains(value)), "{text}");
        }
        Ok(())
    }

    #[test]
    fn test_drop_database_restrict() -> SqlResult<()> {
        use lakeserve_common::spec;

        use crate::statement::from_ast_statement;

        for (sql, cascade) in [
            ("DROP DATABASE d", false),
            ("DROP DATABASE d RESTRICT", false),
            ("DROP SCHEMA IF EXISTS d RESTRICT", false),
            ("DROP DATABASE d CASCADE", true),
        ] {
            assert!(
                matches!(
                    from_ast_statement(parse_one_statement(sql)?)?,
                    spec::Plan::Command(spec::CommandPlan {
                        node: spec::CommandNode::DropDatabase { cascade: c, .. },
                        ..
                    }) if c == cascade
                ),
                "{sql}"
            );
        }
        Ok(())
    }

    /// The values are Spark 4.1's for the same text.
    #[test]
    fn test_a_quote_written_twice_in_a_string_is_one_quote() -> SqlResult<()> {
        use lakeserve_common::spec;

        use crate::expression::from_ast_expression;
        use crate::parser::parse_expression;

        for (sql, text) in [
            ("'it''s'", "it's"),
            ("\"a\"\"b\"", "a\"b"),
            ("'a''''b'", "a''b"),
            ("''''", "'"),
            ("''", ""),
            ("'' ''", ""),
            ("'''a'", "'a"),
            ("'a'''", "a'"),
            ("'''a'''", "'a'"),
            // The other quote character is an ordinary character, written twice or not.
            ("'a\"\"b'", "a\"\"b"),
            ("\"a''b\"", "a''b"),
            // A backslash escapes a quote as before, beside a quote written twice.
            ("'a\\'b''c'", "a'b'c"),
            ("'a\\\\''b'", "a\\'b"),
            ("'\\'''' ", "''"),
            // Strings apart are still one string.
            ("'a' 'b'", "ab"),
            ("'a'\n'b'", "ab"),
            ("'a''b' 'c'", "a'bc"),
            ("'a''' 'b'", "a'b"),
            ("'a' \"b\"", "ab"),
            ("'a'\"b\"", "ab"),
            ("'It''s' 'a' '''b'", "It'sa'b"),
            // A raw string ends at its first quote, so the next quote begins another string.
            ("r'a''b'", "ab"),
            ("r\"a\"\"b\"", "ab"),
        ] {
            let value = from_ast_expression(parse_expression(sql)?)?;
            assert!(
                matches!(
                    &value,
                    spec::Expr::Literal(spec::Literal::Utf8 { value: Some(v) }) if v == text
                ),
                "{sql}: {value:?}"
            );
        }
        // A quote written twice that nothing closes, and a string after another kind of literal.
        for sql in ["'''", "X'0A' ''", "DATE '2020-01-01' ''"] {
            assert!(
                parse_expression(sql).and_then(from_ast_expression).is_err(),
                "{sql}"
            );
        }
        Ok(())
    }

    #[test]
    fn test_a_name_before_a_string_is_a_typed_literal() -> SqlResult<()> {
        use lakeserve_common::spec;

        use crate::expression::from_ast_expression;
        use crate::parser::parse_expression;

        for sql in ["X'0A'", "X '0A'", "x\t'0a'"] {
            assert!(
                matches!(
                    from_ast_expression(parse_expression(sql)?)?,
                    spec::Expr::Literal(spec::Literal::Binary { value: Some(v) }) if v == [10]
                ),
                "{sql}"
            );
        }
        for (sql, text) in [
            ("R'a\\n'", "a\\n"),
            ("r\"a\\n\"", "a\\n"),
            ("'a' 'b'", "ab"),
        ] {
            assert!(
                matches!(
                    from_ast_expression(parse_expression(sql)?)?,
                    spec::Expr::Literal(spec::Literal::Utf8 { value: Some(v) }) if v == text
                ),
                "{sql}"
            );
        }
        for (sql, name) in [
            ("a 'x'", "A"),
            ("a'x'", "A"),
            ("N'x'", "N"),
            ("e 'x'", "E"),
            ("r 'x'", "R"),
            ("geo '(1,2)'", "GEO"),
            ("`x` '0A'", "X"),
            ("`a b` 'x'", "A B"),
        ] {
            let error = parse_expression(sql)
                .and_then(from_ast_expression)
                .err()
                .map(|e| e.to_string());
            let expected = format!(
                "invalid argument: [UNSUPPORTED_TYPED_LITERAL] Literals of the type \"{name}\" \
                 are not supported. Supported types are \"DATE\", \"TIMESTAMP_NTZ\", \
                 \"TIMESTAMP_LTZ\", \"TIMESTAMP\", \"INTERVAL\", \"X\", \"TIME\"."
            );
            assert_eq!(error, Some(expected), "{sql}");
        }
        let error = parse_expression("X'0G'")
            .and_then(from_ast_expression)
            .err()
            .map(|e| e.to_string());
        assert_eq!(
            error.as_deref(),
            Some(
                "invalid argument: [INVALID_TYPED_LITERAL] The value of the typed literal \"X\" \
                 is invalid: '0G'."
            )
        );
        assert!(parse_expression("'a' X'0B'").is_err());
        Ok(())
    }

    #[test]
    fn test_a_name_before_a_string_in_a_statement() -> SqlResult<()> {
        use lakeserve_common::spec;

        use crate::parser::parse_named_expression;
        use crate::query::from_ast_named_expression;
        use crate::statement::from_ast_statement;

        let pair = |k: &str, v: &str| (k.to_string(), v.to_string());
        let statement = from_ast_statement(parse_one_statement(
            "CREATE TABLE t (a INT) USING parquet OPTIONS (k 'v', a.b'c') TBLPROPERTIES (p 'q')",
        )?)?;
        assert!(matches!(
            statement,
            spec::Plan::Command(spec::CommandPlan {
                node: spec::CommandNode::CreateTable { definition, .. },
                ..
            }) if definition.options.contains(&pair("k", "v"))
                && definition.options.contains(&pair("a.b", "c"))
                && definition.properties.contains(&pair("p", "q"))
        ));
        assert!(matches!(
            from_ast_statement(parse_one_statement("SHOW TABLES IN d 'p*'")?)?,
            spec::Plan::Command(spec::CommandPlan {
                node: spec::CommandNode::ShowTables { pattern: Some(p), .. },
                ..
            }) if p == "p*"
        ));
        for (sql, alias) in [("1 a", "a"), ("'x' y", "y"), ("X'0A' b", "b")] {
            assert!(
                matches!(
                    from_ast_named_expression(parse_named_expression(sql)?)?,
                    spec::Expr::Alias { name, .. } if name == [spec::Identifier::from(alias)]
                ),
                "{sql}"
            );
        }
        for sql in ["SELECT a 'x' FROM t", "SELECT * FROM t WHERE a 'x'"] {
            let error = from_ast_statement(parse_one_statement(sql)?)
                .err()
                .map(|e| e.to_string());
            assert!(
                error
                    .as_deref()
                    .is_some_and(|e| e.contains("[UNSUPPORTED_TYPED_LITERAL]")),
                "{sql}"
            );
        }
        Ok(())
    }
}
