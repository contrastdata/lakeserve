//! The PostgreSQL syntax that clients and ORMs send, rewritten into the Spark SQL that Lakeserve
//! parses. The rewrite is token by token and leaves everything else as written:
//!
//! - `"ident"` becomes `` `ident` ``, and the schema `public` the session's database.
//! - Strings in any of PostgreSQL's quotes become Spark strings of the same value.
//! - `x::type` keeps Spark's `::` with the type named as Spark names it.
//! - `$n` becomes the bound value as a literal of its type.
//! - `~`, `~*`, `!~` and `!~*` become `RLIKE`; `EXTRACT(EPOCH FROM x)`, `ARRAY[...]` and a few
//!   functions become their Spark equivalents.
//! - Column types in `CREATE TABLE` and `ALTER TABLE` become Iceberg's, and constraints that
//!   Lakeserve cannot enforce are dropped with a notice.
//!
//! What has no equivalent fails with `feature_not_supported`: `RETURNING`, `ON CONFLICT`, row
//! locks, temporary tables and the like.

use std::collections::HashMap;

use crate::error::PgError;
use crate::lexer::{Kind, Token, significant, tokenize};
use crate::types::{oid, spark_string};

/// A statement rewritten into Spark SQL, with notices for the client about what changed.
#[derive(Debug)]
pub(crate) struct Translation {
    pub sql: String,
    pub notices: Vec<PgError>,
}

/// What `$n` becomes in a translated statement.
pub(crate) trait Params: Sync {
    fn literal(&self, n: usize) -> Result<String, PgError>;
}

/// The error of a statement that names a parameter it was not given.
fn no_parameter(n: usize) -> PgError {
    PgError::new(
        crate::error::code::UNDEFINED_PARAMETER,
        format!("there is no parameter ${n}"),
    )
}

/// No parameters: a statement that names one fails.
#[cfg(test)]
pub(crate) struct NoParams;

#[cfg(test)]
impl Params for NoParams {
    fn literal(&self, n: usize) -> Result<String, PgError> {
        Err(no_parameter(n))
    }
}

impl Params for Vec<String> {
    fn literal(&self, n: usize) -> Result<String, PgError> {
        n.checked_sub(1)
            .and_then(|i| self.get(i))
            .cloned()
            .ok_or_else(|| no_parameter(n))
    }
}

/// `name` as a Spark identifier in backticks.
pub(crate) fn quote_identifier(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

/// The Spark type of a PostgreSQL type written as `tokens` (significant tokens from the type's
/// first word), with how many tokens it takes and its PostgreSQL type, if it is one that
/// PostgreSQL clients write; `None` if the first token names no PostgreSQL type, as Spark's own
/// type names do not, which then pass through as written.
pub(crate) fn map_type(tokens: &[Token<'_>]) -> Option<(String, usize, u32)> {
    let mut i = 0;
    // A type of the catalog's schema.
    if tokens.len() > 2 && tokens[0].is("pg_catalog") && tokens[1].kind == Kind::Period {
        i = 2;
    }
    let first = tokens.get(i)?;
    let name = match first.kind {
        Kind::Word => first.text.to_ascii_lowercase(),
        Kind::QuotedIdent => first.value().into_owned(),
        _ => return None,
    };
    let word = |j: usize, w: &str| tokens.get(j).is_some_and(|t| t.is(w));
    i += 1;
    let (spark, oid): (String, u32) = match name.as_str() {
        "smallint" | "int2" | "smallserial" | "serial2" => ("SMALLINT".into(), oid::INT2),
        "integer" | "int" | "int4" | "serial" | "serial4" => ("INT".into(), oid::INT4),
        "bigint" | "int8" | "bigserial" | "serial8" => ("BIGINT".into(), oid::INT8),
        "real" | "float4" => ("FLOAT".into(), oid::FLOAT4),
        "float8" => ("DOUBLE".into(), oid::FLOAT8),
        "double" if word(i, "precision") => {
            i += 1;
            ("DOUBLE".into(), oid::FLOAT8)
        }
        "float" => {
            let (args, used) = type_arguments(&tokens[i..]);
            i += used;
            match args.first() {
                Some(p) if *p <= 24 => ("FLOAT".into(), oid::FLOAT4),
                _ => ("DOUBLE".into(), oid::FLOAT8),
            }
        }
        "numeric" | "decimal" => {
            let (args, used) = type_arguments(&tokens[i..]);
            i += used;
            let spark = match args.as_slice() {
                [p] => format!("DECIMAL({},0)", p.min(&38)),
                [p, s] => format!("DECIMAL({},{})", p.min(&38), s.min(&38)),
                _ => "DECIMAL(38,18)".into(),
            };
            (spark, oid::NUMERIC)
        }
        "money" => ("DECIMAL(19,2)".into(), oid::NUMERIC),
        "boolean" | "bool" => ("BOOLEAN".into(), oid::BOOL),
        "text" | "citext" | "name" | "bpchar" | "xml" | "inet" | "cidr" | "macaddr"
        | "regclass" | "regtype" | "regproc" | "regnamespace" => ("STRING".into(), oid::TEXT),
        "varchar" | "char" | "character" | "nchar" => {
            if word(i, "varying") {
                i += 1;
            }
            let (_, used) = type_arguments(&tokens[i..]);
            i += used;
            ("STRING".into(), oid::VARCHAR)
        }
        "uuid" => ("STRING".into(), oid::UUID),
        "json" => ("STRING".into(), oid::JSON),
        "jsonb" => ("STRING".into(), oid::JSONB),
        "bytea" => ("BINARY".into(), oid::BYTEA),
        "oid" => ("BIGINT".into(), oid::OID),
        "date" => ("DATE".into(), oid::DATE),
        "time" | "timestamp" | "timestamptz" | "timetz" => {
            let (_, used) = type_arguments(&tokens[i..]);
            i += used;
            let mut zoned = name.ends_with("tz");
            if word(i, "with") && word(i + 1, "time") && word(i + 2, "zone") {
                zoned = true;
                i += 3;
            } else if word(i, "without") && word(i + 1, "time") && word(i + 2, "zone") {
                i += 3;
            }
            match (name.starts_with("timestamp"), zoned) {
                (true, true) => ("TIMESTAMP".into(), oid::TIMESTAMPTZ),
                (true, false) => ("TIMESTAMP_NTZ".into(), oid::TIMESTAMP),
                (false, false) => ("TIME".into(), oid::TIME),
                // Spark has no time with a time zone; its time is the nearest.
                (false, true) => ("TIME".into(), oid::TIME),
            }
        }
        "interval" => ("INTERVAL DAY TO SECOND".into(), oid::INTERVAL),
        _ => return None,
    };
    // `type[]`, `type[n]` or `type ARRAY`.
    let mut spark = spark;
    let mut oid = oid;
    loop {
        if tokens.get(i).is_some_and(|t| t.kind == Kind::LeftBracket) {
            let close = tokens[i..]
                .iter()
                .position(|t| t.kind == Kind::RightBracket)?;
            i += close + 1;
        } else if word(i, "array") {
            i += 1;
        } else {
            break;
        }
        spark = format!("ARRAY<{spark}>");
        oid = crate::types::type_info(oid).map_or(oid::TEXT_ARRAY, |t| {
            if t.array != 0 {
                t.array
            } else {
                oid::TEXT_ARRAY
            }
        });
    }
    Some((spark, i, oid))
}

/// The numbers of a type's `(p, s)`, if it has them, and how many tokens they take.
fn type_arguments(tokens: &[Token<'_>]) -> (Vec<u32>, usize) {
    if tokens.first().is_none_or(|t| t.kind != Kind::LeftParen) {
        return (vec![], 0);
    }
    let mut args = Vec::new();
    for (j, token) in tokens.iter().enumerate().skip(1) {
        match token.kind {
            Kind::Number => args.push(token.text.parse().unwrap_or(0)),
            Kind::Comma => {}
            Kind::RightParen => return (args, j + 1),
            _ => return (vec![], 0),
        }
    }
    (vec![], 0)
}

/// The keyword of a statement's first token, in lower case.
pub(crate) fn first_keyword(sql: &str) -> String {
    significant(sql)
        .ok()
        .and_then(|tokens| {
            tokens
                .first()
                .filter(|t| t.kind == Kind::Word)
                .map(|t| t.text.to_ascii_lowercase())
        })
        .unwrap_or_default()
}

/// Whether `sql` returns rows: a query, or a command that lists something.
pub(crate) fn returns_rows(sql: &str) -> bool {
    matches!(
        first_keyword(sql).as_str(),
        "select"
            | "with"
            | "values"
            | "table"
            | "from"
            | "show"
            | "describe"
            | "desc"
            | "explain"
            | "list"
    )
}

/// Whether Lakeserve can tell the rows of `sql` without running it: a query, as opposed to a
/// command that lists something.
pub(crate) fn is_query(sql: &str) -> bool {
    matches!(
        first_keyword(sql).as_str(),
        "select" | "with" | "values" | "table" | "from"
    )
}

/// The tag of a `CommandComplete` for `sql`, which affected or returned `rows` rows.
pub(crate) fn command_tag(sql: &str, rows: u64) -> String {
    let tokens = significant(sql).unwrap_or_default();
    let words: Vec<String> = tokens
        .iter()
        .take_while(|t| t.kind == Kind::Word)
        .take(6)
        .map(|t| t.text.to_ascii_uppercase())
        .collect();
    let first = words.first().map(String::as_str).unwrap_or("");
    match first {
        "SELECT" | "WITH" | "VALUES" | "TABLE" | "FROM" | "SHOW" | "DESCRIBE" | "DESC"
        | "EXPLAIN" | "LIST" => {
            if first == "SHOW" && tokens.len() == 2 {
                "SHOW".into()
            } else {
                format!("SELECT {rows}")
            }
        }
        "INSERT" => format!("INSERT 0 {rows}"),
        "UPDATE" | "DELETE" | "MERGE" | "COPY" => format!("{first} {rows}"),
        "CREATE" | "DROP" | "ALTER" | "TRUNCATE" => {
            // `CREATE OR REPLACE VIEW` is `CREATE VIEW`; `CREATE TABLE` stays two words.
            let object = words
                .iter()
                .skip(1)
                .find(|w| {
                    !matches!(
                        w.as_str(),
                        "OR" | "REPLACE"
                            | "TEMP"
                            | "TEMPORARY"
                            | "GLOBAL"
                            | "UNLOGGED"
                            | "EXTERNAL"
                    )
                })
                .map(String::as_str);
            match (first, object) {
                ("TRUNCATE", _) => "TRUNCATE TABLE".into(),
                (_, Some("DATABASE" | "NAMESPACE")) => format!("{first} SCHEMA"),
                (_, Some(object)) => format!("{first} {object}"),
                (_, None) => first.into(),
            }
        }
        "USE" | "SET" | "RESET" => "SET".into(),
        "" => "OK".into(),
        other => other.into(),
    }
}

/// `x = ANY(array)` or `x <> ALL(array)`, which Spark writes `[NOT] array_contains(array, x)`:
/// the indexes of the operator and of the parentheses around the array.
#[derive(Clone, Debug)]
struct Membership {
    operator: usize,
    open: usize,
    close: usize,
    negated: bool,
}

/// The `ANY` and `ALL` comparisons with an array in `tokens`, by the index of their left
/// operand's first token. A comparison with a subquery is left as written.
fn array_memberships(tokens: &[Token<'_>]) -> Result<HashMap<usize, Membership>, PgError> {
    let mut memberships = HashMap::new();
    for (j, token) in tokens.iter().enumerate() {
        if !(token.is("any") || token.is("all") || token.is("some")) || j == 0 {
            continue;
        }
        let operator = j - 1;
        if tokens[operator].kind != Kind::Operator
            || tokens.get(j + 1).is_none_or(|t| t.kind != Kind::LeftParen)
            || tokens
                .get(j + 2)
                .is_some_and(|t| t.is("select") || t.is("with"))
        {
            continue;
        }
        let negated = match (token.is("all"), tokens[operator].text) {
            (false, "=") => false,
            (true, "<>" | "!=") => true,
            (_, op) => {
                return Err(PgError::unsupported(format!(
                    "{op} {} with an array is not supported by Lakeserve",
                    token.text.to_ascii_uppercase()
                ))
                .with_hint("use = ANY(array) or <> ALL(array)"));
            }
        };
        let close = matching(tokens, j + 1)
            .ok_or_else(|| PgError::syntax("unbalanced parentheses after ANY or ALL"))?;
        let operand_error = || {
            PgError::unsupported(format!(
                "the left operand of {} {}(array) must be a column, parameter, literal or function call in Lakeserve",
                tokens[operator].text,
                token.text.to_ascii_uppercase()
            ))
            .with_hint("put an expression in parentheses: (a + b) = ANY(array)")
        };
        let start = operand_start(tokens, operator).ok_or_else(operand_error)?;
        if start > 0 && !ends_before_operand(&tokens[start - 1]) {
            return Err(operand_error());
        }
        memberships.insert(
            start,
            Membership {
                operator,
                open: j + 1,
                close,
                negated,
            },
        );
    }
    Ok(memberships)
}

/// The index of the first token of the simple operand that ends before `end`: a column, a
/// parameter, a literal or a function call, qualified or cast.
fn operand_start(tokens: &[Token<'_>], end: usize) -> Option<usize> {
    let mut k = end.checked_sub(1)?;
    loop {
        let token = &tokens[k];
        match token.kind {
            Kind::RightParen | Kind::RightBracket => {
                let mut depth = 0i32;
                let mut open = k;
                loop {
                    match tokens[open].kind {
                        Kind::RightParen | Kind::RightBracket => depth += 1,
                        Kind::LeftParen | Kind::LeftBracket => {
                            depth -= 1;
                            if depth == 0 {
                                break;
                            }
                        }
                        _ => {}
                    }
                    open = open.checked_sub(1)?;
                }
                k = open;
                if k > 0 && tokens[k - 1].is_identifier() && !is_keyword(&tokens[k - 1]) {
                    k -= 1;
                }
            }
            Kind::Word | Kind::QuotedIdent | Kind::BacktickIdent if is_keyword(token) => {
                return None;
            }
            Kind::Word
            | Kind::QuotedIdent
            | Kind::BacktickIdent
            | Kind::Param
            | Kind::Number
            | Kind::String => {}
            _ => return None,
        }
        match k.checked_sub(1).map(|p| tokens[p].kind) {
            Some(Kind::Period) if k >= 2 => k -= 2,
            Some(Kind::DoubleColon) if k >= 2 => k -= 2,
            _ => return Some(k),
        }
    }
}

/// The index of the token that closes the parenthesis or bracket at `open` in `tokens`.
fn matching(tokens: &[Token<'_>], open: usize) -> Option<usize> {
    let mut depth = 0i32;
    for (j, token) in tokens.iter().enumerate().skip(open) {
        match token.kind {
            Kind::LeftParen | Kind::LeftBracket => depth += 1,
            Kind::RightParen | Kind::RightBracket => {
                depth -= 1;
                if depth == 0 {
                    return Some(j);
                }
            }
            _ => {}
        }
    }
    None
}

/// Rewrites one statement into Spark SQL, with `params` for its parameters and `database` for
/// the schema `public`.
pub(crate) fn translate(
    sql: &str,
    params: &dyn Params,
    database: &str,
) -> Result<Translation, PgError> {
    translate_with_casts(sql, params, database, &HashMap::new())
}

/// [`translate`], casting the string literal at each significant token index in `casts` to
/// its Spark type.
pub(crate) fn translate_with_casts(
    sql: &str,
    params: &dyn Params,
    database: &str,
    casts: &HashMap<usize, String>,
) -> Result<Translation, PgError> {
    translate_within(sql, params, database, casts, MAX_TRANSLATED_BYTES)
}

/// [`translate_with_casts`], failing if the translation would be longer than `limit` bytes.
fn translate_within(
    sql: &str,
    params: &dyn Params,
    database: &str,
    casts: &HashMap<usize, String>,
    limit: usize,
) -> Result<Translation, PgError> {
    let all = tokenize(sql)?;
    // What precedes each significant token: its space, with comments as a space, since
    // PostgreSQL's comments nest and Spark's do not.
    let mut gaps = Vec::new();
    let mut gap = String::new();
    let mut tokens = Vec::new();
    for token in all {
        match token.kind {
            Kind::Space => gap.push_str(token.text),
            Kind::Comment => gap.push(' '),
            _ => {
                gaps.push(std::mem::take(&mut gap));
                tokens.push(token);
            }
        }
    }
    let mut notices = Vec::new();
    let closes = closing_tokens(&tokens)?;
    reject_unsupported(&tokens)?;
    let ddl = DdlRewrite::of(&tokens, &mut notices)?;
    let memberships = array_memberships(&tokens)?;
    let relations = relation_positions(&tokens);
    let mut writer = Writer {
        tokens: &tokens,
        gaps: &gaps,
        params,
        database,
        out: String::with_capacity(sql.len() + 16),
        ddl: &ddl,
        casts,
        memberships: &memberships,
        closes: &closes,
        relations: &relations,
        depth: 0,
        limit,
        operand: None,
        skip_gap: false,
    };
    writer.write(0, tokens.len(), false)?;
    Ok(Translation {
        sql: writer.out.trim().to_string(),
        notices,
    })
}

/// How deeply parentheses, brackets and the rewrites within them may nest in a statement:
/// deeper nesting would exhaust the stack of what translates and parses it.
const MAX_NESTING: usize = 256;

/// The longest that a statement may be once translated, with its parameters' literals.
const MAX_TRANSLATED_BYTES: usize = 256 << 20;

fn too_long(limit: usize) -> PgError {
    PgError::new(
        "54000",
        format!("statement is too long: translated with its parameters it exceeds {limit} bytes"),
    )
}

fn too_complex() -> PgError {
    PgError::new(
        "54001",
        format!("statement is too complex: it nests more than {MAX_NESTING} levels deep"),
    )
}

/// The index of the token that closes each `(` and `[`, by the index of the token that opens
/// it, found in one pass; `usize::MAX` for other tokens and for what does not close.
fn closing_tokens(tokens: &[Token<'_>]) -> Result<Vec<usize>, PgError> {
    let mut closes = vec![usize::MAX; tokens.len()];
    let mut open = Vec::new();
    for (j, token) in tokens.iter().enumerate() {
        match token.kind {
            Kind::LeftParen | Kind::LeftBracket => {
                open.push(j);
                if open.len() > MAX_NESTING {
                    return Err(too_complex());
                }
            }
            Kind::RightParen | Kind::RightBracket => {
                if let Some(start) = open.pop() {
                    closes[start] = j;
                }
            }
            _ => {}
        }
    }
    Ok(closes)
}

/// Whether each token starts the name of a relation: after `FROM`, `JOIN`, `INTO`, `TABLE`
/// and the like, or after a comma in a `FROM` list. Only there does `public.x` name a table in
/// the schema `public`; elsewhere `public` may be a table's alias.
fn relation_positions(tokens: &[Token<'_>]) -> Vec<bool> {
    let mut relations = vec![false; tokens.len()];
    // Whether each level of parentheses is in a `FROM` list.
    let mut from = vec![false];
    for (j, token) in tokens.iter().enumerate() {
        if let Some(previous) = j.checked_sub(1).map(|p| &tokens[p]) {
            let in_from = from.last().copied().unwrap_or(false);
            relations[j] = (previous.kind == Kind::Comma && in_from)
                || [
                    "from",
                    "join",
                    "into",
                    "update",
                    "table",
                    "only",
                    "view",
                    "exists",
                    "truncate",
                    "describe",
                    "desc",
                    "references",
                    "using",
                ]
                .iter()
                .any(|w| previous.is(w));
        }
        match token.kind {
            Kind::LeftParen | Kind::LeftBracket => from.push(false),
            Kind::RightParen | Kind::RightBracket => {
                if from.len() > 1 {
                    from.pop();
                }
            }
            Kind::Word => {
                let lower = token.text.to_ascii_lowercase();
                let clause = match lower.as_str() {
                    "from" => Some(true),
                    "where" | "group" | "having" | "order" | "limit" | "offset" | "union"
                    | "intersect" | "except" | "window" | "on" | "set" | "values" | "select"
                    | "returning" | "qualify" | "using" | "when" => Some(false),
                    _ => None,
                };
                if let (Some(clause), Some(level)) = (clause, from.last_mut()) {
                    *level = clause;
                }
            }
            _ => {}
        }
    }
    relations
}

/// Whether the token before the left operand of `x = ANY(array)` ends what precedes it, so
/// that the operand is the comparison's whole left side: no operator binds it more tightly.
fn ends_before_operand(token: &Token<'_>) -> bool {
    matches!(
        token.kind,
        Kind::LeftParen | Kind::LeftBracket | Kind::Comma
    ) || [
        "where",
        "and",
        "or",
        "not",
        "when",
        "then",
        "else",
        "select",
        "on",
        "having",
        "case",
        "by",
        "distinct",
        "returning",
    ]
    .iter()
    .any(|w| token.is(w))
}

/// Fails for what Lakeserve has no equivalent of, naming it.
fn reject_unsupported(tokens: &[Token<'_>]) -> Result<(), PgError> {
    let first = tokens
        .first()
        .map(|t| t.text.to_ascii_lowercase())
        .unwrap_or_default();
    let unsupported = |what: &str| -> PgError {
        PgError::unsupported(format!("{what} is not supported by Lakeserve"))
    };
    match first.as_str() {
        "listen" | "unlisten" | "notify" => {
            return Err(unsupported("LISTEN/NOTIFY"));
        }
        "lock" => return Err(unsupported("LOCK TABLE")),
        "copy" => {
            return Err(unsupported("COPY").with_hint(
                "insert rows with INSERT ... VALUES, or read files with SELECT * FROM 'path/*.parquet'",
            ));
        }
        "vacuum" | "cluster" | "reindex" | "checkpoint" => {
            return Err(unsupported(&first.to_uppercase()));
        }
        "grant" | "revoke" => return Err(unsupported("GRANT and REVOKE")),
        "do" => return Err(unsupported("DO blocks (PL/pgSQL)")),
        "prepare" | "execute" => {
            return Err(unsupported("SQL-level PREPARE and EXECUTE")
                .with_hint("use the extended query protocol, as drivers do"));
        }
        "declare" | "fetch" | "move" => return Err(unsupported("cursors")),
        "comment" if tokens.get(1).is_some_and(|t| t.is("on")) => {
            return Err(unsupported("COMMENT ON"));
        }
        "create" | "alter" | "drop" => {
            let object = tokens
                .iter()
                .skip(1)
                .find(|t| {
                    !(t.is("or")
                        || t.is("replace")
                        || t.is("unique")
                        || t.is("constraint")
                        || t.is("if")
                        || t.is("not")
                        || t.is("exists")
                        || t.is("concurrently"))
                })
                .map(|t| t.text.to_ascii_lowercase())
                .unwrap_or_default();
            match object.as_str() {
                "index" => {
                    return Err(unsupported("CREATE INDEX").with_hint(
                        "Iceberg tables have no indexes; sort or partition the table instead",
                    ));
                }
                "trigger" | "event" => return Err(unsupported("triggers")),
                "sequence" => return Err(unsupported("sequences")),
                "extension" => return Err(unsupported("extensions")),
                "type" | "domain" => return Err(unsupported("user-defined types")),
                "role" | "user" | "group" => return Err(unsupported("roles")),
                "procedure" => return Err(unsupported("procedures")),
                "rule" | "policy" | "publication" | "subscription" | "server" | "tablespace" => {
                    return Err(unsupported(&format!(
                        "{} {}",
                        first.to_uppercase(),
                        object.to_uppercase()
                    )));
                }
                "language" => return Err(unsupported("procedural languages")),
                "temp" | "temporary"
                    if first == "create" && tokens.iter().any(|t| t.is("table")) =>
                {
                    return Err(unsupported("temporary tables").with_hint(
                        "use CREATE TEMPORARY VIEW ... AS SELECT for session-scoped data",
                    ));
                }
                _ => {}
            }
            if first == "create"
                && tokens.iter().any(|t| t.is("function"))
                && tokens.iter().any(|t| t.is("language") || t.is("returns"))
            {
                return Err(unsupported("functions in PL/pgSQL or SQL"));
            }
        }
        _ => {}
    }
    let mut depth = 0;
    for (j, token) in tokens.iter().enumerate() {
        match token.kind {
            Kind::LeftParen => depth += 1,
            Kind::RightParen => depth -= 1,
            _ => {}
        }
        // `AS returning` names a column; anywhere else the keyword is the clause.
        if token.is("returning")
            && !(j > 0 && tokens[j - 1].is("as"))
            && matches!(
                first.as_str(),
                "insert" | "update" | "delete" | "merge" | "with"
            )
        {
            return Err(unsupported("RETURNING").with_hint(
                "Lakeserve does not return the rows a write changes: query them after it",
            ));
        }
        if token.is("on") && tokens.get(j + 1).is_some_and(|t| t.is("conflict")) {
            return Err(unsupported("INSERT ... ON CONFLICT")
                .with_hint("use MERGE INTO to update or insert"));
        }
        if depth == 0
            && token.is("for")
            && tokens
                .get(j + 1)
                .is_some_and(|t| t.is("update") || t.is("share") || t.is("no") || t.is("key"))
            && matches!(first.as_str(), "select" | "with")
        {
            return Err(unsupported("row locks (SELECT ... FOR UPDATE)")
                .with_hint("Iceberg writes commit with optimistic concurrency instead"));
        }
    }
    Ok(())
}

/// The rewrite of a `CREATE TABLE` column list or of `ALTER TABLE` columns: tokens to drop and
/// types to replace, by token index.
#[derive(Default)]
struct DdlRewrite {
    /// Tokens left out, by index.
    dropped: Vec<bool>,
    /// The Spark type that replaces the type starting at an index, and the tokens it spans.
    types: Vec<Option<(String, usize)>>,
    /// Text added after a token, by index.
    after: Vec<Option<String>>,
}

impl DdlRewrite {
    fn of(tokens: &[Token<'_>], notices: &mut Vec<PgError>) -> Result<Self, PgError> {
        let mut rewrite = Self {
            dropped: vec![false; tokens.len()],
            types: vec![None; tokens.len()],
            after: vec![None; tokens.len()],
        };
        let is_create_table = tokens.first().is_some_and(|t| t.is("create"))
            && tokens.iter().take(4).any(|t| t.is("table"));
        if is_create_table {
            if let Some(unlogged) = tokens.iter().take(3).position(|t| t.is("unlogged")) {
                rewrite.dropped[unlogged] = true;
            }
            let name_end = tokens
                .iter()
                .position(|t| t.is("table"))
                .map_or(0, |i| i + 1);
            let mut j = name_end;
            if tokens.get(j).is_some_and(|t| t.is("if")) {
                j += 3;
            }
            // The table's name, possibly qualified.
            j += 1;
            while tokens.get(j).is_some_and(|t| t.kind == Kind::Period) {
                j += 2;
            }
            if tokens.get(j).is_some_and(|t| t.kind == Kind::LeftParen) {
                let close = matching(tokens, j)
                    .ok_or_else(|| PgError::syntax("unbalanced parentheses in CREATE TABLE"))?;
                rewrite.columns(tokens, j + 1, close, notices)?;
                rewrite.table_options(tokens, close + 1)?;
            }
        }
        if tokens.first().is_some_and(|t| t.is("alter"))
            && tokens.get(1).is_some_and(|t| t.is("table"))
        {
            for j in 0..tokens.len() {
                if tokens[j].is("add") {
                    let mut k = j + 1;
                    if tokens.get(k).is_some_and(|t| t.is("column")) {
                        k += 1;
                    }
                    if tokens.get(k).is_some_and(|t| t.is("if")) {
                        k += 3;
                    }
                    if tokens.get(k).is_some_and(|t| {
                        t.is("constraint")
                            || t.is("primary")
                            || t.is("unique")
                            || t.is("foreign")
                            || t.is("check")
                    }) {
                        return Err(PgError::unsupported(
                            "table constraints are not supported by Lakeserve",
                        ));
                    }
                    if tokens.get(k).is_some_and(Token::is_identifier) {
                        let end = column_end(tokens, k, tokens.len());
                        rewrite.column(tokens, k, end, false, notices)?;
                    }
                } else if tokens[j].is("type")
                    && j >= 2
                    && let Some((spark, used, _)) = map_type(&tokens[j + 1..])
                {
                    rewrite.types[j + 1] = Some((spark, used));
                }
            }
        }
        Ok(rewrite)
    }

    /// Rewrites the column list between `start` and `end`.
    fn columns(
        &mut self,
        tokens: &[Token<'_>],
        start: usize,
        end: usize,
        notices: &mut Vec<PgError>,
    ) -> Result<(), PgError> {
        let mut elements = Vec::new();
        let mut element = start;
        while element < end {
            let element_end = column_end(tokens, element, end);
            elements.push((element, element_end));
            element = element_end + 1;
        }
        // The columns of a table's `PRIMARY KEY (a, b)`, which are NOT NULL.
        let mut key_columns = Vec::new();
        for &(element, element_end) in &elements {
            let mut k = element;
            if tokens[k].is("constraint") {
                k += 2;
            }
            if k + 2 < element_end
                && tokens[k].is("primary")
                && tokens[k + 1].is("key")
                && tokens[k + 2].kind == Kind::LeftParen
            {
                let close = matching(tokens, k + 2).unwrap_or(element_end);
                key_columns.extend(
                    tokens[k + 3..close]
                        .iter()
                        .filter(|t| t.is_identifier())
                        .map(|t| t.value().into_owned()),
                );
            }
        }
        for (element, element_end) in elements {
            let first = &tokens[element];
            if first.is("constraint")
                || first.is("primary")
                || first.is("unique")
                || first.is("foreign")
                || first.is("check")
                || first.is("exclude")
            {
                notices.push(PgError::notice(format!(
                    "Lakeserve does not enforce table constraints: dropped {}",
                    tokens[element..element_end]
                        .iter()
                        .map(|t| t.text)
                        .collect::<Vec<_>>()
                        .join(" ")
                )));
                for d in element..element_end {
                    self.dropped[d] = true;
                }
                // Drop the comma before it, or else after it.
                if element > start {
                    self.dropped[element - 1] = true;
                } else if element_end < end {
                    self.dropped[element_end] = true;
                }
            } else if first.is("like") {
                return Err(PgError::unsupported(
                    "CREATE TABLE ... (LIKE ...) is not supported by Lakeserve",
                ));
            } else {
                let key = key_columns.contains(&first.value().into_owned());
                self.column(tokens, element, element_end, key, notices)?;
            }
        }
        Ok(())
    }

    /// Appends `text` after the token at `j`.
    fn append_after(&mut self, j: usize, text: &str) {
        match &mut self.after[j] {
            Some(after) => after.push_str(text),
            slot => *slot = Some(text.to_string()),
        }
    }

    /// Rewrites a column's definition, from its name at `start` to `end`; `key` if the table's
    /// primary key holds it, which makes it NOT NULL.
    fn column(
        &mut self,
        tokens: &[Token<'_>],
        start: usize,
        end: usize,
        key: bool,
        notices: &mut Vec<PgError>,
    ) -> Result<(), PgError> {
        let name = tokens[start].value().into_owned();
        let type_start = start + 1;
        let mut j = type_start;
        let mut not_null = false;
        if let Some((spark, used, _)) = map_type(&tokens[type_start..end]) {
            let serial = tokens[type_start..type_start + used]
                .iter()
                .any(|t| t.kind == Kind::Word && t.text.to_ascii_lowercase().contains("serial"));
            if serial {
                notices.push(PgError::notice(format!(
                    "Lakeserve has no sequences: column \"{name}\" is a plain {spark}, and inserts must give its values"
                )));
                self.after[type_start + used - 1] = Some(" NOT NULL".into());
                not_null = true;
            }
            self.types[type_start] = Some((spark, used));
            j += used;
        } else {
            // A Spark type, possibly with `<...>` and `(...)`, passes through.
            j = spark_type_end(tokens, type_start, end);
        }
        let type_end = j;
        let drop = |rewrite: &mut Self, from: usize, to: usize| {
            for d in from..to {
                rewrite.dropped[d] = true;
            }
        };
        while j < end {
            let t = &tokens[j];
            if t.is("not") && tokens.get(j + 1).is_some_and(|t| t.is("null")) {
                if not_null {
                    drop(self, j, j + 2);
                }
                not_null = true;
                j += 2;
            } else if t.is("null") {
                drop(self, j, j + 1);
                j += 1;
            } else if t.is("constraint") {
                drop(self, j, j + 2);
                j += 2;
            } else if t.is("primary") && tokens.get(j + 1).is_some_and(|t| t.is("key")) {
                notices.push(PgError::notice(format!(
                    "Lakeserve does not enforce keys: column \"{name}\" is NOT NULL but not unique"
                )));
                drop(self, j, j + 2);
                if !not_null {
                    self.after[j + 1] = Some(" NOT NULL".into());
                    not_null = true;
                }
                j += 2;
            } else if t.is("unique") {
                notices.push(PgError::notice(format!(
                    "Lakeserve does not enforce uniqueness: dropped UNIQUE on column \"{name}\""
                )));
                drop(self, j, j + 1);
                j += 1;
            } else if t.is("references") {
                let mut k = j + 2;
                while tokens.get(k).is_some_and(|t| t.kind == Kind::Period) {
                    k += 2;
                }
                if tokens.get(k).is_some_and(|t| t.kind == Kind::LeftParen) {
                    k = matching(tokens, k).map_or(end, |c| c + 1);
                }
                while k < end
                    && (tokens[k].is("on")
                        || tokens[k].is("delete")
                        || tokens[k].is("update")
                        || tokens[k].is("cascade")
                        || tokens[k].is("restrict")
                        || tokens[k].is("set")
                        || tokens[k].is("null")
                        || tokens[k].is("default")
                        || tokens[k].is("no")
                        || tokens[k].is("action")
                        || tokens[k].is("match")
                        || tokens[k].is("full")
                        || tokens[k].is("simple")
                        || tokens[k].is("partial")
                        || tokens[k].is("deferrable")
                        || tokens[k].is("initially")
                        || tokens[k].is("deferred")
                        || tokens[k].is("immediate"))
                {
                    k += 1;
                }
                notices.push(PgError::notice(format!(
                    "Lakeserve does not enforce foreign keys: dropped REFERENCES on column \"{name}\""
                )));
                drop(self, j, k);
                j = k;
            } else if t.is("check") {
                let k = matching(tokens, j + 1).map_or(end, |c| c + 1);
                notices.push(PgError::notice(format!(
                    "Lakeserve does not enforce check constraints: dropped CHECK on column \"{name}\""
                )));
                drop(self, j, k);
                j = k;
            } else if t.is("collate") {
                drop(self, j, j + 2);
                j += 2;
            } else if t.is("generated") && tokens[j..end].iter().any(|t| t.is("identity")) {
                let mut k = tokens[j..end]
                    .iter()
                    .position(|t| t.is("identity"))
                    .map_or(end, |p| j + p + 1);
                if tokens.get(k).is_some_and(|t| t.kind == Kind::LeftParen) {
                    k = matching(tokens, k).map_or(end, |c| c + 1);
                }
                notices.push(PgError::notice(format!(
                    "Lakeserve has no identity columns: inserts must give the values of column \"{name}\""
                )));
                drop(self, j, k);
                j = k;
            } else if t.is("default") {
                let k = default_end(tokens, j + 1, end);
                // `DEFAULT NULL` is a column's default without one.
                if k == j + 2 && tokens[j + 1].is("null") {
                    drop(self, j, k);
                }
                j = k;
            } else {
                j += 1;
            }
        }
        if key && !not_null && type_end > type_start {
            self.append_after(type_end - 1, " NOT NULL");
        }
        Ok(())
    }

    /// Fails for PostgreSQL's table options after the column list, which Spark's clauses do not
    /// replace.
    fn table_options(&mut self, tokens: &[Token<'_>], start: usize) -> Result<(), PgError> {
        let Some(token) = tokens.get(start) else {
            return Ok(());
        };
        if token.is("inherits")
            || token.is("tablespace")
            || (token.is("on") && tokens.get(start + 1).is_some_and(|t| t.is("commit")))
            || (token.is("partition") && tokens.get(start + 1).is_some_and(|t| t.is("by")))
            || (token.is("with")
                && tokens
                    .get(start + 1)
                    .is_some_and(|t| t.kind == Kind::LeftParen))
        {
            return Err(PgError::unsupported(format!(
                "the table option {} is not supported by Lakeserve",
                token.text.to_uppercase()
            ))
            .with_hint(
                "Lakeserve takes Spark's clauses: PARTITIONED BY, TBLPROPERTIES, LOCATION",
            ));
        }
        Ok(())
    }
}

/// Whether the operator `token` opens Spark's `<...>` of a type: it follows `ARRAY`, `MAP` or
/// `STRUCT`, or is in such brackets already.
fn opens_type_bracket(tokens: &[Token<'_>], j: usize, angle: i32) -> bool {
    tokens[j].kind == Kind::Operator
        && tokens[j].text.starts_with('<')
        && (angle > 0
            || (j > 0
                && (tokens[j - 1].is("array")
                    || tokens[j - 1].is("map")
                    || tokens[j - 1].is("struct"))))
}

/// Where the element of a list that starts at `start` ends: at the next comma outside
/// parentheses, brackets and the `<...>` of a Spark type, or at `end`. A comparison's `<` and
/// `>` are not brackets.
fn column_end(tokens: &[Token<'_>], start: usize, end: usize) -> usize {
    let mut depth = 0i32;
    let mut angle = 0i32;
    for j in start..end.min(tokens.len()) {
        let token = &tokens[j];
        match token.kind {
            Kind::LeftParen | Kind::LeftBracket => depth += 1,
            Kind::RightParen | Kind::RightBracket => depth -= 1,
            Kind::Operator if opens_type_bracket(tokens, j, angle) => {
                angle += token.text.matches('<').count() as i32;
                angle -= token.text.matches('>').count() as i32;
            }
            Kind::Operator if angle > 0 => {
                angle -= token.text.matches('>').count() as i32;
                angle += token.text.matches('<').count() as i32;
            }
            Kind::Comma if depth == 0 && angle <= 0 => return j,
            _ => {}
        }
    }
    end
}

/// Where a Spark type that starts at `start` ends: its name, its `<...>` and its `(...)`.
fn spark_type_end(tokens: &[Token<'_>], start: usize, end: usize) -> usize {
    let mut j = start + 1;
    if j < end && opens_type_bracket(tokens, j, 0) {
        let mut angle = 0i32;
        while j < end {
            let t = &tokens[j];
            if t.kind == Kind::Operator {
                angle += t.text.matches('<').count() as i32;
                angle -= t.text.matches('>').count() as i32;
            }
            j += 1;
            if angle <= 0 {
                break;
            }
        }
    }
    if j < end && tokens[j].kind == Kind::LeftParen {
        j = matching(tokens, j).map_or(end, |c| c + 1);
    }
    j.min(end)
}

/// Where the expression of a column's `DEFAULT` that starts at `start` ends: at the next
/// constraint outside parentheses. It holds at least one token, so `DEFAULT NULL` is a value.
fn default_end(tokens: &[Token<'_>], start: usize, end: usize) -> usize {
    let mut depth = 0i32;
    let mut j = start;
    while j < end {
        let t = &tokens[j];
        match t.kind {
            Kind::LeftParen | Kind::LeftBracket => depth += 1,
            Kind::RightParen | Kind::RightBracket => depth -= 1,
            _ => {}
        }
        let after_operand = j > start
            && !matches!(
                tokens[j - 1].kind,
                Kind::Operator | Kind::LeftParen | Kind::Comma | Kind::DoubleColon
            );
        if depth == 0
            && after_operand
            && ((t.is("not") && tokens.get(j + 1).is_some_and(|n| n.is("null")))
                || t.is("null")
                || t.is("primary")
                || t.is("unique")
                || t.is("references")
                || t.is("check")
                || t.is("constraint")
                || t.is("collate")
                || t.is("generated")
                || t.is("default")
                || t.is("comment"))
        {
            break;
        }
        j += 1;
    }
    j
}

struct Writer<'a, 'b> {
    tokens: &'b [Token<'a>],
    gaps: &'b [String],
    params: &'b dyn Params,
    database: &'b str,
    out: String,
    ddl: &'b DdlRewrite,
    /// The Spark types that string literals are cast to, by token index.
    casts: &'b HashMap<usize, String>,
    /// The `x = ANY(array)` comparisons, by the index of their first token.
    memberships: &'b HashMap<usize, Membership>,
    /// The token that closes each `(` and `[`, by index.
    closes: &'b [usize],
    /// Whether each token starts the name of a relation.
    relations: &'b [bool],
    /// How deeply the writer has recursed.
    depth: usize,
    /// The longest the translation may be.
    limit: usize,
    /// The first token of the left operand of the membership being written, which is written
    /// as itself.
    operand: Option<usize>,
    /// Whether the next token is written without the space before it.
    skip_gap: bool,
}

impl<'a, 'b> Writer<'a, 'b> {
    /// Writes `text` in place of the token at `j`, after the space before it, and a space of
    /// its own if it would otherwise run into the word before it.
    fn emit(&mut self, j: usize, text: &str) {
        let skip = std::mem::take(&mut self.skip_gap);
        if !skip && let Some(gap) = self.gaps.get(j) {
            self.out.push_str(gap);
        }
        let joins = |c: char| c.is_alphanumeric() || c == '_';
        if self.out.ends_with(joins)
            && text.starts_with(|c: char| joins(c) || c == '\'' || c == '`')
        {
            self.out.push(' ');
        }
        self.out.push_str(text);
    }

    /// The token that closes the `(` or `[` at `open`.
    fn close_of(&self, open: usize) -> Result<usize, PgError> {
        self.closes
            .get(open)
            .copied()
            .filter(|&close| close != usize::MAX)
            .ok_or_else(|| PgError::syntax("unbalanced parentheses or brackets"))
    }

    fn token(&self, j: usize) -> Option<&'b Token<'a>> {
        self.tokens.get(j)
    }

    /// Writes the tokens from `start` to `end`, without the space before the first if `trim`.
    fn write(&mut self, start: usize, end: usize, trim: bool) -> Result<(), PgError> {
        if self.depth >= MAX_NESTING {
            return Err(too_complex());
        }
        self.depth += 1;
        let written = self.write_tokens(start, end, trim);
        self.depth -= 1;
        written
    }

    fn write_tokens(&mut self, start: usize, end: usize, trim: bool) -> Result<(), PgError> {
        self.skip_gap = trim;
        let mut j = start;
        while j < end {
            if self.operand != Some(j)
                && let Some(membership) = self.memberships.get(&j)
            {
                let membership = membership.clone();
                self.emit(
                    j,
                    if membership.negated {
                        "NOT array_contains("
                    } else {
                        "array_contains("
                    },
                );
                self.write(membership.open + 1, membership.close, true)?;
                self.out.push_str(", ");
                let outer = self.operand.replace(j);
                self.write(j, membership.operator, true)?;
                self.operand = outer;
                self.out.push(')');
                j = membership.close + 1;
                continue;
            }
            if self.ddl.dropped.get(j).copied().unwrap_or(false) {
                if let Some(Some(after)) = self.ddl.after.get(j) {
                    let after = after.clone();
                    self.out.push_str(&after);
                }
                j += 1;
                continue;
            }
            if let Some(Some((spark, used))) = self.ddl.types.get(j) {
                let spark = spark.clone();
                let used = *used;
                self.emit(j, &spark);
                j += used;
            } else {
                j = self.write_token(j)?;
            }
            if self.out.len() > self.limit {
                return Err(too_long(self.limit));
            }
            if let Some(Some(after)) = self.ddl.after.get(j - 1) {
                let after = after.clone();
                self.out.push_str(&after);
            }
        }
        Ok(())
    }

    /// Writes the token at `j`, or what replaces it and the tokens after it; returns the index
    /// of the next token to write.
    fn write_token(&mut self, j: usize) -> Result<usize, PgError> {
        let token = self.tokens[j].clone();
        let next = self.token(j + 1).cloned();
        let previous_is_period = j > 0 && self.tokens[j - 1].kind == Kind::Period;
        match token.kind {
            Kind::QuotedIdent | Kind::Word
                if !previous_is_period
                    && token.value() == "public"
                    && next.as_ref().is_some_and(|t| t.kind == Kind::Period)
                    && (self.relations.get(j).copied().unwrap_or(false)
                        || (self.token(j + 2).is_some_and(Token::is_identifier)
                            && self.token(j + 3).is_some_and(|t| t.kind == Kind::Period)
                            && self.token(j + 4).is_some_and(Token::is_identifier))) =>
            {
                let database = quote_identifier(self.database);
                self.emit(j, &database);
            }
            Kind::Word
                if !previous_is_period
                    && token.is("pg_catalog")
                    && next.as_ref().is_some_and(|t| t.kind == Kind::Period) =>
            {
                // `pg_catalog.lower(x)` is `lower(x)`.
                self.emit(j, "");
                return Ok(j + 2);
            }
            Kind::Word
                if j > 0
                    && self.tokens[j - 1].is("as")
                    && !next.as_ref().is_some_and(|t| t.kind == Kind::Period) =>
            {
                // An alias without quotes folds to lower case, as PostgreSQL names the column.
                let alias = token.text.to_lowercase();
                self.emit(j, &alias);
            }
            Kind::Word
                if token.is("cast") && next.as_ref().is_some_and(|t| t.kind == Kind::LeftParen) =>
            {
                if let Some(next) = self.write_cast(j)? {
                    return Ok(next);
                }
                self.emit(j, token.text);
            }
            Kind::Word
                if token.is("timestamp")
                    && next.as_ref().is_some_and(|t| t.kind == Kind::String) =>
            {
                // PostgreSQL's `timestamp` has no time zone, which is Spark's `TIMESTAMP_NTZ`.
                self.emit(j, "TIMESTAMP_NTZ");
            }
            Kind::QuotedIdent => {
                let quoted = quote_identifier(&token.value());
                self.emit(j, &quoted);
            }
            Kind::String => {
                let literal = spark_string(&token.value());
                match self.casts.get(&j) {
                    Some(spark) => self.emit(j, &format!("CAST({literal} AS {spark})")),
                    None => self.emit(j, &literal),
                }
            }
            Kind::BitString => {
                if token.text.starts_with(['X', 'x']) {
                    self.emit(j, token.text);
                } else {
                    return Err(PgError::unsupported(
                        "bit strings are not supported by Lakeserve",
                    ));
                }
            }
            Kind::Param => {
                let n = token.param().unwrap_or(0);
                let literal = self.params.literal(n)?;
                if self.out.len() + literal.len() > self.limit {
                    return Err(too_long(self.limit));
                }
                self.emit(j, &literal);
            }
            Kind::DoubleColon => {
                self.emit(j, "::");
                if let Some((spark, used, _)) = map_type(&self.tokens[j + 1..]) {
                    self.out.push_str(&spark);
                    return Ok(j + 1 + used);
                }
            }
            Kind::Operator if matches!(token.text, "~" | "~*" | "!~" | "!~*") => {
                let negated = token.text.starts_with('!');
                let insensitive = token.text.ends_with('*');
                self.emit(j, if negated { "NOT RLIKE" } else { "RLIKE" });
                if insensitive {
                    match next.as_ref().map(|t| t.kind) {
                        Some(Kind::String) => {
                            let pattern = format!(
                                "(?i){}",
                                next.as_ref().map(|t| t.value()).unwrap_or_default()
                            );
                            self.emit(j + 1, &spark_string(&pattern));
                            return Ok(j + 2);
                        }
                        Some(Kind::Param) => {
                            let n = next.as_ref().and_then(Token::param).unwrap_or(0);
                            let literal = self.params.literal(n)?;
                            self.emit(j + 1, &format!("concat('(?i)', {literal})"));
                            return Ok(j + 2);
                        }
                        _ => {
                            return Err(PgError::unsupported(
                                "~* and !~* take a string or a parameter as their pattern in Lakeserve",
                            ));
                        }
                    }
                }
            }
            Kind::Word
                if (token.is("extract")
                    && next.as_ref().is_some_and(|t| t.kind == Kind::LeftParen)
                    && self.token(j + 2).is_some_and(|t| t.is("epoch"))
                    && self.token(j + 3).is_some_and(|t| t.is("from")))
                    || (token.is("date_part")
                        && next.as_ref().is_some_and(|t| t.kind == Kind::LeftParen)
                        && self.token(j + 2).is_some_and(|t| {
                            t.kind == Kind::String && t.value().eq_ignore_ascii_case("epoch")
                        })
                        && self.token(j + 3).is_some_and(|t| t.kind == Kind::Comma)) =>
            {
                let close = self.close_of(j + 1)?;
                self.emit(j, "(CAST(unix_micros(CAST(");
                self.write(j + 4, close, true)?;
                self.out.push_str(" AS TIMESTAMP)) AS DOUBLE) / 1000000)");
                return Ok(close + 1);
            }
            Kind::Word
                if token.is("array")
                    && next.as_ref().is_some_and(|t| t.kind == Kind::LeftBracket) =>
            {
                let close = self.close_of(j + 1)?;
                self.emit(j, "array(");
                self.write(j + 2, close, true)?;
                self.out.push(')');
                return Ok(close + 1);
            }
            Kind::Word if token.is("limit") && next.as_ref().is_some_and(|t| t.is("all")) => {
                return Ok(j + 2);
            }
            Kind::Word
                if next.as_ref().is_some_and(|t| t.kind == Kind::LeftParen)
                    && !previous_is_period =>
            {
                let renamed = match token.text.to_ascii_lowercase().as_str() {
                    "gen_random_uuid" | "uuid_generate_v4" => "uuid",
                    "array_agg" => return self.write_array_agg(j),
                    "strpos" => "instr",
                    "pg_sleep" => {
                        return Err(PgError::unsupported(
                            "pg_sleep is not supported by Lakeserve",
                        ));
                    }
                    _ => token.text,
                };
                self.emit(j, renamed);
            }
            _ => self.emit(j, token.text),
        }
        Ok(j + 1)
    }
}

impl Writer<'_, '_> {
    /// Writes `CAST(x AS type)` at `j` with the type named as Spark names it, as `x::type` is:
    /// the index after it, or `None` if it is not that form.
    fn write_cast(&mut self, j: usize) -> Result<Option<usize>, PgError> {
        let close = self.close_of(j + 1)?;
        let mut k = j + 2;
        let mut as_at = None;
        while k < close {
            match self.tokens[k].kind {
                Kind::LeftParen | Kind::LeftBracket => k = self.close_of(k)?,
                _ if self.tokens[k].is("as") => {
                    as_at = Some(k);
                    break;
                }
                _ => {}
            }
            k += 1;
        }
        let Some(as_at) = as_at else {
            return Ok(None);
        };
        self.emit(j, self.tokens[j].text);
        self.emit(j + 1, "(");
        self.write(j + 2, as_at, false)?;
        self.emit(as_at, "AS");
        match map_type(&self.tokens[as_at + 1..close]) {
            Some((spark, used, _)) if as_at + 1 + used == close => self.emit(as_at + 1, &spark),
            _ if as_at + 1 < close => {
                // A type of Spark's passes through as written.
                self.emit(as_at + 1, self.tokens[as_at + 1].text);
                self.write(as_at + 2, close, false)?;
            }
            _ => {}
        }
        self.emit(close, ")");
        Ok(Some(close + 1))
    }

    /// Writes `array_agg(x)` at `j`, which keeps NULLs as PostgreSQL's does, where Spark's
    /// ignores them unless told to respect them.
    fn write_array_agg(&mut self, j: usize) -> Result<usize, PgError> {
        let close = self.close_of(j + 1)?;
        let mut k = j + 2;
        while k < close {
            match self.tokens[k].kind {
                Kind::LeftParen | Kind::LeftBracket => k = self.close_of(k)?,
                _ if self.tokens[k].is("order") => {
                    return Err(PgError::unsupported(
                        "array_agg(... ORDER BY ...) is not supported by Lakeserve",
                    )
                    .with_hint(
                        "aggregate an ordered subquery, or sort the array with array_sort",
                    ));
                }
                _ => {}
            }
            k += 1;
        }
        // Over no rows PostgreSQL's is NULL, where Spark's is an empty array; with NULLs kept,
        // only no rows make an empty array.
        self.emit(j, "");
        let start = self.out.len();
        self.out.push_str(self.tokens[j].text);
        self.emit(j + 1, "(");
        self.write(j + 2, close, false)?;
        self.out.push_str(" RESPECT NULLS");
        self.emit(close, ")");
        let mut end = close + 1;
        let word = |k: usize, w: &str| self.tokens.get(k).is_some_and(|t| t.is(w));
        let opens = |k: usize| {
            self.tokens
                .get(k)
                .is_some_and(|t| t.kind == Kind::LeftParen)
        };
        if word(end, "filter") && opens(end + 1) {
            let filter_end = self.close_of(end + 1)? + 1;
            self.write(end, filter_end, false)?;
            end = filter_end;
        }
        if word(end, "over") {
            let over_end = if opens(end + 1) {
                self.close_of(end + 1)? + 1
            } else {
                (end + 2).min(self.tokens.len())
            };
            self.write(end, over_end, false)?;
            end = over_end;
        }
        let aggregate = self.out.split_off(start);
        self.out.push_str(&format!(
            "(CASE WHEN size({aggregate}) = 0 THEN NULL ELSE {aggregate} END)"
        ));
        Ok(end)
    }
}

/// Where a parameter's type can be told from in a statement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ParamContext {
    /// Compared with, or assigned to, the column `name`, of the table or alias `qualifier` if
    /// it is qualified; `array` if the parameter is a list of its values, as in `= ANY($1)`.
    Column {
        qualifier: Option<String>,
        name: String,
        array: bool,
    },
    /// The value of the `index`th column of an `INSERT`, or of the column it names.
    Insert { index: usize, name: Option<String> },
    /// A count, as of `LIMIT` and `OFFSET`.
    Count,
    /// Cast to a type, which is the parameter's.
    Cast(u32),
}

/// What tells the types of a statement's parameters: their contexts, and the tables the
/// statement reads or writes, as Spark names them.
#[derive(Debug, Default)]
pub(crate) struct ParamHints {
    pub contexts: Vec<(usize, ParamContext)>,
    pub tables: Vec<String>,
    pub insert_table: Option<String>,
    /// The names that qualify the columns of each table: its alias, and its own name, in
    /// lower case.
    pub aliases: Vec<(String, String)>,
}

impl ParamHints {
    /// The table that `qualifier` names, if one does.
    pub fn table_of(&self, qualifier: &str) -> Option<&String> {
        let qualifier = qualifier.to_lowercase();
        self.aliases
            .iter()
            .find(|(alias, _)| *alias == qualifier)
            .map(|(_, table)| table)
    }
}

/// The name made of the identifiers at `start`, `a.b.c`, as Spark text, and the index after it.
fn qualified_name(tokens: &[Token<'_>], start: usize, database: &str) -> Option<(String, usize)> {
    let mut parts = Vec::new();
    let mut j = start;
    loop {
        let token = tokens.get(j)?;
        if !token.is_identifier() {
            return None;
        }
        parts.push(token.value().into_owned());
        if tokens.get(j + 1).is_some_and(|t| t.kind == Kind::Period)
            && tokens.get(j + 2).is_some_and(Token::is_identifier)
        {
            j += 2;
        } else {
            break;
        }
    }
    if parts.len() > 1 && parts[0] == "public" {
        parts[0] = database.to_string();
    }
    if parts.len() == 1 && (parts[0].starts_with("pg_") || parts[0] == "information_schema") {
        return None;
    }
    Some((
        parts
            .iter()
            .map(|p| quote_identifier(p))
            .collect::<Vec<_>>()
            .join("."),
        j + 1,
    ))
}

/// The column that the identifiers ending at `end` name, and the table or alias that
/// qualifies it, if any.
fn column_before(tokens: &[Token<'_>], end: usize) -> Option<(Option<String>, String)> {
    let token = tokens.get(end)?;
    if !token.is_identifier() || is_keyword(token) {
        return None;
    }
    let qualifier = end
        .checked_sub(2)
        .filter(|&q| tokens[q + 1].kind == Kind::Period && tokens[q].is_identifier())
        .map(|q| tokens[q].value().into_owned());
    Some((qualifier, token.value().into_owned()))
}

fn column_context((qualifier, name): (Option<String>, String), array: bool) -> ParamContext {
    ParamContext::Column {
        qualifier,
        name,
        array,
    }
}

fn is_keyword(token: &Token<'_>) -> bool {
    token.kind == Kind::Word
        && matches!(
            token.text.to_ascii_lowercase().as_str(),
            "and"
                | "or"
                | "not"
                | "where"
                | "select"
                | "set"
                | "values"
                | "null"
                | "true"
                | "false"
                | "limit"
                | "offset"
                | "on"
                | "case"
                | "when"
                | "then"
                | "else"
                | "end"
                | "in"
                | "is"
                | "like"
                | "ilike"
                | "between"
                | "any"
                | "all"
        )
}

const COMPARISONS: &[&str] = &[
    "=", "<>", "!=", "<", ">", "<=", ">=", "+", "-", "*", "/", "%",
];

/// The hints to the types of the parameters of `sql`.
pub(crate) fn param_hints(sql: &str, database: &str) -> Result<ParamHints, PgError> {
    let tokens = significant(sql)?;
    let mut hints = ParamHints::default();
    let layout = insert_layout(&tokens);
    for (j, token) in tokens.iter().enumerate() {
        if token.is("from")
            || token.is("join")
            || token.is("into")
            || token.is("update")
            || token.is("using")
        {
            let mut k = j + 1;
            if tokens.get(k).is_some_and(|t| t.is("only")) {
                k += 1;
            }
            if let Some((name, after)) = qualified_name(&tokens, k, database) {
                if token.is("into") {
                    hints.insert_table = Some(name.clone());
                }
                let mut a = after;
                if tokens.get(a).is_some_and(|t| t.is("as")) {
                    a += 1;
                }
                if let Some(alias) = tokens
                    .get(a)
                    .filter(|t| t.is_identifier() && !is_clause_word(t))
                {
                    hints
                        .aliases
                        .push((alias.value().to_lowercase(), name.clone()));
                }
                hints
                    .aliases
                    .push((tokens[after - 1].value().to_lowercase(), name.clone()));
                if !hints.tables.contains(&name) {
                    hints.tables.push(name);
                }
            }
        }
        let Some(n) = token.param() else {
            continue;
        };
        // `$n::type` and `CAST($n AS type)` name its own type.
        if tokens
            .get(j + 1)
            .is_some_and(|t| t.kind == Kind::DoubleColon)
            && let Some((_, _, oid)) = map_type(&tokens[j + 2..])
        {
            hints.contexts.push((n, ParamContext::Cast(oid)));
            continue;
        }
        if j >= 2
            && tokens[j - 1].kind == Kind::LeftParen
            && tokens[j - 2].is("cast")
            && tokens.get(j + 1).is_some_and(|t| t.is("as"))
            && let Some((_, _, oid)) = map_type(&tokens[j + 2..])
        {
            hints.contexts.push((n, ParamContext::Cast(oid)));
            continue;
        }
        if j > 0 && (tokens[j - 1].is("limit") || tokens[j - 1].is("offset")) {
            hints.contexts.push((n, ParamContext::Count));
            continue;
        }
        // `col op $n`.
        if j >= 2 {
            let op = &tokens[j - 1];
            let is_comparison = (op.kind == Kind::Operator && COMPARISONS.contains(&op.text))
                || op.is("like")
                || op.is("ilike");
            if is_comparison && let Some(column) = column_before(&tokens, j - 2) {
                hints.contexts.push((n, column_context(column, false)));
                continue;
            }
            // `col = ANY($n)` and `col <> ALL($n)`.
            if op.kind == Kind::LeftParen
                && j >= 3
                && (tokens[j - 2].is("any") || tokens[j - 2].is("all") || tokens[j - 2].is("some"))
                && tokens[j - 3].kind == Kind::Operator
                && let Some(column) = j.checked_sub(4).and_then(|c| column_before(&tokens, c))
            {
                hints.contexts.push((n, column_context(column, true)));
                continue;
            }
        }
        // `$n op col`.
        if let (Some(op), Some(_)) = (tokens.get(j + 1), tokens.get(j + 2)) {
            let is_comparison = op.kind == Kind::Operator && COMPARISONS.contains(&op.text);
            if is_comparison {
                let mut k = j + 2;
                while tokens.get(k + 1).is_some_and(|t| t.kind == Kind::Period) {
                    k += 2;
                }
                if let Some(column) = column_before(&tokens, k) {
                    hints.contexts.push((n, column_context(column, false)));
                    continue;
                }
            }
        }
        // `col [NOT] IN (..., $n, ...)` and `col [NOT] BETWEEN $n AND $m`.
        if let Some(column) = in_or_between_column(&tokens, j) {
            hints.contexts.push((n, column_context(column, false)));
            continue;
        }
        // `INSERT INTO t [(cols)] VALUES (..., $n, ...)`.
        if let Some(context) = layout.as_ref().and_then(|layout| layout.context(j)) {
            hints.contexts.push((n, context));
        }
    }
    Ok(hints)
}

/// Whether `token` starts a clause, which an alias cannot be.
fn is_clause_word(token: &Token<'_>) -> bool {
    token.kind == Kind::Word
        && matches!(
            token.text.to_ascii_lowercase().as_str(),
            "where"
                | "join"
                | "inner"
                | "left"
                | "right"
                | "full"
                | "cross"
                | "natural"
                | "on"
                | "using"
                | "group"
                | "order"
                | "having"
                | "limit"
                | "offset"
                | "union"
                | "intersect"
                | "except"
                | "set"
                | "values"
                | "select"
                | "window"
                | "default"
                | "overriding"
                | "returning"
                | "when"
                | "lateral"
                | "tablesample"
        )
}

/// The column of the `IN` list or `BETWEEN` that the parameter at `j` is in.
fn in_or_between_column(tokens: &[Token<'_>], j: usize) -> Option<(Option<String>, String)> {
    // Back to the `(` of an IN list, over parameters and commas.
    let mut k = j;
    while k > 0
        && (tokens[k - 1].kind == Kind::Comma
            || tokens[k - 1].kind == Kind::Param
            || tokens[k - 1].kind == Kind::Number
            || tokens[k - 1].kind == Kind::String)
    {
        k -= 1;
    }
    if k >= 3 && tokens[k - 1].kind == Kind::LeftParen && tokens[k - 2].is("in") {
        let mut c = k - 3;
        if tokens.get(c).is_some_and(|t| t.is("not")) {
            c = c.checked_sub(1)?;
        }
        return column_before(tokens, c);
    }
    if j >= 2 && tokens[j - 1].is("between") {
        let mut c = j - 2;
        if tokens[c].is("not") {
            c = c.checked_sub(1)?;
        }
        return column_before(tokens, c);
    }
    if j >= 4 && tokens[j - 1].is("and") && tokens[j - 3].is("between") {
        let mut c = j - 4;
        if tokens[c].is("not") {
            c = c.checked_sub(1)?;
        }
        return column_before(tokens, c);
    }
    None
}

/// The columns of an `INSERT ... VALUES` and the values written to them, found in one pass:
/// the column that each value that is a single token, as a parameter or a string, is written
/// to, by its token index.
struct InsertLayout {
    columns: Vec<String>,
    positions: HashMap<usize, usize>,
}

impl InsertLayout {
    fn context(&self, j: usize) -> Option<ParamContext> {
        let index = *self.positions.get(&j)?;
        Some(ParamContext::Insert {
            index,
            name: self.columns.get(index).cloned(),
        })
    }
}

/// The layout of `INSERT INTO t [AS a] [(cols)] [OVERRIDING ... VALUE] VALUES (...), ...`.
fn insert_layout(tokens: &[Token<'_>]) -> Option<InsertLayout> {
    if !(tokens.first()?.is("insert") && tokens.get(1)?.is("into")) {
        return None;
    }
    let (_, mut j) = qualified_name(tokens, 2, "")?;
    if tokens.get(j).is_some_and(|t| t.is("as")) {
        j += 2;
    }
    let mut columns = Vec::new();
    if tokens.get(j).is_some_and(|t| t.kind == Kind::LeftParen) {
        let close = matching(tokens, j)?;
        columns = tokens[j + 1..close]
            .iter()
            .filter(|t| t.is_identifier())
            .map(|t| t.value().into_owned())
            .collect();
        j = close + 1;
    }
    if tokens.get(j).is_some_and(|t| t.is("overriding")) {
        j += 3;
    }
    if !tokens.get(j)?.is("values") {
        return None;
    }
    let mut positions = HashMap::new();
    let mut depth = 0usize;
    let mut index = 0;
    for k in j + 1..tokens.len() {
        match tokens[k].kind {
            Kind::LeftParen | Kind::LeftBracket => {
                depth += 1;
                if depth == 1 {
                    index = 0;
                }
            }
            Kind::RightParen | Kind::RightBracket => depth = depth.saturating_sub(1),
            Kind::Comma if depth == 1 => index += 1,
            _ if depth == 1
                && matches!(tokens[k - 1].kind, Kind::LeftParen | Kind::Comma)
                && tokens
                    .get(k + 1)
                    .is_some_and(|t| matches!(t.kind, Kind::RightParen | Kind::Comma)) =>
            {
                positions.insert(k, index);
            }
            _ => {}
        }
    }
    Some(InsertLayout { columns, positions })
}

/// The string literals that `INSERT ... VALUES` gives as column values, by significant token
/// index, with the columns they are written to; PostgreSQL types them from their columns.
pub(crate) fn insert_literals(sql: &str) -> Vec<(usize, ParamContext)> {
    let Ok(tokens) = significant(sql) else {
        return vec![];
    };
    let Some(layout) = insert_layout(&tokens) else {
        return vec![];
    };
    let mut literals: Vec<(usize, ParamContext)> = layout
        .positions
        .keys()
        .filter(|&&j| tokens[j].kind == Kind::String)
        .filter_map(|&j| layout.context(j).map(|context| (j, context)))
        .collect();
    literals.sort_by_key(|(j, _)| *j);
    literals
}

/// How many rows `INSERT ... VALUES` gives: its tuples, if it is one.
pub(crate) fn insert_values_rows(sql: &str) -> Option<u64> {
    let tokens = significant(sql).ok()?;
    if !tokens.first().is_some_and(|t| t.is("insert")) {
        return None;
    }
    let values = tokens.iter().position(|t| t.is("values"))?;
    let mut depth = 0;
    let mut rows = 0;
    for token in &tokens[values + 1..] {
        match token.kind {
            Kind::LeftParen => {
                if depth == 0 {
                    rows += 1;
                }
                depth += 1;
            }
            Kind::RightParen => depth -= 1,
            Kind::Comma if depth == 0 => {}
            _ if depth == 0 => return None,
            _ => {}
        }
    }
    Some(rows)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn spark(sql: &str) -> String {
        translate(sql, &NoParams, "default").unwrap().sql
    }

    #[test]
    fn postgres_syntax_becomes_spark_syntax() {
        assert_eq!(
            spark(
                r#"SELECT "u"."Name", 'a\b', E'it\'s' FROM public."Users" AS "u" WHERE "u".id::text = '1'"#
            ),
            r"SELECT `u`.`Name`, 'a\\b', 'it\'s' FROM `default`.`Users` AS `u` WHERE `u`.id::STRING = '1'"
        );
        assert_eq!(
            spark(
                "SELECT x::timestamptz, y::double precision, z::int[], w::pg_catalog.text FROM t"
            ),
            "SELECT x::TIMESTAMP, y::DOUBLE, z::ARRAY<INT>, w::STRING FROM t"
        );
        assert_eq!(
            spark("SELECT EXTRACT(EPOCH FROM ts) FROM t WHERE name ~* 'ab' AND n !~ 'x'"),
            "SELECT (CAST(unix_micros(CAST(ts AS TIMESTAMP)) AS DOUBLE) / 1000000) FROM t WHERE name RLIKE '(?i)ab' AND n NOT RLIKE 'x'"
        );
        assert_eq!(
            spark("SELECT ARRAY[1, 2], gen_random_uuid() FROM t LIMIT ALL"),
            "SELECT array(1, 2), uuid() FROM t"
        );
    }

    #[test]
    fn parameters_become_literals() {
        let params = vec!["5L".to_string(), r"'x\'y'".to_string()];
        assert_eq!(
            translate(
                "SELECT * FROM t WHERE id = $1 AND name = $2",
                &params,
                "default"
            )
            .unwrap()
            .sql,
            r"SELECT * FROM t WHERE id = 5L AND name = 'x\'y'"
        );
        assert!(translate("SELECT $3", &params, "default").is_err());
        // In a string, `$1` is text.
        assert_eq!(spark("SELECT '$1'"), "SELECT '$1'");
    }

    #[test]
    fn create_table_maps_types_and_drops_constraints() {
        let t = translate(
            "CREATE TABLE IF NOT EXISTS \"users\" (id SERIAL PRIMARY KEY, email VARCHAR(255) NOT NULL UNIQUE, \
             org_id integer REFERENCES orgs(id) ON DELETE CASCADE, created_at timestamp with time zone DEFAULT now(), \
             data jsonb, price numeric(10, 2), tags text[], CONSTRAINT u UNIQUE (email))",
            &NoParams,
            "default",
        )
        .unwrap();
        assert_eq!(
            t.sql,
            "CREATE TABLE IF NOT EXISTS `users` (id INT NOT NULL, email STRING NOT NULL, org_id INT, \
             created_at TIMESTAMP DEFAULT now(), data STRING, price DECIMAL(10,2), tags ARRAY<STRING>)"
        );
        assert_eq!(t.notices.len(), 5, "{:?}", t.notices);
        assert_eq!(
            spark("CREATE TABLE t (a BIGINT, b STRUCT<x: INT, y: STRING>, c bool) USING iceberg"),
            "CREATE TABLE t (a BIGINT, b STRUCT<x: INT, y: STRING>, c BOOLEAN) USING iceberg"
        );
        assert_eq!(
            spark("ALTER TABLE t ADD COLUMN c timestamptz"),
            "ALTER TABLE t ADD COLUMN c TIMESTAMP"
        );
    }

    #[test]
    fn what_lakeserve_lacks_fails_loudly() {
        for sql in [
            "INSERT INTO t VALUES (1) RETURNING id",
            "INSERT INTO t VALUES (1) ON CONFLICT DO NOTHING",
            "SELECT * FROM t FOR UPDATE",
            "LISTEN x",
            "CREATE INDEX i ON t (a)",
            "CREATE TEMP TABLE x (a int)",
            "CREATE TABLE t (a int) PARTITION BY RANGE (a)",
            "DO $$ BEGIN END $$",
        ] {
            let error = translate(sql, &NoParams, "default").unwrap_err();
            assert_eq!(
                error.code,
                crate::error::code::FEATURE_NOT_SUPPORTED,
                "{sql}"
            );
        }
    }

    #[test]
    fn parameter_contexts_come_from_columns_inserts_and_limits() {
        let hints = param_hints(
            "SELECT * FROM public.users u JOIN orgs ON u.org = orgs.id WHERE u.id = $1 AND $2 < age \
             AND name IN ($3, $4) AND ts BETWEEN $5 AND $6 AND tag = ANY($7) LIMIT $8 OFFSET $9::int",
            "default",
        )
        .unwrap();
        let column = |name: &str| ParamContext::Column {
            qualifier: None,
            name: name.into(),
            array: false,
        };
        assert_eq!(
            hints.contexts,
            vec![
                (
                    1,
                    ParamContext::Column {
                        qualifier: Some("u".into()),
                        name: "id".into(),
                        array: false
                    }
                ),
                (2, column("age")),
                (3, column("name")),
                (4, column("name")),
                (5, column("ts")),
                (6, column("ts")),
                (
                    7,
                    ParamContext::Column {
                        qualifier: None,
                        name: "tag".into(),
                        array: true
                    }
                ),
                (8, ParamContext::Count),
                (9, ParamContext::Cast(oid::INT4)),
            ]
        );
        assert_eq!(hints.tables, vec!["`default`.`users`", "`orgs`"]);
        let hints = param_hints(
            "INSERT INTO t (a, b) VALUES ($1, $2), ($3, now())",
            "default",
        )
        .unwrap();
        assert_eq!(
            hints.contexts,
            vec![
                (
                    1,
                    ParamContext::Insert {
                        index: 0,
                        name: Some("a".into())
                    }
                ),
                (
                    2,
                    ParamContext::Insert {
                        index: 1,
                        name: Some("b".into())
                    }
                ),
                (
                    3,
                    ParamContext::Insert {
                        index: 0,
                        name: Some("a".into())
                    }
                ),
            ]
        );
        assert_eq!(
            insert_values_rows("INSERT INTO t (a, b) VALUES ($1, $2), ($3, now())"),
            Some(2)
        );
        assert_eq!(insert_values_rows("INSERT INTO t SELECT * FROM s"), None);
    }

    #[test]
    fn array_comparisons_become_array_contains() {
        assert_eq!(
            spark(
                "SELECT * FROM t WHERE \"t\".\"kind\" = ANY(ARRAY['a', 'b']) AND id <> ALL(ARRAY[1])"
            ),
            "SELECT * FROM t WHERE array_contains(array('a', 'b'), `t`.`kind`) AND NOT array_contains(array(1), id)"
        );
        assert_eq!(
            spark("SELECT lower(name)::text = ANY(x) FROM t"),
            "SELECT array_contains(x, lower(name)::STRING) FROM t"
        );
        assert_eq!(
            spark("SELECT * FROM t WHERE id = ANY (SELECT id FROM s)"),
            "SELECT * FROM t WHERE id = ANY (SELECT id FROM s)"
        );
        assert!(translate("SELECT 1 WHERE 2 > ANY(x)", &NoParams, "default").is_err());
    }

    #[test]
    fn insert_literals_are_cast_to_their_columns() {
        let sql = "INSERT INTO t (a, b) VALUES ('2024-01-02 03:04:05+00', 'x'), (now(), 'y'::text)";
        let literals = insert_literals(sql);
        assert_eq!(
            literals,
            vec![
                (
                    10,
                    ParamContext::Insert {
                        index: 0,
                        name: Some("a".into())
                    }
                ),
                (
                    12,
                    ParamContext::Insert {
                        index: 1,
                        name: Some("b".into())
                    }
                ),
            ]
        );
        let casts = HashMap::from([(10, "TIMESTAMP".to_string())]);
        assert_eq!(
            translate_with_casts(sql, &NoParams, "default", &casts)
                .unwrap()
                .sql,
            "INSERT INTO t (a, b) VALUES (CAST('2024-01-02 03:04:05+00' AS TIMESTAMP), 'x'), (now(), 'y'::STRING)"
        );
        assert!(insert_literals("SELECT 'a'").is_empty());
    }

    #[test]
    fn command_tags_name_the_command() {
        assert_eq!(command_tag("select 1", 1), "SELECT 1");
        assert_eq!(command_tag("INSERT INTO t VALUES (1)", 1), "INSERT 0 1");
        assert_eq!(
            command_tag("create or replace view v as select 1", 0),
            "CREATE VIEW"
        );
        assert_eq!(
            command_tag("CREATE TABLE IF NOT EXISTS t (a int)", 0),
            "CREATE TABLE"
        );
        assert_eq!(command_tag("drop table t", 0), "DROP TABLE");
        assert_eq!(command_tag("CREATE DATABASE d", 0), "CREATE SCHEMA");
    }

    #[test]
    fn create_table_columns_and_constraints_parse_structurally() {
        // A comparison in a CHECK is not a type's bracket, and the column after it stays.
        assert_eq!(
            spark("CREATE TABLE t (a int, CHECK (a < 4), b text NOT NULL)"),
            "CREATE TABLE t (a INT, b STRING NOT NULL)"
        );
        assert_eq!(
            spark(
                "CREATE TABLE t (n INT CHECK (n > 0 AND n < 5), m MAP<STRING, ARRAY<INT>>, s STRUCT<x: INT, y: DECIMAL(10, 2)>)"
            ),
            "CREATE TABLE t (n INT, m MAP<STRING, ARRAY<INT>>, s STRUCT<x: INT, y: DECIMAL(10, 2)>)"
        );
        // `DEFAULT NULL` is no default; other defaults stay, and so does what follows them.
        assert_eq!(
            spark(
                "CREATE TABLE t (a int DEFAULT NULL, b int DEFAULT 1 NOT NULL, c text DEFAULT 'x' NULL)"
            ),
            "CREATE TABLE t (a INT, b INT DEFAULT 1 NOT NULL, c STRING DEFAULT 'x')"
        );
        // A table's primary key makes its columns NOT NULL.
        for sql in [
            "CREATE TABLE t (a int, b text, c int, PRIMARY KEY (a, b))",
            "CREATE TABLE t (a int, b text, c int, CONSTRAINT pk PRIMARY KEY (a, b))",
        ] {
            let t = translate(sql, &NoParams, "default").unwrap();
            assert_eq!(
                t.sql, "CREATE TABLE t (a INT NOT NULL, b STRING NOT NULL, c INT)",
                "{sql}"
            );
            assert_eq!(t.notices.len(), 1, "{:?}", t.notices);
        }
        assert_eq!(
            spark("CREATE TABLE t (a int NOT NULL, PRIMARY KEY (a))"),
            "CREATE TABLE t (a INT NOT NULL)"
        );
    }

    #[test]
    fn cast_maps_types_as_double_colon_does() {
        assert_eq!(
            spark(
                "SELECT CAST(200 AS int8), CAST(x AS timestamp), CAST(f(a, b) AS double precision), CAST(y AS STRUCT<a: INT>) FROM t"
            ),
            "SELECT CAST(200 AS BIGINT), CAST(x AS TIMESTAMP_NTZ), CAST(f(a, b) AS DOUBLE), CAST(y AS STRUCT<a: INT>) FROM t"
        );
        let hints = param_hints("SELECT CAST($1 AS int8), $2::oid", "default").unwrap();
        assert_eq!(
            hints.contexts,
            vec![
                (1, ParamContext::Cast(oid::INT8)),
                (2, ParamContext::Cast(oid::OID))
            ]
        );
    }

    #[test]
    fn any_rewrites_only_whole_operands_and_regex_keeps_tokens_apart() {
        for sql in [
            "SELECT 1+2 = ANY(ARRAY[3])",
            "SELECT - x = ANY(ARRAY[3]) FROM t",
            "SELECT * FROM t WHERE a || b = ANY(ARRAY['x'])",
            "SELECT * FROM t WHERE CASE WHEN a THEN 1 END = ANY(ARRAY[1])",
        ] {
            let error = translate(sql, &NoParams, "default").unwrap_err();
            assert_eq!(
                error.code,
                crate::error::code::FEATURE_NOT_SUPPORTED,
                "{sql}"
            );
        }
        assert_eq!(
            spark("SELECT (1+2) = ANY(ARRAY[3]) FROM t WHERE(x)=ANY(y) OR NOT z = ANY(w)"),
            "SELECT array_contains(array(3), (1+2)) FROM t WHERE array_contains(y, (x)) OR NOT array_contains(w, z)"
        );
        assert_eq!(
            spark("SELECT id~'x', id!~*'y' FROM t"),
            "SELECT id RLIKE 'x', id NOT RLIKE '(?i)y' FROM t"
        );
    }

    #[test]
    fn parameter_hints_keep_qualifiers_and_resolve_aliases() {
        let hints = param_hints(
            "SELECT * FROM t JOIN public.u AS x ON t.a = x.a JOIN v w ON w.b = t.b \
             WHERE x.id = $1 AND x.id <> ALL($2) AND $3 = w.id AND t.id IN ($4)",
            "default",
        )
        .unwrap();
        let column = |qualifier: &str, name: &str, array: bool| ParamContext::Column {
            qualifier: Some(qualifier.into()),
            name: name.into(),
            array,
        };
        assert_eq!(
            hints.contexts,
            vec![
                (1, column("x", "id", false)),
                (2, column("x", "id", true)),
                (3, column("w", "id", false)),
                (4, column("t", "id", false)),
            ]
        );
        assert_eq!(
            hints.table_of("X").map(String::as_str),
            Some("`default`.`u`")
        );
        assert_eq!(
            hints.table_of("u").map(String::as_str),
            Some("`default`.`u`")
        );
        assert_eq!(hints.table_of("w").map(String::as_str), Some("`v`"));
        assert_eq!(hints.table_of("t").map(String::as_str), Some("`t`"));
    }

    #[test]
    fn insert_positions_skip_array_commas_in_one_pass() {
        let sql = "INSERT INTO t(a, b) VALUES (ARRAY[1, 2], '2024-01-02'), ($1, $2)";
        let insert = |index: usize, name: &str| ParamContext::Insert {
            index,
            name: Some(name.into()),
        };
        assert_eq!(insert_literals(sql), vec![(17, insert(1, "b"))]);
        assert_eq!(
            param_hints(sql, "default").unwrap().contexts,
            vec![(1, insert(0, "a")), (2, insert(1, "b"))]
        );
        // A bulk insert's values are found in one pass over it.
        let rows = 20_000;
        let bulk = format!(
            "INSERT INTO t (a, b) VALUES {}",
            vec!["('x', ARRAY['y', 'z'])"; rows].join(", ")
        );
        let literals = insert_literals(&bulk);
        assert_eq!(literals.len(), rows);
        assert!(literals.iter().all(|(_, c)| *c == insert(0, "a")));
        assert_eq!(insert_values_rows(&bulk), Some(rows as u64));
    }

    #[test]
    fn array_agg_keeps_nulls() {
        assert_eq!(
            spark("SELECT array_agg(x), ARRAY_AGG(DISTINCT f(y, z)) FILTER (WHERE y > 0) FROM t"),
            "SELECT (CASE WHEN size(array_agg(x RESPECT NULLS)) = 0 THEN NULL ELSE array_agg(x RESPECT NULLS) END), \
             (CASE WHEN size(ARRAY_AGG(DISTINCT f(y, z) RESPECT NULLS) FILTER (WHERE y > 0)) = 0 THEN NULL \
             ELSE ARRAY_AGG(DISTINCT f(y, z) RESPECT NULLS) FILTER (WHERE y > 0) END) FROM t"
        );
        let error = translate(
            "SELECT array_agg(x ORDER BY y) FROM t",
            &NoParams,
            "default",
        )
        .unwrap_err();
        assert_eq!(error.code, crate::error::code::FEATURE_NOT_SUPPORTED);
    }

    #[test]
    fn public_names_the_schema_only_where_a_relation_is_named() {
        assert_eq!(
            spark("SELECT public.id FROM (SELECT 1 AS id) AS public"),
            "SELECT public.id FROM (SELECT 1 AS id) AS public"
        );
        assert_eq!(
            spark(
                "SELECT public.t.a FROM public.t, public.u JOIN public.v ON true WHERE x IN (SELECT 1 FROM public.w)"
            ),
            "SELECT `default`.t.a FROM `default`.t, `default`.u JOIN `default`.v ON true WHERE x IN (SELECT 1 FROM `default`.w)"
        );
        assert_eq!(
            spark("INSERT INTO public.t SELECT * FROM public.s"),
            "INSERT INTO `default`.t SELECT * FROM `default`.s"
        );
        assert_eq!(
            spark("CREATE TABLE IF NOT EXISTS public.t (a int)"),
            "CREATE TABLE IF NOT EXISTS `default`.t (a INT)"
        );
    }

    #[test]
    fn unquoted_aliases_fold_to_lower_case() {
        assert_eq!(
            spark(r#"SELECT 1 AS MixedName, 2 AS "Kept", x AS Y FROM t AS T1"#),
            "SELECT 1 AS mixedname, 2 AS `Kept`, x AS y FROM t AS t1"
        );
    }

    #[test]
    fn returning_fails_only_as_a_clause() {
        assert_eq!(
            spark("INSERT INTO t SELECT a AS returning FROM src"),
            "INSERT INTO t SELECT a AS returning FROM src"
        );
        for sql in [
            "INSERT INTO t VALUES (1) RETURNING *",
            "WITH x AS (DELETE FROM t RETURNING id) SELECT * FROM x",
            "UPDATE t SET a = 1 RETURNING a AS returning",
        ] {
            let error = translate(sql, &NoParams, "default").unwrap_err();
            assert_eq!(
                error.code,
                crate::error::code::FEATURE_NOT_SUPPORTED,
                "{sql}"
            );
        }
    }

    #[test]
    fn nesting_and_length_are_bounded() {
        let deep_arrays = format!("SELECT {}1{}", "ARRAY[".repeat(300), "]".repeat(300));
        let deep_parens = format!("SELECT {}1{}", "(".repeat(300), ")".repeat(300));
        for sql in [deep_arrays, deep_parens] {
            let error = translate(&sql, &NoParams, "default").unwrap_err();
            assert_eq!(error.code, "54001");
        }
        let nested = format!("SELECT {}1{}", "ARRAY[".repeat(100), "]".repeat(100));
        assert!(translate(&nested, &NoParams, "default").is_ok());
        // A parameter repeated until the statement would exceed its limit.
        let params = vec!["'xxxxxxxxxx'".to_string()];
        let sql = format!("SELECT {}", vec!["$1"; 100].join(", "));
        assert!(translate_within(&sql, &params, "default", &HashMap::new(), 2000).is_ok());
        let error = translate_within(&sql, &params, "default", &HashMap::new(), 1000).unwrap_err();
        assert_eq!(error.code, "54000");
    }

    #[test]
    fn prefixed_strings_translate_to_their_values() {
        assert_eq!(
            spark(r"SELECT N'x', E'\xC3\xA9', U&'d!0061t!+000061' UESCAPE '!'"),
            "SELECT 'x', 'é', 'data'"
        );
        assert_eq!(spark(r#"SELECT 1 AS U&"\0041b""#), "SELECT 1 AS `Ab`");
    }
}
