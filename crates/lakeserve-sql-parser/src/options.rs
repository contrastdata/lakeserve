/// Options for the SQL parser.
#[derive(Debug, Clone)]
pub struct ParserOptions {
    /// Whether a string between single-character quotes can hold its quote character written
    /// twice, as well as after a backslash: `'it''s'` is `it's`, as in Spark 4. If false, the
    /// two quotes end one string and begin another, and adjacent strings are one: `its`.
    /// Backtick quotes are always escaped by repeating them twice,
    /// regardless of this setting.
    pub allow_dual_quote_escape: bool,
    /// Whether a string can be delimited by triple quote characters.
    pub allow_triple_quote_string: bool,
    /// Whether to treat double-quoted strings as identifiers.
    pub allow_double_quote_identifier: bool,
}

impl Default for ParserOptions {
    /// Spark's defaults.
    fn default() -> Self {
        Self {
            allow_dual_quote_escape: true,
            allow_triple_quote_string: false,
            allow_double_quote_identifier: false,
        }
    }
}
