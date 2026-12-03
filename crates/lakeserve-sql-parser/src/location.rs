/// A location in the source code.
/// The SQL lexer and parser represent positions by offsets in [`crate::token::TokenSpan`] and do
/// not calculate locations. A location is only useful for human-readable error messages, so it is
/// calculated on demand from a [`crate::token::TokenSpan`] and the source code string.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Location {
    /// The line number, starting from 0.
    pub line: usize,
    /// The column number, starting from 0.
    pub column: usize,
}
