use datafusion_expr::Expr;

/// A logical expression with an optional SQL source string.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub struct ExprWithSource {
    /// The logical expression.
    pub expr: Expr,
    /// The optional SQL source string for information purposes.
    pub source: Option<String>,
}

impl ExprWithSource {
    pub fn new(expr: Expr, source: Option<String>) -> Self {
        Self { expr, source }
    }
}

/// The expression under all of `expr`'s aliases.
pub fn unalias_all(mut expr: &Expr) -> &Expr {
    while let Expr::Alias(alias) = expr {
        expr = &alias.expr;
    }
    expr
}
