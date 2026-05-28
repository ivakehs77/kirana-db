/// A scalar constant value.
#[derive(Debug, Clone, PartialEq)]
pub enum ScalarValue {
    Int64(i64),
    Float64(f64),
    Utf8(String),
    Boolean(bool),
}

/// Arithmetic and comparison operators used in [`Expr::BinaryExpr`].
#[derive(Debug, Clone, PartialEq)]
pub enum BinaryOp {
    // Comparison
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
    // Logical
    And,
    Or,
    // Arithmetic
    Add,
    Sub,
    Mul,
    Div,
}

/// A logical expression that can appear in SELECT, WHERE, or ORDER BY.
#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    /// A reference to a named column, e.g. `age`.
    Column(String),
    /// A constant value, e.g. `5` or `'hello'`.
    Literal(ScalarValue),
    /// A binary operation between two expressions, e.g. `a > 5`.
    BinaryExpr {
        left: Box<Expr>,
        op: BinaryOp,
        right: Box<Expr>,
    },
}

/// JOIN type for logical join nodes.
#[derive(Debug, Clone, PartialEq)]
pub enum JoinType {
    Inner,
    Left,
    Right,
}

/// One column in an ORDER BY clause.
#[derive(Debug, Clone, PartialEq)]
pub struct SortExpr {
    pub expr: Expr,
    /// `true` = ASC (default), `false` = DESC.
    pub asc: bool,
}

/// Which aggregate function to apply.
#[derive(Debug, Clone, PartialEq)]
pub enum AggregateFunction {
    Sum,
    Count,
    Avg,
    Min,
    Max,
}

/// An aggregate function call, e.g. `SUM(sales)` or `COUNT(*)`.
///
/// `arg` is `Literal(Int64(1))` for `COUNT(*)` — a value that is never NULL,
/// so every row increments the counter.
#[derive(Debug, Clone, PartialEq)]
pub struct AggregateExpr {
    pub func: AggregateFunction,
    pub arg: Box<Expr>,
    /// Display name used as the output column name, e.g. `"SUM(sales)"`.
    pub name: String,
}
