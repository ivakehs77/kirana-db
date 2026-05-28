use anyhow::{Context, Result, bail};
use sqlparser::ast::Statement;
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;

/// Parses a SQL string and returns the first statement.
pub fn parse_sql(sql: &str) -> Result<Statement> {
    let dialect = GenericDialect {};
    let mut stmts =
        Parser::parse_sql(&dialect, sql).with_context(|| format!("failed to parse SQL: {sql}"))?;

    if stmts.is_empty() {
        bail!("SQL string produced no statements");
    }

    Ok(stmts.remove(0))
}
