pub mod analyzer;
pub mod catalog;
pub mod executor;
pub mod optimizer;
pub mod parser;
pub mod planner;
pub mod types;

use thiserror::Error;

#[derive(Debug, Error)]
pub enum SqlError {
    #[error("Parse error: {0}")]
    Parse(String),
    #[error("Analysis error: {0}")]
    Analysis(String),
    #[error("Planning error: {0}")]
    Planning(String),
    #[error("Optimization error: {0}")]
    Optimization(String),
    #[error("Execution error: {0}")]
    Execution(String),
    #[error("Catalog error: {0}")]
    Catalog(String),
    #[error("Type error: {0}")]
    Type(String),
    #[error("Internal error: {0}")]
    Internal(String),
}

pub type Result<T> = std::result::Result<T, SqlError>;