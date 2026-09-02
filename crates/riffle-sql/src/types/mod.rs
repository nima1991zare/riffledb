use serde::{Deserialize, Serialize};
use std::fmt;
use std::hash::{Hash, Hasher};
use std::str::FromStr;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum DataType {
    Boolean = 1,
    SmallInt = 2,
    Integer = 3,
    BigInt = 4,
    Real = 5,
    DoublePrecision = 6,
    Numeric = 7,
    Char = 8,
    VarChar = 9,
    Text = 10,
    ByteA = 11,
    Date = 12,
    Time = 13,
    TimeTz = 14,
    Timestamp = 15,
    TimestampTz = 16,
    Interval = 17,
    Uuid = 18,
    Json = 19,
    Jsonb = 20,
    Array = 21,
    Oid = 22,
    RegClass = 23,
    Int2Vector = 24,
    OidVector = 25,
    PgNodeTree = 26,
}

impl DataType {
    pub fn name(&self) -> &'static str {
        match self {
            DataType::Boolean => "boolean",
            DataType::SmallInt => "smallint",
            DataType::Integer => "integer",
            DataType::BigInt => "bigint",
            DataType::Real => "real",
            DataType::DoublePrecision => "double precision",
            DataType::Numeric => "numeric",
            DataType::Char => "char",
            DataType::VarChar => "varchar",
            DataType::Text => "text",
            DataType::ByteA => "bytea",
            DataType::Date => "date",
            DataType::Time => "time",
            DataType::TimeTz => "time with time zone",
            DataType::Timestamp => "timestamp",
            DataType::TimestampTz => "timestamp with time zone",
            DataType::Interval => "interval",
            DataType::Uuid => "uuid",
            DataType::Json => "json",
            DataType::Jsonb => "jsonb",
            DataType::Array => "array",
            DataType::Oid => "oid",
            DataType::RegClass => "regclass",
            DataType::Int2Vector => "int2vector",
            DataType::OidVector => "oidvector",
            DataType::PgNodeTree => "pg_node_tree",
        }
    }

    pub fn category(&self) -> TypeCategory {
        match self {
            DataType::Boolean => TypeCategory::Boolean,
            DataType::SmallInt | DataType::Integer | DataType::BigInt => TypeCategory::Integer,
            DataType::Real | DataType::DoublePrecision | DataType::Numeric => TypeCategory::Numeric,
            DataType::Char | DataType::VarChar | DataType::Text => TypeCategory::String,
            DataType::ByteA => TypeCategory::Binary,
            DataType::Date | DataType::Time | DataType::TimeTz | DataType::Timestamp | DataType::TimestampTz | DataType::Interval => TypeCategory::Datetime,
            DataType::Uuid => TypeCategory::Uuid,
            DataType::Json | DataType::Jsonb => TypeCategory::Json,
            DataType::Array => TypeCategory::Array,
            DataType::Oid | DataType::RegClass | DataType::Int2Vector | DataType::OidVector | DataType::PgNodeTree => TypeCategory::Internal,
        }
    }

    pub fn size(&self) -> Option<usize> {
        match self {
            DataType::Boolean => Some(1),
            DataType::SmallInt => Some(2),
            DataType::Integer => Some(4),
            DataType::BigInt => Some(8),
            DataType::Real => Some(4),
            DataType::DoublePrecision => Some(8),
            DataType::Numeric => None,
            DataType::Char => None,
            DataType::VarChar => None,
            DataType::Text => None,
            DataType::ByteA => None,
            DataType::Date => Some(4),
            DataType::Time => Some(8),
            DataType::TimeTz => Some(12),
            DataType::Timestamp => Some(8),
            DataType::TimestampTz => Some(8),
            DataType::Interval => Some(16),
            DataType::Uuid => Some(16),
            DataType::Json => None,
            DataType::Jsonb => None,
            DataType::Array => None,
            DataType::Oid => Some(4),
            DataType::RegClass => Some(4),
            DataType::Int2Vector => None,
            DataType::OidVector => None,
            DataType::PgNodeTree => None,
        }
    }

    pub fn is_fixed_width(&self) -> bool {
        self.size().is_some()
    }

    pub fn from_name(name: &str) -> Option<Self> {
        match name.to_lowercase().as_str() {
            "bool" | "boolean" => Some(DataType::Boolean),
            "int2" | "smallint" => Some(DataType::SmallInt),
            "int4" | "integer" | "int" => Some(DataType::Integer),
            "int8" | "bigint" => Some(DataType::BigInt),
            "float4" | "real" => Some(DataType::Real),
            "float8" | "double precision" => Some(DataType::DoublePrecision),
            "numeric" | "decimal" => Some(DataType::Numeric),
            "bpchar" | "char" | "character" => Some(DataType::Char),
            "varchar" | "character varying" => Some(DataType::VarChar),
            "text" => Some(DataType::Text),
            "bytea" => Some(DataType::ByteA),
            "date" => Some(DataType::Date),
            "time" | "time without time zone" => Some(DataType::Time),
            "timetz" | "time with time zone" => Some(DataType::TimeTz),
            "timestamp" | "timestamp without time zone" => Some(DataType::Timestamp),
            "timestamptz" | "timestamp with time zone" => Some(DataType::TimestampTz),
            "interval" => Some(DataType::Interval),
            "uuid" => Some(DataType::Uuid),
            "json" => Some(DataType::Json),
            "jsonb" => Some(DataType::Jsonb),
            "uuid" => Some(DataType::Uuid),
            _ => None,
        }
    }
}

impl fmt::Display for DataType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.name())
    }
}

impl FromStr for DataType {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        DataType::from_name(s).ok_or_else(|| format!("Unknown data type: {}", s))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TypeCategory {
    Boolean,
    Integer,
    Numeric,
    String,
    Binary,
    Datetime,
    Uuid,
    Json,
    Array,
    Internal,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ColumnDef {
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
    pub default: Option<Expr>,
    pub constraints: Vec<ColumnConstraint>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ColumnConstraint {
    PrimaryKey,
    NotNull,
    Unique,
    Check(Expr),
    ForeignKey { table: String, columns: Vec<String> },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TableSchema {
    pub columns: Vec<ColumnDef>,
    pub primary_key: Option<Vec<String>>,
    pub unique_constraints: Vec<Vec<String>>,
    pub foreign_keys: Vec<ForeignKeyDef>,
    pub indexes: Vec<IndexDef>,
}

impl TableSchema {
    pub fn new(columns: Vec<ColumnDef>) -> Self {
        let primary_key = columns
            .iter()
            .filter(|c| c.constraints.iter().any(|c| matches!(c, ColumnConstraint::PrimaryKey)))
            .map(|c| c.name.clone())
            .collect::<Vec<_>>();
        let primary_key = if primary_key.is_empty() { None } else { Some(primary_key) };

        TableSchema {
            columns,
            primary_key,
            unique_constraints: Vec::new(),
            foreign_keys: Vec::new(),
            indexes: Vec::new(),
        }
    }

    pub fn column(&self, name: &str) -> Option<&ColumnDef> {
        self.columns.iter().find(|c| c.name == name)
    }

    pub fn column_index(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|c| c.name == name)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ForeignKeyDef {
    pub name: String,
    pub columns: Vec<String>,
    pub ref_table: String,
    pub ref_columns: Vec<String>,
    pub on_delete: ReferentialAction,
    pub on_update: ReferentialAction,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReferentialAction {
    Cascade,
    Restrict,
    SetNull,
    SetDefault,
    NoAction,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IndexDef {
    pub name: String,
    pub table: String,
    pub columns: Vec<String>,
    pub unique: bool,
    pub method: IndexMethod,
    pub where_clause: Option<Expr>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum IndexMethod {
    BTree,
    Hash,
    Gist,
    Gin,
    SpGist,
    Brin,
}

impl Default for IndexMethod {
    fn default() -> Self {
        IndexMethod::BTree
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Expr {
    Literal(ScalarValue),
    Column(String),
    BinaryOp {
        left: Box<Expr>,
        op: BinaryOp,
        right: Box<Expr>,
    },
    UnaryOp {
        op: UnaryOp,
        expr: Box<Expr>,
    },
    Cast {
        expr: Box<Expr>,
        data_type: DataType,
    },
    FunctionCall {
        name: String,
        args: Vec<Expr>,
        distinct: bool,
        filter: Option<Box<Expr>>,
        null_treatment: NullTreatment,
        over: Option<WindowSpec>,
    },
    Case {
        operand: Option<Box<Expr>>,
        when_then: Vec<(Expr, Expr)>,
        else_result: Option<Box<Expr>>,
    },
    Between {
        expr: Box<Expr>,
        negated: bool,
        low: Box<Expr>,
        high: Box<Expr>,
    },
    InList {
        expr: Box<Expr>,
        list: Vec<Expr>,
        negated: bool,
    },
    InSubquery {
        expr: Box<Expr>,
        subquery: Box<Query>,
        negated: bool,
    },
    Exists {
        subquery: Box<Query>,
        negated: bool,
    },
    Subquery(Box<Query>),
    ScalarSubquery(Box<Query>),
    Array(Vec<Expr>),
    ArraySubscript {
        expr: Box<Expr>,
        index: Box<Expr>,
    },
    Tuple(Vec<Expr>),
    Wildcard,
    QualifiedWildcard(String),
    Placeholder { id: usize },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum BinaryOp {
    Plus,
    Minus,
    Multiply,
    Divide,
    Modulo,
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
    And,
    Or,
    Like,
    NotLike,
    ILike,
    NotILike,
    SimilarTo,
    NotSimilarTo,
    Concat,
    IsDistinctFrom,
    IsNotDistinctFrom,
    BitwiseAnd,
    BitwiseOr,
    BitwiseXor,
    BitwiseShiftLeft,
    BitwiseShiftRight,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum UnaryOp {
    Plus,
    Minus,
    Not,
    BitwiseNot,
    IsNull,
    IsNotNull,
    IsTrue,
    IsNotTrue,
    IsFalse,
    IsNotFalse,
    IsUnknown,
    IsNotUnknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NullTreatment {
    RespectNulls,
    IgnoreNulls,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WindowSpec {
    pub partition_by: Vec<Expr>,
    pub order_by: Vec<OrderByExpr>,
    pub frame: Option<WindowFrame>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WindowFrame {
    pub units: FrameUnits,
    pub start: FrameBound,
    pub end: FrameBound,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FrameUnits {
    Rows,
    Range,
    Groups,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum FrameBound {
    CurrentRow,
    Preceding(u64),
    Following(u64),
    UnboundedPreceding,
    UnboundedFollowing,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OrderByExpr {
    pub expr: Expr,
    pub asc: bool,
    pub nulls_first: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ScalarValue {
    Null,
    Boolean(bool),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    UInt16(u16),
    UInt32(u32),
    UInt64(u64),
    Float32(f32),
    Float64(f64),
    Decimal(String),
    Utf8(String),
    Binary(Vec<u8>),
    Date(i32),
    Time(i64),
    TimeTz(i64, i32),
    Timestamp(i64),
    TimestampTz(i64),
    Interval(IntervalValue),
    Uuid(uuid::Uuid),
    Json(serde_json::Value),
    Jsonb(serde_json::Value),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct IntervalValue {
    pub months: i32,
    pub days: i32,
    pub microseconds: i64,
}

impl ScalarValue {
    pub fn data_type(&self) -> DataType {
        match self {
            ScalarValue::Null => DataType::Integer,
            ScalarValue::Boolean(_) => DataType::Boolean,
            ScalarValue::Int16(_) => DataType::SmallInt,
            ScalarValue::Int32(_) => DataType::Integer,
            ScalarValue::Int64(_) => DataType::BigInt,
            ScalarValue::UInt16(_) => DataType::SmallInt,
            ScalarValue::UInt32(_) => DataType::Integer,
            ScalarValue::UInt64(_) => DataType::BigInt,
            ScalarValue::Float32(_) => DataType::Real,
            ScalarValue::Float64(_) => DataType::DoublePrecision,
            ScalarValue::Decimal(_) => DataType::Numeric,
            ScalarValue::Utf8(_) => DataType::Text,
            ScalarValue::Binary(_) => DataType::ByteA,
            ScalarValue::Date(_) => DataType::Date,
            ScalarValue::Time(_) => DataType::Time,
            ScalarValue::TimeTz(_, _) => DataType::TimeTz,
            ScalarValue::Timestamp(_) => DataType::Timestamp,
            ScalarValue::TimestampTz(_) => DataType::TimestampTz,
            ScalarValue::Interval(_) => DataType::Interval,
            ScalarValue::Uuid(_) => DataType::Uuid,
            ScalarValue::Json(_) => DataType::Json,
            ScalarValue::Jsonb(_) => DataType::Jsonb,
        }
    }

    pub fn is_null(&self) -> bool {
        matches!(self, ScalarValue::Null)
    }
}

impl fmt::Display for ScalarValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ScalarValue::Null => write!(f, "NULL"),
            ScalarValue::Boolean(v) => write!(f, "{}", v),
            ScalarValue::Int16(v) => write!(f, "{}", v),
            ScalarValue::Int32(v) => write!(f, "{}", v),
            ScalarValue::Int64(v) => write!(f, "{}", v),
            ScalarValue::UInt16(v) => write!(f, "{}", v),
            ScalarValue::UInt32(v) => write!(f, "{}", v),
            ScalarValue::UInt64(v) => write!(f, "{}", v),
            ScalarValue::Float32(v) => write!(f, "{}", v),
            ScalarValue::Float64(v) => write!(f, "{}", v),
            ScalarValue::Decimal(v) => write!(f, "{}", v),
            ScalarValue::Utf8(v) => write!(f, "'{}'", v.replace("'", "''")),
            ScalarValue::Binary(v) => write!(f, "\\x{}", hex::encode(v)),
            ScalarValue::Date(v) => write!(f, "DATE '{}'", v),
            ScalarValue::Time(v) => write!(f, "TIME '{}'", v),
            ScalarValue::TimeTz(v, tz) => write!(f, "TIME '{} {}'", v, tz),
            ScalarValue::Timestamp(v) => write!(f, "TIMESTAMP '{}'", v),
            ScalarValue::TimestampTz(v) => write!(f, "TIMESTAMPTZ '{}'", v),
            ScalarValue::Interval(v) => write!(f, "INTERVAL '{} months {} days {} microseconds'", v.months, v.days, v.microseconds),
            ScalarValue::Uuid(v) => write!(f, "'{}'", v),
            ScalarValue::Json(v) => write!(f, "{}", v),
            ScalarValue::Jsonb(v) => write!(f, "{}", v),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Query {
    pub with: Vec<CteDef>,
    pub body: SetExpr,
    pub order_by: Vec<OrderByExpr>,
    pub limit: Option<Expr>,
    pub offset: Option<Expr>,
    pub fetch: Option<Fetch>,
    pub for_clause: Option<ForClause>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CteDef {
    pub name: String,
    pub columns: Vec<String>,
    pub query: Box<Query>,
    pub recursive: bool,
    pub materialized: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum SetExpr {
    Select(Select),
    Values(Values),
    SetOperation {
        left: Box<SetExpr>,
        op: SetOperation,
        right: Box<SetExpr>,
        all: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Select {
    pub distinct: bool,
    pub projection: Vec<SelectItem>,
    pub from: Vec<TableFactor>,
    pub where_clause: Option<Expr>,
    pub group_by: Vec<Expr>,
    pub having: Option<Expr>,
    pub window: Vec<WindowDef>,
    pub qualify: Option<Expr>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SelectItem {
    pub expr: Expr,
    pub alias: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Values {
    pub rows: Vec<Vec<Expr>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SetOperation {
    Union,
    Intersect,
    Except,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Fetch {
    pub quantity: Expr,
    pub percent: bool,
    pub with_ties: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ForClause {
    pub lock: LockType,
    pub tables: Vec<String>,
    pub where_clause: Option<Expr>,
    pub wait: Option<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LockType {
    Update,
    NoKeyUpdate,
    Share,
    KeyShare,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TableFactor {
    pub relation: TableReference,
    pub alias: Option<TableAlias>,
    pub pivot: Option<Pivot>,
    pub unpivot: Option<Unpivot>,
    pub sample: Option<TableSample>,
    pub json_path: Option<Expr>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TableReference {
    pub catalog: Option<String>,
    pub schema: Option<String>,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TableAlias {
    pub name: String,
    pub columns: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Pivot {
    pub aggregate: Vec<Expr>,
    pub for_columns: Vec<Expr>,
    pub in_values: Vec<Vec<Expr>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Unpivot {
    pub value_column: String,
    pub name_column: String,
    pub columns: Vec<Expr>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TableSample {
    pub method: SampleMethod,
    pub quantity: Expr,
    pub repeatable: Option<Expr>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SampleMethod {
    Bernoulli,
    System,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WindowDef {
    pub name: String,
    pub spec: WindowSpec,
}

impl fmt::Display for DataType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.name())
    }
}