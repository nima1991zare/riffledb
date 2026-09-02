use crate::types::*;
use crate::{Result, SqlError};
use std::collections::HashMap;
use std::sync::Arc;
use parking_lot::RwLock;
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct Analyzer {
    catalog: Arc<Catalog>,
    type_coercion: TypeCoercion,
}

impl Analyzer {
    pub fn new(catalog: Arc<Catalog>) -> Self {
        Self {
            catalog,
            type_coercion: TypeCoercion::new(),
        }
    }

    pub fn analyze_query(&self, query: Query) -> Result<AnalyzedQuery> {
        let mut ctx = AnalysisContext::new(self.catalog.clone());
        let analyzed = self.analyze_query_inner(&mut ctx, query)?;
        Ok(analyzed)
    }

    fn analyze_query_inner(&self, ctx: &mut AnalysisContext, query: Query) -> Result<AnalyzedQuery> {
        let with = query.with.into_iter().map(|c| self.analyze_cte(ctx, c)).collect::<Result<Vec<_>>>()?;
        let body = self.analyze_set_expr(ctx, query.body)?;
        let order_by = query.order_by.into_iter().map(|o| self.analyze_order_by(ctx, o)).collect::<Result<Vec<_>>>()?;
        let limit = query.limit.map(|l| self.analyze_expr(ctx, l)).transpose()?;
        let offset = query.offset.map(|o| self.analyze_expr(ctx, o)).transpose()?;
        let fetch = query.fetch.map(|f| self.analyze_fetch(ctx, f)).transpose()?;
        let for_clause = query.for_clause.map(|f| self.analyze_for_clause(ctx, f)).transpose()?;

        Ok(AnalyzedQuery {
            with,
            body,
            order_by,
            limit,
            offset,
            fetch,
            for_clause,
            output_schema: ctx.output_schema(),
        })
    }

    fn analyze_cte(&self, ctx: &mut AnalysisContext, cte: CteDef) -> Result<AnalyzedCte> {
        let mut child_ctx = ctx.child();
        let query = self.analyze_query_inner(&mut child_ctx, *cte.query)?;
        let output_schema = child_ctx.output_schema();
        for (i, col) in cte.columns.iter().enumerate() {
            if i < output_schema.columns.len() {
                child_ctx.bind_column(col.clone(), output_schema.columns[i].clone());
            }
        }
        Ok(AnalyzedCte {
            name: cte.name,
            columns: cte.columns,
            query: Box::new(query),
            recursive: cte.recursive,
            materialized: cte.materialized,
        })
    }

    fn analyze_set_expr(&self, ctx: &mut AnalysisContext, set_expr: SetExpr) -> Result<AnalyzedSetExpr> {
        match set_expr {
            SetExpr::Select(select) => Ok(AnalyzedSetExpr::Select(self.analyze_select(ctx, select)?)),
            SetExpr::Values(values) => Ok(AnalyzedSetExpr::Values(self.analyze_values(ctx, values)?)),
            SetExpr::SetOperation { left, op, right, all } => Ok(AnalyzedSetExpr::SetOperation {
                left: Box::new(self.analyze_set_expr(ctx, *left)?),
                op,
                right: Box::new(self.analyze_set_expr(ctx, *right)?),
                all,
            }),
        }
    }

    fn analyze_select(&self, ctx: &mut AnalysisContext, select: Select) -> Result<AnalyzedSelect> {
        let from = select.from.into_iter().map(|t| self.analyze_table_factor(ctx, t)).collect::<Result<Vec<_>>>()?;
        let where_clause = select.where_clause.map(|w| self.analyze_expr(ctx, w)).transpose()?;
        let group_by = select.group_by.into_iter().map(|g| self.analyze_expr(ctx, g)).collect::<Result<Vec<_>>>()?;
        let having = select.having.map(|h| self.analyze_expr(ctx, h)).transpose()?;
        let projection = select.projection.into_iter().map(|p| self.analyze_select_item(ctx, p)).collect::<Result<Vec<_>>>()?;
        let window = select.window.into_iter().map(|w| self.analyze_window_def(ctx, w)).collect::<Result<Vec<_>>>?;

        Ok(AnalyzedSelect {
            distinct: select.distinct,
            projection,
            from,
            where_clause,
            group_by,
            having,
            window,
            qualify: select.qualify.map(|q| self.analyze_expr(ctx, q)).transpose()?,
        })
    }

    fn analyze_table_factor(&self, ctx: &mut AnalysisContext, factor: TableFactor) -> Result<AnalyzedTableFactor> {
        let table = self.catalog.get_table(&factor.relation.schema.unwrap_or_else(|| "public".to_string()), &factor.relation.name)?;
        let alias = factor.alias.map(|a| TableAlias {
            name: a.name,
            columns: a.columns,
        });
        let schema = if let Some(alias) = &alias {
            if !alias.columns.is_empty() {
                let mut aliased = table.schema.clone();
                for (i, col) in alias.columns.iter().enumerate() {
                    if i < aliased.columns.len() {
                        aliased.columns[i].name = col.clone();
                    }
                }
                aliased
            } else {
                table.schema.clone()
            }
        } else {
            table.schema.clone()
        };
        ctx.add_table_source(factor.relation.name.clone(), schema.clone());
        Ok(AnalyzedTableFactor {
            table: table.clone(),
            alias,
            schema,
            pivot: None,
            unpivot: None,
            sample: None,
            json_path: None,
        })
    }

    fn analyze_select_item(&self, ctx: &mut AnalysisContext, item: SelectItem) -> Result<AnalyzedSelectItem> {
        let analyzed_expr = self.analyze_expr(ctx, item.expr)?;
        let data_type = analyzed_expr.data_type();
        let alias = item.alias.unwrap_or_else(|| format!("col_{}", ctx.next_column_id()));
        Ok(AnalyzedSelectItem {
            expr: analyzed_expr,
            alias,
            data_type,
        })
    }

    fn analyze_expr(&self, ctx: &mut AnalysisContext, expr: Expr) -> Result<AnalyzedExpr> {
        match expr {
            Expr::Literal(value) => Ok(AnalyzedExpr::Literal { value: value.clone(), data_type: value.data_type() }),
            Expr::Column(name) => {
                if let Some((table, column)) = ctx.resolve_column(&name) {
                    Ok(AnalyzedExpr::Column {
                        table: table.clone(),
                        column: column.clone(),
                        data_type: column.data_type,
                    })
                } else {
                    Err(SqlError::Analysis(format!("Column '{}' not found", name)))
                }
            }
            Expr::BinaryOp { left, op, right } => {
                let left = self.analyze_expr(ctx, *left)?;
                let right = self.analyze_expr(ctx, *right)?;
                let (left, right) = self.type_coercion.coerce_binary(left, right, op)?;
                let data_type = self.result_type_binary(&left, &right, op)?;
                Ok(AnalyzedExpr::BinaryOp {
                    left: Box::new(left),
                    op,
                    right: Box::new(right),
                    data_type,
                })
            }
            Expr::UnaryOp { op, expr } => {
                let expr = self.analyze_expr(ctx, *expr)?;
                let data_type = self.result_type_unary(&expr, op)?;
                Ok(AnalyzedExpr::UnaryOp {
                    op,
                    expr: Box::new(expr),
                    data_type,
                })
            }
            Expr::Cast { expr, data_type } => {
                let expr = self.analyze_expr(ctx, *expr)?;
                Ok(AnalyzedExpr::Cast {
                    expr: Box::new(expr),
                    data_type,
                })
            }
            Expr::FunctionCall { name, args, distinct, filter, null_treatment, over } => {
                let func = self.catalog.get_function(&name)?;
                let analyzed_args = args.into_iter().map(|a| self.analyze_expr(ctx, a)).collect::<Result<Vec<_>>>()?;
                let analyzed_filter = filter.map(|f| self.analyze_expr(ctx, *f)).transpose()?;
                let analyzed_over = over.map(|o| self.analyze_window_spec(ctx, o)).transpose()?;
                let return_type = func.return_type(&analyzed_args)?;
                Ok(AnalyzedExpr::FunctionCall {
                    name,
                    function: func.clone(),
                    args: analyzed_args,
                    distinct,
                    filter: analyzed_filter,
                    null_treatment,
                    over: analyzed_over,
                    data_type: return_type,
                })
            }
            Expr::Case { operand, when_then, else_result } => {
                let operand = operand.map(|o| self.analyze_expr(ctx, *o)).transpose()?;
                let mut result_type = None;
                let analyzed_when_then = when_then.into_iter().map(|(w, t)| {
                    let when = self.analyze_expr(ctx, w)?;
                    let then = self.analyze_expr(ctx, t)?;
                    if result_type.is_none() {
                        result_type = Some(then.data_type());
                    }
                    Ok((when, then))
                }).collect::<Result<Vec<_>>>()?;
                let analyzed_else = else_result.map(|e| self.analyze_expr(ctx, *e)).transpose()?;
                let data_type = result_type.unwrap_or(DataType::Integer);
                Ok(AnalyzedExpr::Case {
                    operand,
                    when_then: analyzed_when_then,
                    else_result: analyzed_else,
                    data_type,
                })
            }
            Expr::Between { expr, negated, low, high } => {
                let expr = self.analyze_expr(ctx, *expr)?;
                let low = self.analyze_expr(ctx, *low)?;
                let high = self.analyze_expr(ctx, *high)?;
                Ok(AnalyzedExpr::Between {
                    expr: Box::new(expr),
                    negated,
                    low: Box::new(low),
                    high: Box::new(high),
                    data_type: DataType::Boolean,
                })
            }
            Expr::InList { expr, list, negated } => {
                let expr = self.analyze_expr(ctx, *expr)?;
                let list = list.into_iter().map(|e| self.analyze_expr(ctx, e)).collect::<Result<Vec<_>>>()?;
                Ok(AnalyzedExpr::InList {
                    expr: Box::new(expr),
                    list,
                    negated,
                    data_type: DataType::Boolean,
                })
            }
            Expr::InSubquery { expr, subquery, negated } => {
                let expr = self.analyze_expr(ctx, *expr)?;
                let subquery = self.analyze_query_inner(ctx, *subquery)?;
                Ok(AnalyzedExpr::InSubquery {
                    expr: Box::new(expr),
                    subquery: Box::new(subquery),
                    negated,
                    data_type: DataType::Boolean,
                })
            }
            Expr::Exists { subquery, negated } => {
                let subquery = self.analyze_query_inner(ctx, *subquery)?;
                Ok(AnalyzedExpr::Exists {
                    subquery: Box::new(subquery),
                    negated,
                    data_type: DataType::Boolean,
                })
            }
            Expr::Subquery(subquery) => {
                let subquery = self.analyze_query_inner(ctx, *subquery)?;
                Ok(AnalyzedExpr::Subquery(Box::new(subquery)))
            }
            Expr::ScalarSubquery(subquery) => {
                let subquery = self.analyze_query_inner(ctx, *subquery)?;
                Ok(AnalyzedExpr::ScalarSubquery(Box::new(subquery)))
            }
            Expr::Array(elements) => {
                let elements = elements.into_iter().map(|e| self.analyze_expr(ctx, e)).collect::<Result<Vec<_>>>()?;
                let data_type = elements.first().map(|e| e.data_type()).unwrap_or(DataType::Integer);
                Ok(AnalyzedExpr::Array { elements, data_type: DataType::Array })
            }
            Expr::Wildcard => {
                let columns = ctx.all_columns();
                Ok(AnalyzedExpr::Wildcard { columns })
            }
            Expr::QualifiedWildcard(table) => {
                let columns = ctx.table_columns(&table);
                Ok(AnalyzedExpr::Wildcard { columns })
            }
            Expr::Placeholder { id } => {
                Ok(AnalyzedExpr::Placeholder { id, data_type: DataType::Integer })
            }
            _ => Err(SqlError::Analysis(format!("Unsupported expression in analysis: {:?}", expr))),
        }
    }

    fn result_type_binary(&self, left: &AnalyzedExpr, right: &AnalyzedExpr, op: BinaryOp) -> Result<DataType> {
        match op {
            BinaryOp::Plus | BinaryOp::Minus | BinaryOp::Multiply | BinaryOp::Divide | BinaryOp::Modulo => {
                self.type_coercion.common_numeric_type(left.data_type(), right.data_type())
            }
            BinaryOp::Eq | BinaryOp::NotEq | BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq
            | BinaryOp::And | BinaryOp::Or | BinaryOp::Like | BinaryOp::NotLike | BinaryOp::ILike | BinaryOp::NotILike
            | BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom => Ok(DataType::Boolean),
            BinaryOp::Concat => Ok(DataType::Text),
            _ => Ok(DataType::Boolean),
        }
    }

    fn result_type_unary(&self, expr: &AnalyzedExpr, op: UnaryOp) -> Result<DataType> {
        match op {
            UnaryOp::Plus | UnaryOp::Minus | UnaryOp::BitwiseNot => Ok(expr.data_type()),
            UnaryOp::Not | UnaryOp::IsNull | UnaryOp::IsNotNull | UnaryOp::IsTrue | UnaryOp::IsNotTrue
            | UnaryOp::IsFalse | UnaryOp::IsNotFalse | UnaryOp::IsUnknown | UnaryOp::IsNotUnknown => Ok(DataType::Boolean),
        }
    }

    fn analyze_order_by(&self, ctx: &mut AnalysisContext, order: OrderByExpr) -> Result<AnalyzedOrderBy> {
        let expr = self.analyze_expr(ctx, order.expr)?;
        Ok(AnalyzedOrderBy {
            expr,
            asc: order.asc,
            nulls_first: order.nulls_first,
        })
    }

    fn analyze_fetch(&self, ctx: &mut AnalysisContext, fetch: Fetch) -> Result<Fetch> {
        Ok(Fetch {
            quantity: self.analyze_expr(ctx, fetch.quantity)?,
            percent: fetch.percent,
            with_ties: fetch.with_ties,
        })
    }

    fn analyze_for_clause(&self, ctx: &mut AnalysisContext, for_clause: ForClause) -> Result<ForClause> {
        Ok(for_clause)
    }

    fn analyze_window_def(&self, ctx: &mut AnalysisContext, window: WindowDef) -> Result<AnalyzedWindowDef> {
        Ok(AnalyzedWindowDef {
            name: window.name,
            spec: self.analyze_window_spec(ctx, window.spec)?,
        })
    }

    fn analyze_window_spec(&self, ctx: &mut AnalysisContext, spec: WindowSpec) -> Result<AnalyzedWindowSpec> {
        Ok(AnalyzedWindowSpec {
            partition_by: spec.partition_by.into_iter().map(|e| self.analyze_expr(ctx, e)).collect::<Result<Vec<_>>>?,
            order_by: spec.order_by.into_iter().map(|o| self.analyze_order_by(ctx, o)).collect::<Result<Vec<_>>>?,
            frame: spec.frame.map(|f| self.analyze_window_frame(ctx, f)).transpose()?,
        })
    }

    fn analyze_window_frame(&self, ctx: &mut AnalysisContext, frame: WindowFrame) -> Result<AnalyzedWindowFrame> {
        Ok(AnalyzedWindowFrame {
            units: frame.units,
            start: frame.start,
            end: frame.end,
        })
    }

    fn analyze_values(&self, ctx: &mut AnalysisContext, values: Values) -> Result<AnalyzedValues> {
        let rows = values.rows.into_iter().map(|row| {
            row.into_iter().map(|e| self.analyze_expr(ctx, e)).collect::<Result<Vec<_>>>()
        }).collect::<Result<Vec<_>>>?;

        let column_types = if let Some(first_row) = rows.first() {
            first_row.iter().map(|e| e.data_type()).collect()
        } else {
            Vec::new()
        };

        Ok(AnalyzedValues { rows, column_types })
    }
}

pub struct AnalysisContext {
    catalog: Arc<Catalog>,
    table_sources: HashMap<String, TableSchema>,
    column_map: HashMap<String, (String, ColumnDef)>,
    column_counter: usize,
    cte_schemas: HashMap<String, TableSchema>,
}

impl AnalysisContext {
    pub fn new(catalog: Arc<Catalog>) -> Self {
        Self {
            catalog,
            table_sources: HashMap::new(),
            column_map: HashMap::new(),
            column_counter: 0,
            cte_schemas: HashMap::new(),
        }
    }

    pub fn child(&self) -> Self {
        Self {
            catalog: self.catalog.clone(),
            table_sources: HashMap::new(),
            column_map: HashMap::new(),
            column_counter: 0,
            cte_schemas: self.cte_schemas.clone(),
        }
    }

    pub fn add_table_source(&mut self, name: String, schema: TableSchema) {
        for col in &schema.columns {
            self.column_map.insert(format!("{}.{}", name, col.name), (name.clone(), col.clone()));
            self.column_map.insert(col.name.clone(), (name.clone(), col.clone()));
        }
        self.table_sources.insert(name, schema);
    }

    pub fn resolve_column(&self, name: &str) -> Option<(&String, &ColumnDef)> {
        self.column_map.get(name).map(|(t, c)| (t, c))
    }

    pub fn table_columns(&self, table: &str) -> Vec<ColumnDef> {
        self.table_sources.get(table).map(|s| s.columns.clone()).unwrap_or_default()
    }

    pub fn all_columns(&self) -> Vec<ColumnDef> {
        self.table_sources.values().flat_map(|s| s.columns.clone()).collect()
    }

    pub fn next_column_id(&mut self) -> usize {
        self.column_counter += 1;
        self.column_counter
    }

    pub fn output_schema(&self) -> TableSchema {
        TableSchema::new(self.all_columns())
    }
}

#[derive(Debug, Clone)]
pub struct TypeCoercion;

impl TypeCoercion {
    pub fn new() -> Self {
        Self
    }

    pub fn coerce_binary(&self, left: AnalyzedExpr, right: AnalyzedExpr, op: BinaryOp) -> Result<(AnalyzedExpr, AnalyzedExpr)> {
        let common = self.common_type(left.data_type(), right.data_type())?;
        let left = if left.data_type() != common { self.cast_expr(left, common)? } else { left };
        let right = if right.data_type() != common { self.cast_expr(right, common)? } else { right };
        Ok((left, right))
    }

    pub fn common_type(&self, left: DataType, right: DataType) -> Result<DataType> {
        if left == right {
            return Ok(left);
        }
        match (left.category(), right.category()) {
            (TypeCategory::Integer, TypeCategory::Integer) => Ok(DataType::BigInt),
            (TypeCategory::Integer, TypeCategory::Numeric) | (TypeCategory::Numeric, TypeCategory::Integer) => Ok(DataType::Numeric),
            (TypeCategory::Numeric, TypeCategory::Numeric) => Ok(DataType::Numeric),
            (TypeCategory::Integer, TypeCategory::Numeric) | (TypeCategory::Numeric, TypeCategory::Integer) => Ok(DataType::Numeric),
            (TypeCategory::String, TypeCategory::String) => Ok(DataType::Text),
            _ => Ok(DataType::Text),
        }
    }

    pub fn common_numeric_type(&self, left: DataType, right: DataType) -> Result<DataType> {
        self.common_type(left, right)
    }

    fn cast_expr(&self, expr: AnalyzedExpr, target: DataType) -> Result<AnalyzedExpr> {
        Ok(AnalyzedExpr::Cast {
            expr: Box::new(expr),
            data_type: target,
        })
    }
}

#[derive(Debug, Clone)]
pub struct AnalyzedQuery {
    pub with: Vec<AnalyzedCte>,
    pub body: AnalyzedSetExpr,
    pub order_by: Vec<AnalyzedOrderBy>,
    pub limit: Option<AnalyzedExpr>,
    pub offset: Option<AnalyzedExpr>,
    pub fetch: Option<Fetch>,
    pub for_clause: Option<ForClause>,
    pub output_schema: TableSchema,
}

#[derive(Debug, Clone)]
pub struct AnalyzedCte {
    pub name: String,
    pub columns: Vec<String>,
    pub query: Box<AnalyzedQuery>,
    pub recursive: bool,
    pub materialized: Option<bool>,
}

#[derive(Debug, Clone)]
pub enum AnalyzedSetExpr {
    Select(AnalyzedSelect),
    Values(AnalyzedValues),
    SetOperation {
        left: Box<AnalyzedSetExpr>,
        op: SetOperation,
        right: Box<AnalyzedSetExpr>,
        all: bool,
    },
}

#[derive(Debug, Clone)]
pub struct AnalyzedSelect {
    pub distinct: bool,
    pub projection: Vec<AnalyzedSelectItem>,
    pub from: Vec<AnalyzedTableFactor>,
    pub where_clause: Option<AnalyzedExpr>,
    pub group_by: Vec<AnalyzedExpr>,
    pub having: Option<AnalyzedExpr>,
    pub window: Vec<AnalyzedWindowDef>,
    pub qualify: Option<AnalyzedExpr>,
}

#[derive(Debug, Clone)]
pub struct AnalyzedSelectItem {
    pub expr: AnalyzedExpr,
    pub alias: String,
    pub data_type: DataType,
}

#[derive(Debug, Clone)]
pub struct AnalyzedTableFactor {
    pub table: TableMetadata,
    pub alias: Option<TableAlias>,
    pub schema: TableSchema,
    pub pivot: Option<Pivot>,
    pub unpivot: Option<Unpivot>,
    pub sample: Option<TableSample>,
    pub json_path: Option<Expr>,
}

#[derive(Debug, Clone)]
pub struct AnalyzedExpr {
    pub kind: AnalyzedExprKind,
}

impl AnalyzedExpr {
    pub fn data_type(&self) -> DataType {
        match &self.kind {
            AnalyzedExprKind::Literal { data_type, .. } => *data_type,
            AnalyzedExprKind::Column { data_type, .. } => *data_type,
            AnalyzedExprKind::BinaryOp { data_type, .. } => *data_type,
            AnalyzedExprKind::UnaryOp { data_type, .. } => *data_type,
            AnalyzedExprKind::Cast { data_type, .. } => *data_type,
            AnalyzedExprKind::FunctionCall { data_type, .. } => *data_type,
            AnalyzedExprKind::Case { data_type, .. } => *data_type,
            AnalyzedExprKind::Between { data_type, .. } => *data_type,
            AnalyzedExprKind::InList { data_type, .. } => *data_type,
            AnalyzedExprKind::InSubquery { data_type, .. } => *data_type,
            AnalyzedExprKind::Exists { data_type, .. } => *data_type,
            AnalyzedExprKind::Subquery(_) => DataType::Integer,
            AnalyzedExprKind::ScalarSubquery(_) => DataType::Integer,
            AnalyzedExprKind::Array { data_type, .. } => *data_type,
            AnalyzedExprKind::Wildcard { .. } => DataType::Integer,
            AnalyzedExprKind::Placeholder { data_type, .. } => *data_type,
        }
    }
}

#[derive(Debug, Clone)]
pub enum AnalyzedExprKind {
    Literal { value: ScalarValue, data_type: DataType },
    Column { table: String, column: ColumnDef, data_type: DataType },
    BinaryOp { left: Box<AnalyzedExpr>, op: BinaryOp, right: Box<AnalyzedExpr>, data_type: DataType },
    UnaryOp { op: UnaryOp, expr: Box<AnalyzedExpr>, data_type: DataType },
    Cast { expr: Box<AnalyzedExpr>, data_type: DataType },
    FunctionCall { name: String, function: Arc<FunctionMetadata>, args: Vec<AnalyzedExpr>, distinct: bool, filter: Option<Box<AnalyzedExpr>>, null_treatment: NullTreatment, over: Option<AnalyzedWindowSpec>, data_type: DataType },
    Case { operand: Option<Box<AnalyzedExpr>>, when_then: Vec<(AnalyzedExpr, AnalyzedExpr)>, else_result: Option<Box<AnalyzedExpr>>, data_type: DataType },
    Between { expr: Box<AnalyzedExpr>, negated: bool, low: Box<AnalyzedExpr>, high: Box<AnalyzedExpr>, data_type: DataType },
    InList { expr: Box<AnalyzedExpr>, list: Vec<AnalyzedExpr>, negated: bool, data_type: DataType },
    InSubquery { expr: Box<AnalyzedExpr>, subquery: Box<AnalyzedQuery>, negated: bool, data_type: DataType },
    Exists { subquery: Box<AnalyzedQuery>, negated: bool, data_type: DataType },
    Subquery(Box<AnalyzedQuery>),
    ScalarSubquery(Box<AnalyzedQuery>),
    Array { elements: Vec<AnalyzedExpr>, data_type: DataType },
    Wildcard { columns: Vec<ColumnDef> },
    Placeholder { id: usize, data_type: DataType },
}

#[derive(Debug, Clone)]
pub struct AnalyzedOrderBy {
    pub expr: AnalyzedExpr,
    pub asc: bool,
    pub nulls_first: bool,
}

#[derive(Debug, Clone)]
pub struct AnalyzedValues {
    pub rows: Vec<Vec<AnalyzedExpr>>,
    pub column_types: Vec<DataType>,
}

#[derive(Debug, Clone)]
pub struct AnalyzedWindowDef {
    pub name: String,
    pub spec: AnalyzedWindowSpec,
}

#[derive(Debug, Clone)]
pub struct AnalyzedWindowSpec {
    pub partition_by: Vec<AnalyzedExpr>,
    pub order_by: Vec<AnalyzedOrderBy>,
    pub frame: Option<AnalyzedWindowFrame>,
}

#[derive(Debug, Clone)]
pub struct AnalyzedWindowFrame {
    pub units: FrameUnits,
    pub start: FrameBound,
    pub end: FrameBound,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableMetadata {
    pub id: Uuid,
    pub schema_name: String,
    pub name: String,
    pub schema: TableSchema,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FunctionMetadata {
    pub name: String,
    pub args: Vec<DataType>,
    pub return_type: DataType,
    pub variadic: bool,
    pub volatility: FunctionVolatility,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FunctionVolatility {
    Volatile,
    Stable,
    Immutable,
}

impl FunctionMetadata {
    pub fn return_type(&self, _args: &[AnalyzedExpr]) -> Result<DataType> {
        Ok(self.return_type)
    }
}

#[derive(Debug, Clone)]
pub struct Catalog {
    tables: RwLock<HashMap<String, TableMetadata>>,
    functions: RwLock<HashMap<String, FunctionMetadata>>,
}

impl Catalog {
    pub fn new() -> Self {
        let mut catalog = Self {
            tables: RwLock::new(HashMap::new()),
            functions: RwLock::new(HashMap::new()),
        };
        catalog.register_builtins();
        catalog
    }

    fn register_builtins(&mut self) {
        // Register built-in functions
        let funcs = vec![
            FunctionMetadata { name: "count".into(), args: vec![], return_type: DataType::BigInt, variadic: false, volatility: FunctionVolatility::Immutable },
            FunctionMetadata { name: "sum".into(), args: vec![DataType::BigInt], return_type: DataType::BigInt, variadic: false, volatility: FunctionVolatility::Immutable },
            FunctionMetadata { name: "avg".into(), args: vec![DataType::BigInt], return_type: DataType::DoublePrecision, variadic: false, volatility: FunctionVolatility::Immutable },
            FunctionMetadata { name: "min".into(), args: vec![DataType::BigInt], return_type: DataType::BigInt, variadic: false, volatility: FunctionVolatility::Immutable },
            FunctionMetadata { name: "max".into(), args: vec![DataType::BigInt], return_type: DataType::BigInt, variadic: false, volatility: FunctionVolatility::Immutable },
            FunctionMetadata { name: "now".into(), args: vec![], return_type: DataType::TimestampTz, variadic: false, volatility: FunctionVolatility::Volatile },
            FunctionMetadata { name: "current_timestamp".into(), args: vec![], return_type: DataType::TimestampTz, variadic: false, volatility: FunctionVolatility::Volatile },
        ];
        for func in funcs {
            self.functions.write().insert(func.name.clone(), func);
        }
    }

    pub fn get_table(&self, schema: &str, name: &str) -> Result<TableMetadata> {
        let key = format!("{}.{}", schema, name);
        self.tables.read().get(&key).cloned().ok_or_else(|| SqlError::Catalog(format!("Table '{}' not found", key)))
    }

    pub fn get_function(&self, name: &str) -> Result<Arc<FunctionMetadata>> {
        self.functions.read().get(name).cloned().map(Arc::new).ok_or_else(|| SqlError::Catalog(format!("Function '{}' not found", name)))
    }

    pub fn create_table(&self, schema: &str, name: &str, table_schema: TableSchema) -> Result<()> {
        let id = Uuid::new_v4();
        let metadata = TableMetadata {
            id,
            schema_name: schema.to_string(),
            name: name.to_string(),
            schema: table_schema,
        };
        let key = format!("{}.{}", schema, name);
        self.tables.write().insert(key, metadata);
        Ok(())
    }
}

impl Default for Catalog {
    fn default() -> Self {
        Self::new()
    }
}