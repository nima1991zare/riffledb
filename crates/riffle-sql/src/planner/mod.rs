use crate::analyzer::*;
use crate::types::*;
use crate::{Result, SqlError};
use std::collections::HashMap;
use std::sync::Arc;
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct Planner {
    catalog: Arc<Catalog>,
}

impl Planner {
    pub fn new(catalog: Arc<Catalog>) -> Self {
        Self { catalog }
    }

    pub fn plan_query(&self, analyzed: AnalyzedQuery) -> Result<LogicalPlan> {
        let mut ctx = PlanContext::new();
        let plan = self.plan_set_expr(&mut ctx, analyzed.body)?;
        let plan = self.apply_order_by(plan, analyzed.order_by)?;
        let plan = self.apply_limit_offset(plan, analyzed.limit, analyzed.offset)?;
        Ok(plan)
    }

    fn plan_set_expr(&self, ctx: &mut PlanContext, set_expr: AnalyzedSetExpr) -> Result<LogicalPlan> {
        match set_expr {
            AnalyzedSetExpr::Select(select) => self.plan_select(ctx, select),
            AnalyzedSetExpr::Values(values) => self.plan_values(ctx, values),
            AnalyzedSetExpr::SetOperation { left, op, right, all } => {
                let left_plan = self.plan_set_expr(ctx, *left)?;
                let right_plan = self.plan_set_expr(ctx, *right)?;
                Ok(LogicalPlan::SetOperation {
                    left: Box::new(left_plan),
                    op,
                    right: Box::new(right_plan),
                    all,
                })
            }
        }
    }

    fn plan_select(&self, ctx: &mut PlanContext, select: AnalyzedSelect) -> Result<LogicalPlan> {
        let mut plan = if select.from.is_empty() {
            LogicalPlan::Values(ValuesPlan { rows: vec![vec![]], column_types: vec![] })
        } else {
            let from_plans: Result<Vec<_>> = select.from.into_iter().map(|t| self.plan_table_factor(ctx, t)).collect();
            let mut from_plans = from_plans?;
            let base = from_plans.remove(0);
            if from_plans.is_empty() {
                base
            } else {
                let mut current = base;
                for next in from_plans {
                    current = LogicalPlan::Join {
                        left: Box::new(current),
                        right: Box::new(next),
                        join_type: JoinType::Inner,
                        condition: None,
                    };
                }
                current
            }
        };

        if let Some(where_clause) = select.where_clause {
            plan = LogicalPlan::Filter {
                input: Box::new(plan),
                predicate: where_clause,
            };
        }

        if !select.group_by.is_empty() {
            let agg_exprs = select.projection.iter().map(|p| p.expr.clone()).collect();
            plan = LogicalPlan::Aggregate {
                input: Box::new(plan),
                group_exprs: select.group_by,
                agg_exprs,
            };
        } else if select.projection.iter().any(|p| matches!(p.expr.kind, AnalyzedExprKind::FunctionCall { .. })) {
            let agg_exprs = select.projection.iter().map(|p| p.expr.clone()).collect();
            plan = LogicalPlan::Aggregate {
                input: Box::new(plan),
                group_exprs: vec![],
                agg_exprs,
            };
        }

        if !select.projection.is_empty() {
            let projections: Vec<_> = select.projection.into_iter().map(|p| (p.expr, p.alias)).collect();
            plan = LogicalPlan::Project {
                input: Box::new(plan),
                exprs: projections,
            };
        }

        if select.distinct {
            plan = LogicalPlan::Distinct {
                input: Box::new(plan),
            };
        }

        for window in select.window {
            plan = LogicalPlan::Window {
                input: Box::new(plan),
                window_specs: vec![window.spec],
            };
        }

        if let Some(qualify) = select.qualify {
            plan = LogicalPlan::Filter {
                input: Box::new(plan),
                predicate: qualify,
            };
        }

        Ok(plan)
    }

    fn plan_table_factor(&self, ctx: &mut PlanContext, factor: AnalyzedTableFactor) -> Result<LogicalPlan> {
        let table_id = factor.table.id;
        let schema = factor.schema.clone();
        let alias = factor.alias.map(|a| a.name);
        
        let scan = LogicalPlan::TableScan {
            table_id,
            schema,
            alias,
            predicate: None,
        };

        ctx.register_table(table_id, factor.table);
        Ok(scan)
    }

    fn plan_values(&self, _ctx: &mut PlanContext, values: AnalyzedValues) -> Result<LogicalPlan> {
        Ok(LogicalPlan::Values(ValuesPlan {
            rows: values.rows,
            column_types: values.column_types,
        }))
    }

    fn apply_order_by(&self, plan: LogicalPlan, order_by: Vec<AnalyzedOrderBy>) -> Result<LogicalPlan> {
        if order_by.is_empty() {
            Ok(plan)
        } else {
            Ok(LogicalPlan::Sort {
                input: Box::new(plan),
                exprs: order_by,
            })
        }
    }

    fn apply_limit_offset(&self, plan: LogicalPlan, limit: Option<AnalyzedExpr>, offset: Option<AnalyzedExpr>) -> Result<LogicalPlan> {
        let mut result = plan;
        if let Some(offset) = offset {
            result = LogicalPlan::Offset {
                input: Box::new(result),
                offset: Box::new(offset),
            };
        }
        if let Some(limit) = limit {
            result = LogicalPlan::Limit {
                input: Box::new(result),
                limit: Box::new(limit),
            };
        }
        Ok(result)
    }
}

#[derive(Debug, Clone)]
pub struct PlanContext {
    tables: HashMap<Uuid, TableMetadata>,
    next_plan_id: usize,
}

impl PlanContext {
    pub fn new() -> Self {
        Self {
            tables: HashMap::new(),
            next_plan_id: 0,
        }
    }

    pub fn register_table(&mut self, id: Uuid, table: TableMetadata) {
        self.tables.insert(id, table);
    }

    pub fn next_plan_id(&mut self) -> usize {
        self.next_plan_id += 1;
        self.next_plan_id
    }
}

impl Default for PlanContext {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum LogicalPlan {
    TableScan(TableScanPlan),
    Filter(FilterPlan),
    Project(ProjectPlan),
    Aggregate(AggregatePlan),
    Sort(SortPlan),
    Limit(LimitPlan),
    Offset(OffsetPlan),
    Join(JoinPlan),
    SetOperation(SetOperationPlan),
    Values(ValuesPlan),
    Window(WindowPlan),
    Distinct(DistinctPlan),
    Explain(ExplainPlan),
    Insert(InsertPlan),
    Update(UpdatePlan),
    Delete(DeletePlan),
    CreateTable(CreateTablePlan),
    DropTable(DropTablePlan),
    CreateIndex(CreateIndexPlan),
    TransactionBegin,
    TransactionCommit,
    TransactionRollback,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TableScanPlan {
    pub table_id: Uuid,
    pub schema: TableSchema,
    pub alias: Option<String>,
    pub predicate: Option<AnalyzedExpr>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FilterPlan {
    pub input: Box<LogicalPlan>,
    pub predicate: AnalyzedExpr,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProjectPlan {
    pub input: Box<LogicalPlan>,
    pub exprs: Vec<(AnalyzedExpr, String)>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AggregatePlan {
    pub input: Box<LogicalPlan>,
    pub group_exprs: Vec<AnalyzedExpr>,
    pub agg_exprs: Vec<AnalyzedExpr>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SortPlan {
    pub input: Box<LogicalPlan>,
    pub exprs: Vec<AnalyzedOrderBy>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LimitPlan {
    pub input: Box<LogicalPlan>,
    pub limit: Box<AnalyzedExpr>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OffsetPlan {
    pub input: Box<LogicalPlan>,
    pub offset: Box<AnalyzedExpr>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JoinPlan {
    pub left: Box<LogicalPlan>,
    pub right: Box<LogicalPlan>,
    pub join_type: JoinType,
    pub condition: Option<AnalyzedExpr>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SetOperationPlan {
    pub left: Box<LogicalPlan>,
    pub op: SetOperation,
    pub right: Box<LogicalPlan>,
    pub all: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ValuesPlan {
    pub rows: Vec<Vec<AnalyzedExpr>>,
    pub column_types: Vec<DataType>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WindowPlan {
    pub input: Box<LogicalPlan>,
    pub window_specs: Vec<AnalyzedWindowSpec>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DistinctPlan {
    pub input: Box<LogicalPlan>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExplainPlan {
    pub plan: Box<LogicalPlan>,
    pub analyze: bool,
    pub verbose: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InsertPlan {
    pub table_id: Uuid,
    pub columns: Vec<String>,
    pub source: Box<LogicalPlan>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UpdatePlan {
    pub table_id: Uuid,
    pub assignments: Vec<(String, AnalyzedExpr)>,
    pub predicate: Option<AnalyzedExpr>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DeletePlan {
    pub table_id: Uuid,
    pub predicate: Option<AnalyzedExpr>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CreateTablePlan {
    pub schema_name: String,
    pub table_name: String,
    pub schema: TableSchema,
    pub if_not_exists: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DropTablePlan {
    pub schema_name: String,
    pub table_name: String,
    pub if_exists: bool,
    pub cascade: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CreateIndexPlan {
    pub index_name: String,
    pub table_id: Uuid,
    pub columns: Vec<String>,
    pub unique: bool,
    pub method: IndexMethod,
    pub predicate: Option<AnalyzedExpr>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum JoinType {
    Inner,
    Left,
    Right,
    Full,
    Cross,
    Semi,
    Anti,
}

impl LogicalPlan {
    pub fn schema(&self) -> TableSchema {
        match self {
            LogicalPlan::TableScan(scan) => scan.schema.clone(),
            LogicalPlan::Filter(f) => f.input.schema(),
            LogicalPlan::Project(p) => {
                let mut columns = Vec::new();
                for (expr, alias) in &p.exprs {
                    columns.push(ColumnDef {
                        name: alias.clone(),
                        data_type: expr.data_type(),
                        nullable: true,
                        default: None,
                        constraints: vec![],
                    });
                }
                TableSchema::new(columns)
            }
            LogicalPlan::Aggregate(a) => {
                let mut columns = Vec::new();
                for expr in &a.group_exprs {
                    columns.push(ColumnDef {
                        name: format!("group_{}", columns.len()),
                        data_type: expr.data_type(),
                        nullable: false,
                        default: None,
                        constraints: vec![],
                    });
                }
                for expr in &a.agg_exprs {
                    columns.push(ColumnDef {
                        name: format!("agg_{}", columns.len()),
                        data_type: expr.data_type(),
                        nullable: true,
                        default: None,
                        constraints: vec![],
                    });
                }
                TableSchema::new(columns)
            }
            LogicalPlan::Sort(s) => s.input.schema(),
            LogicalPlan::Limit(l) => l.input.schema(),
            LogicalPlan::Offset(o) => o.input.schema(),
            LogicalPlan::Join(j) => {
                let mut left = j.left.schema();
                let right = j.right.schema();
                left.columns.extend(right.columns);
                left
            }
            LogicalPlan::SetOperation(s) => s.left.schema(),
            LogicalPlan::Values(v) => TableSchema::new(v.column_types.iter().enumerate().map(|(i, t)| ColumnDef {
                name: format!("col_{}", i),
                data_type: *t,
                nullable: true,
                default: None,
                constraints: vec![],
            }).collect()),
            LogicalPlan::Window(w) => w.input.schema(),
            LogicalPlan::Distinct(d) => d.input.schema(),
            LogicalPlan::Explain(_) => TableSchema::new(vec![
                ColumnDef { name: "plan".into(), data_type: DataType::Text, nullable: false, default: None, constraints: vec![] }
            ]),
            LogicalPlan::Insert(_) => TableSchema::new(vec![
                ColumnDef { name: "rows_affected".into(), data_type: DataType::BigInt, nullable: false, default: None, constraints: vec![] }
            ]),
            LogicalPlan::Update(_) => TableSchema::new(vec![
                ColumnDef { name: "rows_affected".into(), data_type: DataType::BigInt, nullable: false, default: None, constraints: vec![] }
            ]),
            LogicalPlan::Delete(_) => TableSchema::new(vec![
                ColumnDef { name: "rows_affected".into(), data_type: DataType::BigInt, nullable: false, default: None, constraints: vec![] }
            ]),
            LogicalPlan::CreateTable(_) => TableSchema::new(vec![]),
            LogicalPlan::DropTable(_) => TableSchema::new(vec![]),
            LogicalPlan::CreateIndex(_) => TableSchema::new(vec![]),
            LogicalPlan::TransactionBegin => TableSchema::new(vec![]),
            LogicalPlan::TransactionCommit => TableSchema::new(vec![]),
            LogicalPlan::TransactionRollback => TableSchema::new(vec![]),
        }
    }
}