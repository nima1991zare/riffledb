use crate::planner::*;
use crate::analyzer::*;
use crate::types::*;
use crate::{Result, SqlError};
use crate::storage::{StorageEngine, Tuple, TupleCodec, TransactionContext};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;
use futures::StreamExt;

pub struct Executor {
    storage: Arc<StorageEngine>,
}

impl Executor {
    pub fn new(storage: Arc<StorageEngine>) -> Self {
        Self { storage }
    }

    pub async fn execute(&self, plan: LogicalPlan) -> Result<QueryResult> {
        let txn = self.storage.begin_transaction().await?;
        let result = self.execute_plan(&txn, plan).await?;
        txn.commit().await?;
        Ok(result)
    }

    async fn execute_plan(&self, txn: &TransactionContext, plan: LogicalPlan) -> Result<QueryResult> {
        match plan {
            LogicalPlan::TableScan(scan) => self.exec_table_scan(txn, scan).await,
            LogicalPlan::Filter(filter) => self.exec_filter(txn, filter).await,
            LogicalPlan::Project(project) => self.exec_project(txn, project).await,
            LogicalPlan::Aggregate(agg) => self.exec_aggregate(txn, agg).await,
            LogicalPlan::Sort(sort) => self.exec_sort(txn, sort).await,
            LogicalPlan::Limit(limit) => self.exec_limit(txn, limit).await,
            LogicalPlan::Offset(offset) => self.exec_offset(txn, offset).await,
            LogicalPlan::Join(join) => self.exec_join(txn, join).await,
            LogicalPlan::SetOperation(set) => self.exec_set_operation(txn, set).await,
            LogicalPlan::Values(values) => self.exec_values(txn, values).await,
            LogicalPlan::Window(window) => self.exec_window(txn, window).await,
            LogicalPlan::Distinct(distinct) => self.exec_distinct(txn, distinct).await,
            LogicalPlan::Insert(insert) => self.exec_insert(txn, insert).await,
            LogicalPlan::Update(update) => self.exec_update(txn, update).await,
            LogicalPlan::Delete(delete) => self.exec_delete(txn, delete).await,
            LogicalPlan::CreateTable(create) => self.exec_create_table(txn, create).await,
            LogicalPlan::DropTable(drop) => self.exec_drop_table(txn, drop).await,
            LogicalPlan::CreateIndex(create) => self.exec_create_index(txn, create).await,
            LogicalPlan::TransactionBegin => Ok(QueryResult::Empty),
            LogicalPlan::TransactionCommit => Ok(QueryResult::Empty),
            LogicalPlan::TransactionRollback => Ok(QueryResult::Empty),
            _ => Err(SqlError::Execution("Unsupported plan node".into())),
        }
    }

    async fn exec_table_scan(&self, txn: &TransactionContext, scan: TableScanPlan) -> Result<QueryResult> {
        let iter = txn.scan_table(scan.table_id, scan.predicate).await?;
        Ok(QueryResult::Stream(Box::new(iter)))
    }

    async fn exec_filter(&self, txn: &TransactionContext, filter: FilterPlan) -> Result<QueryResult> {
        let input = self.execute_plan(txn, *filter.input).await?;
        let stream = self.filter_stream(input, filter.predicate).await?;
        Ok(QueryResult::Stream(Box::new(stream)))
    }

    async fn filter_stream(&self, input: QueryResult, predicate: AnalyzedExpr) -> Result<QueryStream> {
        match input {
            QueryResult::Stream(mut stream) => {
                let filtered = async_stream::stream! {
                    while let Some(row) = stream.next().await {
                        if self.eval_predicate(&row, &predicate).await? {
                            yield row;
                        }
                    }
                };
                Ok(Box::new(filtered))
            }
            _ => Err(SqlError::Execution("Expected stream input for filter".into())),
        }
    }

    async fn exec_project(&self, txn: &TransactionContext, project: ProjectPlan) -> Result<QueryResult> {
        let input = self.execute_plan(txn, *project.input).await?;
        let stream = self.project_stream(input, project.exprs).await?;
        Ok(QueryResult::Stream(Box::new(stream)))
    }

    async fn project_stream(&self, input: QueryResult, exprs: Vec<(AnalyzedExpr, String)>) -> Result<QueryStream> {
        match input {
            QueryResult::Stream(mut stream) => {
                let projected = async_stream::stream! {
                    while let Some(row) = stream.next().await {
                        let mut new_row = Tuple::new();
                        for (expr, alias) in &exprs {
                            let value = self.eval_expr(&row, expr).await?;
                            new_row.set(alias.clone(), value);
                        }
                        yield new_row;
                    }
                };
                Ok(Box::new(projected))
            }
            _ => Err(SqlError::Execution("Expected stream input for project".into())),
        }
    }

    async fn exec_aggregate(&self, txn: &TransactionContext, agg: AggregatePlan) -> Result<QueryResult> {
        let input = self.execute_plan(txn, *agg.input).await?;
        let result = self.aggregate_stream(input, agg.group_exprs, agg.agg_exprs).await?;
        Ok(QueryResult::Stream(Box::new(result)))
    }

    async fn aggregate_stream(&self, input: QueryResult, group_exprs: Vec<AnalyzedExpr>, agg_exprs: Vec<AnalyzedExpr>) -> Result<QueryStream> {
        match input {
            QueryResult::Stream(mut stream) => {
                let mut groups: HashMap<Vec<ScalarValue>, HashMap<String, AggregateState>> = HashMap::new();
                
                while let Some(row) = stream.next().await {
                    let group_key: Vec<_> = group_exprs.iter().map(|e| self.eval_expr(&row, e)).collect::<Result<Vec<_>>>()?.await?;
                    
                    let state = groups.entry(group_key).or_default();
                    for expr in &agg_exprs {
                        let value = self.eval_expr(&row, expr).await?;
                        state.entry(expr.to_string()).or_default().accumulate(value);
                    }
                }

                let aggregated = async_stream::stream! {
                    for (group_key, state) in groups {
                        let mut row = Tuple::new();
                        for (i, key) in group_key.into_iter().enumerate() {
                            row.set(format!("group_{}", i), key);
                        }
                        for (name, agg_state) in state {
                            row.set(name, agg_state.finalize());
                        }
                        yield row;
                    }
                };
                Ok(Box::new(aggregated))
            }
            _ => Err(SqlError::Execution("Expected stream input for aggregate".into())),
        }
    }

    async fn exec_sort(&self, txn: &TransactionContext, sort: SortPlan) -> Result<QueryResult> {
        let input = self.execute_plan(txn, *sort.input).await?;
        let stream = self.sort_stream(input, sort.exprs).await?;
        Ok(QueryResult::Stream(Box::new(stream)))
    }

    async fn sort_stream(&self, input: QueryResult, order_by: Vec<AnalyzedOrderBy>) -> Result<QueryStream> {
        match input {
            QueryResult::Stream(stream) => {
                let mut rows: Vec<_> = stream.collect().await;
                rows.sort_by(|a, b| {
                    for order in &order_by {
                        let av = self.eval_expr(a, &order.expr);
                        let bv = self.eval_expr(b, &order.expr);
                        // Simplified comparison
                        std::cmp::Ordering::Equal
                    }
                    std::cmp::Ordering::Equal
                });
                let sorted = futures::stream::iter(rows);
                Ok(Box::new(sorted))
            }
            _ => Err(SqlError::Execution("Expected stream input for sort".into())),
        }
    }

    async fn exec_limit(&self, txn: &TransactionContext, limit: LimitPlan) -> Result<QueryResult> {
        let input = self.execute_plan(txn, *limit.input).await?;
        let limit_val = self.eval_limit(&limit.limit).await?;
        let stream = self.limit_stream(input, limit_val).await?;
        Ok(QueryResult::Stream(Box::new(stream)))
    }

    async fn limit_stream(&self, input: QueryResult, limit: usize) -> Result<QueryStream> {
        match input {
            QueryResult::Stream(stream) => {
                let limited = stream.take(limit);
                Ok(Box::new(limited))
            }
            _ => Err(SqlError::Execution("Expected stream input for limit".into())),
        }
    }

    async fn exec_offset(&self, txn: &TransactionContext, offset: OffsetPlan) -> Result<QueryResult> {
        let input = self.execute_plan(txn, *offset.input).await?;
        let offset_val = self.eval_limit(&offset.offset).await?;
        let stream = self.offset_stream(input, offset_val).await?;
        Ok(QueryResult::Stream(Box::new(stream)))
    }

    async fn offset_stream(&self, input: QueryResult, offset: usize) -> Result<QueryStream> {
        match input {
            QueryResult::Stream(stream) => {
                let offset_stream = stream.skip(offset);
                Ok(Box::new(offset_stream))
            }
            _ => Err(SqlError::Execution("Expected stream input for offset".into())),
        }
    }

    async fn exec_join(&self, txn: &TransactionContext, join: JoinPlan) -> Result<QueryResult> {
        let left = self.execute_plan(txn, *join.left).await?;
        let right = self.execute_plan(txn, *join.right).await?;
        let stream = self.join_streams(left, right, join.join_type, join.condition).await?;
        Ok(QueryResult::Stream(Box::new(stream)))
    }

    async fn join_streams(&self, left: QueryResult, right: QueryResult, join_type: JoinType, condition: Option<AnalyzedExpr>) -> Result<QueryStream> {
        match (left, right) {
            (QueryResult::Stream(left_stream), QueryResult::Stream(right_stream)) => {
                let right_rows: Vec<_> = right_stream.collect().await;
                let joined = async_stream::stream! {
                    let mut left_stream = left_stream;
                    while let Some(lrow) = left_stream.next().await {
                        for rrow in &right_rows {
                            let mut combined = lrow.clone();
                            combined.extend(rrow.clone());
                            if let Some(cond) = &condition {
                                if !self.eval_predicate(&combined, cond).await? {
                                    continue;
                                }
                            }
                            yield combined;
                        }
                    }
                };
                Ok(Box::new(joined))
            }
            _ => Err(SqlError::Execution("Expected stream inputs for join".into())),
        }
    }

    async fn exec_set_operation(&self, txn: &TransactionContext, set: SetOperationPlan) -> Result<QueryResult> {
        let left = self.execute_plan(txn, *set.left).await?;
        let right = self.execute_plan(txn, *set.right).await?;
        let stream = self.set_operation_streams(left, right, set.op, set.all).await?;
        Ok(QueryResult::Stream(Box::new(stream)))
    }

    async fn set_operation_streams(&self, left: QueryResult, right: QueryResult, op: SetOperation, all: bool) -> Result<QueryStream> {
        match (left, right) {
            (QueryResult::Stream(left_stream), QueryResult::Stream(right_stream)) => {
                match op {
                    SetOperation::Union => {
                        let mut seen = std::collections::HashSet::new();
                        let stream = async_stream::stream! {
                            let mut left_stream = left_stream;
                            while let Some(row) = left_stream.next().await {
                                if all || seen.insert(row.clone()) {
                                    yield row;
                                }
                            }
                            let mut right_stream = right_stream;
                            while let Some(row) = right_stream.next().await {
                                if all || seen.insert(row.clone()) {
                                    yield row;
                                }
                            }
                        };
                        Ok(Box::new(stream))
                    }
                    _ => Err(SqlError::Execution("Unsupported set operation".into())),
                }
            }
            _ => Err(SqlError::Execution("Expected stream inputs for set operation".into())),
        }
    }

    async fn exec_values(&self, _txn: &TransactionContext, values: ValuesPlan) -> Result<QueryResult> {
        let stream = async_stream::stream! {
            for row_exprs in values.rows {
                let mut row = Tuple::new();
                for (i, expr) in row_exprs.into_iter().enumerate() {
                    let value = self.eval_expr(&Tuple::new(), &expr).await?;
                    row.set(format!("col_{}", i), value);
                }
                yield row;
            }
        };
        Ok(QueryResult::Stream(Box::new(stream)))
    }

    async fn exec_window(&self, txn: &TransactionContext, window: WindowPlan) -> Result<QueryResult> {
        let input = self.execute_plan(txn, *window.input).await?;
        // Simplified window implementation
        Ok(input)
    }

    async fn exec_distinct(&self, txn: &TransactionContext, distinct: DistinctPlan) -> Result<QueryResult> {
        let input = self.execute_plan(txn, *distinct.input).await?;
        let stream = self.distinct_stream(input).await?;
        Ok(QueryResult::Stream(Box::new(stream)))
    }

    async fn distinct_stream(&self, input: QueryResult) -> Result<QueryStream> {
        match input {
            QueryResult::Stream(stream) => {
                let mut seen = std::collections::HashSet::new();
                let distinct = async_stream::stream! {
                    let mut stream = stream;
                    while let Some(row) = stream.next().await {
                        if seen.insert(row.clone()) {
                            yield row;
                        }
                    }
                };
                Ok(Box::new(distinct))
            }
            _ => Err(SqlError::Execution("Expected stream input for distinct".into())),
        }
    }

    async fn exec_insert(&self, txn: &TransactionContext, insert: InsertPlan) -> Result<QueryResult> {
        let source = self.execute_plan(txn, *insert.source).await?;
        let mut count = 0;
        if let QueryResult::Stream(mut stream) = source {
            while let Some(row) = stream.next().await {
                txn.insert(insert.table_id, row).await?;
                count += 1;
            }
        }
        Ok(QueryResult::RowsAffected(count))
    }

    async fn exec_update(&self, txn: &TransactionContext, update: UpdatePlan) -> Result<QueryResult> {
        let mut count = 0;
        let iter = txn.scan_table(update.table_id, update.predicate).await?;
        let mut rows: Vec<_> = iter.collect().await;
        for mut row in rows {
            for (col, expr) in &update.assignments {
                let value = self.eval_expr(&row, expr).await?;
                row.set(col.clone(), value);
            }
            txn.update(update.table_id, row).await?;
            count += 1;
        }
        Ok(QueryResult::RowsAffected(count))
    }

    async fn exec_delete(&self, txn: &TransactionContext, delete: DeletePlan) -> Result<QueryResult> {
        let mut count = 0;
        let iter = txn.scan_table(delete.table_id, delete.predicate).await?;
        let mut rows: Vec<_> = iter.collect().await;
        for row in rows {
            txn.delete(delete.table_id, row).await?;
            count += 1;
        }
        Ok(QueryResult::RowsAffected(count))
    }

    async fn exec_create_table(&self, txn: &TransactionContext, create: CreateTablePlan) -> Result<QueryResult> {
        self.storage.create_table(&create.schema_name, &create.table_name, create.schema).await?;
        Ok(QueryResult::Empty)
    }

    async fn exec_drop_table(&self, txn: &TransactionContext, drop: DropTablePlan) -> Result<QueryResult> {
        self.storage.drop_table(&drop.schema_name, &drop.table_name).await?;
        Ok(QueryResult::Empty)
    }

    async fn exec_create_index(&self, txn: &TransactionContext, create: CreateIndexPlan) -> Result<QueryResult> {
        self.storage.create_index(create.table_id, &create.index_name, create.columns, create.unique, create.method).await?;
        Ok(QueryResult::Empty)
    }

    async fn eval_expr(&self, row: &Tuple, expr: &AnalyzedExpr) -> Result<ScalarValue> {
        match &expr.kind {
            AnalyzedExprKind::Literal { value, .. } => Ok(value.clone()),
            AnalyzedExprKind::Column { column, .. } => Ok(row.get(&column.name).cloned().unwrap_or(ScalarValue::Null)),
            AnalyzedExprKind::BinaryOp { left, op, right, .. } => {
                let lv = self.eval_expr(row, left).await?;
                let rv = self.eval_expr(row, right).await?;
                eval_binary_op(lv, rv, *op)
            }
            AnalyzedExprKind::UnaryOp { op, expr, .. } => {
                let v = self.eval_expr(row, expr).await?;
                eval_unary_op(v, *op)
            }
            AnalyzedExprKind::Cast { expr, data_type } => {
                let v = self.eval_expr(row, expr).await?;
                cast_value(v, *data_type)
            }
            AnalyzedExprKind::FunctionCall { name, args, .. } => {
                let arg_values: Result<Vec<_>> = args.iter().map(|a| self.eval_expr(row, a)).collect();
                call_function(name, arg_values?.await?)
            }
            _ => Ok(ScalarValue::Null),
        }
    }

    async fn eval_predicate(&self, row: &Tuple, predicate: &AnalyzedExpr) -> Result<bool> {
        let value = self.eval_expr(row, predicate).await?;
        match value {
            ScalarValue::Boolean(b) => Ok(b),
            ScalarValue::Null => Ok(false),
            _ => Ok(true),
        }
    }

    async fn eval_limit(&self, expr: &AnalyzedExpr) -> Result<usize> {
        let value = self.eval_expr(&Tuple::new(), expr).await?;
        match value {
            ScalarValue::Int64(v) => Ok(v as usize),
            ScalarValue::Int32(v) => Ok(v as usize),
            _ => Ok(0),
        }
    }
}

#[derive(Debug, Clone)]
pub enum QueryResult {
    Stream(QueryStream),
    RowsAffected(u64),
    Empty,
}

pub type QueryStream = futures::stream::BoxStream<'static, Result<Tuple>>;

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct Tuple {
    values: HashMap<String, ScalarValue>,
}

impl Tuple {
    pub fn new() -> Self {
        Self { values: HashMap::new() }
    }

    pub fn set(&mut self, key: String, value: ScalarValue) {
        self.values.insert(key, value);
    }

    pub fn get(&self, key: &str) -> Option<&ScalarValue> {
        self.values.get(key)
    }

    pub fn extend(&mut self, other: Tuple) {
        self.values.extend(other.values);
    }
}

#[derive(Debug, Clone, Default)]
struct AggregateState {
    count: u64,
    sum: Option<ScalarValue>,
    min: Option<ScalarValue>,
    max: Option<ScalarValue>,
}

impl AggregateState {
    fn accumulate(&mut self, value: ScalarValue) {
        self.count += 1;
        self.sum = Some(self.sum.as_ref().map_or(value.clone(), |s| add_values(s, &value).unwrap_or(value.clone())));
        self.min = Some(self.min.as_ref().map_or(value.clone(), |m| min_values(m, &value).unwrap_or(value.clone())));
        self.max = Some(self.max.as_ref().map_or(value.clone(), |m| max_values(m, &value).unwrap_or(value.clone())));
    }

    fn finalize(&self) -> ScalarValue {
        self.sum.clone().unwrap_or(ScalarValue::Null)
    }
}

fn eval_binary_op(left: ScalarValue, right: ScalarValue, op: BinaryOp) -> Result<ScalarValue> {
    use ScalarValue::*;
    match (left, right, op) {
        (Int64(l), Int64(r), BinaryOp::Plus) => Ok(Int64(l + r)),
        (Int64(l), Int64(r), BinaryOp::Minus) => Ok(Int64(l - r)),
        (Int64(l), Int64(r), BinaryOp::Multiply) => Ok(Int64(l * r)),
        (Int64(l), Int64(r), BinaryOp::Divide) if r != 0 => Ok(Int64(l / r)),
        (Int64(l), Int64(r), BinaryOp::Modulo) if r != 0 => Ok(Int64(l % r)),
        (Int64(l), Int64(r), BinaryOp::Eq) => Ok(Boolean(l == r)),
        (Int64(l), Int64(r), BinaryOp::NotEq) => Ok(Boolean(l != r)),
        (Int64(l), Int64(r), BinaryOp::Lt) => Ok(Boolean(l < r)),
        (Int64(l), Int64(r), BinaryOp::LtEq) => Ok(Boolean(l <= r)),
        (Int64(l), Int64(r), BinaryOp::Gt) => Ok(Boolean(l > r)),
        (Int64(l), Int64(r), BinaryOp::GtEq) => Ok(Boolean(l >= r)),
        (Boolean(l), Boolean(r), BinaryOp::And) => Ok(Boolean(l && r)),
        (Boolean(l), Boolean(r), BinaryOp::Or) => Ok(Boolean(l || r)),
        (Utf8(l), Utf8(r), BinaryOp::Concat) => Ok(Utf8(l + &r)),
        _ => Ok(Null),
    }
}

fn eval_unary_op(value: ScalarValue, op: UnaryOp) -> Result<ScalarValue> {
    use ScalarValue::*;
    match (value, op) {
        (Int64(v), UnaryOp::Minus) => Ok(Int64(-v)),
        (Int64(v), UnaryOp::Plus) => Ok(Int64(v)),
        (Boolean(v), UnaryOp::Not) => Ok(Boolean(!v)),
        (v, UnaryOp::IsNull) => Ok(Boolean(matches!(v, Null))),
        (v, UnaryOp::IsNotNull) => Ok(Boolean(!matches!(v, Null))),
        _ => Ok(Null),
    }
}

fn cast_value(value: ScalarValue, target: DataType) -> Result<ScalarValue> {
    use ScalarValue::*;
    match (value, target) {
        (Int64(v), DataType::Integer) => Ok(Int32(v as i32)),
        (Int64(v), DataType::BigInt) => Ok(Int64(v)),
        (Int64(v), DataType::DoublePrecision) => Ok(Float64(v as f64)),
        (Utf8(v), DataType::Integer) => Ok(Int64(v.parse().unwrap_or(0))),
        (Utf8(v), DataType::BigInt) => Ok(Int64(v.parse().unwrap_or(0))),
        (Utf8(v), DataType::DoublePrecision) => Ok(Float64(v.parse().unwrap_or(0.0))),
        (v, _) => Ok(v),
    }
}

fn call_function(name: &str, args: Vec<ScalarValue>) -> Result<ScalarValue> {
    use ScalarValue::*;
    match name {
        "count" => Ok(Int64(args.len() as i64)),
        "sum" => args.into_iter().fold(Ok(Int64(0)), |acc, v| add_values(&acc?, &v)),
        "min" => args.into_iter().reduce(|a, b| min_values(&a, &b).unwrap_or(a)),
        "max" => args.into_iter().reduce(|a, b| max_values(&a, &b).unwrap_or(a)),
        "now" | "current_timestamp" => Ok(TimestampTz(chrono::Utc::now().timestamp_micros())),
        _ => Ok(Null),
    }
}

fn add_values(a: &ScalarValue, b: &ScalarValue) -> Result<ScalarValue> {
    use ScalarValue::*;
    match (a, b) {
        (Int64(a), Int64(b)) => Ok(Int64(a + b)),
        (Float64(a), Float64(b)) => Ok(Float64(a + b)),
        (Int64(a), Float64(b)) => Ok(Float64(*a as f64 + b)),
        (Float64(a), Int64(b)) => Ok(Float64(a + *b as f64)),
        _ => Ok(Null),
    }
}

fn min_values(a: &ScalarValue, b: &ScalarValue) -> Result<ScalarValue> {
    use ScalarValue::*;
    match (a, b) {
        (Int64(a), Int64(b)) => Ok(Int64(*a.min(b))),
        (Float64(a), Float64(b)) => Ok(Float64(a.min(*b))),
        _ => Ok(a.clone()),
    }
}

fn max_values(a: &ScalarValue, b: &ScalarValue) -> Result<ScalarValue> {
    use ScalarValue::*;
    match (a, b) {
        (Int64(a), Int64(b)) => Ok(Int64(*a.max(b))),
        (Float64(a), Float64(b)) => Ok(Float64(a.max(*b))),
        _ => Ok(a.clone()),
    }
}