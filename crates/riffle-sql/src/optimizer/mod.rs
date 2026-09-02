use crate::planner::*;
use crate::analyzer::*;
use crate::types::*;
use crate::{Result, SqlError};
use std::collections::HashMap;
use std::sync::Arc;

pub struct Optimizer {
    rules: Vec<Box<dyn OptimizationRule>>,
    statistics: Arc<StatisticsCache>,
}

impl Optimizer {
    pub fn new(statistics: Arc<StatisticsCache>) -> Self {
        let mut optimizer = Self {
            rules: Vec::new(),
            statistics,
        };
        optimizer.register_rules();
        optimizer
    }

    fn register_rules(&mut self) {
        self.rules.push(Box::new(PredicatePushdownRule));
        self.rules.push(Box::new(ProjectionPruningRule));
        self.rules.push(Box::new(ConstantFoldingRule));
        self.rules.push(Box::new(JoinReorderRule));
        self.rules.push(Box::new(LimitPushdownRule));
        self.rules.push(Box::new(AggregatePushdownRule));
        self.rules.push(Box::new(UnusedColumnEliminationRule));
    }

    pub fn optimize(&self, plan: LogicalPlan) -> Result<LogicalPlan> {
        let mut current = plan;
        let mut changed = true;
        let mut iterations = 0;
        
        while changed && iterations < 10 {
            changed = false;
            for rule in &self.rules {
                let optimized = rule.apply(current.clone(), &self.statistics)?;
                if !plans_equal(&current, &optimized) {
                    current = optimized;
                    changed = true;
                }
            }
            iterations += 1;
        }
        Ok(current)
    }
}

pub trait OptimizationRule: Send + Sync {
    fn apply(&self, plan: LogicalPlan, stats: &StatisticsCache) -> Result<LogicalPlan>;
    fn name(&self) -> &'static str;
}

struct PredicatePushdownRule;
impl OptimizationRule for PredicatePushdownRule {
    fn name(&self) -> &'static str { "PredicatePushdown" }
    
    fn apply(&self, plan: LogicalPlan, _stats: &StatisticsCache) -> Result<LogicalPlan> {
        Ok(pushdown_predicates(plan))
    }
}

fn pushdown_predicates(plan: LogicalPlan) -> LogicalPlan {
    match plan {
        LogicalPlan::Filter(filter) => {
            let input = pushdown_predicates(*filter.input);
            match input {
                LogicalPlan::Join(join) => {
                    let (left_pred, right_pred, join_pred) = split_predicate(filter.predicate, &join.left, &join.right);
                    let new_left = if let Some(pred) = left_pred {
                        Box::new(LogicalPlan::Filter(FilterPlan { input: join.left, predicate: pred }))
                    } else {
                        join.left
                    };
                    let new_right = if let Some(pred) = right_pred {
                        Box::new(LogicalPlan::Filter(FilterPlan { input: join.right, predicate: pred }))
                    } else {
                        join.right
                    };
                    let new_join = LogicalPlan::Join(JoinPlan {
                        left: new_left,
                        right: new_right,
                        join_type: join.join_type,
                        condition: join.condition.or(join_pred),
                    });
                    if let Some(pred) = join_pred {
                        LogicalPlan::Filter(FilterPlan { input: Box::new(new_join), predicate: pred })
                    } else {
                        new_join
                    }
                }
                LogicalPlan::Project(project) => {
                    let new_input = pushdown_predicates(*project.input);
                    let new_pred = substitute_columns(filter.predicate, &project.exprs);
                    LogicalPlan::Filter(FilterPlan { input: Box::new(new_input), predicate: new_pred })
                }
                LogicalPlan::Aggregate(agg) => {
                    let new_input = pushdown_predicates(*agg.input);
                    let group_pred = extract_group_predicates(filter.predicate, &agg.group_exprs);
                    let having_pred = filter.predicate;
                    let mut result = LogicalPlan::Aggregate(AggregatePlan {
                        input: Box::new(new_input),
                        group_exprs: agg.group_exprs,
                        agg_exprs: agg.agg_exprs,
                    });
                    if let Some(pred) = group_pred {
                        result = LogicalPlan::Filter(FilterPlan { input: Box::new(result), predicate: pred });
                    }
                    LogicalPlan::Filter(FilterPlan { input: Box::new(result), predicate: having_pred })
                }
                other => LogicalPlan::Filter(FilterPlan { input: Box::new(other), predicate: filter.predicate }),
            }
        }
        LogicalPlan::Join(mut join) => {
            join.left = Box::new(pushdown_predicates(*join.left));
            join.right = Box::new(pushdown_predicates(*join.right));
            LogicalPlan::Join(join)
        }
        LogicalPlan::Project(mut proj) => {
            proj.input = Box::new(pushdown_predicates(*proj.input));
            LogicalPlan::Project(proj)
        }
        LogicalPlan::Aggregate(mut agg) => {
            agg.input = Box::new(pushdown_predicates(*agg.input));
            LogicalPlan::Aggregate(agg)
        }
        LogicalPlan::Sort(mut sort) => {
            sort.input = Box::new(pushdown_predicates(*sort.input));
            LogicalPlan::Sort(sort)
        }
        LogicalPlan::Limit(mut limit) => {
            limit.input = Box::new(pushdown_predicates(*limit.input));
            LogicalPlan::Limit(limit)
        }
        LogicalPlan::Offset(mut offset) => {
            offset.input = Box::new(pushdown_predicates(*offset.input));
            LogicalPlan::Offset(offset)
        }
        LogicalPlan::SetOperation(mut set) => {
            set.left = Box::new(pushdown_predicates(*set.left));
            set.right = Box::new(pushdown_predicates(*set.right));
            LogicalPlan::SetOperation(set)
        }
        LogicalPlan::Window(mut window) => {
            window.input = Box::new(pushdown_predicates(*window.input));
            LogicalPlan::Window(window)
        }
        LogicalPlan::Distinct(mut distinct) => {
            distinct.input = Box::new(pushdown_predicates(*distinct.input));
            LogicalPlan::Distinct(distinct)
        }
        other => other,
    }
}

fn split_predicate(predicate: AnalyzedExpr, left: &LogicalPlan, right: &LogicalPlan) -> (Option<AnalyzedExpr>, Option<AnalyzedExpr>, Option<AnalyzedExpr>) {
    let left_cols = collect_columns(left);
    let right_cols = collect_columns(right);
    
    match predicate.kind {
        AnalyzedExprKind::BinaryOp { left: l, op: BinaryOp::And, right: r } => {
            let (ll, lr, lj) = split_predicate(*l, left, right);
            let (rl, rr, rj) = split_predicate(*r, left, right);
            (combine_and(ll, rl), combine_and(lr, rr), combine_and(lj, rj))
        }
        _ => {
            let cols = collect_expr_columns(&predicate);
            let left_only = cols.iter().all(|c| left_cols.contains(c));
            let right_only = cols.iter().all(|c| right_cols.contains(c));
            
            if left_only {
                (Some(predicate), None, None)
            } else if right_only {
                (None, Some(predicate), None)
            } else {
                (None, None, Some(predicate))
            }
        }
    }
}

fn collect_columns(plan: &LogicalPlan) -> Vec<String> {
    plan.schema().columns.iter().map(|c| c.name.clone()).collect()
}

fn collect_expr_columns(expr: &AnalyzedExpr) -> Vec<String> {
    let mut cols = Vec::new();
    collect_expr_columns_rec(expr, &mut cols);
    cols
}

fn collect_expr_columns_rec(expr: &AnalyzedExpr, cols: &mut Vec<String>) {
    match &expr.kind {
        AnalyzedExprKind::Column { table, column, .. } => {
            cols.push(format!("{}.{}", table, column.name));
            cols.push(column.name.clone());
        }
        AnalyzedExprKind::BinaryOp { left, right, .. } => {
            collect_expr_columns_rec(left, cols);
            collect_expr_columns_rec(right, cols);
        }
        AnalyzedExprKind::UnaryOp { expr, .. } => {
            collect_expr_columns_rec(expr, cols);
        }
        AnalyzedExprKind::Cast { expr, .. } => {
            collect_expr_columns_rec(expr, cols);
        }
        AnalyzedExprKind::FunctionCall { args, .. } => {
            for arg in args {
                collect_expr_columns_rec(arg, cols);
            }
        }
        AnalyzedExprKind::Case { operand, when_then, else_result, .. } => {
            if let Some(op) = operand { collect_expr_columns_rec(op, cols); }
            for (w, t) in when_then {
                collect_expr_columns_rec(w, cols);
                collect_expr_columns_rec(t, cols);
            }
            if let Some(e) = else_result { collect_expr_columns_rec(e, cols); }
        }
        AnalyzedExprKind::Between { expr, low, high, .. } => {
            collect_expr_columns_rec(expr, cols);
            collect_expr_columns_rec(low, cols);
            collect_expr_columns_rec(high, cols);
        }
        AnalyzedExprKind::InList { expr, list, .. } => {
            collect_expr_columns_rec(expr, cols);
            for e in list { collect_expr_columns_rec(e, cols); }
        }
        _ => {}
    }
}

fn combine_and(left: Option<AnalyzedExpr>, right: Option<AnalyzedExpr>) -> Option<AnalyzedExpr> {
    match (left, right) {
        (Some(l), Some(r)) => Some(AnalyzedExpr { kind: AnalyzedExprKind::BinaryOp {
            left: Box::new(l), op: BinaryOp::And, right: Box::new(r), data_type: DataType::Boolean
        }}),
        (Some(l), None) => Some(l),
        (None, Some(r)) => Some(r),
        (None, None) => None,
    }
}

fn substitute_columns(predicate: AnalyzedExpr, projections: &[(AnalyzedExpr, String)]) -> AnalyzedExpr {
    let mut mapping = HashMap::new();
    for (expr, alias) in projections {
        if let AnalyzedExprKind::Column { column, .. } = &expr.kind {
            mapping.insert(column.name.clone(), expr.clone());
        }
    }
    substitute_columns_rec(predicate, &mapping)
}

fn substitute_columns_rec(expr: AnalyzedExpr, mapping: &HashMap<String, AnalyzedExpr>) -> AnalyzedExpr {
    match expr.kind {
        AnalyzedExprKind::Column { table, column, data_type } => {
            if let Some(replacement) = mapping.get(&column.name) {
                return replacement.clone();
            }
            AnalyzedExpr { kind: AnalyzedExprKind::Column { table, column, data_type } }
        }
        AnalyzedExprKind::BinaryOp { left, op, right, data_type } => AnalyzedExpr {
            kind: AnalyzedExprKind::BinaryOp {
                left: Box::new(substitute_columns_rec(*left, mapping)),
                op,
                right: Box::new(substitute_columns_rec(*right, mapping)),
                data_type,
            }
        },
        AnalyzedExprKind::UnaryOp { op, expr, data_type } => AnalyzedExpr {
            kind: AnalyzedExprKind::UnaryOp {
                op,
                expr: Box::new(substitute_columns_rec(*expr, mapping)),
                data_type,
            }
        },
        AnalyzedExprKind::Cast { expr, data_type } => AnalyzedExpr {
            kind: AnalyzedExprKind::Cast {
                expr: Box::new(substitute_columns_rec(*expr, mapping)),
                data_type,
            }
        },
        AnalyzedExprKind::FunctionCall { name, function, args, distinct, filter, null_treatment, over, data_type } => AnalyzedExpr {
            kind: AnalyzedExprKind::FunctionCall {
                name, function, distinct, filter: filter.map(|f| Box::new(substitute_columns_rec(*f, mapping))), null_treatment, over, data_type,
                args: args.into_iter().map(|a| substitute_columns_rec(a, mapping)).collect(),
            }
        },
        _ => expr,
    }
}

fn extract_group_predicates(predicate: AnalyzedExpr, group_exprs: &[AnalyzedExpr]) -> Option<AnalyzedExpr> {
    let group_cols: Vec<_> = group_exprs.iter().filter_map(|e| {
        if let AnalyzedExprKind::Column { column, .. } = &e.kind { Some(column.name.clone()) } else { None }
    }).collect();
    
    let cols = collect_expr_columns(&predicate);
    if cols.iter().all(|c| group_cols.contains(c)) {
        Some(predicate)
    } else {
        None
    }
}

struct ProjectionPruningRule;
impl OptimizationRule for ProjectionPruningRule {
    fn name(&self) -> &'static str { "ProjectionPruning" }
    
    fn apply(&self, plan: LogicalPlan, _stats: &StatisticsCache) -> Result<LogicalPlan> {
        Ok(prune_projections(plan, &collect_required_columns(&plan)))
    }
}

fn collect_required_columns(plan: &LogicalPlan) -> Vec<String> {
    let mut cols = Vec::new();
    collect_required_rec(plan, &mut cols);
    cols
}

fn collect_required_rec(plan: &LogicalPlan, cols: &mut Vec<String>) {
    match plan {
        LogicalPlan::Project(p) => {
            for (expr, _) in &p.exprs {
                collect_expr_columns_rec(expr, cols);
            }
            collect_required_rec(&p.input, cols);
        }
        LogicalPlan::Filter(f) => {
            collect_expr_columns_rec(&f.predicate, cols);
            collect_required_rec(&f.input, cols);
        }
        LogicalPlan::Aggregate(a) => {
            for e in &a.group_exprs { collect_expr_columns_rec(e, cols); }
            for e in &a.agg_exprs { collect_expr_columns_rec(e, cols); }
            collect_required_rec(&a.input, cols);
        }
        LogicalPlan::Sort(s) => {
            for e in &s.exprs { collect_expr_columns_rec(&e.expr, cols); }
            collect_required_rec(&s.input, cols);
        }
        LogicalPlan::Join(j) => {
            if let Some(cond) = &j.condition { collect_expr_columns_rec(cond, cols); }
            collect_required_rec(&j.left, cols);
            collect_required_rec(&j.right, cols);
        }
        LogicalPlan::Window(w) => {
            for spec in &w.window_specs {
                for e in &spec.partition_by { collect_expr_columns_rec(e, cols); }
                for e in &spec.order_by { collect_expr_columns_rec(&e.expr, cols); }
            }
            collect_required_rec(&w.input, cols);
        }
        LogicalPlan::SetOperation(s) => {
            collect_required_rec(&s.left, cols);
            collect_required_rec(&s.right, cols);
        }
        LogicalPlan::Limit(l) | LogicalPlan::Offset(l) | LogicalPlan::Distinct(l) | LogicalPlan::Explain(l) => {
            collect_required_rec(&l.input, cols);
        }
        LogicalPlan::Values(_) | LogicalPlan::TableScan(_) | LogicalPlan::Insert(_) | LogicalPlan::Update(_) | LogicalPlan::Delete(_) => {}
        _ => {}
    }
}

fn prune_projections(plan: LogicalPlan, required: &[String]) -> LogicalPlan {
    match plan {
        LogicalPlan::Project(mut proj) => {
            let new_exprs: Vec<_> = proj.exprs.into_iter()
                .filter(|(expr, alias)| required.contains(alias) || expr_references_required(expr, required))
                .collect();
            if new_exprs.is_empty() {
                prune_projections(*proj.input, required)
            } else {
                proj.exprs = new_exprs;
                proj.input = Box::new(prune_projections(*proj.input, required));
                LogicalPlan::Project(proj)
            }
        }
        LogicalPlan::Aggregate(mut agg) => {
            agg.input = Box::new(prune_projections(*agg.input, required));
            LogicalPlan::Aggregate(agg)
        }
        LogicalPlan::Join(mut join) => {
            join.left = Box::new(prune_projections(*join.left, required));
            join.right = Box::new(prune_projections(*join.right, required));
            LogicalPlan::Join(join)
        }
        other => other,
    }
}

fn expr_references_required(expr: &AnalyzedExpr, required: &[String]) -> bool {
    let cols = collect_expr_columns(expr);
    cols.iter().any(|c| required.contains(c))
}

struct ConstantFoldingRule;
impl OptimizationRule for ConstantFoldingRule {
    fn name(&self) -> &'static str { "ConstantFolding" }
    
    fn apply(&self, plan: LogicalPlan, _stats: &StatisticsCache) -> Result<LogicalPlan> {
        Ok(fold_constants(plan))
    }
}

fn fold_constants(plan: LogicalPlan) -> LogicalPlan {
    match plan {
        LogicalPlan::Filter(mut f) => {
            f.input = Box::new(fold_constants(*f.input));
            if let Some(folded) = fold_expr(f.predicate) {
                if let AnalyzedExprKind::Literal { value, .. } = &folded.kind {
                    if let ScalarValue::Boolean(true) = value {
                        return *f.input;
                    } else if let ScalarValue::Boolean(false) = value {
                        return LogicalPlan::Values(ValuesPlan { rows: vec![], column_types: f.input.schema().columns.iter().map(|c| c.data_type).collect() });
                    }
                }
                f.predicate = folded;
            }
            LogicalPlan::Filter(f)
        }
        LogicalPlan::Project(mut p) => {
            p.input = Box::new(fold_constants(*p.input));
            p.exprs = p.exprs.into_iter().map(|(e, a)| (fold_expr(e).unwrap_or(e), a)).collect();
            LogicalPlan::Project(p)
        }
        other => other,
    }
}

fn fold_expr(expr: AnalyzedExpr) -> Option<AnalyzedExpr> {
    match expr.kind {
        AnalyzedExprKind::BinaryOp { left, op, right, data_type } => {
            let left = fold_expr(*left)?;
            let right = fold_expr(*right)?;
            if let (AnalyzedExprKind::Literal { value: lv, .. }, AnalyzedExprKind::Literal { value: rv, .. }) = (&left.kind, &right.kind) {
                Some(AnalyzedExpr { kind: AnalyzedExprKind::Literal { value: eval_binary(lv, rv, op)?, data_type } })
            } else {
                Some(AnalyzedExpr { kind: AnalyzedExprKind::BinaryOp { left: Box::new(left), op, right: Box::new(right), data_type } })
            }
        }
        AnalyzedExprKind::UnaryOp { op, expr, data_type } => {
            let expr = fold_expr(*expr)?;
            if let AnalyzedExprKind::Literal { value, .. } = &expr.kind {
                Some(AnalyzedExpr { kind: AnalyzedExprKind::Literal { value: eval_unary(value, op)?, data_type } })
            } else {
                Some(AnalyzedExpr { kind: AnalyzedExprKind::UnaryOp { op, expr: Box::new(expr), data_type } })
            }
        }
        _ => Some(expr),
    }
}

fn eval_binary(left: &ScalarValue, right: &ScalarValue, op: BinaryOp) -> Option<ScalarValue> {
    use ScalarValue::*;
    match (left, right, op) {
        (Int64(l), Int64(r), BinaryOp::Plus) => Some(Int64(l + r)),
        (Int64(l), Int64(r), BinaryOp::Minus) => Some(Int64(l - r)),
        (Int64(l), Int64(r), BinaryOp::Multiply) => Some(Int64(l * r)),
        (Int64(l), Int64(r), BinaryOp::Divide) if *r != 0 => Some(Int64(l / r)),
        (Int64(l), Int64(r), BinaryOp::Modulo) if *r != 0 => Some(Int64(l % r)),
        (Int64(l), Int64(r), BinaryOp::Eq) => Some(Boolean(l == r)),
        (Int64(l), Int64(r), BinaryOp::NotEq) => Some(Boolean(l != r)),
        (Int64(l), Int64(r), BinaryOp::Lt) => Some(Boolean(l < r)),
        (Int64(l), Int64(r), BinaryOp::LtEq) => Some(Boolean(l <= r)),
        (Int64(l), Int64(r), BinaryOp::Gt) => Some(Boolean(l > r)),
        (Int64(l), Int64(r), BinaryOp::GtEq) => Some(Boolean(l >= r)),
        (Boolean(l), Boolean(r), BinaryOp::And) => Some(Boolean(*l && *r)),
        (Boolean(l), Boolean(r), BinaryOp::Or) => Some(Boolean(*l || *r)),
        _ => None,
    }
}

fn eval_unary(value: &ScalarValue, op: UnaryOp) -> Option<ScalarValue> {
    use ScalarValue::*;
    match (value, op) {
        (Int64(v), UnaryOp::Minus) => Some(Int64(-v)),
        (Int64(v), UnaryOp::Plus) => Some(Int64(*v)),
        (Boolean(v), UnaryOp::Not) => Some(Boolean(!v)),
        _ => None,
    }
}

struct JoinReorderRule;
impl OptimizationRule for JoinReorderRule {
    fn name(&self) -> &'static str { "JoinReorder" }
    
    fn apply(&self, plan: LogicalPlan, stats: &StatisticsCache) -> Result<LogicalPlan> {
        Ok(reorder_joins(plan, stats))
    }
}

fn reorder_joins(plan: LogicalPlan, _stats: &StatisticsCache) -> LogicalPlan {
    match plan {
        LogicalPlan::Join(mut join) => {
            join.left = Box::new(reorder_joins(*join.left, _stats));
            join.right = Box::new(reorder_joins(*join.right, _stats));
            
            if let (LogicalPlan::Join(left_join), LogicalPlan::TableScan(_)) = (&*join.left, &*join.right) {
                if left_join.join_type == JoinType::Inner && join.join_type == JoinType::Inner {
                    let new_left = left_join.left.clone();
                    let new_right = Box::new(LogicalPlan::Join(JoinPlan {
                        left: left_join.right.clone(),
                        right: join.right.clone(),
                        join_type: JoinType::Inner,
                        condition: join.condition.clone(),
                    }));
                    return LogicalPlan::Join(JoinPlan {
                        left: new_left,
                        right: new_right,
                        join_type: JoinType::Inner,
                        condition: left_join.condition.clone(),
                    });
                }
            }
            LogicalPlan::Join(join)
        }
        other => other,
    }
}

struct LimitPushdownRule;
impl OptimizationRule for LimitPushdownRule {
    fn name(&self) -> &'static str { "LimitPushdown" }
    
    fn apply(&self, plan: LogicalPlan, _stats: &StatisticsCache) -> Result<LogicalPlan> {
        Ok(pushdown_limit(plan))
    }
}

fn pushdown_limit(plan: LogicalPlan) -> LogicalPlan {
    match plan {
        LogicalPlan::Limit(mut limit) => {
            let input = pushdown_limit(*limit.input);
            match input {
                LogicalPlan::Project(mut proj) => {
                    proj.input = Box::new(LogicalPlan::Limit(LimitPlan { input: proj.input, limit: limit.limit }));
                    LogicalPlan::Project(proj)
                }
                LogicalPlan::Filter(mut filter) => {
                    filter.input = Box::new(LogicalPlan::Limit(LimitPlan { input: filter.input, limit: limit.limit }));
                    LogicalPlan::Filter(filter)
                }
                LogicalPlan::Join(mut join) if join.join_type == JoinType::Inner => {
                    join.left = Box::new(LogicalPlan::Limit(LimitPlan { input: join.left, limit: limit.limit.clone() }));
                    LogicalPlan::Join(join)
                }
                other => LogicalPlan::Limit(LimitPlan { input: Box::new(other), limit: limit.limit }),
            }
        }
        other => other,
    }
}

struct AggregatePushdownRule;
impl OptimizationRule for AggregatePushdownRule {
    fn name(&self) -> &'static str { "AggregatePushdown" }
    
    fn apply(&self, plan: LogicalPlan, _stats: &StatisticsCache) -> Result<LogicalPlan> {
        Ok(pushdown_aggregates(plan))
    }
}

fn pushdown_aggregates(plan: LogicalPlan) -> LogicalPlan {
    match plan {
        LogicalPlan::Aggregate(mut agg) => {
            agg.input = Box::new(pushdown_aggregates(*agg.input));
            match &*agg.input {
                LogicalPlan::Join(join) if join.join_type == JoinType::Inner => {
                    let left_cols = collect_columns(&join.left);
                    let right_cols = collect_columns(&join.right);
                    
                    let mut left_group = Vec::new();
                    let mut left_agg = Vec::new();
                    let mut right_group = Vec::new();
                    let mut right_agg = Vec::new();
                    
                    for expr in &agg.group_exprs {
                        let cols = collect_expr_columns(expr);
                        if cols.iter().all(|c| left_cols.contains(c)) {
                            left_group.push(expr.clone());
                        } else if cols.iter().all(|c| right_cols.contains(c)) {
                            right_group.push(expr.clone());
                        }
                    }
                    
                    for expr in &agg.agg_exprs {
                        let cols = collect_expr_columns(expr);
                        if cols.iter().all(|c| left_cols.contains(c)) {
                            left_agg.push(expr.clone());
                        } else if cols.iter().all(|c| right_cols.contains(c)) {
                            right_agg.push(expr.clone());
                        }
                    }
                    
                    if !left_group.is_empty() || !left_agg.is_empty() {
                        let left_agg_plan = LogicalPlan::Aggregate(AggregatePlan {
                            input: join.left.clone(),
                            group_exprs: left_group,
                            agg_exprs: left_agg,
                        });
                        let new_join = LogicalPlan::Join(JoinPlan {
                            left: Box::new(left_agg_plan),
                            right: join.right.clone(),
                            join_type: JoinType::Inner,
                            condition: join.condition.clone(),
                        });
                        return pushdown_aggregates(LogicalPlan::Aggregate(AggregatePlan {
                            input: Box::new(new_join),
                            group_exprs: agg.group_exprs,
                            agg_exprs: agg.agg_exprs,
                        }));
                    }
                }
                _ => {}
            }
            LogicalPlan::Aggregate(agg)
        }
        other => other,
    }
}

struct UnusedColumnEliminationRule;
impl OptimizationRule for UnusedColumnEliminationRule {
    fn name(&self) -> &'static str { "UnusedColumnElimination" }
    
    fn apply(&self, plan: LogicalPlan, _stats: &StatisticsCache) -> Result<LogicalPlan> {
        Ok(eliminate_unused_columns(plan))
    }
}

fn eliminate_unused_columns(plan: LogicalPlan) -> LogicalPlan {
    match plan {
        LogicalPlan::Project(mut proj) => {
            proj.input = Box::new(eliminate_unused_columns(*proj.input));
            LogicalPlan::Project(proj)
        }
        LogicalPlan::Aggregate(mut agg) => {
            agg.input = Box::new(eliminate_unused_columns(*agg.input));
            LogicalPlan::Aggregate(agg)
        }
        LogicalPlan::Join(mut join) => {
            join.left = Box::new(eliminate_unused_columns(*join.left));
            join.right = Box::new(eliminate_unused_columns(*join.right));
            LogicalPlan::Join(join)
        }
        other => other,
    }
}

fn plans_equal(a: &LogicalPlan, b: &LogicalPlan) -> bool {
    std::mem::discriminant(a) == std::mem::discriminant(b)
}

#[derive(Debug, Clone, Default)]
pub struct StatisticsCache {
    table_stats: HashMap<Uuid, TableStatistics>,
}

#[derive(Debug, Clone)]
pub struct TableStatistics {
    pub row_count: u64,
    pub column_stats: HashMap<String, ColumnStatistics>,
}

#[derive(Debug, Clone)]
pub struct ColumnStatistics {
    pub distinct_count: u64,
    pub null_count: u64,
    pub min_value: Option<ScalarValue>,
    pub max_value: Option<ScalarValue>,
    pub histogram: Option<Histogram>,
}

#[derive(Debug, Clone)]
pub struct Histogram {
    pub buckets: Vec<HistogramBucket>,
}

#[derive(Debug, Clone)]
pub struct HistogramBucket {
    pub lower_bound: ScalarValue,
    pub upper_bound: ScalarValue,
    pub count: u64,
    pub distinct_count: u64,
}

impl StatisticsCache {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get_table_stats(&self, table_id: &Uuid) -> Option<&TableStatistics> {
        self.table_stats.get(table_id)
    }

    pub fn update_table_stats(&mut self, table_id: Uuid, stats: TableStatistics) {
        self.table_stats.insert(table_id, stats);
    }

    pub fn estimate_selectivity(&self, table_id: &Uuid, predicate: &AnalyzedExpr) -> f64 {
        if let Some(stats) = self.table_stats.get(table_id) {
            if let AnalyzedExprKind::BinaryOp { left, op, right, .. } = &predicate.kind {
                if let AnalyzedExprKind::Column { column, .. } = &left.kind {
                    if let Some(col_stats) = stats.column_stats.get(&column.name) {
                        return estimate_predicate_selectivity(col_stats, op, right);
                    }
                }
            }
        }
        0.1
    }
}

fn estimate_predicate_selectivity(col_stats: &ColumnStatistics, op: &BinaryOp, right: &AnalyzedExpr) -> f64 {
    let distinct_ratio = col_stats.distinct_count as f64 / col_stats.null_count.max(1) as f64;
    match op {
        BinaryOp::Eq => 1.0 / distinct_ratio.max(1.0),
        BinaryOp::NotEq => 1.0 - 1.0 / distinct_ratio.max(1.0),
        BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq => 0.33,
        _ => 0.1,
    }
}