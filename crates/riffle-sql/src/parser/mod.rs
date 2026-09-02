use sqlparser::ast::*;
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;
use crate::types::*;
use crate::SqlError;
use std::collections::HashMap;

pub struct SqlParser {
    dialect: PostgreSqlDialect,
}

impl Default for SqlParser {
    fn default() -> Self {
        Self::new()
    }
}

impl SqlParser {
    pub fn new() -> Self {
        Self {
            dialect: PostgreSqlDialect {},
        }
    }

    pub fn parse_sql(&self, sql: &str) -> Result<Vec<Statement>, SqlError> {
        Parser::parse_sql(&self.dialect, sql)
            .map_err(|e| SqlError::Parse(e.to_string()))
    }

    pub fn parse_query(&self, sql: &str) -> Result<Query, SqlError> {
        let statements = self.parse_sql(sql)?;
        if statements.len() != 1 {
            return Err(SqlError::Parse("Expected single statement".into()));
        }
        match statements[0] {
            Statement::Query(query) => Ok(*query),
            _ => Err(SqlError::Parse("Expected SELECT statement".into())),
        }
    }

    pub fn parse_statements(&self, sql: &str) -> Result<Vec<Statement>, SqlError> {
        self.parse_sql(sql)
    }
}

pub struct AstConverter {
    param_counter: usize,
}

impl Default for AstConverter {
    fn default() -> Self {
        Self::new()
    }
}

impl AstConverter {
    pub fn new() -> Self {
        Self { param_counter: 0 }
    }

    pub fn convert_query(&mut self, query: Query) -> Result<crate::types::Query, SqlError> {
        let with = query.with.map(|w| self.convert_with(w)).transpose()?.unwrap_or_default();
        let body = self.convert_set_expr(*query.body)?;
        let order_by = query.order_by.into_iter().map(|o| self.convert_order_by(o)).collect::<Result<Vec<_>, _>>()?;
        let limit = query.limit.map(|l| self.convert_expr(l)).transpose()?;
        let offset = query.offset.map(|o| self.convert_expr(o)).transpose()?;
        let fetch = query.fetch.map(|f| self.convert_fetch(f)).transpose()?;
        let for_clause = query.for_clause.map(|f| self.convert_for_clause(f)).transpose()?;

        Ok(crate::types::Query {
            with,
            body,
            order_by,
            limit,
            offset,
            fetch,
            for_clause,
        })
    }

    fn convert_with(&mut self, with: With) -> Result<Vec<CteDef>, SqlError> {
        with.cte_tables.into_iter().map(|cte| self.convert_cte(cte)).collect()
    }

    fn convert_cte(&mut self, cte: Cte) -> Result<CteDef, SqlError> {
        let query = self.convert_query(*cte.query)?;
        Ok(CteDef {
            name: cte.alias.name.value,
            columns: cte.alias.columns.into_iter().map(|c| c.value).collect(),
            query: Box::new(query),
            recursive: with.recursive,
            materialized: cte.materialized,
        })
    }

    fn convert_set_expr(&mut self, set_expr: SetExpr) -> Result<SetExpr, SqlError> {
        match set_expr {
            SetExpr::Select(select) => Ok(SetExpr::Select(self.convert_select(*select)?)),
            SetExpr::Values(values) => Ok(SetExpr::Values(self.convert_values(values)?)),
            SetExpr::SetOperation { left, op, right, all } => Ok(SetExpr::SetOperation {
                left: Box::new(self.convert_set_expr(*left)?),
                op: self.convert_set_op(op),
                right: Box::new(self.convert_set_expr(*right)?),
                all,
            }),
            _ => Err(SqlError::Parse("Unsupported set expression".into())),
        }
    }

    fn convert_select(&mut self, select: Select) -> Result<Select, SqlError> {
        let projection = select.projection.into_iter().map(|p| self.convert_select_item(p)).collect::<Result<Vec<_>, _>>?;
        let from = select.from.into_iter().map(|t| self.convert_table_factor(t)).collect::<Result<Vec<_>, _>>?;
        let where_clause = select.selection.map(|w| self.convert_expr(w)).transpose()?;
        let group_by = select.group_by.into_iter().map(|g| self.convert_expr(g)).collect::<Result<Vec<_>, _>>?;
        let having = select.having.map(|h| self.convert_expr(h)).transpose()?;
        let window = select.window.into_iter().map(|w| self.convert_window_def(w)).collect::<Result<Vec<_>, _>>?;
        let qualify = select.qualify.map(|q| self.convert_expr(q)).transpose()?;

        Ok(Select {
            distinct: select.distinct,
            projection,
            from,
            where_clause,
            group_by,
            having,
            window,
            qualify,
        })
    }

    fn convert_select_item(&mut self, item: SelectItem) -> Result<SelectItem, SqlError> {
        match item {
            SelectItem::UnnamedExpr(expr) => Ok(SelectItem {
                expr: self.convert_expr(expr)?,
                alias: None,
            }),
            SelectItem::ExprWithAlias { expr, alias } => Ok(SelectItem {
                expr: self.convert_expr(expr)?,
                alias: Some(alias.value),
            }),
            SelectItem::QualifiedWildcard(obj_name, _) => Ok(SelectItem {
                expr: Expr::QualifiedWildcard(obj_name.to_string()),
                alias: None,
            }),
            SelectItem::Wildcard(_) => Ok(SelectItem {
                expr: Expr::Wildcard,
                alias: None,
            }),
        }
    }

    fn convert_table_factor(&mut self, factor: TableFactor) -> Result<TableFactor, SqlError> {
        match factor {
            TableFactor::Table { name, alias, args, with_hints, version, partitions, .. } => {
                let relation = TableReference {
                    catalog: name.catalog.map(|c| c.value),
                    schema: name.schema.map(|s| s.value),
                    name: name.name.value,
                };
                let alias = alias.map(|a| TableAlias {
                    name: a.name.value,
                    columns: a.columns.into_iter().map(|c| c.value).collect(),
                });
                Ok(TableFactor {
                    relation,
                    alias,
                    pivot: None,
                    unpivot: None,
                    sample: None,
                    json_path: None,
                })
            }
            TableFactor::Derived { lateral, subquery, alias } => {
                let query = self.convert_query(*subquery)?;
                let alias = alias.map(|a| TableAlias {
                    name: a.name.value,
                    columns: a.columns.into_iter().map(|c| c.value).collect(),
                });
                Ok(TableFactor {
                    relation: TableReference {
                        catalog: None,
                        schema: None,
                        name: "".to_string(),
                    },
                    alias,
                    pivot: None,
                    unpivot: None,
                    sample: None,
                    json_path: None,
                })
            }
            _ => Err(SqlError::Parse("Unsupported table factor".into())),
        }
    }

    fn convert_expr(&mut self, expr: Expr) -> Result<Expr, SqlError> {
        match expr {
            Expr::Identifier(ident) => Ok(Expr::Column(ident.value)),
            Expr::CompoundIdentifier(idents) => Ok(Expr::Column(idents.into_iter().map(|i| i.value).collect::<Vec<_>>().join("."))),
            Expr::IsNull(e) => Ok(Expr::UnaryOp { op: UnaryOp::IsNull, expr: Box::new(self.convert_expr(*e)?) }),
            Expr::IsNotNull(e) => Ok(Expr::UnaryOp { op: UnaryOp::IsNotNull, expr: Box::new(self.convert_expr(*e)?) }),
            Expr::BinaryOp { left, op, right } => Ok(Expr::BinaryOp {
                left: Box::new(self.convert_expr(*left)?),
                op: self.convert_binary_op(op),
                right: Box::new(self.convert_expr(*right)?),
            }),
            Expr::UnaryOp { op, expr } => Ok(Expr::UnaryOp {
                op: self.convert_unary_op(op),
                expr: Box::new(self.convert_expr(*expr)?),
            }),
            Expr::Cast { expr, data_type } => Ok(Expr::Cast {
                expr: Box::new(self.convert_expr(*expr)?),
                data_type: self.convert_data_type(data_type)?,
            }),
            Expr::Function(f) => Ok(Expr::FunctionCall {
                name: f.name.to_string(),
                args: f.args.into_iter().map(|a| self.convert_function_arg(a)).collect::<Result<Vec<_>, _>>?,
                distinct: f.distinct,
                filter: f.filter.map(|f| Box::new(self.convert_expr(f))).transpose()?,
                null_treatment: f.null_treatment.map(|n| self.convert_null_treatment(n)).transpose()?.unwrap_or(NullTreatment::RespectNulls),
                over: f.over.map(|o| self.convert_window_spec(o)).transpose()?,
            }),
            Expr::Case { operand, conditions, else_result } => Ok(Expr::Case {
                operand: operand.map(|o| Box::new(self.convert_expr(*o))).transpose()?,
                when_then: conditions.into_iter().map(|c| Ok((self.convert_expr(c.condition)?, self.convert_expr(c.result)?))).collect::<Result<Vec<_>, _>>?,
                else_result: else_result.map(|e| Box::new(self.convert_expr(*e))).transpose()?,
            }),
            Expr::Between { expr, negated, low, high } => Ok(Expr::Between {
                expr: Box::new(self.convert_expr(*expr)?),
                negated,
                low: Box::new(self.convert_expr(*low)?),
                high: Box::new(self.convert_expr(*high)?),
            }),
            Expr::InList { expr, list, negated } => Ok(Expr::InList {
                expr: Box::new(self.convert_expr(*expr)?),
                list: list.into_iter().map(|e| self.convert_expr(e)).collect::<Result<Vec<_>, _>>?,
                negated,
            }),
            Expr::InSubquery { expr, subquery, negated } => Ok(Expr::InSubquery {
                expr: Box::new(self.convert_expr(*expr)?),
                subquery: Box::new(self.convert_query(*subquery)?),
                negated,
            }),
            Expr::Exists { subquery, negated } => Ok(Expr::Exists {
                subquery: Box::new(self.convert_query(*subquery)?),
                negated,
            }),
            Expr::Subquery(subquery) => Ok(Expr::Subquery(Box::new(self.convert_query(*subquery)?))),
            Expr::ScalarSubquery(subquery) => Ok(Expr::ScalarSubquery(Box::new(self.convert_query(*subquery)?))),
            Expr::Array(arr) => Ok(Expr::Array(arr.into_iter().map(|e| self.convert_expr(e)).collect::<Result<Vec<_>, _>>?)),
            Expr::ArraySubscript { expr, index } => Ok(Expr::ArraySubscript {
                expr: Box::new(self.convert_expr(*expr)?),
                index: Box::new(self.convert_expr(*index)?),
            }),
            Expr::Tuple(exprs) => Ok(Expr::Tuple(exprs.into_iter().map(|e| self.convert_expr(e)).collect::<Result<Vec<_>, _>>?)),
            Expr::Wildcard => Ok(Expr::Wildcard),
            Expr::Placeholder(placeholder) => {
                let id = match placeholder {
                    sqlparser::ast::Placeholder::Numbered(n) => n as usize,
                    _ => { self.param_counter += 1; self.param_counter }
                };
                Ok(Expr::Placeholder { id })
            }
            Expr::Value(value) => Ok(Expr::Literal(self.convert_value(value)?)),
            _ => Err(SqlError::Parse(format!("Unsupported expression: {:?}", expr))),
        }
    }

    fn convert_function_arg(&mut self, arg: FunctionArg) -> Result<Expr, SqlError> {
        match arg {
            FunctionArg::Unnamed(expr) => self.convert_expr(expr),
            FunctionArg::Named { name, arg: expr } => self.convert_expr(expr),
        }
    }

    fn convert_value(&self, value: Value) -> Result<ScalarValue, SqlError> {
        match value {
            Value::Number(s, _) => {
                if s.contains('.') || s.to_lowercase().contains('e') {
                    Ok(ScalarValue::Float64(s.parse().unwrap_or(0.0)))
                } else {
                    Ok(ScalarValue::Int64(s.parse().unwrap_or(0)))
                }
            }
            Value::SingleQuotedString(s) => Ok(ScalarValue::Utf8(s)),
            Value::DoubleQuotedString(s) => Ok(ScalarValue::Utf8(s)),
            Value::NationalStringLiteral(s) => Ok(ScalarValue::Utf8(s)),
            Value::HexStringLiteral(s) => Ok(ScalarValue::Binary(hex::decode(s).unwrap_or_default())),
            Value::Boolean(b) => Ok(ScalarValue::Boolean(b)),
            Value::Null => Ok(ScalarValue::Null),
            _ => Err(SqlError::Parse(format!("Unsupported value: {:?}", value))),
        }
    }

    fn convert_binary_op(&self, op: BinaryOperator) -> BinaryOp {
        match op {
            BinaryOperator::Plus => BinaryOp::Plus,
            BinaryOperator::Minus => BinaryOp::Minus,
            BinaryOperator::Multiply => BinaryOp::Multiply,
            BinaryOperator::Divide => BinaryOp::Divide,
            BinaryOperator::Modulo => BinaryOp::Modulo,
            BinaryOperator::Eq => BinaryOp::Eq,
            BinaryOperator::NotEq => BinaryOp::NotEq,
            BinaryOperator::Lt => BinaryOp::Lt,
            BinaryOperator::LtEq => BinaryOp::LtEq,
            BinaryOperator::Gt => BinaryOp::Gt,
            BinaryOperator::GtEq => BinaryOp::GtEq,
            BinaryOperator::And => BinaryOp::And,
            BinaryOperator::Or => BinaryOp::Or,
            BinaryOperator::Like => BinaryOp::Like,
            BinaryOperator::NotLike => BinaryOp::NotLike,
            BinaryOperator::ILike => BinaryOp::ILike,
            BinaryOperator::Concat => BinaryOp::Concat,
            _ => BinaryOp::Eq,
        }
    }

    fn convert_unary_op(&self, op: UnaryOperator) -> UnaryOp {
        match op {
            UnaryOperator::Plus => UnaryOp::Plus,
            UnaryOperator::Minus => UnaryOp::Minus,
            UnaryOperator::Not => UnaryOp::Not,
            UnaryOperator::PGBitwiseNot => UnaryOp::BitwiseNot,
            _ => UnaryOp::Not,
        }
    }

    fn convert_data_type(&self, dt: DataType) -> Result<DataType, SqlError> {
        match dt {
            DataType::Boolean => Ok(DataType::Boolean),
            DataType::Int(_) => Ok(DataType::Integer),
            DataType::BigInt(_) => Ok(DataType::BigInt),
            DataType::SmallInt(_) => Ok(DataType::SmallInt),
            DataType::Float(_) => Ok(DataType::Real),
            DataType::Double(_) => Ok(DataType::DoublePrecision),
            DataType::Decimal(_) => Ok(DataType::Numeric),
            DataType::Real(_) => Ok(DataType::Real),
            DataType::Char(_) => Ok(DataType::Char),
            DataType::Varchar(_) => Ok(DataType::VarChar),
            DataType::Text => Ok(DataType::Text),
            DataType::Bytea => Ok(DataType::ByteA),
            DataType::Date => Ok(DataType::Date),
            DataType::Time(_) => Ok(DataType::Time),
            DataType::TimeTz(_) => Ok(DataType::TimeTz),
            DataType::Timestamp(_) => Ok(DataType::Timestamp),
            DataType::TimestampTz(_) => Ok(DataType::TimestampTz),
            DataType::Interval => Ok(DataType::Interval),
            DataType::Uuid => Ok(DataType::Uuid),
            DataType::Json => Ok(DataType::Json),
            DataType::Jsonb => Ok(DataType::Jsonb),
            DataType::Array(inner) => Ok(DataType::Array),
            _ => Err(SqlError::Parse(format!("Unsupported data type: {:?}", dt))),
        }
    }

    fn convert_set_op(&self, op: SetOperator) -> SetOperation {
        match op {
            SetOperator::Union => SetOperation::Union,
            SetOperator::Intersect => SetOperation::Intersect,
            SetOperator::Except => SetOperation::Except,
        }
    }

    fn convert_order_by(&self, order: OrderByExpr) -> Result<OrderByExpr, SqlError> {
        Ok(OrderByExpr {
            expr: self.convert_expr(order.expr)?,
            asc: order.asc.unwrap_or(true),
            nulls_first: order.nulls_first.unwrap_or(!order.asc.unwrap_or(true)),
        })
    }

    fn convert_fetch(&self, fetch: Fetch) -> Result<Fetch, SqlError> {
        Ok(Fetch {
            quantity: self.convert_expr(fetch.quantity)?,
            percent: fetch.percent,
            with_ties: fetch.with_ties,
        })
    }

    fn convert_for_clause(&self, for_clause: ForClause) -> Result<ForClause, SqlError> {
        Ok(ForClause {
            lock: match for_clause.lock {
                LockType::Update => LockType::Update,
                LockType::NoKeyUpdate => LockType::NoKeyUpdate,
                LockType::Share => LockType::Share,
                LockType::KeyShare => LockType::KeyShare,
            },
            tables: for_clause.tables.into_iter().map(|t| t.to_string()).collect(),
            where_clause: for_clause.where_clause.map(|w| self.convert_expr(w)).transpose()?,
            wait: for_clause.wait,
        })
    }

    fn convert_window_def(&mut self, w: WindowDef) -> Result<WindowDef, SqlError> {
        Ok(WindowDef {
            name: w.name.value,
            spec: self.convert_window_spec(w.spec)?,
        })
    }

    fn convert_window_spec(&mut self, spec: WindowSpec) -> Result<WindowSpec, SqlError> {
        Ok(WindowSpec {
            partition_by: spec.partition_by.into_iter().map(|e| self.convert_expr(e)).collect::<Result<Vec<_>, _>>?,
            order_by: spec.order_by.into_iter().map(|o| self.convert_order_by(o)).collect::<Result<Vec<_>, _>>?,
            frame: spec.frame.map(|f| self.convert_window_frame(f)).transpose()?,
        })
    }

    fn convert_window_frame(&self, frame: WindowFrame) -> Result<WindowFrame, SqlError> {
        Ok(WindowFrame {
            units: match frame.units {
                FrameUnits::Rows => FrameUnits::Rows,
                FrameUnits::Range => FrameUnits::Range,
                FrameUnits::Groups => FrameUnits::Groups,
            },
            start: self.convert_frame_bound(frame.start)?,
            end: self.convert_frame_bound(frame.end)?,
        })
    }

    fn convert_frame_bound(&self, bound: FrameBound) -> Result<FrameBound, SqlError> {
        Ok(match bound {
            FrameBound::CurrentRow => FrameBound::CurrentRow,
            FrameBound::Preceding(Some(n)) => FrameBound::Preceding(n as u64),
            FrameBound::Preceding(None) => FrameBound::UnboundedPreceding,
            FrameBound::Following(Some(n)) => FrameBound::Following(n as u64),
            FrameBound::Following(None) => FrameBound::UnboundedFollowing,
        })
    }

    fn convert_null_treatment(&self, nt: NullTreatment) -> NullTreatment {
        match nt {
            NullTreatment::RespectNulls => NullTreatment::RespectNulls,
            NullTreatment::IgnoreNulls => NullTreatment::IgnoreNulls,
        }
    }

    pub fn convert_create_table(&mut self, stmt: Statement) -> Result<TableSchema, SqlError> {
        match stmt {
            Statement::CreateTable { name, columns, constraints, .. } => {
                let mut column_defs = Vec::new();
                for col in columns {
                    column_defs.push(self.convert_column_def(col)?);
                }
                for constraint in constraints {
                    match constraint {
                        TableConstraint::Unique { columns, .. } => {
                            // Handle unique constraints
                        }
                        TableConstraint::PrimaryKey { columns, .. } => {
                            // Mark columns as primary key
                            for col_name in columns {
                                if let Some(col) = column_defs.iter_mut().find(|c| c.name == col.value) {
                                    col.constraints.push(ColumnConstraint::PrimaryKey);
                                }
                            }
                        }
                        _ => {}
                    }
                }
                Ok(TableSchema::new(column_defs))
            }
            _ => Err(SqlError::Parse("Expected CREATE TABLE".into())),
        }
    }

    fn convert_column_def(&self, col: ColumnDef) -> Result<ColumnDef, SqlError> {
        let mut constraints = Vec::new();
        for constraint in col.options {
            match constraint.option {
                ColumnOption::Unique { .. } => constraints.push(ColumnConstraint::Unique),
                ColumnOption::NotNull => constraints.push(ColumnConstraint::NotNull),
                ColumnOption::PrimaryKey => constraints.push(ColumnConstraint::PrimaryKey),
                ColumnOption::Default(expr) => constraints.push(ColumnConstraint::Check(self.convert_expr(expr)?)),
                _ => {}
            }
        }
        Ok(ColumnDef {
            name: col.name.value,
            data_type: self.convert_data_type(col.data_type)?,
            nullable: !constraints.iter().any(|c| matches!(c, ColumnConstraint::NotNull)),
            default: None,
            constraints,
        })
    }
}