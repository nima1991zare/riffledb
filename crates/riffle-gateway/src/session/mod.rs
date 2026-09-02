use pgwire::messages::startup::StartupMessage;
use pgwire::messages::response::Response;
use pgwire::messages::data::DescribeType;
use pgwire::api::TypeFormat;
use riffle_sql::{SqlParser, Analyzer, Planner, Optimizer, Catalog, SqlError};
use riffle_sql::types::*;
use riffle_sql::planner::LogicalPlan;
use riffle_storage::{StorageEngine, TransactionContext};
use std::sync::Arc;
use std::collections::HashMap;
use tokio::sync::Mutex;
use uuid::Uuid;
use tracing::{debug, info, error};
use anyhow::{anyhow, Result};

pub struct SessionManager {
    storage: Arc<StorageEngine>,
    parser: Arc<SqlParser>,
    analyzer: Arc<Analyzer>,
    planner: Arc<Planner>,
    optimizer: Arc<Optimizer>,
    sessions: Mutex<HashMap<Uuid, Session>>,
}

impl SessionManager {
    pub fn new(
        storage: Arc<StorageEngine>,
        parser: Arc<SqlParser>,
        analyzer: Arc<Analyzer>,
        planner: Arc<Planner>,
        optimizer: Arc<Optimizer>,
    ) -> Self {
        Self {
            storage,
            parser,
            analyzer,
            planner,
            optimizer,
            sessions: Mutex::new(HashMap::new()),
        }
    }

    pub async fn create_session(&self, startup: StartupMessage) -> Result<Arc<Mutex<Session>>> {
        let session_id = Uuid::new_v4();
        let user = startup.parameters.get("user").cloned().unwrap_or_else(|| "postgres".to_string());
        let database = startup.parameters.get("database").cloned().unwrap_or_else(|| "postgres".to_string());
        
        let session = Session::new(
            session_id,
            user,
            database,
            self.storage.clone(),
            self.parser.clone(),
            self.analyzer.clone(),
            self.planner.clone(),
            self.optimizer.clone(),
        );
        
        let session = Arc::new(Mutex::new(session));
        self.sessions.lock().await.insert(session_id, session.clone());
        
        info!("Created session {} for user {}", session_id, user);
        Ok(session)
    }
}

pub struct Session {
    id: Uuid,
    user: String,
    database: String,
    storage: Arc<StorageEngine>,
    parser: Arc<SqlParser>,
    analyzer: Arc<Analyzer>,
    planner: Arc<Planner>,
    optimizer: Arc<Optimizer>,
    txn: Option<TransactionContext>,
    prepared_statements: HashMap<String, PreparedStatement>,
    portals: HashMap<String, Portal>,
}

#[derive(Clone)]
struct PreparedStatement {
    name: String,
    query: String,
    param_types: Vec<DataType>,
    plan: LogicalPlan,
}

#[derive(Clone)]
struct Portal {
    name: String,
    statement_name: String,
    param_formats: Vec<TypeFormat>,
    params: Vec<Option<Vec<u8>>>,
    result_formats: Vec<TypeFormat>,
}

impl Session {
    pub fn new(
        id: Uuid,
        user: String,
        database: String,
        storage: Arc<StorageEngine>,
        parser: Arc<SqlParser>,
        analyzer: Arc<Analyzer>,
        planner: Arc<Planner>,
        optimizer: Arc<Optimizer>,
    ) -> Self {
        Self {
            id,
            user,
            database,
            storage,
            parser,
            analyzer,
            planner,
            optimizer,
            txn: None,
            prepared_statements: HashMap::new(),
            portals: HashMap::new(),
        }
    }

    pub async fn execute_query(&mut self, query: String) -> Result<Vec<Response>> {
        debug!("Executing query: {}", query);
        
        let txn = self.ensure_transaction().await?;
        
        let statements = self.parser.parse_statements(&query)?;
        let mut responses = Vec::new();
        
        for stmt in statements {
            let response = self.execute_statement(txn, stmt).await?;
            responses.extend(response);
        }
        
        Ok(responses)
    }

    async fn execute_statement(&mut self, mut txn: &mut TransactionContext, stmt: pgwire::api::Statement) -> Result<Vec<Response>> {
        use pgwire::api::Statement;
        
        match stmt {
            Statement::Query(query) => {
                let plan = self.plan_query(query).await?;
                let result = self.execute_plan(&mut txn, plan).await?;
                Ok(vec![Response::DataRow(result.rows)])
            }
            Statement::Execute { portal_name, max_rows } => {
                self.execute_portal(portal_name, max_rows).await
            }
            Statement::Parse { name, query, param_types } => {
                self.parse_statement(name, query, param_types).await
            }
            Statement::Bind { portal_name, statement_name, param_formats, params, result_formats } => {
                self.bind_portal(portal_name, statement_name, param_formats, params, result_formats).await
            }
            Statement::Describe { describe_type, name } => {
                self.describe(describe_type, name).await
            }
            Statement::Close { close_type, name } => {
                Ok(vec![])
            }
            Statement::TransactionBegin => {
                self.begin_transaction().await
            }
            Statement::TransactionCommit => {
                self.commit_transaction().await
            }
            Statement::TransactionRollback => {
                self.rollback_transaction().await
            }
            _ => Ok(vec![Response::ErrorResponse(pgwire::messages::response::ErrorResponse::new(
                "UNIMPLEMENTED", "Statement type not implemented"
            ))]),
        }
    }

    async fn plan_query(&self, query: String) -> Result<LogicalPlan> {
        let parsed = self.parser.parse_query(&query)?;
        let analyzed = self.analyzer.analyze_query(parsed)?;
        let planned = self.planner.plan_query(analyzed)?;
        let optimized = self.optimizer.optimize(planned)?;
        Ok(optimized)
    }

    async fn execute_plan(&self, txn: &mut TransactionContext, plan: LogicalPlan) -> Result<QueryResult> {
        use riffle_sql::executor::Executor;
        let executor = Executor::new(self.storage.clone());
        executor.execute(plan).await
    }

    async fn execute_portal(&mut self, portal_name: String, max_rows: i32) -> Result<Vec<Response>> {
        let portal = self.portals.get(&portal_name).cloned()
            .ok_or_else(|| anyhow!("Portal not found: {}", portal_name))?;
        
        let stmt = self.prepared_statements.get(&portal.statement_name).cloned()
            .ok_or_else(|| anyhow!("Prepared statement not found: {}", portal.statement_name))?;
        
        let txn = self.ensure_transaction().await?;
        let result = self.execute_plan(&mut txn, stmt.plan).await?;
        
        Ok(vec![Response::DataRow(result.rows)])
    }

    async fn parse_statement(&mut self, name: String, query: String, param_types: Vec<pgwire::api::Type>) -> Result<Vec<Response>> {
        let plan = self.plan_query(query.clone()).await?;
        let param_types: Vec<DataType> = param_types.into_iter().map(|t| DataType::from_name(&t.to_string()).unwrap_or(DataType::Text)).collect();
        
        self.prepared_statements.insert(name.clone(), PreparedStatement {
            name,
            query,
            param_types,
            plan,
        });
        
        Ok(vec![Response::ParseComplete])
    }

    async fn bind_portal(&mut self, portal_name: String, statement_name: String, param_formats: Vec<TypeFormat>, params: Vec<Option<Vec<u8>>>, result_formats: Vec<TypeFormat>) -> Result<Vec<Response>> {
        let stmt = self.prepared_statements.get(&statement_name)
            .ok_or_else(|| anyhow!("Prepared statement not found: {}", statement_name))?;
        
        self.portals.insert(portal_name.clone(), Portal {
            name: portal_name,
            statement_name,
            param_formats,
            params,
            result_formats,
        });
        
        Ok(vec![Response::BindComplete])
    }

    async fn describe(&mut self, describe_type: DescribeType, name: String) -> Result<Vec<Response>> {
        match describe_type {
            DescribeType::Statement => {
                let stmt = self.prepared_statements.get(&name)
                    .ok_or_else(|| anyhow!("Prepared statement not found: {}", name))?;
                // Return parameter description
                Ok(vec![Response::ParameterDescription(vec![])])
            }
            DescribeType::Portal => {
                let portal = self.portals.get(&name)
                    .ok_or_else(|| anyhow!("Portal not found: {}", name))?;
                let stmt = self.prepared_statements.get(&portal.statement_name)
                    .ok_or_else(|| anyhow!("Prepared statement not found: {}", portal.statement_name))?;
                // Return row description
                Ok(vec![Response::RowDescription(vec![])])
            }
        }
    }

    async fn ensure_transaction(&mut self) -> Result<&mut TransactionContext> {
        if self.txn.is_none() {
            self.txn = Some(self.storage.begin_transaction().await?);
        }
        Ok(self.txn.as_mut().unwrap())
    }

    async fn begin_transaction(&mut self) -> Result<Vec<Response>> {
        self.txn = Some(self.storage.begin_transaction().await?);
        Ok(vec![Response::ReadyForQuery(pgwire::messages::response::ReadyForQuery::new(
            pgwire::messages::response::TransactionStatus::InTransaction
        ))])
    }

    async fn commit_transaction(&mut self) -> Result<Vec<Response>> {
        if let Some(mut txn) = self.txn.take() {
            txn.commit().await?;
        }
        Ok(vec![Response::ReadyForQuery(pgwire::messages::response::ReadyForQuery::new(
            pgwire::messages::response::TransactionStatus::Idle
        ))])
    }

    async fn rollback_transaction(&mut self) -> Result<Vec<Response>> {
        if let Some(mut txn) = self.txn.take() {
            txn.rollback().await?;
        }
        Ok(vec![Response::ReadyForQuery(pgwire::messages::response::ReadyForQuery::new(
            pgwire::messages::response::TransactionStatus::Idle
        ))])
    }
}

struct QueryResult {
    rows: Vec<Vec<Option<Vec<u8>>>>,
}