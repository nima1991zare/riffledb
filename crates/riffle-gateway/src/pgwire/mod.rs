use super::session::SessionManager;
use pgwire::api::auth::NoopAuthenticator;
use pgwire::api::MakeHandler;
use pgwire::api::auth::StartupHandler;
use pgwire::api::protocol::Server;
use pgwire::api::TypeFormat;
use pgwire::messages::response::Response;
use pgwire::messages::startup::StartupMessage;
use pgwire::tokio::process_socket;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpListener;
use tracing::{info, error, debug};

pub struct PgWireServer {
    addr: String,
    listener: Option<TcpListener>,
    sessions: Arc<SessionManager>,
}

impl PgWireServer {
    pub async fn new(addr: String, sessions: Arc<SessionManager>) -> anyhow::Result<Self> {
        let listener = TcpListener::bind(&addr).await?;
        info!("PGWire server listening on {}", addr);
        Ok(Self { addr, listener: Some(listener), sessions })
    }

    pub async fn run(&self) -> anyhow::Result<()> {
        let listener = self.listener.as_ref().unwrap();
        let sessions = self.sessions.clone();
        
        loop {
            let (socket, addr) = listener.accept().await?;
            let sessions = sessions.clone();
            
            tokio::spawn(async move {
                if let Err(e) = Self::handle_connection(socket, addr, sessions).await {
                    error!("Connection error from {}: {}", addr, e);
                }
            });
        }
    }

    async fn handle_connection(
        socket: tokio::net::TcpStream,
        addr: SocketAddr,
        sessions: Arc<SessionManager>,
    ) -> anyhow::Result<()> {
        debug!("New connection from {}", addr);
        
        let handler = PgHandler::new(sessions);
        let startup_handler = NoopAuthenticator;
        
        process_socket(socket, startup_handler, handler).await
    }
}

struct PgHandler {
    sessions: Arc<SessionManager>,
}

impl PgHandler {
    fn new(sessions: Arc<SessionManager>) -> Self {
        Self { sessions }
    }
}

impl MakeHandler for PgHandler {
    type Handler = SessionHandler;
    
    fn make_handler(&self, startup: StartupMessage) -> anyhow::Result<Self::Handler> {
        let session = self.sessions.create_session(startup)?;
        Ok(SessionHandler::new(session))
    }
}

struct SessionHandler {
    session: Arc<tokio::sync::Mutex<super::session::Session>>,
}

impl SessionHandler {
    fn new(session: Arc<tokio::sync::Mutex<super::session::Session>>) -> Self {
        Self { session }
    }
}

impl pgwire::api::Handler for SessionHandler {
    async fn handle_query(&mut self, query: String) -> anyhow::Result<Vec<Response>> {
        let mut session = self.session.lock().await;
        session.execute_query(query).await
    }
    
    async fn handle_execute(&mut self, portal: String, max_rows: i32) -> anyhow::Result<Vec<Response>> {
        let mut session = self.session.lock().await;
        session.execute_portal(portal, max_rows).await
    }
    
    async fn handle_parse(&mut self, statement_name: String, query: String, param_types: Vec<pgwire::api::Type>) -> anyhow::Result<Vec<Response>> {
        let mut session = self.session.lock().await;
        session.parse_statement(statement_name, query, param_types).await
    }
    
    async fn handle_bind(&mut self, portal_name: String, statement_name: String, param_formats: Vec<TypeFormat>, params: Vec<Option<Vec<u8>>>, result_formats: Vec<TypeFormat>) -> anyhow::Result<Vec<Response>> {
        let mut session = self.session.lock().await;
        session.bind_portal(portal_name, statement_name, param_formats, params, result_formats).await
    }
    
    async fn handle_describe(&mut self, describe_type: pgwire::messages::data::DescribeType, name: String) -> anyhow::Result<Vec<Response>> {
        let mut session = self.session.lock().await;
        session.describe(describe_type, name).await
    }
    
    async fn handle_sync(&mut self) -> anyhow::Result<Vec<Response>> {
        Ok(vec![Response::ReadyForQuery(pgwire::messages::response::ReadyForQuery::new(pgwire::messages::response::TransactionStatus::Idle))])
    }
    
    async fn handle_flush(&mut self) -> anyhow::Result<Vec<Response>> {
        Ok(vec![])
    }
    
    async fn handle_terminate(&mut self) -> anyhow::Result<()> {
        Ok(())
    }
}