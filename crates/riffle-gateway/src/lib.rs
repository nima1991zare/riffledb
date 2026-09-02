pub mod auth;
pub mod pgwire;
pub mod session;

use pgwire::PgWireServer;
use session::SessionManager;
use riffle_sql::{SqlParser, Analyzer, Planner, Optimizer, Catalog};
use riffle_storage::StorageEngine;
use std::sync::Arc;
use tokio::net::TcpListener;
use tracing::{info, error};

pub struct Gateway {
    server: PgWireServer,
    sessions: SessionManager,
}

impl Gateway {
    pub async fn new(
        storage: Arc<StorageEngine>,
        catalog: Arc<Catalog>,
        addr: &str,
    ) -> anyhow::Result<Self> {
        let parser = Arc::new(SqlParser::new());
        let analyzer = Arc::new(Analyzer::new(catalog.clone()));
        let planner = Arc::new(Planner::new(catalog.clone()));
        let optimizer = Arc::new(Optimizer::new(Arc::new(riffle_sql::optimizer::StatisticsCache::new())));
        
        let sessions = SessionManager::new(storage, parser, analyzer, planner, optimizer);
        let server = PgWireServer::new(addr.to_string(), sessions.clone()).await?;
        
        Ok(Self { server, sessions })
    }

    pub async fn run(&self) -> anyhow::Result<()> {
        info!("Starting RiffleDB gateway");
        self.server.run().await
    }
}

pub async fn start_gateway(addr: &str) -> anyhow::Result<()> {
    let storage = Arc::new(StorageEngine::open("./data")?);
    let catalog = Arc::new(Catalog::new());
    
    let gateway = Gateway::new(storage, catalog, addr).await?;
    gateway.run().await
}