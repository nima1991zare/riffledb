use clap::Parser;
use riffle_gateway::Gateway;
use riffle_sql::Catalog;
use riffle_storage::StorageEngine;
use std::sync::Arc;
use tracing::{info, Level};
use tracing_subscriber::FmtSubscriber;

#[derive(Parser, Debug)]
#[command(name = "riffledb", version, about = "RiffleDB - Distributed SQL Database")]
struct Args {
    /// Data directory
    #[arg(long, default_value = "./data")]
    data_dir: String,

    /// Bind address
    #[arg(long, default_value = "0.0.0.0:5433")]
    bind: String,

    /// Node ID (for clustering)
    #[arg(long, default_value = "1")]
    node_id: u64,

    /// Comma-separated peer node IDs
    #[arg(long, default_value = "")]
    peers: String,

    /// Log level
    #[arg(long, default_value = "info")]
    log_level: String,

    /// Enable metrics
    #[arg(long)]
    metrics: bool,

    /// Metrics port
    #[arg(long, default_value = "9090")]
    metrics_port: u16,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();

    // Initialize logging
    let level = match args.log_level.to_lowercase().as_str() {
        "trace" => Level::TRACE,
        "debug" => Level::DEBUG,
        "info" => Level::INFO,
        "warn" => Level::WARN,
        "error" => Level::ERROR,
        _ => Level::INFO,
    };

    let subscriber = FmtSubscriber::builder()
        .with_max_level(level)
        .with_target(false)
        .with_thread_ids(true)
        .with_file(true)
        .with_line_number(true)
        .finish();
    tracing::subscriber::set_global_default(subscriber)?;

    info!("Starting RiffleDB");
    info!("Data directory: {}", args.data_dir);
    info!("Bind address: {}", args.bind);
    info!("Node ID: {}", args.node_id);

    // Parse peers
    let peers: Vec<u64> = if args.peers.is_empty() {
        vec![]
    } else {
        args.peers.split(',').filter_map(|s| s.trim().parse().ok()).collect()
    };
    info!("Peers: {:?}", peers);

    // Initialize storage
    let storage = Arc::new(StorageEngine::open(&args.data_dir)?);
    
    // Initialize catalog
    let catalog = Arc::new(Catalog::new());

    // Create and run gateway
    let gateway = Gateway::new(storage, catalog, &args.bind).await?;
    
    info!("RiffleDB ready on {}", args.bind);
    
    gateway.run().await
}