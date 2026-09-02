pub mod rebalance;
pub mod router;
pub mod shard;
pub mod txn;

use crate::router::ShardRouter;
use crate::shard::ShardManager;
use crate::txn::TransactionCoordinator;
use riffle_sql::catalog::Catalog;
use riffle_storage::StorageEngine;
use riffle_raft::RaftNode;
use std::sync::Arc;
use anyhow::Result;

pub struct Cluster {
    router: Arc<ShardRouter>,
    shard_mgr: Arc<ShardManager>,
    txn_coordinator: Arc<TransactionCoordinator>,
    meta_raft: Arc<RaftNode>,
}

impl Cluster {
    pub async fn new(
        storage: Arc<StorageEngine>,
        catalog: Arc<Catalog>,
        node_id: u64,
        peers: Vec<u64>,
    ) -> Result<Self> {
        let meta_raft = Arc::new(RaftNode::new(
            riffle_raft::NodeId(node_id),
            storage.clone(),
            peers.into_iter().map(riffle_raft::NodeId).collect(),
        ));
        
        let router = Arc::new(ShardRouter::new(catalog.clone()));
        let shard_mgr = Arc::new(ShardManager::new(storage.clone(), meta_raft.clone()));
        let txn_coordinator = Arc::new(TransactionCoordinator::new(shard_mgr.clone()));
        
        Ok(Self {
            router,
            shard_mgr,
            txn_coordinator,
            meta_raft,
        })
    }

    pub async fn start(&self) -> Result<()> {
        self.meta_raft.start().await?;
        Ok(())
    }

    pub fn router(&self) -> Arc<ShardRouter> {
        self.router.clone()
    }

    pub fn shard_manager(&self) -> Arc<ShardManager> {
        self.shard_mgr.clone()
    }

    pub fn transaction_coordinator(&self) -> Arc<TransactionCoordinator> {
        self.txn_coordinator.clone()
    }
}