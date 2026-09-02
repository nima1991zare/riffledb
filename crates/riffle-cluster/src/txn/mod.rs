use super::*;
use riffle_storage::StorageEngine;
use riffle_raft::RaftNode;
use std::sync::Arc;
use std::collections::HashMap;
use parking_lot::RwLock;
use uuid::Uuid;
use tokio::sync::mpsc;
use anyhow::Result;

pub struct TransactionCoordinator {
    shard_mgr: Arc<crate::shard::ShardManager>,
    active_transactions: RwLock<HashMap<Uuid, DistributedTransaction>>,
    txn_log: Arc<TransactionLog>,
}

#[derive(Debug, Clone)]
pub struct DistributedTransaction {
    pub id: Uuid,
    pub state: TransactionState,
    pub participants: Vec<u64>,
    pub prepared: HashMap<u64, bool>,
    pub start_time: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TransactionState {
    Active,
    Preparing,
    Prepared,
    Committing,
    Committed,
    Aborting,
    Aborted,
}

struct TransactionLog {
    db: Arc<rocksdb::DB>,
    cf: Arc<rocksdb::BoundColumnFamily<'static>>,
}

impl TransactionCoordinator {
    pub fn new(shard_mgr: Arc<crate::shard::ShardManager>) -> Self {
        let storage = shard_mgr.storage.clone();
        let db = storage.db.clone();
        let cf = db.cf_handle("txn_log").expect("Txn log CF not found");
        
        Self {
            shard_mgr,
            active_transactions: RwLock::new(HashMap::new()),
            txn_log: Arc::new(TransactionLog { db, cf }),
        }
    }

    pub async fn begin_distributed_transaction(&self, participants: Vec<u64>) -> Result<Uuid> {
        let txn_id = Uuid::new_v4();
        let txn = DistributedTransaction {
            id: txn_id,
            state: TransactionState::Active,
            participants,
            prepared: HashMap::new(),
            start_time: chrono::Utc::now(),
        };
        
        self.active_transactions.write().insert(txn_id, txn);
        self.log_transaction_start(txn_id, &participants).await?;
        
        Ok(txn_id)
    }

    pub async fn prepare(&self, txn_id: Uuid) -> Result<bool> {
        let mut txn = self.active_transactions.write().get_mut(&txn_id)
            .ok_or_else(|| anyhow::anyhow!("Transaction not found"))?.clone();
        
        txn.state = TransactionState::Preparing;
        
        let mut all_prepared = true;
        for participant in &txn.participants {
            let prepared = self.send_prepare(*participant, txn_id).await?;
            txn.prepared.insert(*participant, prepared);
            if !prepared {
                all_prepared = false;
            }
        }
        
        if all_prepared {
            txn.state = TransactionState::Prepared;
            self.log_prepared(txn_id).await?;
        } else {
            txn.state = TransactionState::Aborting;
            self.abort(txn_id).await?;
        }
        
        self.active_transactions.write().insert(txn_id, txn);
        Ok(all_prepared)
    }

    pub async fn commit(&self, txn_id: Uuid) -> Result<()> {
        let mut txn = self.active_transactions.write().get_mut(&txn_id)
            .ok_or_else(|| anyhow::anyhow!("Transaction not found"))?.clone();
        
        txn.state = TransactionState::Committing;
        self.log_commit(txn_id).await?;
        
        for participant in &txn.participants {
            self.send_commit(*participant, txn_id).await?;
        }
        
        txn.state = TransactionState::Committed;
        self.active_transactions.write().insert(txn_id, txn);
        self.log_committed(txn_id).await?;
        
        self.active_transactions.write().remove(&txn_id);
        Ok(())
    }

    pub async fn abort(&self, txn_id: Uuid) -> Result<()> {
        let mut txns = self.active_transactions.write();
        if let Some(txn) = txns.get_mut(&txn_id) {
            txn.state = TransactionState::Aborting;
            
            for participant in &txn.participants {
                let _ = self.send_abort(*participant, txn_id).await;
            }
            
            txn.state = TransactionState::Aborted;
            self.log_aborted(txn_id).await?;
            txns.remove(&txn_id);
        }
        Ok(())
    }

    async fn send_prepare(&self, shard_id: u64, txn_id: Uuid) -> Result<bool> {
        // In real implementation, send prepare to shard leader
        // For now, simulate success
        Ok(true)
    }

    async fn send_commit(&self, shard_id: u64, txn_id: Uuid) -> Result<()> {
        // In real implementation, send commit to shard leader
        Ok(())
    }

    async fn send_abort(&self, shard_id: u64, txn_id: Uuid) -> Result<()> {
        // In real implementation, send abort to shard leader
        Ok(())
    }

    async fn log_transaction_start(&self, txn_id: Uuid, participants: &[u64]) -> Result<()> {
        let entry = TransactionLogEntry {
            txn_id,
            state: TransactionState::Active,
            participants: participants.to_vec(),
            timestamp: chrono::Utc::now(),
        };
        self.write_log_entry(entry).await
    }

    async fn log_prepared(&self, txn_id: Uuid) -> Result<()> {
        let entry = TransactionLogEntry {
            txn_id,
            state: TransactionState::Prepared,
            participants: Vec::new(),
            timestamp: chrono::Utc::now(),
        };
        self.write_log_entry(entry).await
    }

    async fn log_commit(&self, txn_id: Uuid) -> Result<()> {
        let entry = TransactionLogEntry {
            txn_id,
            state: TransactionState::Committing,
            participants: Vec::new(),
            timestamp: chrono::Utc::now(),
        };
        self.write_log_entry(entry).await
    }

    async fn log_committed(&self, txn_id: Uuid) -> Result<()> {
        let entry = TransactionLogEntry {
            txn_id,
            state: TransactionState::Committed,
            participants: Vec::new(),
            timestamp: chrono::Utc::now(),
        };
        self.write_log_entry(entry).await
    }

    async fn log_aborted(&self, txn_id: Uuid) -> Result<()> {
        let entry = TransactionLogEntry {
            txn_id,
            state: TransactionState::Aborted,
            participants: Vec::new(),
            timestamp: chrono::Utc::now(),
        };
        self.write_log_entry(entry).await
    }

    async fn write_log_entry(&self, entry: TransactionLogEntry) -> Result<()> {
        let key = entry.txn_id.as_bytes();
        let value = bincode::serialize(&entry)?;
        self.txn_log.db.put_cf(&self.txn_log.cf, key, value)?;
        Ok(())
    }

    pub async fn recover_transactions(&self) -> Result<()> {
        // Scan transaction log and recover in-progress transactions
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TransactionLogEntry {
    txn_id: Uuid,
    state: TransactionState,
    participants: Vec<u64>,
    timestamp: chrono::DateTime<chrono::Utc>,
}