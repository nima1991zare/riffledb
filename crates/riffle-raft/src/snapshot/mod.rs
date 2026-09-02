use super::*;
use riffle_storage::StorageEngine;
use rocksdb::{DB, ColumnFamily, WriteBatch, ReadOptions, IteratorMode};
use std::sync::Arc;
use anyhow::Result;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Snapshot {
    pub last_included_index: u64,
    pub last_included_term: u64,
    pub data: Vec<u8>,
    pub membership: Vec<NodeId>,
    pub timestamp: chrono::DateTime<chrono::Utc>,
}

pub struct SnapshotManager {
    db: Arc<DB>,
    snapshot_cf: Arc<rocksdb::BoundColumnFamily<'static>>,
    last_snapshot_index: parking_lot::RwLock<u64>,
}

impl SnapshotManager {
    pub fn new(storage: Arc<StorageEngine>) -> Self {
        let db = storage.db.clone();
        let snapshot_cf = db.cf_handle("raft_snapshot").expect("Snapshot CF not found");
        
        Self {
            db,
            snapshot_cf,
            last_snapshot_index: parking_lot::RwLock::new(0),
        }
    }

    pub async fn create_snapshot(
        &self,
        last_included_index: u64,
        last_included_term: u64,
        state_data: Vec<u8>,
        membership: Vec<NodeId>,
    ) -> Result<Snapshot> {
        let snapshot = Snapshot {
            last_included_index,
            last_included_term,
            data: state_data,
            membership,
            timestamp: chrono::Utc::now(),
        };
        
        let mut batch = WriteBatch::default();
        let key = last_included_index.to_be_bytes();
        let value = bincode::serialize(&snapshot)?;
        batch.put_cf(&self.snapshot_cf, key, value);
        batch.put_cf(&self.snapshot_cf, b"latest", &last_included_index.to_be_bytes());
        self.db.write(batch)?;
        
        *self.last_snapshot_index.write() = last_included_index;
        
        Ok(snapshot)
    }

    pub async fn get_latest_snapshot(&self) -> Result<Option<Snapshot>> {
        if let Some(data) = self.db.get_cf(&self.snapshot_cf, b"latest")? {
            let index = u64::from_be_bytes(data.as_ref().try_into().unwrap());
            return self.get_snapshot(index).await;
        }
        Ok(None)
    }

    pub async fn get_snapshot(&self, index: u64) -> Result<Option<Snapshot>> {
        let key = index.to_be_bytes();
        if let Some(data) = self.db.get_cf(&self.snapshot_cf, key)? {
            let snapshot: Snapshot = bincode::deserialize(&data)?;
            return Ok(Some(snapshot));
        }
        Ok(None)
    }

    pub async fn install_snapshot(&self, snapshot: Snapshot) -> Result<()> {
        let mut batch = WriteBatch::default();
        let key = snapshot.last_included_index.to_be_bytes();
        let value = bincode::serialize(&snapshot)?;
        batch.put_cf(&self.snapshot_cf, key, value);
        batch.put_cf(&self.snapshot_cf, b"latest", &snapshot.last_included_index.to_be_bytes());
        self.db.write(batch)?;
        
        *self.last_snapshot_index.write() = snapshot.last_included_index;
        
        Ok(())
    }

    pub async fn delete_snapshots_before(&self, index: u64) -> Result<()> {
        let mut batch = WriteBatch::default();
        let opts = ReadOptions::default();
        let iter = self.db.iterator_cf(&self.snapshot_cf, IteratorMode::Start, opts);
        
        for item in iter {
            let (key, _) = item?;
            if key == b"latest" {
                continue;
            }
            let snap_index = u64::from_be_bytes(key.as_ref().try_into().unwrap());
            if snap_index < index {
                batch.delete_cf(&self.snapshot_cf, key);
            }
        }
        
        self.db.write(batch)?;
        Ok(())
    }
}