use super::*;
use rocksdb::{DB, WriteBatch, ColumnFamily, ReadOptions, WriteOptions, IteratorMode};
use std::sync::Arc;
use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};
use parking_lot::RwLock;
use uuid::Uuid;
use tracing::{debug, info, warn};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Timestamp(u64);

impl Timestamp {
    pub fn new() -> Self {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        let micros = now.as_micros() as u64;
        let counter = HLC_COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Timestamp((micros << 16) | (counter & 0xFFFF))
    }

    pub fn from_micros(micros: u64) -> Self {
        Timestamp(micros << 16)
    }

    pub fn micros(&self) -> u64 {
        self.0 >> 16
    }

    pub fn counter(&self) -> u16 {
        (self.0 & 0xFFFF) as u16
    }

    pub fn max(self, other: Self) -> Self {
        Timestamp(self.0.max(other.0))
    }
}

static HLC_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

#[derive(Debug, Clone)]
pub struct Snapshot {
    pub read_ts: Timestamp,
    pub commit_ts: Option<Timestamp>,
    pub active_txns: Vec<Timestamp>,
}

impl Snapshot {
    pub fn new(read_ts: Timestamp, active_txns: Vec<Timestamp>) -> Self {
        let mut active = active_txns;
        active.sort();
        Self {
            read_ts,
            commit_ts: None,
            active_txns: active,
        }
    }

    pub fn is_visible(&self, xmin: Timestamp, xmax: Option<Timestamp>) -> bool {
        if xmin > self.read_ts {
            return false;
        }
        if let Some(xmax) = xmax {
            if xmax <= self.read_ts {
                return false;
            }
        }
        for &txn_ts in &self.active_txns {
            if xmin == txn_ts {
                return false;
            }
        }
        true
    }
}

#[derive(Debug, Clone)]
pub struct VersionedValue {
    pub value: Bytes,
    pub xmin: Timestamp,
    pub xmax: Option<Timestamp>,
    pub cid: u32,
}

pub struct MvccStorage {
    db: Arc<DB>,
    active_transactions: RwLock<HashMap<Timestamp, TransactionState>>,
    commit_timestamps: RwLock<HashMap<Timestamp, Timestamp>>,
    gc_threshold: RwLock<Timestamp>,
}

#[derive(Debug, Clone)]
struct TransactionState {
    read_ts: Timestamp,
    write_set: HashMap<Vec<u8>, VersionedValue>,
    delete_set: HashMap<Vec<u8>, Timestamp>,
}

impl MvccStorage {
    pub fn new(db: Arc<DB>) -> Self {
        Self {
            db,
            active_transactions: RwLock::new(HashMap::new()),
            commit_timestamps: RwLock::new(HashMap::new()),
            gc_threshold: RwLock::new(Timestamp::new()),
        }
    }

    pub async fn begin_transaction(&self) -> Result<TransactionContext> {
        let read_ts = Timestamp::new();
        let snapshot = self.create_snapshot(read_ts).await?;
        let txn_id = read_ts;
        
        self.active_transactions.write().insert(txn_id, TransactionState {
            read_ts,
            write_set: HashMap::new(),
            delete_set: HashMap::new(),
        });

        Ok(TransactionContext {
            storage: self.clone(),
            txn_id,
            snapshot,
            read_only: false,
        })
    }

    async fn create_snapshot(&self, read_ts: Timestamp) -> Result<Snapshot> {
        let active: Vec<Timestamp> = self.active_transactions.read().keys().copied().collect();
        Ok(Snapshot::new(read_ts, active))
    }

    pub async fn get(&self, txn: &TransactionContext, cf: &ColumnFamily, key: &[u8]) -> Result<Option<Bytes>> {
        let snapshot = &txn.snapshot;
        
        if let Some(state) = self.active_transactions.read().get(&txn.txn_id) {
            if let Some(value) = state.write_set.get(key) {
                if snapshot.is_visible(value.xmin, value.xmax) {
                    return Ok(Some(value.value.clone()));
                }
            }
            if state.delete_set.contains_key(key) {
                return Ok(None);
            }
        }

        let opts = ReadOptions::default();
        opts.set_snapshot(self.db.snapshot());
        
        if let Some(data) = self.db.get_cf_opt(cf, key, &opts)? {
            let versioned: VersionedValue = bincode::deserialize(&data).map_err(|e| StorageError::Encoding(e.to_string()))?;
            if snapshot.is_visible(versioned.xmin, versioned.xmax) {
                return Ok(Some(versioned.value));
            }
        }
        Ok(None)
    }

    pub async fn put(&self, txn: &mut TransactionContext, cf: &ColumnFamily, key: &[u8], value: Bytes) -> Result<()> {
        let commit_ts = Timestamp::new();
        let versioned = VersionedValue {
            value,
            xmin: commit_ts,
            xmax: None,
            cid: 0,
        };
        
        self.active_transactions.write().get_mut(&txn.txn_id)
            .ok_or_else(|| StorageError::Transaction("Transaction not found".into()))?
            .write_set.insert(key.to_vec(), versioned);
        
        Ok(())
    }

    pub async fn delete(&self, txn: &mut TransactionContext, cf: &ColumnFamily, key: &[u8]) -> Result<()> {
        let commit_ts = Timestamp::new();
        self.active_transactions.write().get_mut(&txn.txn_id)
            .ok_or_else(|| StorageError::Transaction("Transaction not found".into()))?
            .delete_set.insert(key.to_vec(), commit_ts);
        Ok(())
    }

    pub async fn scan(&self, txn: &TransactionContext, cf: &ColumnFamily, prefix: &[u8]) -> Result<MvccIterator> {
        let opts = ReadOptions::default();
        opts.set_snapshot(self.db.snapshot());
        let iter = self.db.iterator_cf_opt(cf, IteratorMode::From(prefix, rocksdb::Direction::Forward), opts);
        Ok(MvccIterator {
            iter,
            snapshot: txn.snapshot.clone(),
            txn_id: txn.txn_id,
            active_txns: self.active_transactions.read().keys().copied().collect(),
            prefix: prefix.to_vec(),
        })
    }
}

pub struct TransactionContext {
    storage: Arc<MvccStorage>,
    txn_id: Timestamp,
    snapshot: Snapshot,
    read_only: bool,
}

impl TransactionContext {
    pub fn id(&self) -> Timestamp {
        self.txn_id
    }

    pub fn snapshot(&self) -> &Snapshot {
        &self.snapshot
    }

    pub async fn commit(&mut self) -> Result<Timestamp> {
        if self.read_only {
            return Ok(self.txn_id);
        }

        let commit_ts = Timestamp::new();
        let state = self.storage.active_transactions.write().remove(&self.txn_id)
            .ok_or_else(|| StorageError::Transaction("Transaction not found".into()))?;

        let mut batch = WriteBatch::default();
        
        for (key, value) in state.write_set {
            let mut committed = value;
            committed.xmin = commit_ts;
            let data = bincode::serialize(&committed).map_err(|e| StorageError::Encoding(e.to_string()))?;
            batch.put(&key, data);
        }
        
        for key in state.delete_set.keys() {
            batch.delete(key);
        }

        self.storage.db.write(batch)?;
        self.storage.commit_timestamps.write().insert(self.txn_id, commit_ts);
        
        self.advance_gc_threshold().await?;
        
        Ok(commit_ts)
    }

    pub async fn rollback(&mut self) -> Result<()> {
        self.storage.active_transactions.write().remove(&self.txn_id);
        Ok(())
    }

    async fn advance_gc_threshold(&self) -> Result<()> {
        let active: Vec<Timestamp> = self.storage.active_transactions.read().keys().copied().collect();
        if let Some(&oldest) = active.iter().min() {
            *self.storage.gc_threshold.write() = oldest;
        }
        Ok(())
    }
}

pub struct MvccIterator {
    iter: rocksdb::DBIterator<'static>,
    snapshot: Snapshot,
    txn_id: Timestamp,
    active_txns: Vec<Timestamp>,
    prefix: Vec<u8>,
}

impl MvccIterator {
    pub fn next(&mut self) -> Option<Result<(Vec<u8>, Bytes)>> {
        while let Some(item) = self.iter.next() {
            match item {
                Ok((key, value)) => {
                    if !key.starts_with(&self.prefix) {
                        return None;
                    }
                    
                    let versioned: VersionedValue = match bincode::deserialize(&value) {
                        Ok(v) => v,
                        Err(_) => continue,
                    };
                    
                    if self.snapshot.is_visible(versioned.xmin, versioned.xmax) {
                        return Some(Ok((key.to_vec(), versioned.value)));
                    }
                }
                Err(e) => return Some(Err(StorageError::RocksDb(e))),
            }
        }
        None
    }
}

impl Clone for MvccStorage {
    fn clone(&self) -> Self {
        Self {
            db: self.db.clone(),
            active_transactions: self.active_transactions.clone(),
            commit_timestamps: self.commit_timestamps.clone(),
            gc_threshold: self.gc_threshold.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[tokio::test]
    async fn test_mvcc_basic() {
        let dir = tempdir().unwrap();
        let mut opts = rocksdb::Options::default();
        opts.create_if_missing(true);
        let db = Arc::new(DB::open(&opts, dir.path()).unwrap());
        
        let mvcc = MvccStorage::new(db.clone());
        let cf = db.default_column_family();
        
        let mut txn = mvcc.begin_transaction().await.unwrap();
        mvcc.put(&mut txn, cf, b"key1", Bytes::from("value1")).await.unwrap();
        let commit_ts = txn.commit().await.unwrap();
        
        let txn2 = mvcc.begin_transaction().await.unwrap();
        let value = mvcc.get(&txn2, cf, b"key1").await.unwrap();
        assert_eq!(value, Some(Bytes::from("value1")));
    }
}