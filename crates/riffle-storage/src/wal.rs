use super::*;
use rocksdb::{DB, ColumnFamily, WriteBatch, WriteOptions};
use std::sync::Arc;
use std::collections::VecDeque;
use parking_lot::Mutex;
use uuid::Uuid;
use chrono::{DateTime, Utc};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalEntry {
    pub lsn: u64,
    pub txn_id: Uuid,
    pub timestamp: DateTime<Utc>,
    pub operation: WalOperation,
    pub table_id: Option<Uuid>,
    pub key: Vec<u8>,
    pub old_value: Option<Vec<u8>>,
    pub new_value: Option<Vec<u8>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum WalOperation {
    Insert,
    Update,
    Delete,
    Begin,
    Commit,
    Rollback,
    CreateTable,
    DropTable,
    CreateIndex,
    DropIndex,
    Checkpoint,
}

pub struct WalManager {
    db: Arc<DB>,
    wal_cf: Arc<rocksdb::BoundColumnFamily<'static>>,
    current_lsn: Mutex<u64>,
    pending_entries: Mutex<VecDeque<WalEntry>>,
    flush_threshold: usize,
}

impl WalManager {
    pub fn new(db: Arc<DB>) -> Self {
        let wal_cf = db.cf_handle("wal").expect("WAL column family not found");
        Self {
            db,
            wal_cf,
            current_lsn: Mutex::new(0),
            pending_entries: Mutex::new(VecDeque::new()),
            flush_threshold: 100,
        }
    }

    pub fn next_lsn(&self) -> u64 {
        let mut lsn = self.current_lsn.lock();
        *lsn += 1;
        *lsn
    }

    pub fn log(&self, entry: WalEntry) -> Result<()> {
        let mut pending = self.pending_entries.lock();
        pending.push_back(entry);
        
        if pending.len() >= self.flush_threshold {
            self.flush_pending()?;
        }
        Ok(())
    }

    pub fn flush_pending(&self) -> Result<()> {
        let mut pending = self.pending_entries.lock();
        if pending.is_empty() {
            return Ok(());
        }

        let mut batch = WriteBatch::default();
        let mut opts = WriteOptions::default();
        opts.set_sync(true);

        while let Some(entry) = pending.pop_front() {
            let key = entry.lsn.to_be_bytes();
            let value = bincode::serialize(&entry).map_err(|e| StorageError::Encoding(e.to_string()))?;
            batch.put_cf(&self.wal_cf, key, value);
        }

        self.db.write_opt(batch, &opts)?;
        Ok(())
    }

    pub fn read_wal(&self, start_lsn: u64, limit: usize) -> Result<Vec<WalEntry>> {
        let mut entries = Vec::new();
        let iter = self.db.iterator_cf(&self.wal_cf, rocksdb::IteratorMode::From(
            &start_lsn.to_be_bytes(), rocksdb::Direction::Forward
        ));

        for item in iter.take(limit) {
            match item {
                Ok((key, value)) => {
                    let entry: WalEntry = bincode::deserialize(&value).map_err(|e| StorageError::Encoding(e.to_string()))?;
                    entries.push(entry);
                }
                Err(e) => return Err(StorageError::RocksDb(e)),
            }
        }
        Ok(entries)
    }

    pub fn get_latest_lsn(&self) -> u64 {
        *self.current_lsn.lock()
    }

    pub fn create_checkpoint(&self, lsn: u64) -> Result<()> {
        let entry = WalEntry {
            lsn,
            txn_id: Uuid::nil(),
            timestamp: Utc::now(),
            operation: WalOperation::Checkpoint,
            table_id: None,
            key: Vec::new(),
            old_value: None,
            new_value: None,
        };
        self.log(entry)
    }
}

pub struct WalReader {
    manager: Arc<WalManager>,
    current_lsn: u64,
}

impl WalReader {
    pub fn new(manager: Arc<WalManager>, start_lsn: u64) -> Self {
        Self {
            manager,
            current_lsn: start_lsn,
        }
    }

    pub fn read_next(&mut self) -> Result<Option<WalEntry>> {
        let entries = self.manager.read_wal(self.current_lsn, 1)?;
        if let Some(entry) = entries.first() {
            self.current_lsn = entry.lsn + 1;
            Ok(Some(entry.clone()))
        } else {
            Ok(None)
        }
    }

    pub fn read_batch(&mut self, count: usize) -> Result<Vec<WalEntry>> {
        let entries = self.manager.read_wal(self.current_lsn, count)?;
        if let Some(last) = entries.last() {
            self.current_lsn = last.lsn + 1;
        }
        Ok(entries)
    }
}