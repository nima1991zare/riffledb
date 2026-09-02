use super::*;
use riffle_storage::StorageEngine;
use rocksdb::{DB, ColumnFamily, WriteBatch, ReadOptions, IteratorMode};
use std::sync::Arc;
use std::collections::HashMap;
use parking_lot::RwLock;
use anyhow::Result;

pub struct RaftLog {
    db: Arc<DB>,
    log_cf: Arc<rocksdb::BoundColumnFamily<'static>>,
    meta_cf: Arc<rocksdb::BoundColumnFamily<'static>>,
    cache: RwLock<HashMap<LogIndex, LogEntry>>,
    max_cache_size: usize,
}

impl RaftLog {
    pub fn new(storage: Arc<StorageEngine>) -> Self {
        let db = storage.db.clone();
        let log_cf = db.cf_handle("raft_log").expect("Raft log CF not found");
        let meta_cf = db.cf_handle("raft_meta").expect("Raft meta CF not found");
        
        Self {
            db,
            log_cf,
            meta_cf,
            cache: RwLock::new(HashMap::new()),
            max_cache_size: 10000,
        }
    }

    pub async fn append_entry(&self, entry: LogEntry) -> Result<LogIndex> {
        let mut batch = WriteBatch::default();
        let key = entry.index.0.to_be_bytes();
        let value = bincode::serialize(&entry)?;
        batch.put_cf(&self.log_cf, key, value);
        batch.put_cf(&self.meta_cf, b"last_index", &entry.index.0.to_be_bytes());
        batch.put_cf(&self.meta_cf, b"last_term", &entry.term.0.to_be_bytes());
        self.db.write(batch)?;
        
        self.cache.write().insert(entry.index, entry.clone());
        self.evict_cache();
        
        Ok(entry.index)
    }

    pub async fn append_entries(&self, prev_index: LogIndex, entries: Vec<LogEntry>) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        
        let mut batch = WriteBatch::default();
        let mut cache = self.cache.write();
        
        for entry in entries {
            let key = entry.index.0.to_be_bytes();
            let value = bincode::serialize(&entry)?;
            batch.put_cf(&self.log_cf, key, value);
            cache.insert(entry.index, entry.clone());
        }
        
        let last = cache.values().max_by_key(|e| e.index.0).unwrap();
        batch.put_cf(&self.meta_cf, b"last_index", &last.index.0.to_be_bytes());
        batch.put_cf(&self.meta_cf, b"last_term", &last.term.0.to_be_bytes());
        
        self.db.write(batch)?;
        self.evict_cache();
        
        Ok(())
    }

    pub async fn get_entry(&self, index: LogIndex) -> Result<Option<LogEntry>> {
        if let Some(entry) = self.cache.read().get(&index) {
            return Ok(Some(entry.clone()));
        }
        
        let key = index.0.to_be_bytes();
        if let Some(data) = self.db.get_cf(&self.log_cf, key)? {
            let entry: LogEntry = bincode::deserialize(&data)?;
            self.cache.write().insert(index, entry.clone());
            return Ok(Some(entry));
        }
        
        Ok(None)
    }

    pub async fn get_entries(&self, start: LogIndex, end: LogIndex) -> Result<Vec<LogEntry>> {
        let mut entries = Vec::new();
        let opts = ReadOptions::default();
        let iter = self.db.iterator_cf(&self.log_cf, IteratorMode::From(&start.0.to_be_bytes(), rocksdb::Direction::Forward), opts);
        
        for item in iter {
            let (key, value) = item?;
            let index = LogIndex(u64::from_be_bytes(key.as_ref().try_into().unwrap()));
            if index.0 > end.0 {
                break;
            }
            let entry: LogEntry = bincode::deserialize(&value)?;
            entries.push(entry);
        }
        
        Ok(entries)
    }

    pub async fn get_term(&self, index: LogIndex) -> Result<Option<Term>> {
        if let Some(entry) = self.get_entry(index).await? {
            return Ok(Some(entry.term));
        }
        Ok(None)
    }

    pub async fn last_index(&self) -> Result<LogIndex> {
        if let Some(data) = self.db.get_cf(&self.meta_cf, b"last_index")? {
            return Ok(LogIndex(u64::from_be_bytes(data.as_ref().try_into().unwrap())));
        }
        Ok(LogIndex(0))
    }

    pub async fn last_term(&self) -> Result<Term> {
        if let Some(data) = self.db.get_cf(&self.meta_cf, b"last_term")? {
            return Ok(Term(u64::from_be_bytes(data.as_ref().try_into().unwrap())));
        }
        Ok(Term(0))
    }

    pub async fn next_index(&self) -> Result<LogIndex> {
        let last = self.last_index().await?;
        Ok(LogIndex(last.0 + 1))
    }

    pub async fn is_up_to_date(&self, last_index: LogIndex, last_term: Term) -> Result<bool> {
        let my_last_index = self.last_index().await?;
        let my_last_term = self.last_term().await?;
        
        if last_term != my_last_term {
            return Ok(last_term > my_last_term);
        }
        
        Ok(last_index >= my_last_index)
    }

    pub async fn truncate(&self, index: LogIndex) -> Result<()> {
        let mut batch = WriteBatch::default();
        let mut cache = self.cache.write();
        
        let last_index = self.last_index().await?;
        for i in (index.0 + 1)..=last_index.0 {
            batch.delete_cf(&self.log_cf, i.to_be_bytes());
            cache.remove(&LogIndex(i));
        }
        
        batch.put_cf(&self.meta_cf, b"last_index", &index.0.to_be_bytes());
        
        if let Some(entry) = self.get_entry(index).await? {
            batch.put_cf(&self.meta_cf, b"last_term", &entry.term.0.to_be_bytes());
        }
        
        self.db.write(batch)?;
        Ok(())
    }

    fn evict_cache(&self) {
        let mut cache = self.cache.write();
        if cache.len() > self.max_cache_size {
            let keys_to_remove: Vec<_> = cache.keys().take(cache.len() - self.max_cache_size).cloned().collect();
            for key in keys_to_remove {
                cache.remove(&key);
            }
        }
    }
}