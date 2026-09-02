use super::*;
use rocksdb::{DB, ColumnFamily, WriteBatch, ReadOptions, IteratorMode};
use std::sync::Arc;
use std::collections::HashMap;
use riffle_sql::types::IndexMethod;

pub struct IndexManager {
    db: Arc<DB>,
    index_cf: Arc<rocksdb::BoundColumnFamily<'static>>,
}

impl IndexManager {
    pub fn new(db: Arc<DB>) -> Self {
        let index_cf = db.cf_handle("indexes").expect("Indexes column family not found");
        Self { db, index_cf }
    }

    pub fn create_index(&self, index_id: Uuid, method: IndexMethod) -> Result<()> {
        let cf_name = format!("idx_{}", index_id);
        let mut opts = rocksdb::Options::default();
        opts.create_if_missing(true);
        self.db.create_cf(&cf_name, &opts)?;
        Ok(())
    }

    pub fn drop_index(&self, index_id: Uuid) -> Result<()> {
        let cf_name = format!("idx_{}", index_id);
        self.db.drop_cf(&cf_name)?;
        Ok(())
    }

    pub fn insert(&self, index_id: Uuid, key: &[u8], value: &[u8]) -> Result<()> {
        let cf = self.db.cf_handle(&format!("idx_{}", index_id))
            .ok_or_else(|| StorageError::IndexNotFound(index_id))?;
        self.db.put_cf(cf, key, value)?;
        Ok(())
    }

    pub fn delete(&self, index_id: Uuid, key: &[u8]) -> Result<()> {
        let cf = self.db.cf_handle(&format!("idx_{}", index_id))
            .ok_or_else(|| StorageError::IndexNotFound(index_id))?;
        self.db.delete_cf(cf, key)?;
        Ok(())
    }

    pub fn get(&self, index_id: Uuid, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let cf = self.db.cf_handle(&format!("idx_{}", index_id))
            .ok_or_else(|| StorageError::IndexNotFound(index_id))?;
        Ok(self.db.get_cf(cf, key)?)
    }

    pub fn scan(&self, index_id: Uuid, prefix: &[u8]) -> Result<IndexIterator> {
        let cf = self.db.cf_handle(&format!("idx_{}", index_id))
            .ok_or_else(|| StorageError::IndexNotFound(index_id))?;
        let opts = ReadOptions::default();
        let iter = self.db.iterator_cf_opt(cf, IteratorMode::From(prefix, rocksdb::Direction::Forward), opts);
        Ok(IndexIterator { iter, prefix: prefix.to_vec() })
    }
}

pub struct IndexIterator {
    iter: rocksdb::DBIterator<'static>,
    prefix: Vec<u8>,
}

impl IndexIterator {
    pub fn next(&mut self) -> Option<Result<(Vec<u8>, Vec<u8>)>> {
        self.iter.next().map(|item| {
            item.map(|(k, v)| (k.to_vec(), v.to_vec())).map_err(StorageError::RocksDb)
        })
    }
}

pub struct BTreeIndex {
    manager: Arc<IndexManager>,
    index_id: Uuid,
    key_columns: Vec<String>,
    unique: bool,
}

impl BTreeIndex {
    pub fn new(manager: Arc<IndexManager>, index_id: Uuid, key_columns: Vec<String>, unique: bool) -> Self {
        Self { manager, index_id, key_columns, unique }
    }

    pub fn build_key(&self, tuple: &Tuple, schema: &TableSchema) -> Result<Vec<u8>> {
        let mut key = Vec::new();
        for col_name in &self.key_columns {
            if let Some(col) = schema.columns.iter().find(|c| c.name == *col_name) {
                if let Some(value) = tuple.get(col_name) {
                    key.extend(self.encode_key_part(value, col.data_type)?);
                } else {
                    key.extend(self.encode_null());
                }
            }
        }
        Ok(key)
    }

    fn encode_key_part(&self, value: &ScalarValue, data_type: DataType) -> Result<Vec<u8>> {
        let mut buf = Vec::new();
        match (value, data_type) {
            (ScalarValue::Int64(v), DataType::BigInt) => buf.extend_from_slice(&v.to_be_bytes()),
            (ScalarValue::Int32(v), DataType::Integer) => buf.extend_from_slice(&v.to_be_bytes()),
            (ScalarValue::Int16(v), DataType::SmallInt) => buf.extend_from_slice(&v.to_be_bytes()),
            (ScalarValue::Utf8(v), DataType::Text | DataType::VarChar) => {
                buf.extend_from_slice(&(v.len() as u32).to_be_bytes());
                buf.extend_from_slice(v.as_bytes());
            }
            (ScalarValue::Binary(v), DataType::ByteA) => {
                buf.extend_from_slice(&(v.len() as u32).to_be_bytes());
                buf.extend_from_slice(v);
            }
            (ScalarValue::Timestamp(v), DataType::Timestamp) => buf.extend_from_slice(&v.to_be_bytes()),
            (ScalarValue::TimestampTz(v), DataType::TimestampTz) => buf.extend_from_slice(&v.to_be_bytes()),
            (ScalarValue::Date(v), DataType::Date) => buf.extend_from_slice(&v.to_be_bytes()),
            (ScalarValue::Uuid(v), DataType::Uuid) => buf.extend_from_slice(v.as_bytes()),
            (ScalarValue::Boolean(v), DataType::Boolean) => buf.push(*v as u8),
            _ => return Err(StorageError::Encoding(format!("Unsupported index key type: {:?}", data_type))),
        }
        Ok(buf)
    }

    fn encode_null(&self) -> Vec<u8> {
        vec![0xFF]
    }
}

pub struct HashIndex {
    manager: Arc<IndexManager>,
    index_id: Uuid,
    key_columns: Vec<String>,
}

impl HashIndex {
    pub fn new(manager: Arc<IndexManager>, index_id: Uuid, key_columns: Vec<String>) -> Self {
        Self { manager, index_id, key_columns }
    }

    pub fn hash_key(&self, key: &[u8]) -> u64 {
        use std::hash::{Hash, Hasher};
        let mut hasher = ahash::AHasher::default();
        key.hash(&mut hasher);
        hasher.finish()
    }
}

pub struct GinIndex {
    manager: Arc<IndexManager>,
    index_id: Uuid,
    key_columns: Vec<String>,
    pending_entries: parking_lot::Mutex<Vec<(Vec<u8>, Vec<u8>)>>,
}

impl GinIndex {
    pub fn new(manager: Arc<IndexManager>, index_id: Uuid, key_columns: Vec<String>) -> Self {
        Self { manager, index_id, key_columns, pending_entries: parking_lot::Mutex::new(Vec::new()) }
    }

    pub fn add_posting(&self, key: Vec<u8>, value: Vec<u8>) {
        self.pending_entries.lock().push((key, value));
    }

    pub fn flush_pending(&self) -> Result<()> {
        let mut batch = WriteBatch::default();
        let mut entries = self.pending_entries.lock();
        for (key, value) in entries.drain(..) {
            batch.put(key, value);
        }
        self.manager.db.write(batch)?;
        Ok(())
    }
}