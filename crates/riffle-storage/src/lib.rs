pub mod backup;
pub mod index;
pub mod mvcc;
pub mod tuple_codec;
pub mod wal;

use crate::mvcc::{MvccStorage, TransactionContext, Snapshot};
use crate::tuple_codec::TupleCodec;
use crate::wal::{WalManager, WalEntry};
use riffle_sql::types::*;
use rocksdb::{DB, Options, WriteBatch, ColumnFamilyDescriptor, ReadOptions, WriteOptions, DBIterator};
use std::path::Path;
use std::sync::Arc;
use std::collections::HashMap;
use parking_lot::RwLock;
use uuid::Uuid;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum StorageError {
    #[error("RocksDB error: {0}")]
    RocksDb(#[from] rocksdb::Error),
    #[error("Encoding error: {0}")]
    Encoding(String),
    #[error("MVCC error: {0}")]
    Mvcc(String),
    #[error("Table not found: {0}")]
    TableNotFound(Uuid),
    #[error("Index not found: {0}")]
    IndexNotFound(Uuid),
    #[error("Transaction error: {0}")]
    Transaction(String),
    #[error("Not implemented: {0}")]
    NotImplemented(String),
}

pub type Result<T> = std::result::Result<T, StorageError>;

pub struct StorageEngine {
    db: Arc<DB>,
    mvcc: Arc<MvccStorage>,
    tuple_codec: TupleCodec,
    wal: Arc<WalManager>,
    tables: RwLock<HashMap<Uuid, TableHandle>>,
    indexes: RwLock<HashMap<Uuid, IndexHandle>>,
    column_families: RwLock<HashMap<String, usize>>,
}

impl StorageEngine {
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self> {
        let mut opts = Options::default();
        opts.create_if_missing(true);
        opts.create_missing_column_families(true);
        opts.set_max_background_jobs(4);
        opts.set_write_buffer_size(64 * 1024 * 1024);
        opts.set_max_write_buffer_number(4);
        opts.set_target_file_size_base(64 * 1024 * 1024);

        let cfs = vec![
            ColumnFamilyDescriptor::new("default", Options::default()),
            ColumnFamilyDescriptor::new("tables", Options::default()),
            ColumnFamilyDescriptor::new("indexes", Options::default()),
            ColumnFamilyDescriptor::new("mvcc", Options::default()),
            ColumnFamilyDescriptor::new("wal", Options::default()),
            ColumnFamilyDescriptor::new("catalog", Options::default()),
        ];

        let db = Arc::new(DB::open_cf_descriptors(&opts, path, cfs)?);
        
        let mvcc = Arc::new(MvccStorage::new(db.clone()));
        let tuple_codec = TupleCodec::new();
        let wal = Arc::new(WalManager::new(db.clone()));

        Ok(Self {
            db,
            mvcc,
            tuple_codec,
            wal,
            tables: RwLock::new(HashMap::new()),
            indexes: RwLock::new(HashMap::new()),
            column_families: RwLock::new(HashMap::new()),
        })
    }

    pub async fn begin_transaction(&self) -> Result<TransactionContext> {
        self.mvcc.begin_transaction().await
    }

    pub async fn create_table(&self, schema: &str, name: &str, table_schema: TableSchema) -> Result<Uuid> {
        let table_id = Uuid::new_v4();
        let handle = TableHandle {
            id: table_id,
            schema_name: schema.to_string(),
            name: name.to_string(),
            schema: table_schema,
        };
        
        let cf = self.get_or_create_cf(&format!("table_{}", table_id))?;
        
        let metadata_key = bincode::serialize(&format!("{}.{}", schema, name))?;
        let metadata_value = bincode::serialize(&handle)?;
        self.db.put_cf(cf, metadata_key, metadata_value)?;

        self.tables.write().insert(table_id, handle);
        Ok(table_id)
    }

    pub async fn drop_table(&self, schema: &str, name: &str) -> Result<()> {
        let key = format!("{}.{}", schema, name);
        let cf = self.get_cf("tables")?;
        
        if let Some(value) = self.db.get_cf(cf, key.as_bytes())? {
            let handle: TableHandle = bincode::deserialize(&value)?;
            self.db.drop_cf(&format!("table_{}", handle.id))?;
            self.tables.write().remove(&handle.id);
        }
        Ok(())
    }

    pub async fn create_index(&self, table_id: Uuid, name: &str, columns: Vec<String>, unique: bool, method: IndexMethod) -> Result<Uuid> {
        let index_id = Uuid::new_v4();
        let handle = IndexHandle {
            id: index_id,
            table_id,
            name: name.to_string(),
            columns,
            unique,
            method,
        };
        
        let cf = self.get_or_create_cf(&format!("index_{}", index_id))?;
        let key = bincode::serialize(name)?;
        let value = bincode::serialize(&handle)?;
        self.db.put_cf(cf, key, value)?;

        self.indexes.write().insert(index_id, handle);
        Ok(index_id)
    }

    fn get_or_create_cf(&self, name: &str) -> Result<Arc<rocksdb::BoundColumnFamily<'_>>> {
        let mut cfs = self.column_families.write();
        if let Some(&id) = cfs.get(name) {
            Ok(self.db.cf_handle(id).unwrap())
        } else {
            let opts = Options::default();
            let cf = self.db.cf_handle(name).ok_or_else(|| StorageError::NotImplemented(format!("Column family {} not found", name)))?;
            cfs.insert(name.to_string(), cf.id());
            Ok(cf)
        }
    }

    fn get_cf(&self, name: &str) -> Result<Arc<rocksdb::BoundColumnFamily<'_>>> {
        let cfs = self.column_families.read();
        let id = cfs.get(name).ok_or_else(|| StorageError::NotImplemented(format!("Column family {} not found", name)))?;
        Ok(self.db.cf_handle(*id).unwrap())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableHandle {
    pub id: Uuid,
    pub schema_name: String,
    pub name: String,
    pub schema: TableSchema,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexHandle {
    pub id: Uuid,
    pub table_id: Uuid,
    pub name: String,
    pub columns: Vec<String>,
    pub unique: bool,
    pub method: IndexMethod,
}

pub use crate::mvcc::{TransactionContext, Snapshot};
pub use crate::tuple_codec::{Tuple, TupleCodec};