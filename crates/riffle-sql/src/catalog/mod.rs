use crate::types::*;
use crate::{Result, SqlError};
use std::collections::HashMap;
use std::sync::Arc;
use parking_lot::RwLock;
use uuid::Uuid;

pub struct Catalog {
    tables: RwLock<HashMap<String, TableMetadata>>,
    schemas: RwLock<HashMap<String, SchemaMetadata>>,
    indexes: RwLock<HashMap<Uuid, IndexMetadata>>,
    functions: RwLock<HashMap<String, FunctionMetadata>>,
    sequences: RwLock<HashMap<String, SequenceMetadata>>,
}

impl Catalog {
    pub fn new() -> Self {
        let mut catalog = Self {
            tables: RwLock::new(HashMap::new()),
            schemas: RwLock::new(HashMap::new()),
            indexes: RwLock::new(HashMap::new()),
            functions: RwLock::new(HashMap::new()),
            sequences: RwLock::new(HashMap::new()),
        };
        catalog.init_system_catalog();
        catalog
    }

    fn init_system_catalog(&mut self) {
        // Create pg_catalog schema
        let pg_catalog = SchemaMetadata {
            name: "pg_catalog".to_string(),
            owner: "postgres".to_string(),
        };
        self.schemas.write().insert("pg_catalog".to_string(), pg_catalog);

        // Create information_schema
        let info_schema = SchemaMetadata {
            name: "information_schema".to_string(),
            owner: "postgres".to_string(),
        };
        self.schemas.write().insert("information_schema".to_string(), info_schema);

        // Create public schema
        let public = SchemaMetadata {
            name: "public".to_string(),
            owner: "postgres".to_string(),
        };
        self.schemas.write().insert("public".to_string(), public);
    }

    pub fn create_schema(&self, name: &str, owner: &str) -> Result<()> {
        let schema = SchemaMetadata {
            name: name.to_string(),
            owner: owner.to_string(),
        };
        self.schemas.write().insert(name.to_string(), schema);
        Ok(())
    }

    pub fn get_schema(&self, name: &str) -> Result<SchemaMetadata> {
        self.schemas.read().get(name).cloned().ok_or_else(|| SqlError::Catalog(format!("Schema '{}' not found", name)))
    }

    pub fn create_table(&self, schema: &str, name: &str, table_schema: TableSchema) -> Result<Uuid> {
        let id = Uuid::new_v4();
        let metadata = TableMetadata {
            id,
            schema_name: schema.to_string(),
            name: name.to_string(),
            schema: table_schema,
            created_at: chrono::Utc::now(),
            owner: "postgres".to_string(),
        };
        let key = format!("{}.{}", schema, name);
        self.tables.write().insert(key, metadata);
        Ok(id)
    }

    pub fn get_table(&self, schema: &str, name: &str) -> Result<TableMetadata> {
        let key = format!("{}.{}", schema, name);
        self.tables.read().get(&key).cloned().ok_or_else(|| SqlError::Catalog(format!("Table '{}' not found", key)))
    }

    pub fn get_table_by_id(&self, id: Uuid) -> Result<TableMetadata> {
        self.tables.read().values().find(|t| t.id == id).cloned().ok_or_else(|| SqlError::Catalog(format!("Table with id '{}' not found", id)))
    }

    pub fn drop_table(&self, schema: &str, name: &str) -> Result<()> {
        let key = format!("{}.{}", schema, name);
        self.tables.write().remove(&key);
        Ok(())
    }

    pub fn create_index(&self, table_id: Uuid, name: &str, columns: Vec<String>, unique: bool, method: IndexMethod) -> Result<Uuid> {
        let id = Uuid::new_v4();
        let metadata = IndexMetadata {
            id,
            table_id,
            name: name.to_string(),
            columns,
            unique,
            method,
            created_at: chrono::Utc::now(),
        };
        self.indexes.write().insert(id, metadata);
        Ok(id)
    }

    pub fn get_indexes(&self, table_id: Uuid) -> Vec<IndexMetadata> {
        self.indexes.read().values().filter(|i| i.table_id == table_id).cloned().collect()
    }

    pub fn drop_index(&self, index_id: Uuid) -> Result<()> {
        self.indexes.write().remove(&index_id);
        Ok(())
    }

    pub fn register_function(&self, func: FunctionMetadata) -> Result<()> {
        self.functions.write().insert(func.name.clone(), func);
        Ok(())
    }

    pub fn get_function(&self, name: &str) -> Result<Arc<FunctionMetadata>> {
        self.functions.read().get(name).cloned().map(Arc::new).ok_or_else(|| SqlError::Catalog(format!("Function '{}' not found", name)))
    }

    pub fn create_sequence(&self, name: &str, start: i64, increment: i64, min_value: i64, max_value: i64, cycle: bool) -> Result<()> {
        let seq = SequenceMetadata {
            name: name.to_string(),
            start,
            increment,
            min_value,
            max_value,
            cycle,
            last_value: start,
            cache: 1,
        };
        self.sequences.write().insert(name.to_string(), seq);
        Ok(())
    }

    pub fn next_sequence_value(&self, name: &str) -> Result<i64> {
        let mut seq = self.sequences.write().get_mut(name).ok_or_else(|| SqlError::Catalog(format!("Sequence '{}' not found", name)))?;
        let value = seq.last_value;
        seq.last_value += seq.increment;
        if seq.last_value > seq.max_value {
            if seq.cycle {
                seq.last_value = seq.min_value;
            } else {
                return Err(SqlError::Catalog("Sequence max value reached".into()));
            }
        }
        Ok(value)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableMetadata {
    pub id: Uuid,
    pub schema_name: String,
    pub name: String,
    pub schema: TableSchema,
    pub created_at: chrono::DateTime<chrono::Utc>,
    pub owner: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchemaMetadata {
    pub name: String,
    pub owner: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexMetadata {
    pub id: Uuid,
    pub table_id: Uuid,
    pub name: String,
    pub columns: Vec<String>,
    pub unique: bool,
    pub method: IndexMethod,
    pub created_at: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FunctionMetadata {
    pub name: String,
    pub args: Vec<DataType>,
    pub return_type: DataType,
    pub variadic: bool,
    pub volatility: FunctionVolatility,
    pub language: String,
    pub body: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FunctionVolatility {
    Volatile,
    Stable,
    Immutable,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SequenceMetadata {
    pub name: String,
    pub start: i64,
    pub increment: i64,
    pub min_value: i64,
    pub max_value: i64,
    pub cycle: bool,
    pub last_value: i64,
    pub cache: i64,
}

impl Default for Catalog {
    fn default() -> Self {
        Self::new()
    }
}