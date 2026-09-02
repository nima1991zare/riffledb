use super::*;
use riffle_sql::catalog::Catalog;
use riffle_sql::planner::LogicalPlan;
use riffle_sql::analyzer::AnalyzedQuery;
use riffle_storage::StorageEngine;
use std::sync::Arc;
use std::collections::HashMap;
use parking_lot::RwLock;
use uuid::Uuid;
use anyhow::Result;

pub struct ShardRouter {
    catalog: Arc<Catalog>,
    shard_map: RwLock<ShardMap>,
    table_shard_map: RwLock<HashMap<String, TableShardInfo>>,
}

#[derive(Debug, Clone)]
pub struct ShardMap {
    pub version: u64,
    pub shards: Vec<ShardInfo>,
}

#[derive(Debug, Clone)]
pub struct ShardInfo {
    pub id: u64,
    pub range_start: Option<Vec<u8>>,
    pub range_end: Option<Vec<u8>>,
    pub replicas: Vec<u64>,
    pub leader: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct TableShardInfo {
    pub table_name: String,
    pub shard_key: Vec<String>,
    pub shard_type: ShardType,
    pub shard_count: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ShardType {
    Hash,
    Range,
}

impl ShardRouter {
    pub fn new(catalog: Arc<Catalog>) -> Self {
        Self {
            catalog,
            shard_map: RwLock::new(ShardMap { version: 0, shards: Vec::new() }),
            table_shard_map: RwLock::new(HashMap::new()),
        }
    }

    pub fn register_table(&self, table_name: String, shard_key: Vec<String>, shard_type: ShardType, shard_count: u64) {
        self.table_shard_map.write().insert(table_name, TableShardInfo {
            table_name: table_name.clone(),
            shard_key,
            shard_type,
            shard_count,
        });
    }

    pub fn route_query(&self, query: &AnalyzedQuery) -> Result<RoutingPlan> {
        let tables = self.extract_tables(query);
        let mut target_shards = HashMap::new();
        
        for table in tables {
            if let Some(info) = self.table_shard_map.read().get(&table) {
                let shards = self.compute_target_shards(info)?;
                target_shards.insert(table, shards);
            }
        }
        
        Ok(RoutingPlan {
            target_shards,
            is_distributed: target_shards.values().any(|s| s.len() > 1),
        })
    }

    pub fn route_single_row(&self, table: &str, key: &[u8]) -> Result<u64> {
        if let Some(info) = self.table_shard_map.read().get(table) {
            match info.shard_type {
                ShardType::Hash => {
                    let hash = Self::hash_key(key);
                    Ok(hash % info.shard_count)
                }
                ShardType::Range => {
                    let map = self.shard_map.read();
                    for shard in &map.shards {
                        if self.key_in_range(key, shard) {
                            return Ok(shard.id);
                        }
                    }
                    Ok(0)
                }
            }
        } else {
            Ok(0)
        }
    }

    fn extract_tables(&self, query: &AnalyzedQuery) -> Vec<String> {
        let mut tables = Vec::new();
        self.extract_tables_from_set_expr(&query.body, &mut tables);
        tables
    }

    fn extract_tables_from_set_expr(&self, set_expr: &riffle_sql::analyzer::AnalyzedSetExpr, tables: &mut Vec<String>) {
        use riffle_sql::analyzer::AnalyzedSetExpr;
        match set_expr {
            AnalyzedSetExpr::Select(select) => {
                for factor in &select.from {
                    tables.push(factor.table.name.clone());
                }
            }
            AnalyzedSetExpr::SetOperation { left, right, .. } => {
                self.extract_tables_from_set_expr(left, tables);
                self.extract_tables_from_set_expr(right, tables);
            }
            _ => {}
        }
    }

    fn compute_target_shards(&self, info: &TableShardInfo) -> Result<Vec<u64>> {
        let mut shards = Vec::new();
        for i in 0..info.shard_count {
            shards.push(i);
        }
        Ok(shards)
    }

    fn key_in_range(&self, key: &[u8], shard: &ShardInfo) -> bool {
        if let Some(start) = &shard.range_start {
            if key < start.as_slice() {
                return false;
            }
        }
        if let Some(end) = &shard.range_end {
            if key >= end.as_slice() {
                return false;
            }
        }
        true
    }

    fn hash_key(key: &[u8]) -> u64 {
        use std::hash::{Hash, Hasher};
        let mut hasher = ahash::AHasher::default();
        key.hash(&mut hasher);
        hasher.finish()
    }

    pub fn update_shard_map(&self, shards: Vec<ShardInfo>) {
        let mut map = self.shard_map.write();
        map.version += 1;
        map.shards = shards;
    }

    pub fn get_shard_map(&self) -> ShardMap {
        self.shard_map.read().clone()
    }
}

#[derive(Debug, Clone)]
pub struct RoutingPlan {
    pub target_shards: HashMap<String, Vec<u64>>,
    pub is_distributed: bool,
}

impl RoutingPlan {
    pub fn get_all_shards(&self) -> Vec<u64> {
        let mut shards = Vec::new();
        for s in self.target_shards.values() {
            shards.extend(s.iter().copied());
        }
        shards.sort();
        shards.dedup();
        shards
    }
}