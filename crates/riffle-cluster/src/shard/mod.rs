use super::*;
use riffle_sql::catalog::Catalog;
use riffle_storage::StorageEngine;
use riffle_raft::RaftNode;
use std::sync::Arc;
use std::collections::HashMap;
use parking_lot::RwLock;
use uuid::Uuid;
use anyhow::Result;

pub struct ShardManager {
    storage: Arc<StorageEngine>,
    meta_raft: Arc<RaftNode>,
    catalog: Arc<Catalog>,
    shards: RwLock<HashMap<u64, Shard>>,
    shard_map: RwLock<ShardMap>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Shard {
    pub id: u64,
    pub range_start: Option<Vec<u8>>,
    pub range_end: Option<Vec<u8>>,
    pub replicas: Vec<u64>,
    pub leader: Option<u64>,
    pub status: ShardStatus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ShardStatus {
    Active,
    Splitting,
    Merging,
    Moving,
    Offline,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardMap {
    pub version: u64,
    pub shards: Vec<Shard>,
    pub hash_ring: Vec<HashRingEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HashRingEntry {
    pub shard_id: u64,
    pub hash_start: u64,
    pub hash_end: u64,
}

impl ShardManager {
    pub fn new(storage: Arc<StorageEngine>, meta_raft: Arc<RaftNode>, catalog: Arc<Catalog>) -> Self {
        Self {
            storage,
            meta_raft,
            catalog,
            shards: RwLock::new(HashMap::new()),
            shard_map: RwLock::new(ShardMap {
                version: 0,
                shards: Vec::new(),
                hash_ring: Vec::new(),
            }),
        }
    }

    pub async fn create_shard(&self, range_start: Option<Vec<u8>>, range_end: Option<Vec<u8>>) -> Result<u64> {
        let shard_id = self.generate_shard_id().await?;
        
        let shard = Shard {
            id: shard_id,
            range_start,
            range_end,
            replicas: Vec::new(),
            leader: None,
            status: ShardStatus::Active,
        };
        
        self.shards.write().insert(shard_id, shard);
        self.update_shard_map().await?;
        
        Ok(shard_id)
    }

    pub async fn split_shard(&self, shard_id: u64, split_key: Vec<u8>) -> Result<(u64, u64)> {
        let mut shards = self.shards.write();
        let shard = shards.get_mut(&shard_id).ok_or_else(|| anyhow::anyhow!("Shard not found"))?;
        
        shard.status = ShardStatus::Splitting;
        
        let new_shard_id = self.generate_shard_id().await?;
        
        let mut new_shard = shard.clone();
        new_shard.id = new_shard_id;
        new_shard.range_start = Some(split_key.clone());
        new_shard.status = ShardStatus::Active;
        
        shard.range_end = Some(split_key);
        shard.status = ShardStatus::Active;
        
        shards.insert(new_shard_id, new_shard);
        drop(shards);
        
        self.update_shard_map().await?;
        
        Ok((shard_id, new_shard_id))
    }

    pub async fn merge_shards(&self, shard_id1: u64, shard_id2: u64) -> Result<u64> {
        let mut shards = self.shards.write();
        let shard1 = shards.remove(&shard_id1).ok_or_else(|| anyhow::anyhow!("Shard {} not found", shard_id1))?;
        let shard2 = shards.remove(&shard_id2).ok_or_else(|| anyhow::anyhow!("Shard {} not found", shard_id2))?;
        
        let new_shard_id = self.generate_shard_id().await?;
        let merged = Shard {
            id: new_shard_id,
            range_start: shard1.range_start,
            range_end: shard2.range_end,
            replicas: shard1.replicas.into_iter().chain(shard2.replicas).collect(),
            leader: None,
            status: ShardStatus::Active,
        };
        
        shards.insert(new_shard_id, merged);
        drop(shards);
        
        self.update_shard_map().await?;
        
        Ok(new_shard_id)
    }

    pub async fn move_replica(&self, shard_id: u64, from: u64, to: u64) -> Result<()> {
        let mut shards = self.shards.write();
        let shard = shards.get_mut(&shard_id).ok_or_else(|| anyhow::anyhow!("Shard not found"))?;
        
        shard.status = ShardStatus::Moving;
        shard.replicas.retain(|r| *r != from);
        shard.replicas.push(to);
        shard.status = ShardStatus::Active;
        
        drop(shards);
        self.update_shard_map().await?;
        
        Ok(())
    }

    pub async fn get_shard_for_key(&self, key: &[u8]) -> Result<u64> {
        let map = self.shard_map.read();
        
        for entry in &map.hash_ring {
            let hash = Self::hash_key(key);
            if hash >= entry.hash_start && hash < entry.hash_end {
                return Ok(entry.shard_id);
            }
        }
        
        if let Some(shard) = map.shards.first() {
            Ok(shard.id)
        } else {
            Err(anyhow::anyhow!("No shards available"))
        }
    }

    pub async fn get_shard(&self, shard_id: u64) -> Option<Shard> {
        self.shards.read().get(&shard_id).cloned()
    }

    pub async fn get_all_shards(&self) -> Vec<Shard> {
        self.shards.read().values().cloned().collect()
    }

    fn hash_key(key: &[u8]) -> u64 {
        use std::hash::{Hash, Hasher};
        let mut hasher = ahash::AHasher::default();
        key.hash(&mut hasher);
        hasher.finish()
    }

    async fn generate_shard_id(&self) -> Result<u64> {
        let map = self.shard_map.read();
        Ok(map.shards.len() as u64 + 1)
    }

    async fn update_shard_map(&self) -> Result<()> {
        let mut map = self.shard_map.write();
        map.version += 1;
        map.shards = self.shards.read().values().cloned().collect();
        map.shards.sort_by_key(|s| s.id);
        
        map.hash_ring.clear();
        let num_shards = map.shards.len().max(1) as u64;
        let ring_size = u64::MAX / num_shards;
        
        for (i, shard) in map.shards.iter().enumerate() {
            map.hash_ring.push(HashRingEntry {
                shard_id: shard.id,
                hash_start: i as u64 * ring_size,
                hash_end: (i as u64 + 1) * ring_size,
            });
        }
        
        Ok(())
    }
}