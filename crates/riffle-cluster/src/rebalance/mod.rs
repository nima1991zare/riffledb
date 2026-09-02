use super::*;
use crate::shard::ShardManager;
use crate::router::ShardRouter;
use std::sync::Arc;
use std::collections::HashMap;
use parking_lot::RwLock;
use anyhow::Result;

pub struct Rebalancer {
    shard_mgr: Arc<ShardManager>,
    router: Arc<ShardRouter>,
    config: RebalanceConfig,
    running: RwLock<bool>,
}

#[derive(Debug, Clone)]
pub struct RebalanceConfig {
    pub max_shard_size: u64,
    pub min_shard_size: u64,
    pub target_shard_count: u64,
    pub rebalance_interval_secs: u64,
    pub max_concurrent_moves: usize,
}

impl Default for RebalanceConfig {
    fn default() -> Self {
        Self {
            max_shard_size: 1024 * 1024 * 1024, // 1GB
            min_shard_size: 100 * 1024 * 1024,   // 100MB
            target_shard_count: 100,
            rebalance_interval_secs: 300,
            max_concurrent_moves: 3,
        }
    }
}

impl Rebalancer {
    pub fn new(shard_mgr: Arc<ShardManager>, router: Arc<ShardRouter>, config: RebalanceConfig) -> Self {
        Self {
            shard_mgr,
            router,
            config,
            running: RwLock::new(false),
        }
    }

    pub async fn start(&self) -> Result<()> {
        *self.running.write() = true;
        
        let shard_mgr = self.shard_mgr.clone();
        let router = self.router.clone();
        let config = self.config.clone();
        
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(
                std::time::Duration::from_secs(config.rebalance_interval_secs)
            );
            
            while *REBALANCER_RUNNING.read() {
                interval.tick().await;
                if let Err(e) = Self::run_rebalance(&shard_mgr, &router, &config).await {
                    tracing::error!("Rebalance error: {}", e);
                }
            }
        });
        
        Ok(())
    }

    pub async fn stop(&self) {
        *self.running.write() = false;
    }

    async fn run_rebalance(
        shard_mgr: &Arc<ShardManager>,
        router: &Arc<ShardRouter>,
        config: &RebalanceConfig,
    ) -> Result<()> {
        let shards = shard_mgr.get_all_shards().await;
        
        for shard in shards {
            if shard.status != crate::shard::ShardStatus::Active {
                continue;
            }
            
            let size = Self::estimate_shard_size(&shard).await?;
            
            if size > config.max_shard_size {
                Self::split_shard(shard_mgr, router, &shard).await?;
            } else if size < config.min_shard_size && shards.len() > config.target_shard_count as usize {
                Self::try_merge_shard(shard_mgr, router, &shard).await?;
            }
        }
        
        Self::balance_replicas(shard_mgr, config).await?;
        
        Ok(())
    }

    async fn split_shard(
        shard_mgr: &Arc<ShardManager>,
        router: &Arc<ShardRouter>,
        shard: &crate::shard::Shard,
    ) -> Result<()> {
        let split_key = Self::find_split_key(shard).await?;
        shard_mgr.split_shard(shard.id, split_key).await?;
        
        router.update_shard_map(shard_mgr.get_all_shards().await.into_iter().map(|s| {
            crate::router::ShardInfo {
                id: s.id,
                range_start: s.range_start,
                range_end: s.range_end,
                replicas: s.replicas,
                leader: s.leader,
            }
        }).collect());
        
        Ok(())
    }

    async fn try_merge_shard(
        shard_mgr: &Arc<ShardManager>,
        router: &Arc<ShardRouter>,
        shard: &crate::shard::Shard,
    ) -> Result<()> {
        let shards = shard_mgr.get_all_shards().await;
        
        for other in &shards {
            if other.id == shard.id || other.status != crate::shard::ShardStatus::Active {
                continue;
            }
            
            let combined_size = Self::estimate_shard_size(shard).await? + Self::estimate_shard_size(other).await?;
            if combined_size < config.max_shard_size {
                shard_mgr.merge_shards(shard.id, other.id).await?;
                
                router.update_shard_map(shard_mgr.get_all_shards().await.into_iter().map(|s| {
                    crate::router::ShardInfo {
                        id: s.id,
                        range_start: s.range_start,
                        range_end: s.range_end,
                        replicas: s.replicas,
                        leader: s.leader,
                    }
                }).collect());
                
                break;
            }
        }
        
        Ok(())
    }

    async fn balance_replicas(shard_mgr: &Arc<ShardManager>, config: &RebalanceConfig) -> Result<()> {
        let shards = shard_mgr.get_all_shards().await;
        let mut node_shard_count = HashMap::new();
        
        for shard in &shards {
            for replica in &shard.replicas {
                *node_shard_count.entry(*replica).or_insert(0) += 1;
            }
        }
        
        let avg = node_shard_count.values().sum::<usize>() as f64 / node_shard_count.len().max(1) as f64;
        
        for shard in shards {
            if shard.replicas.len() < 3 {
                let target_node = node_shard_count.iter()
                    .min_by_key(|(_, &count)| count)
                    .map(|(&node, _)| node);
                
                if let Some(node) = target_node {
                    if !shard.replicas.contains(&node) {
                        let from = shard.replicas.first().copied().unwrap_or(0);
                        shard_mgr.move_replica(shard.id, from, node).await?;
                        
                        *node_shard_count.get_mut(&from).unwrap() -= 1;
                        *node_shard_count.get_mut(&node).unwrap() += 1;
                    }
                }
            }
        }
        
        Ok(())
    }

    async fn estimate_shard_size(shard: &crate::shard::Shard) -> Result<u64> {
        Ok(100 * 1024 * 1024)
    }

    async fn find_split_key(shard: &crate::shard::Shard) -> Result<Vec<u8>> {
        Ok(vec![0x80])
    }
}

static REBALANCER_RUNNING: parking_lot::RwLock<bool> = parking_lot::RwLock::new(false);