use super::*;
use std::sync::Arc;
use std::collections::HashSet;
use parking_lot::RwLock;
use anyhow::Result;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum MembershipChange {
    AddNode(NodeId),
    RemoveNode(NodeId),
    AddLearner(NodeId),
    PromoteLearner(NodeId),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MembershipConfig {
    pub voters: HashSet<NodeId>,
    pub learners: HashSet<NodeId>,
    pub joint_config: Option<JointConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JointConfig {
    pub old_voters: HashSet<NodeId>,
    pub new_voters: HashSet<NodeId>,
}

pub struct MembershipManager {
    config: RwLock<MembershipConfig>,
    pending_changes: RwLock<Vec<MembershipChange>>,
}

impl MembershipManager {
    pub fn new(initial_voters: Vec<NodeId>) -> Self {
        let mut voters = HashSet::new();
        for v in initial_voters {
            voters.insert(v);
        }
        
        Self {
            config: RwLock::new(MembershipConfig {
                voters,
                learners: HashSet::new(),
                joint_config: None,
            }),
            pending_changes: RwLock::new(Vec::new()),
        }
    }

    pub async fn get_voters(&self) -> HashSet<NodeId> {
        self.config.read().voters.clone()
    }

    pub async fn get_learners(&self) -> HashSet<NodeId> {
        self.config.read().learners.clone()
    }

    pub async fn get_peers(&self) -> Result<Vec<NodeId>> {
        let config = self.config.read();
        let mut peers = config.voters.iter().cloned().collect::<Vec<_>>();
        peers.extend(config.learners.iter().cloned());
        Ok(peers)
    }

    pub async fn propose_change(&self, change: MembershipChange) -> Result<()> {
        self.pending_changes.write().push(change);
        Ok(())
    }

    pub async fn apply_change(&self, change: MembershipChange) -> Result<()> {
        let mut config = self.config.write();
        
        match change {
            MembershipChange::AddNode(node) => {
                if let Some(joint) = &config.joint_config {
                    config.voters = joint.new_voters.clone();
                    config.joint_config = None;
                } else {
                    config.voters.insert(node);
                }
            }
            MembershipChange::RemoveNode(node) => {
                if config.voters.len() <= 1 {
                    return Err(anyhow::anyhow!("Cannot remove last voter"));
                }
                
                if let Some(joint) = &config.joint_config {
                    config.voters = joint.new_voters.clone();
                    config.joint_config = None;
                } else {
                    config.voters.remove(&node);
                }
            }
            MembershipChange::AddLearner(node) => {
                config.learners.insert(node);
            }
            MembershipChange::PromoteLearner(node) => {
                config.learners.remove(&node);
                config.voters.insert(node);
            }
        }
        
        Ok(())
    }

    pub async fn start_joint_consensus(&self, new_voters: HashSet<NodeId>) -> Result<()> {
        let mut config = self.config.write();
        
        if config.joint_config.is_some() {
            return Err(anyhow::anyhow!("Joint consensus already in progress"));
        }
        
        let old_voters = config.voters.clone();
        config.joint_config = Some(JointConfig {
            old_voters,
            new_voters,
        });
        
        Ok(())
    }

    pub async fn is_majority(&self, nodes: &HashSet<NodeId>) -> bool {
        let config = self.config.read();
        let total_voters = if let Some(joint) = &config.joint_config {
            joint.old_voters.len().max(joint.new_voters.len())
        } else {
            config.voters.len()
        };
        
        nodes.len() > total_voters / 2
    }

    pub async fn is_joint_majority(&self, nodes: &HashSet<NodeId>) -> bool {
        let config = self.config.read();
        if let Some(joint) = &config.joint_config {
            nodes.len() > joint.old_voters.len() / 2 && nodes.len() > joint.new_voters.len() / 2
        } else {
            false
        }
    }

    pub fn get_config(&self) -> MembershipConfig {
        self.config.read().clone()
    }
}