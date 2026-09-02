pub mod election;
pub mod log;
pub mod membership;
pub mod snapshot;

use crate::log::{RaftLog, LogEntry};
use crate::election::{ElectionManager, Role};
use crate::snapshot::{SnapshotManager, Snapshot};
use crate::membership::{MembershipManager, MembershipChange};
use riffle_storage::StorageEngine;
use std::sync::Arc;
use std::collections::HashMap;
use tokio::sync::{mpsc, RwLock};
use uuid::Uuid;
use tracing::{debug, info, warn};
use anyhow::Result;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct NodeId(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Term(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogIndex(pub u64);

pub struct RaftNode {
    id: NodeId,
    storage: Arc<StorageEngine>,
    log: Arc<RaftLog>,
    election: Arc<ElectionManager>,
    snapshot_mgr: Arc<SnapshotManager>,
    membership: Arc<MembershipManager>,
    state: Arc<RwLock<RaftState>>,
    msg_tx: mpsc::UnboundedSender<RaftMessage>,
    msg_rx: Mutex<mpsc::UnboundedReceiver<RaftMessage>>,
    apply_tx: mpsc::UnboundedSender<LogEntry>,
}

#[derive(Debug, Clone)]
struct RaftState {
    current_term: Term,
    voted_for: Option<NodeId>,
    commit_index: LogIndex,
    last_applied: LogIndex,
    role: Role,
    leader_id: Option<NodeId>,
}

#[derive(Debug, Clone)]
pub enum RaftMessage {
    RequestVote { candidate_id: NodeId, term: Term, last_log_index: LogIndex, last_log_term: Term },
    RequestVoteResponse { voter_id: NodeId, term: Term, vote_granted: bool },
    AppendEntries { leader_id: NodeId, term: Term, prev_log_index: LogIndex, prev_log_term: Term, entries: Vec<LogEntry>, leader_commit: LogIndex },
    AppendEntriesResponse { follower_id: NodeId, term: Term, success: bool, match_index: LogIndex },
    InstallSnapshot { leader_id: NodeId, term: Term, snapshot: Snapshot },
    InstallSnapshotResponse { follower_id: NodeId, term: Term, success: bool },
    MembershipChange { change: MembershipChange },
    ClientRequest { client_id: Uuid, command: Vec<u8> },
    ClientResponse { client_id: Uuid, success: bool, result: Vec<u8> },
}

impl RaftNode {
    pub fn new(
        id: NodeId,
        storage: Arc<StorageEngine>,
        peers: Vec<NodeId>,
    ) -> Self {
        let log = Arc::new(RaftLog::new(storage.clone()));
        let election = Arc::new(ElectionManager::new(id, peers.clone()));
        let snapshot_mgr = Arc::new(SnapshotManager::new(storage.clone()));
        let membership = Arc::new(MembershipManager::new(peers));
        let state = Arc::new(RwLock::new(RaftState {
            current_term: Term(0),
            voted_for: None,
            commit_index: LogIndex(0),
            last_applied: LogIndex(0),
            role: Role::Follower,
            leader_id: None,
        }));
        
        let (msg_tx, msg_rx) = mpsc::unbounded_channel();
        let (apply_tx, _) = mpsc::unbounded_channel();
        
        Self {
            id,
            storage,
            log,
            election,
            snapshot_mgr,
            membership,
            state,
            msg_tx,
            msg_rx: Mutex::new(msg_rx),
            apply_tx,
        }
    }

    pub async fn start(&self) -> Result<()> {
        info!("Starting Raft node {}", self.id.0);
        
        let mut rx = self.msg_rx.lock().await;
        while let Some(msg) = rx.recv().await {
            self.handle_message(msg).await?;
        }
        Ok(())
    }

    async fn handle_message(&self, msg: RaftMessage) -> Result<()> {
        match msg {
            RaftMessage::RequestVote { candidate_id, term, last_log_index, last_log_term } => {
                self.handle_request_vote(candidate_id, term, last_log_index, last_log_term).await?;
            }
            RaftMessage::RequestVoteResponse { voter_id, term, vote_granted } => {
                self.handle_request_vote_response(voter_id, term, vote_granted).await?;
            }
            RaftMessage::AppendEntries { leader_id, term, prev_log_index, prev_log_term, entries, leader_commit } => {
                self.handle_append_entries(leader_id, term, prev_log_index, prev_log_term, entries, leader_commit).await?;
            }
            RaftMessage::AppendEntriesResponse { follower_id, term, success, match_index } => {
                self.handle_append_entries_response(follower_id, term, success, match_index).await?;
            }
            RaftMessage::InstallSnapshot { leader_id, term, snapshot } => {
                self.handle_install_snapshot(leader_id, term, snapshot).await?;
            }
            RaftMessage::ClientRequest { client_id, command } => {
                self.handle_client_request(client_id, command).await?;
            }
            _ => {}
        }
        Ok(())
    }

    async fn handle_request_vote(
        &self,
        candidate_id: NodeId,
        term: Term,
        last_log_index: LogIndex,
        last_log_term: Term,
    ) -> Result<()> {
        let mut state = self.state.write().await;
        
        if term.0 > state.current_term.0 {
            state.current_term = term;
            state.voted_for = None;
            state.role = Role::Follower;
        }
        
        let vote_granted = term.0 >= state.current_term.0
            && (state.voted_for.is_none() || state.voted_for == Some(candidate_id))
            && self.log.is_up_to_date(last_log_index, last_log_term).await?;
        
        if vote_granted {
            state.voted_for = Some(candidate_id);
        }
        
        self.send_message(RaftMessage::RequestVoteResponse {
            voter_id: self.id,
            term: state.current_term,
            vote_granted,
        }).await?;
        
        Ok(())
    }

    async fn handle_request_vote_response(
        &self,
        voter_id: NodeId,
        term: Term,
        vote_granted: bool,
    ) -> Result<()> {
        let mut state = self.state.write().await;
        
        if term.0 > state.current_term.0 {
            state.current_term = term;
            state.role = Role::Follower;
        }
        
        if vote_granted && state.role == Role::Candidate {
            self.election.record_vote(voter_id).await?;
            if self.election.has_majority().await? {
                self.become_leader().await?;
            }
        }
        
        Ok(())
    }

    async fn handle_append_entries(
        &self,
        leader_id: NodeId,
        term: Term,
        prev_log_index: LogIndex,
        prev_log_term: Term,
        entries: Vec<LogEntry>,
        leader_commit: LogIndex,
    ) -> Result<()> {
        let mut state = self.state.write().await;
        
        if term.0 > state.current_term.0 {
            state.current_term = term;
            state.voted_for = None;
            state.role = Role::Follower;
        }
        
        let success = if term.0 < state.current_term.0 {
            false
        } else {
            state.role = Role::Follower;
            state.leader_id = Some(leader_id);
            
            if !entries.is_empty() {
                self.log.append_entries(prev_log_index, entries).await?;
            }
            
            if leader_commit.0 > state.commit_index.0 {
                state.commit_index = leader_commit.min(self.log.last_index().await?);
                self.apply_committed_entries().await?;
            }
            
            true
        };
        
        self.send_message(RaftMessage::AppendEntriesResponse {
            follower_id: self.id,
            term: state.current_term,
            success,
            match_index: self.log.last_index().await?,
        }).await?;
        
        Ok(())
    }

    async fn handle_append_entries_response(
        &self,
        follower_id: NodeId,
        term: Term,
        success: bool,
        match_index: LogIndex,
    ) -> Result<()> {
        let mut state = self.state.write().await;
        
        if term.0 > state.current_term.0 {
            state.current_term = term;
            state.role = Role::Follower;
            return Ok(());
        }
        
        if state.role != Role::Leader {
            return Ok(());
        }
        
        if success {
            self.election.update_match_index(follower_id, match_index).await?;
            self.update_commit_index().await?;
        } else {
            self.election.decrement_next_index(follower_id).await?;
        }
        
        Ok(())
    }

    async fn handle_install_snapshot(
        &self,
        leader_id: NodeId,
        term: Term,
        snapshot: Snapshot,
    ) -> Result<()> {
        let mut state = self.state.write().await;
        
        if term.0 < state.current_term.0 {
            self.send_message(RaftMessage::InstallSnapshotResponse {
                follower_id: self.id,
                term: state.current_term,
                success: false,
            }).await?;
            return Ok(());
        }
        
        state.current_term = term;
        state.role = Role::Follower;
        state.leader_id = Some(leader_id);
        
        self.snapshot_mgr.install_snapshot(snapshot).await?;
        state.commit_index = LogIndex(snapshot.last_included_index);
        state.last_applied = LogIndex(snapshot.last_included_index);
        
        self.send_message(RaftMessage::InstallSnapshotResponse {
            follower_id: self.id,
            term: state.current_term,
            success: true,
        }).await?;
        
        Ok(())
    }

    async fn handle_client_request(&self, client_id: Uuid, command: Vec<u8>) -> Result<()> {
        let state = self.state.read().await;
        
        if state.role != Role::Leader {
            self.send_message(RaftMessage::ClientResponse {
                client_id,
                success: false,
                result: b"not leader".to_vec(),
            }).await?;
            return Ok(());
        }
        
        let entry = LogEntry {
            index: self.log.next_index().await?,
            term: state.current_term,
            command,
            entry_type: LogEntryType::Normal,
        };
        
        self.log.append_entry(entry).await?;
        self.replicate_log().await?;
        
        Ok(())
    }

    async fn become_leader(&self) -> Result<()> {
        let mut state = self.state.write().await;
        state.role = Role::Leader;
        state.leader_id = Some(self.id);
        
        self.election.initialize_leader_state().await?;
        
        self.send_append_entries().await?;
        
        info!("Node {} became leader for term {}", self.id.0, state.current_term.0);
        Ok(())
    }

    async fn replicate_log(&self) -> Result<()> {
        let state = self.state.read().await;
        if state.role != Role::Leader {
            return Ok(());
        }
        
        self.send_append_entries().await
    }

    async fn send_append_entries(&self) -> Result<()> {
        let state = self.state.read().await;
        let commit_index = state.commit_index;
        
        for peer in self.membership.get_peers().await? {
            if peer == self.id {
                continue;
            }
            
            let next_index = self.election.get_next_index(peer).await?;
            let prev_log_index = LogIndex(next_index.0 - 1);
            let prev_log_term = self.log.get_term(prev_log_index).await?.unwrap_or(Term(0));
            let entries = self.log.get_entries(next_index, commit_index).await?;
            
            self.send_message(RaftMessage::AppendEntries {
                leader_id: self.id,
                term: state.current_term,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit: commit_index,
            }).await?;
        }
        
        Ok(())
    }

    async fn update_commit_index(&self) -> Result<()> {
        let mut state = self.state.write().await;
        
        let match_indices = self.election.get_all_match_indices().await?;
        let mut sorted: Vec<_> = match_indices.values().copied().collect();
        sorted.sort();
        
        let majority_index = sorted[sorted.len() / 2];
        if majority_index.0 > state.commit_index.0 {
            let term = self.log.get_term(majority_index).await?;
            if term == Some(state.current_term) {
                state.commit_index = majority_index;
                self.apply_committed_entries().await?;
            }
        }
        
        Ok(())
    }

    async fn apply_committed_entries(&self) -> Result<()> {
        let state = self.state.read().await;
        let last_applied = state.last_applied;
        let commit_index = state.commit_index;
        
        for i in (last_applied.0 + 1)..=commit_index.0 {
            if let Some(entry) = self.log.get_entry(LogIndex(i)).await? {
                self.apply_tx.send(entry).await?;
            }
        }
        
        let mut state = self.state.write().await;
        state.last_applied = commit_index;
        
        Ok(())
    }

    async fn send_message(&self, msg: RaftMessage) -> Result<()> {
        self.msg_tx.send(msg)?;
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LogEntryType {
    Normal,
    ConfigurationChange,
    Snapshot,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogEntry {
    pub index: LogIndex,
    pub term: Term,
    pub command: Vec<u8>,
    pub entry_type: LogEntryType,
}