use super::*;
use std::sync::Arc;
use std::collections::HashMap;
use std::time::{Duration, Instant};
use parking_lot::RwLock;
use tokio::sync::mpsc;
use rand::Rng;
use anyhow::Result;

pub struct ElectionManager {
    id: NodeId,
    peers: RwLock<Vec<NodeId>>,
    state: RwLock<ElectionState>,
    vote_tx: mpsc::UnboundedSender<VoteRequest>,
    vote_rx: Mutex<mpsc::UnboundedReceiver<VoteRequest>>,
}

#[derive(Debug, Clone)]
struct ElectionState {
    role: Role,
    current_term: Term,
    voted_for: Option<NodeId>,
    votes_received: HashMap<NodeId, bool>,
    last_contact: Instant,
    election_timeout: Duration,
    next_index: HashMap<NodeId, LogIndex>,
    match_index: HashMap<NodeId, LogIndex>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Debug, Clone)]
struct VoteRequest {
    candidate_id: NodeId,
    term: Term,
    last_log_index: LogIndex,
    last_log_term: Term,
    response_tx: mpsc::UnboundedSender<bool>,
}

impl ElectionManager {
    pub fn new(id: NodeId, peers: Vec<NodeId>) -> Self {
        let (vote_tx, vote_rx) = mpsc::unbounded_channel();
        
        let mut next_index = HashMap::new();
        let mut match_index = HashMap::new();
        for peer in &peers {
            next_index.insert(*peer, LogIndex(1));
            match_index.insert(*peer, LogIndex(0));
        }
        
        Self {
            id,
            peers: RwLock::new(peers),
            state: RwLock::new(ElectionState {
                role: Role::Follower,
                current_term: Term(0),
                voted_for: None,
                votes_received: HashMap::new(),
                last_contact: Instant::now(),
                election_timeout: Self::random_election_timeout(),
                next_index,
                match_index,
            }),
            vote_tx,
            vote_rx: Mutex::new(vote_rx),
        }
    }

    fn random_election_timeout() -> Duration {
        let mut rng = rand::thread_rng();
        Duration::from_millis(150 + rng.gen_range(0..150))
    }

    pub async fn start_election(&self) -> Result<bool> {
        let mut state = self.state.write();
        state.role = Role::Candidate;
        state.current_term = Term(state.current_term.0 + 1);
        state.voted_for = Some(self.id);
        state.votes_received.clear();
        state.votes_received.insert(self.id, true);
        state.last_contact = Instant::now();
        state.election_timeout = Self::random_election_timeout();
        
        let term = state.current_term;
        let last_log_index = LogIndex(0); // Would get from log
        let last_log_term = Term(0); // Would get from log
        
        drop(state);
        
        self.request_votes(term, last_log_index, last_log_term).await
    }

    async fn request_votes(&self, term: Term, last_log_index: LogIndex, last_log_term: Term) -> Result<bool> {
        let peers = self.peers.read().clone();
        
        for peer in peers {
            if peer == self.id {
                continue;
            }
            
            // Send RequestVote RPC
            // In real implementation, would send over network
        }
        
        // Wait for responses
        tokio::time::sleep(Duration::from_millis(50)).await;
        
        let state = self.state.read();
        let votes = state.votes_received.values().filter(|&&v| v).count();
        let total = peers.len();
        
        Ok(votes > total / 2)
    }

    pub async fn record_vote(&self, voter_id: NodeId) -> Result<()> {
        self.state.write().votes_received.insert(voter_id, true);
        Ok(())
    }

    pub async fn has_majority(&self) -> Result<bool> {
        let state = self.state.read();
        let votes = state.votes_received.values().filter(|&&v| v).count();
        let total = self.peers.read().len();
        Ok(votes > total / 2)
    }

    pub async fn update_match_index(&self, follower_id: NodeId, match_index: LogIndex) -> Result<()> {
        self.state.write().match_index.insert(follower_id, match_index);
        Ok(())
    }

    pub async fn get_next_index(&self, follower_id: NodeId) -> Result<LogIndex> {
        Ok(self.state.read().next_index.get(&follower_id).copied().unwrap_or(LogIndex(1)))
    }

    pub async fn decrement_next_index(&self, follower_id: NodeId) -> Result<()> {
        let mut state = self.state.write();
        if let Some(next) = state.next_index.get_mut(&follower_id) {
            if next.0 > 1 {
                next.0 -= 1;
            }
        }
        Ok(())
    }

    pub async fn get_all_match_indices(&self) -> Result<HashMap<NodeId, LogIndex>> {
        Ok(self.state.read().match_index.clone())
    }

    pub async fn initialize_leader_state(&self) -> Result<()> {
        let mut state = self.state.write();
        let last_index = LogIndex(0); // Would get from log
        
        for peer in self.peers.read().iter() {
            if *peer != self.id {
                state.next_index.insert(*peer, LogIndex(last_index.0 + 1));
                state.match_index.insert(*peer, LogIndex(0));
            }
        }
        Ok(())
    }

    pub async fn get_role(&self) -> Role {
        self.state.read().role
    }

    pub async fn get_current_term(&self) -> Term {
        self.state.read().current_term
    }

    pub async fn become_follower(&self, term: Term) {
        let mut state = self.state.write();
        if term.0 > state.current_term.0 {
            state.current_term = term;
            state.voted_for = None;
        }
        state.role = Role::Follower;
    }

    pub async fn reset_election_timer(&self) {
        self.state.write().last_contact = Instant::now();
    }

    pub async fn check_election_timeout(&self) -> bool {
        let state = self.state.read();
        state.last_contact.elapsed() >= state.election_timeout
    }
}