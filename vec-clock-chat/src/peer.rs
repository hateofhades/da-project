#![allow(dead_code)]
use std::collections::HashMap;

#[derive(Debug, Clone)]
pub struct PeerInfo {
    pub name: String,
    pub slot: usize,
}

/// Tracks connected peers, keyed by their mDNS instance name.
/// Slot assignment is first-come, first-served within a session.
pub struct PeerRegistry {
    peers: HashMap<String, PeerInfo>,
    next_slot: usize,
    max_peers: usize,
}

impl PeerRegistry {
    pub fn new(max_peers: usize) -> Self {
        PeerRegistry {
            peers: HashMap::new(),
            next_slot: 0,
            max_peers,
        }
    }

    /// Register a peer. Returns the assigned slot, or None if the session is full.
    pub fn register(&mut self, instance_name: &str, display_name: &str) -> Option<usize> {
        if self.peers.contains_key(instance_name) {
            return Some(self.peers[instance_name].slot);
        }
        if self.next_slot >= self.max_peers {
            return None;
        }
        let slot = self.next_slot;
        self.next_slot += 1;
        self.peers.insert(
            instance_name.to_string(),
            PeerInfo {
                name: display_name.to_string(),
                slot,
            },
        );
        Some(slot)
    }

    pub fn remove(&mut self, instance_name: &str) -> Option<PeerInfo> {
        self.peers.remove(instance_name)
    }

    pub fn get(&self, instance_name: &str) -> Option<&PeerInfo> {
        self.peers.get(instance_name)
    }

    pub fn names(&self) -> Vec<String> {
        self.peers.values().map(|p| p.name.clone()).collect()
    }

    pub fn count(&self) -> usize {
        self.peers.len()
    }
}
