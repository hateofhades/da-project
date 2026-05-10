use crate::message::MAX_PEERS;
use std::fmt;

#[derive(Debug, Clone)]
pub struct VectorClock {
    pub slots: [u64; MAX_PEERS],
    our_slot: usize,
}

impl VectorClock {
    pub fn new(our_slot: usize) -> Self {
        VectorClock {
            slots: [0; MAX_PEERS],
            our_slot,
        }
    }

    pub fn our_slot(&self) -> usize {
        self.our_slot
    }

    /// Increment our slot before sending. Returns a snapshot to attach to the message.
    pub fn tick(&mut self) -> [u64; MAX_PEERS] {
        self.slots[self.our_slot] += 1;
        self.slots
    }

    /// Causal deliverability check:
    ///   1. V_M[sender_slot] == local[sender_slot] + 1  (exactly the next message from sender)
    ///   2. V_M[k] <= local[k]  for all k ≠ sender_slot  (no undelivered dependencies)
    pub fn can_deliver(&self, msg_vc: &[u64; MAX_PEERS], sender_slot: usize) -> bool {
        if msg_vc[sender_slot] != self.slots[sender_slot] + 1 {
            return false;
        }
        for k in 0..MAX_PEERS {
            if k != sender_slot && msg_vc[k] > self.slots[k] {
                return false;
            }
        }
        true
    }

    /// Element related max merge on causal delivery. No additional increment on receive.
    pub fn merge(&mut self, msg_vc: &[u64; MAX_PEERS]) {
        for k in 0..MAX_PEERS {
            if msg_vc[k] > self.slots[k] {
                self.slots[k] = msg_vc[k];
            }
        }
    }

    /// First slot that is blocking delivery. Returns sender_slot itself if sender is > 1 ahead
    /// (missing prior messages from that sender), otherwise returns the first k ≠ sender_slot
    /// where V_M[k] > local[k].
    pub fn blocking_slot(&self, msg_vc: &[u64; MAX_PEERS], sender_slot: usize) -> usize {
        if msg_vc[sender_slot] > self.slots[sender_slot] + 1 {
            return sender_slot;
        }
        for k in 0..MAX_PEERS {
            if k != sender_slot && msg_vc[k] > self.slots[k] {
                return k;
            }
        }
        sender_slot
    }
}

impl fmt::Display for VectorClock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let parts: Vec<String> = self.slots.iter().map(|v| v.to_string()).collect();
        write!(f, "[{}]", parts.join(", "))
    }
}
