use crate::{clock::VectorClock, message::Message};

pub struct CausalityBuffer {
    pending: Vec<Message>,
}

impl CausalityBuffer {
    pub fn new() -> Self {
        CausalityBuffer {
            pending: Vec::new(),
        }
    }

    pub fn push(&mut self, msg: Message) {
        self.pending.push(msg);
    }

    #[allow(dead_code)]
    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    pub fn pending_count(&self) -> usize {
        self.pending.len()
    }

    /// Repeatedly deliver any buffered message that is now causally ready,
    /// advancing the VC after each delivery, until no more messages become deliverable.
    /// Returns delivered messages in order.
    pub fn drain_deliverable(&mut self, vc: &mut VectorClock) -> Vec<Message> {
        let mut delivered = Vec::new();
        loop {
            let pos = self
                .pending
                .iter()
                .position(|m| vc.can_deliver(&m.vector_clock, m.sender_id));
            match pos {
                Some(i) => {
                    let msg = self.pending.remove(i);
                    vc.merge(&msg.vector_clock);
                    delivered.push(msg);
                }
                None => break,
            }
        }
        delivered
    }
}
