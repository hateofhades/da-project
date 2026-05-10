use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

pub const MAX_PEERS: usize = 8;

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub enum MessageType {
    Chat,
    Join,
    Leave,
}

/// Wire format. Framed over TCP as 4-byte big-endian length + UTF-8 JSON.
///
/// Join: content = listen_port as decimal string; sender_id = port % MAX_PEERS.
/// Leave: content empty.
/// Chat: content = message text; vector_clock = sender's VC after tick();
///       lamport_clock = sender's Lamport counter after tick().
#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(rename_all = "camelCase")]
pub struct Message {
    pub id: String,
    pub sender_id: usize,
    pub sender_name: String,
    pub vector_clock: [u64; MAX_PEERS],
    #[serde(default)]
    pub lamport_clock: u64,
    pub message_type: MessageType,
    pub content: String,
    pub sent_at: DateTime<Utc>,
}

impl Message {
    pub fn new_join(sender_name: &str, sender_id: usize, listen_port: u16) -> Self {
        Self {
            id: uuid::Uuid::new_v4().to_string(),
            sender_id,
            sender_name: sender_name.to_string(),
            vector_clock: [0; MAX_PEERS],
            lamport_clock: 0,
            message_type: MessageType::Join,
            content: listen_port.to_string(),
            sent_at: Utc::now(),
        }
    }

    pub fn new_chat(
        sender_name: &str,
        sender_id: usize,
        vc: [u64; MAX_PEERS],
        lamport: u64,
        content: &str,
    ) -> Self {
        Self {
            id: uuid::Uuid::new_v4().to_string(),
            sender_id,
            sender_name: sender_name.to_string(),
            vector_clock: vc,
            lamport_clock: lamport,
            message_type: MessageType::Chat,
            content: content.to_string(),
            sent_at: Utc::now(),
        }
    }

    pub fn new_leave(sender_name: &str, sender_id: usize) -> Self {
        Self {
            id: uuid::Uuid::new_v4().to_string(),
            sender_id,
            sender_name: sender_name.to_string(),
            vector_clock: [0; MAX_PEERS],
            lamport_clock: 0,
            message_type: MessageType::Leave,
            content: String::new(),
            sent_at: Utc::now(),
        }
    }
}
