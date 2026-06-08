use serde::{Deserialize, Serialize};
use serde_repr::*;

use std::{collections::HashMap, hash::Hash};

use runtime_maelstrom::{Node, Outgoing};

#[derive(Debug, PartialEq, Serialize_repr, Deserialize_repr)]
#[repr(usize)]
enum ErrorCode {
    Timeout = 0,
    NotSupported = 10,
    TemporarilyUnavailable = 11,
    MalformedRequest = 12,
    Crash = 13,
    Abort = 14,
    KeyDoesNotExist = 20,
    KeyAlreadyExists = 21,
    PreconditionFailed = 22,
    TxnConflict = 30,
}

/// The Body of messages that are sent for this challenge. This type defines the RPC's the node
/// must respond to as well as the service (lin-kv) Body types.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Body {
    #[serde(rename = "send")]
    SendMsg {
        msg_id: usize,
        key: String,
        msg: usize,
    },
    SendOk {
        in_reply_to: usize,
        offset: usize,
    },
    Poll {
        msg_id: usize,
        offsets: HashMap<String, usize>,
    },
    PollOk {
        in_reply_to: usize,
        msgs: HashMap<String, Vec<[usize; 2]>>,
    },
    CommitOffsets {
        msg_id: usize,
        offsets: HashMap<String, usize>,
    },
    CommitOffsetsOk {
        in_reply_to: usize,
    },
    ListCommittedOffsets {
        msg_id: usize,
        keys: Vec<String>,
    },
    ListCommittedOffsetsOk {
        in_reply_to: usize,
        offsets: HashMap<String, usize>,
    },
    // -- Lin KV RPCs ---
    Read {
        msg_id: usize,
        /// This is for outbound read requests to seq-kv; clients won't send this
        key: String,
    },
    ReadOk {
        in_reply_to: usize,
        value: usize,
    },
    Write {
        msg_id: usize,
        key: String,
        value: usize,
    },
    WriteOk {
        in_reply_to: usize,
    },
    Cas {
        msg_id: usize,
        key: String,
        from: usize,
        to: usize,
        #[serde(skip_serializing_if = "Option::is_none")]
        create_if_not_exists: Option<bool>,
    },
    CasOk {
        in_reply_to: usize,
    },
    /// For RPC Errors
    Error {
        in_reply_to: usize,
        code: ErrorCode,
        text: String,
    },
}

/// A struct that implements a Kafka log.
struct KafkaNode {
    /// msg_id ticker for the Node
    msg_id: usize,

    /// Collection of Kafka logs for various topics
    logs: HashMap<String, Vec<usize>>,

    /// Collection of committed offsets for each key
    committed: HashMap<String, usize>,
}

impl KafkaNode {
    const BATCH_SIZE: usize = 100;
}

impl Node for KafkaNode {
    type Body = Body;

    fn new(_node_id: String, _node_ids: Vec<String>) -> Self {
        Self {
            msg_id: 0,
            logs: HashMap::new(),
            committed: HashMap::new(),
        }
    }

    fn handle(&mut self, src: String, body: Self::Body) -> Vec<Outgoing<Self::Body>> {
        match body {
            Body::SendMsg { msg_id, key, msg } => {
                let offset = if let Some(log) = self.logs.get_mut(&key) {
                    log.push(msg);
                    log.len() - 1
                } else {
                    let _ = self.logs.insert(key, vec![msg]);
                    0
                };
                vec![Outgoing {
                    dest: src,
                    body: Body::SendOk {
                        in_reply_to: msg_id,
                        offset,
                    },
                }]
            }
            Body::Poll { msg_id, offsets } => {
                let mut msgs = HashMap::new();
                for (key, offset) in offsets {
                    let batch = self
                        .logs
                        .get(&key)
                        .unwrap_or(&vec![])
                        .iter()
                        .skip(offset)
                        .take(Self::BATCH_SIZE)
                        .enumerate()
                        .map(|(index, value)| [index + offset, *value])
                        .collect();
                    msgs.insert(key, batch);
                }
                vec![Outgoing {
                    dest: src,
                    body: Body::PollOk {
                        in_reply_to: msg_id,
                        msgs,
                    },
                }]
            }
            Body::CommitOffsets { msg_id, offsets } => {
                for (key, offset) in offsets {
                    self.committed
                        .entry(key)
                        .and_modify(|known_offset| *known_offset = offset.max(*known_offset))
                        .or_insert(offset);
                }
                vec![Outgoing {
                    dest: src,
                    body: Body::CommitOffsetsOk {
                        in_reply_to: msg_id,
                    },
                }]
            }
            Body::ListCommittedOffsets { msg_id, keys } => {
                let mut offsets = HashMap::new();
                for k in keys {
                    if let Some(offset) = self.committed.get(&k) {
                        offsets.insert(k, *offset);
                    }
                }
                vec![Outgoing {
                    dest: src,
                    body: Body::ListCommittedOffsetsOk {
                        in_reply_to: msg_id,
                        offsets,
                    },
                }]
            }
            Body::SendOk { .. }
            | Body::PollOk { .. }
            | Body::CommitOffsetsOk { .. }
            | Body::ListCommittedOffsetsOk { .. }
            | Body::Read { .. }
            | Body::ReadOk { .. }
            | Body::Write { .. }
            | Body::WriteOk { .. }
            | Body::Cas { .. }
            | Body::CasOk { .. }
            | Body::Error { .. } => {
                vec![]
            }
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    runtime_maelstrom::run::<KafkaNode>().await
}
