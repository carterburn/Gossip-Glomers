use serde::{Deserialize, Serialize};
use serde_repr::*;

use std::collections::HashMap;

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
/// must respond to as well as the service (seq-kv) Body types.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Body {
    Add {
        msg_id: usize,
        delta: usize,
    },
    AddOk {
        in_reply_to: usize,
    },
    Read {
        msg_id: usize,
        /// This is for outbound read requests to seq-kv; clients won't send this
        key: Option<String>,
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
    /// For RPC Errors
    Error {
        in_reply_to: usize,
        code: ErrorCode,
        text: String,
    },
}

/// A unique identifier for each client request combing the client's ID and the specific message
/// ID.
#[derive(Debug, Clone, Eq, PartialEq, Hash)]
struct ClientTuple {
    /// The ID that we are tracking
    src: String,

    /// The msg_id for the client's request
    msg_id: usize,
}

/// A struct to track a read request.
#[derive(Copy, Clone)]
struct ReadRequestStats {
    /// Current computed sum for this request
    sum: usize,

    /// Remaining reads from seq-kv
    remaining: usize,
}

/// A struct capable of performing gossip to spread values throughout a cluster of nodes.
struct GCounterNode {
    /// msg_id ticker for the Node
    msg_id: usize,

    /// The locally computed total for this node
    local_total: usize,

    /// Our node_id
    node_id: String,

    /// Nodes in the system
    node_ids: Vec<String>,

    /// Tracking of client read requests and if we have computed the response. We do not have
    /// guarantees that we will respond to all client read requests. We just guarantee that
    /// _eventually_ we will be able to and will have the correct value.
    read_ops: HashMap<ClientTuple, ReadRequestStats>,

    /// Mapping of various seq-kv msg_ids to a specific client read request in read_ops.
    /// Maps msg_id -> ClientTuple
    seq_requests: HashMap<usize, ClientTuple>,
}

impl GCounterNode {
    fn handle_kv_read(&mut self, in_reply_to: usize, value: usize) -> Option<Vec<Outgoing<Body>>> {
        if let Some(client) = self.seq_requests.remove(&in_reply_to) {
            if let Some(stats) = self.read_ops.get_mut(&client) {
                stats.sum += value;
                stats.remaining -= 1;
                if stats.remaining == 0 {
                    // we're done with this read, so we can prepare our response
                    let value = stats.sum;
                    let dest = client.src.clone();
                    let in_reply_to = client.msg_id;
                    let _ = self.read_ops.remove(&client);
                    return Some(vec![Outgoing {
                        dest,
                        body: Body::ReadOk { in_reply_to, value },
                    }]);
                }
            }
        }
        None
    }
}

impl Node for GCounterNode {
    type Body = Body;

    fn new(node_id: String, node_ids: Vec<String>) -> Self {
        Self {
            msg_id: 0,
            local_total: 0,
            node_id,
            node_ids,
            read_ops: HashMap::new(),
            seq_requests: HashMap::new(),
        }
    }

    fn handle(&mut self, src: String, body: Self::Body) -> Vec<Outgoing<Self::Body>> {
        match body {
            Body::Add { msg_id, delta } => {
                self.local_total += delta;
                vec![Outgoing {
                    dest: src,
                    body: Body::AddOk {
                        in_reply_to: msg_id,
                    },
                }]
            }
            Body::Read { msg_id, .. } => {
                // fanout our request to the seq-kv for each of our nodes
                let client = ClientTuple {
                    src: src.clone(),
                    msg_id,
                };
                let mut outgoing = Vec::with_capacity(self.node_ids.len());
                for n in self.node_ids.iter().filter(|n| **n != self.node_id) {
                    self.msg_id += 1;
                    self.seq_requests.insert(self.msg_id, client.clone());
                    outgoing.push(Outgoing {
                        dest: "seq-kv".to_string(),
                        body: Body::Read {
                            msg_id: self.msg_id,
                            key: Some(n.clone()),
                        },
                    });
                }
                if outgoing.is_empty() {
                    // if we're the only node (no fanout computed) just return the local total
                    return vec![Outgoing {
                        dest: src,
                        body: Body::ReadOk {
                            in_reply_to: msg_id,
                            value: self.local_total,
                        },
                    }];
                }
                self.read_ops.insert(
                    client,
                    ReadRequestStats {
                        sum: self.local_total, // start with our local total
                        remaining: self.node_ids.len() - 1,
                    },
                );
                outgoing
            }
            Body::ReadOk { in_reply_to, value } => {
                // lookup seq_request in the map
                self.handle_kv_read(in_reply_to, value).unwrap_or_default()
            }
            Body::Error { in_reply_to, .. } => {
                // treat any error as fold on 0 for that response...
                self.handle_kv_read(in_reply_to, 0).unwrap_or_default()
            }
            Body::Write { .. } | Body::AddOk { .. } | Body::WriteOk { .. } => {
                vec![]
            }
        }
    }

    fn tick_interval() -> std::time::Duration {
        std::time::Duration::from_millis(100)
    }

    fn tick(&mut self) -> Vec<Outgoing<Self::Body>> {
        self.msg_id += 1;
        vec![Outgoing {
            dest: "seq-kv".to_string(),
            body: Body::Write {
                msg_id: self.msg_id,
                key: self.node_id.clone(),
                value: self.local_total,
            },
        }]
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    runtime_maelstrom::run::<GCounterNode>().await
}
