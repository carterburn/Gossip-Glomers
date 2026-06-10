use serde::{Deserialize, Serialize};
use serde_repr::*;

use std::{
    collections::HashMap,
    hash::{DefaultHasher, Hash, Hasher},
};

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
    // -- Intranode Communication --
    PeerSend {
        msg_id: usize,
        key: String,
        msg: usize,
    },
    PeerSendOk {
        in_reply_to: usize,
        offset: usize,
    },
    PeerPoll {
        msg_id: usize,
        offsets: HashMap<String, usize>,
    },
    PeerPollOk {
        in_reply_to: usize,
        msgs: HashMap<String, Vec<[usize; 2]>>,
    },
    PeerCommitOffsets {
        msg_id: usize,
        offsets: HashMap<String, usize>,
    },
    PeerCommitOffsetsOk {
        in_reply_to: usize,
    },
    PeerListCommittedOffsets {
        msg_id: usize,
        keys: Vec<String>,
    },
    PeerListCommittedOffsetsOk {
        in_reply_to: usize,
        offsets: HashMap<String, usize>,
    },
}

/// Simple struct for a client's request information
struct ClientRequest {
    /// The source address of the client
    src: String,
    /// The message ID the client sent (what we reply to)
    msg_id: usize,
}

enum PendingOp {
    PeerSend { client: ClientRequest },
    PeerPoll { op: OpId },
    PeerCommitOffsets { op: OpId },
    PeerListCommittedOffsets { op: OpId },
}

enum Aggregator {
    Poll {
        client: ClientRequest,
        offsets: HashMap<String, Vec<[usize; 2]>>,
        remaining: usize,
    },
    Commit {
        client: ClientRequest,
        remaining: usize,
    },
    List {
        client: ClientRequest,
        offsets: HashMap<String, usize>,
        remaining: usize,
    },
}

type MsgId = usize;
type OpId = usize;

/// A struct that implements a Kafka log.
struct KafkaNode {
    /// msg_id ticker for the Node
    msg_id: MsgId,

    /// op_id ticker for the Node
    op_id: OpId,

    /// This node's ID
    node_id: String,

    /// Other nodes
    node_ids: Vec<String>,

    /// Pending operations with lin-kv
    pending_ops: HashMap<MsgId, PendingOp>,

    /// Aggregator for all RPC requests
    aggregators: HashMap<OpId, Aggregator>,

    /// Log for keys owned by this node
    log: HashMap<String, Vec<usize>>,

    /// Committed offsets for keys owned by this node
    committed: HashMap<String, usize>,
}

impl KafkaNode {
    const BATCH_SIZE: usize = 100;

    fn key_owner(&self, key: &String) -> &String {
        let mut hasher = DefaultHasher::new();
        key.hash(&mut hasher);
        let key_hash = hasher.finish();
        &self.node_ids[key_hash as usize % self.node_ids.len()]
    }
}

impl Node for KafkaNode {
    type Body = Body;

    fn new(node_id: String, node_ids: Vec<String>) -> Self {
        Self {
            msg_id: 0,
            op_id: 0,
            node_id,
            node_ids,
            pending_ops: HashMap::new(),
            aggregators: HashMap::new(),
            log: HashMap::new(),
            committed: HashMap::new(),
        }
    }

    fn handle(&mut self, src: String, body: Self::Body) -> Vec<Outgoing<Self::Body>> {
        match body {
            Body::SendMsg { msg_id, key, msg } => {
                let owner = self.key_owner(&key).clone();
                if owner == self.node_id {
                    // we are the owner, so we can handle this
                    let log = self
                        .log
                        .entry(key)
                        .and_modify(|l| l.push(msg))
                        .or_insert(vec![msg]);
                    vec![Outgoing {
                        dest: src,
                        body: Body::SendOk {
                            in_reply_to: msg_id,
                            offset: log.len() - 1,
                        },
                    }]
                } else {
                    // we need to send to the owner to get this corrected
                    let op = PendingOp::PeerSend {
                        client: ClientRequest { src, msg_id },
                    };
                    self.msg_id += 1;
                    let _ = self.pending_ops.insert(self.msg_id, op);
                    vec![Outgoing {
                        dest: owner,
                        body: Body::PeerSend {
                            msg_id: self.msg_id,
                            key,
                            msg,
                        },
                    }]
                }
            }
            Body::PeerSend { msg_id, key, msg } => {
                // peer wants us to add this message to our log, we just need to add it and then we
                // can respond with the new offset
                // we KNOW we are the owner because all keys follow the same hash function
                let log = self
                    .log
                    .entry(key)
                    .and_modify(|l| l.push(msg))
                    .or_insert(vec![msg]);
                vec![Outgoing {
                    dest: src,
                    body: Body::PeerSendOk {
                        in_reply_to: msg_id,
                        offset: log.len() - 1,
                    },
                }]
            }
            Body::PeerSendOk {
                in_reply_to,
                offset,
            } => {
                // we can just forward a SendOk to our client because the peer completed the
                // operation
                let Some(PendingOp::PeerSend { client }) = self.pending_ops.remove(&in_reply_to)
                else {
                    unreachable!("Invalid pending op");
                };
                vec![Outgoing {
                    dest: client.src,
                    body: Body::SendOk {
                        in_reply_to: client.msg_id,
                        offset,
                    },
                }]
            }
            Body::Poll { msg_id, offsets } => {
                // have structures ready for the aggregator
                let mut msgs = HashMap::new();
                let mut remaining = offsets.len();
                // an outbox to other nodes to batch our Poll requests
                //                      NodeId           key    offset
                let mut outbox: HashMap<String, HashMap<String, usize>> = HashMap::new();
                for (key, offset) in offsets {
                    let owner = self.key_owner(&key);
                    if *owner == self.node_id {
                        // we are the owner, so we can handle this request
                        let batch = self
                            .log
                            .get(&key)
                            .unwrap_or(&vec![])
                            .iter()
                            .skip(offset)
                            .take(Self::BATCH_SIZE)
                            .enumerate()
                            .map(|(index, value)| [index + offset, *value])
                            .collect();
                        let _ = msgs.insert(key, batch);
                        remaining -= 1;
                    } else {
                        // another node owns this key, so send them a request for Poll on this key
                        outbox
                            .entry(owner.clone())
                            .and_modify(|h| {
                                let _ = h.insert(key.clone(), offset);
                            })
                            .or_insert(HashMap::from([(key, offset)]));
                    }
                }

                // if we have completed everything (remaining == 0), we can respond to the client
                // with msgs
                if remaining == 0 {
                    return vec![Outgoing {
                        dest: src,
                        body: Body::PollOk {
                            in_reply_to: msg_id,
                            msgs,
                        },
                    }];
                }
                // otherwise, we need to construct the aggregator and send out messages to each
                // node in outbox
                self.op_id += 1;
                let agg = Aggregator::Poll {
                    client: ClientRequest { src, msg_id },
                    offsets: msgs,
                    remaining: outbox.len(),
                };
                self.aggregators.insert(self.op_id, agg);

                outbox
                    .into_iter()
                    .map(|(node, request)| {
                        self.msg_id += 1;
                        let _ = self
                            .pending_ops
                            .insert(self.msg_id, PendingOp::PeerPoll { op: self.op_id });
                        Outgoing {
                            dest: node,
                            body: Body::PeerPoll {
                                msg_id: self.msg_id,
                                offsets: request,
                            },
                        }
                    })
                    .collect()
            }
            Body::PeerPoll { msg_id, offsets } => {
                // peer gave us offsets that we know we own to get the batches, we'll collect and
                // respond
                let msgs = HashMap::from_iter(offsets.into_iter().map(|(key, offset)| {
                    let batch = self
                        .log
                        .get(&key)
                        .unwrap_or(&vec![])
                        .iter()
                        .skip(offset)
                        .take(Self::BATCH_SIZE)
                        .enumerate()
                        .map(|(index, value)| [index + offset, *value])
                        .collect();
                    (key, batch)
                }));
                vec![Outgoing {
                    dest: src,
                    body: Body::PeerPollOk {
                        in_reply_to: msg_id,
                        msgs,
                    },
                }]
            }
            Body::PeerPollOk { in_reply_to, msgs } => {
                // peer sent back response, we can aggregate the msgs in our aggregator
                let Some(PendingOp::PeerPoll { op }) = self.pending_ops.remove(&in_reply_to) else {
                    unreachable!("Untracked operation from peer");
                };
                let op_complete = {
                    let Some(Aggregator::Poll {
                        client: _,
                        offsets,
                        remaining,
                    }) = self.aggregators.get_mut(&op)
                    else {
                        unreachable!("Invalid aggregator");
                    };
                    offsets.extend(msgs);
                    *remaining -= 1;
                    *remaining == 0
                };
                if !op_complete {
                    // not done, need more responses
                    return vec![];
                }
                // done with the operation
                let Some(Aggregator::Poll {
                    client,
                    offsets,
                    remaining: _,
                }) = self.aggregators.remove(&op)
                else {
                    unreachable!("Invalid aggregator");
                };
                vec![Outgoing {
                    dest: client.src,
                    body: Body::PollOk {
                        in_reply_to: client.msg_id,
                        msgs: offsets,
                    },
                }]
            }
            Body::CommitOffsets { msg_id, offsets } => {
                // outbox to send to peers for keys we don't own
                let mut outbox: HashMap<String, HashMap<String, usize>> = HashMap::new();
                for (key, offset) in offsets {
                    let owner = self.key_owner(&key);
                    if *owner == self.node_id {
                        // we own this key, so we can handle the update
                        self.committed
                            .entry(key)
                            .and_modify(|known_offset| *known_offset = offset.max(*known_offset))
                            .or_insert(offset);
                    } else {
                        // we need to request this key from a peer
                        outbox
                            .entry(owner.clone())
                            .and_modify(|h| {
                                let _ = h.insert(key.clone(), offset);
                            })
                            .or_insert(HashMap::from([(key, offset)]));
                    }
                }
                // check if we are done with all keys (we owned them all)
                if outbox.is_empty() {
                    vec![Outgoing {
                        dest: src,
                        body: Body::CommitOffsetsOk {
                            in_reply_to: msg_id,
                        },
                    }]
                } else {
                    // we need to keep track of the nodes updates
                    self.op_id += 1;
                    // we only need to track the responses from each node, they own their keys and
                    // will just respond when all keys have ran through committed
                    let _ = self.aggregators.insert(
                        self.op_id,
                        Aggregator::Commit {
                            client: ClientRequest { src, msg_id },
                            remaining: outbox.len(),
                        },
                    );
                    outbox
                        .into_iter()
                        .map(|(node, request)| {
                            self.msg_id += 1;
                            let _ = self.pending_ops.insert(
                                self.msg_id,
                                PendingOp::PeerCommitOffsets { op: self.op_id },
                            );
                            Outgoing {
                                dest: node,
                                body: Body::PeerCommitOffsets {
                                    msg_id: self.msg_id,
                                    offsets: request,
                                },
                            }
                        })
                        .collect()
                }
            }
            Body::PeerCommitOffsets { msg_id, offsets } => {
                // peer sent us some offsets to commit locally, so do that
                for (key, offset) in offsets {
                    self.committed
                        .entry(key)
                        .and_modify(|known_offset| *known_offset = offset.max(*known_offset))
                        .or_insert(offset);
                }
                vec![Outgoing {
                    dest: src,
                    body: Body::PeerCommitOffsetsOk {
                        in_reply_to: msg_id,
                    },
                }]
            }
            Body::PeerCommitOffsetsOk { in_reply_to } => {
                let Some(PendingOp::PeerCommitOffsets { op }) =
                    self.pending_ops.remove(&in_reply_to)
                else {
                    unreachable!("Invalid pending op from peer");
                };
                let op_complete = {
                    let Some(Aggregator::Commit {
                        client: _,
                        remaining,
                    }) = self.aggregators.get_mut(&op)
                    else {
                        unreachable!("Invalid aggregator for pending op");
                    };
                    *remaining -= 1;
                    *remaining == 0
                };
                if !op_complete {
                    // still waiting
                    return vec![];
                }
                // we're done, remove the aggregator and reply
                let Some(Aggregator::Commit {
                    client,
                    remaining: _,
                }) = self.aggregators.remove(&op)
                else {
                    unreachable!("Invalid aggregator for finished op");
                };
                vec![Outgoing {
                    dest: client.src,
                    body: Body::CommitOffsetsOk {
                        in_reply_to: client.msg_id,
                    },
                }]
            }
            Body::PeerListCommittedOffsets { msg_id, keys } => {
                // peer needs committed offsets from us for these keys, so we build it
                let mut msgs = HashMap::new();
                for key in keys {
                    if let Some(offset) = self.committed.get(&key) {
                        msgs.insert(key, *offset);
                    }
                }
                vec![Outgoing {
                    dest: src,
                    body: Body::PeerListCommittedOffsetsOk {
                        in_reply_to: msg_id,
                        offsets: msgs,
                    },
                }]
            }
            Body::PeerListCommittedOffsetsOk {
                in_reply_to,
                offsets,
            } => {
                let Some(PendingOp::PeerListCommittedOffsets { op }) =
                    self.pending_ops.remove(&in_reply_to)
                else {
                    unreachable!("Untracked operation from peer");
                };
                let op_complete = {
                    let Some(Aggregator::List {
                        client: _,
                        offsets: agg_offsets,
                        remaining,
                    }) = self.aggregators.get_mut(&op)
                    else {
                        unreachable!("Invalid aggregator");
                    };
                    agg_offsets.extend(offsets);
                    *remaining -= 1;
                    *remaining == 0
                };
                if !op_complete {
                    return vec![];
                }
                // done with the operation
                let Some(Aggregator::List {
                    client,
                    offsets,
                    remaining: _,
                }) = self.aggregators.remove(&op)
                else {
                    unreachable!("Invalid aggregator");
                };
                vec![Outgoing {
                    dest: client.src,
                    body: Body::ListCommittedOffsetsOk {
                        in_reply_to: client.msg_id,
                        offsets,
                    },
                }]
            }
            Body::ListCommittedOffsets { msg_id, keys } => {
                // for us to send back to the client or store in the aggregator
                let mut msgs: HashMap<String, usize> = HashMap::new();
                let mut outbox: HashMap<String, Vec<String>> = HashMap::new();
                for key in keys {
                    let owner = self.key_owner(&key);
                    if *owner == self.node_id {
                        // we own this key, so we can get the offset
                        if let Some(offset) = self.committed.get(&key) {
                            msgs.insert(key, *offset);
                        }
                    } else {
                        // the other node needs to handle this key
                        outbox
                            .entry(owner.clone())
                            .and_modify(|v| v.push(key.clone()))
                            .or_insert(vec![key]);
                    }
                }
                if outbox.is_empty() {
                    // we handled all of these keys, so respond to client
                    vec![Outgoing {
                        dest: src,
                        body: Body::ListCommittedOffsetsOk {
                            in_reply_to: msg_id,
                            offsets: msgs,
                        },
                    }]
                } else {
                    // need to make an aggregator and send out to the other nodes
                    self.op_id += 1;
                    let _ = self.aggregators.insert(
                        self.op_id,
                        Aggregator::List {
                            client: ClientRequest { src, msg_id },
                            offsets: msgs,
                            remaining: outbox.len(),
                        },
                    );
                    outbox
                        .into_iter()
                        .map(|(node, keys)| {
                            self.msg_id += 1;
                            let _ = self.pending_ops.insert(
                                self.msg_id,
                                PendingOp::PeerListCommittedOffsets { op: self.op_id },
                            );
                            Outgoing {
                                dest: node,
                                body: Body::PeerListCommittedOffsets {
                                    msg_id: self.msg_id,
                                    keys,
                                },
                            }
                        })
                        .collect()
                }
            }
            Body::SendOk { .. }
            | Body::PollOk { .. }
            | Body::CommitOffsetsOk { .. }
            | Body::ListCommittedOffsetsOk { .. } => {
                vec![]
            }
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    runtime_maelstrom::run::<KafkaNode>().await
}
