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

/// Simple struct for a client's request information
struct ClientRequest {
    /// The source address of the client
    src: String,
    /// The message ID the client sent (what we reply to)
    msg_id: usize,
}

enum PendingOp {
    SendReadHead {
        op: OpId,
        key: String,
        msg: usize,
    },
    SendCASOp {
        op: OpId,
        key: String,
        msg: usize,
        offset: usize,
    },
    SendWriteOp {
        op: OpId,
        offset: usize,
    },
    PollRead {
        op: OpId,
        key: String,
        offset: usize,
    },
    CommitOffsetsRead {
        op: OpId,
        key: String,
        offset: usize,
    },
    CommitOffsetsCAS {
        op: OpId,
        key: String,
        offset: usize,
    },
    ListCommittedOffsetsRead {
        op: OpId,
        key: String,
    },
}

enum Aggregator {
    Send {
        client: ClientRequest,
    },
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

    /// Pending operations with lin-kv
    pending_ops: HashMap<MsgId, PendingOp>,

    /// Aggregator for all RPC requests
    aggregators: HashMap<OpId, Aggregator>,
}

impl KafkaNode {
    const BATCH_SIZE: usize = 100;

    fn process_read_ok(&mut self, in_reply_to: MsgId, value: usize) -> Vec<Outgoing<Body>> {
        // look up and remove the pending op and determine what this Read was for
        let Some(pending_op) = self.pending_ops.remove(&in_reply_to) else {
            return vec![];
        };
        match pending_op {
            PendingOp::SendReadHead { op, key, msg } => {
                // we got back the most recent value of the head, as value, so now we send a
                // CAS operation to lin-kv
                self.msg_id += 1;
                // insert the new pending operation that will hold the key, msg, and requested
                // offset for the CAS response
                let out = vec![Outgoing {
                    dest: "lin-kv".to_string(),
                    body: Body::Cas {
                        msg_id: self.msg_id,
                        key: format!("head/{key}"),
                        from: value,
                        to: value + 1,
                        create_if_not_exists: Some(true),
                    },
                }];
                self.pending_ops.insert(
                    self.msg_id,
                    PendingOp::SendCASOp {
                        op,
                        key,
                        msg,
                        offset: value + 1,
                    },
                );
                // send message
                out
            }
            PendingOp::PollRead { op, key, offset } => {
                // successfully read 'log/key/offset', so add the value into the aggregator and
                // check if we have reached the max offsets (BATCH_SIZE) for this key, if so,
                // we can decrement remaining and check if the operation is complete
                let op_complete = {
                    let Some(Aggregator::Poll {
                        client: _,
                        offsets,
                        remaining,
                    }) = self.aggregators.get_mut(&op)
                    else {
                        return vec![];
                    };
                    let key_offsets = offsets
                        .entry(key.clone())
                        .and_modify(|key_offsets| key_offsets.push([offset, value]))
                        .or_insert(vec![[offset, value]]);
                    // check if we have more Poll's to send for this key
                    if key_offsets.len() != Self::BATCH_SIZE {
                        // we need to get the next offset
                        self.msg_id += 1;

                        let out = vec![Outgoing {
                            dest: "lin-kv".to_string(),
                            body: Body::Read {
                                msg_id: self.msg_id,
                                key: format!("log/{key}/{}", offset + 1),
                            },
                        }];
                        let _ = self.pending_ops.insert(
                            self.msg_id,
                            PendingOp::PollRead {
                                op,
                                key,
                                offset: offset + 1,
                            },
                        );
                        return out;
                    }

                    // otherwise, we are done with this key so we can decrement remaining
                    *remaining -= 1;
                    *remaining == 0
                };
                if op_complete {
                    let Some(Aggregator::Poll {
                        client,
                        offsets,
                        remaining: _,
                    }) = self.aggregators.remove(&op)
                    else {
                        unreachable!(
                            "aggregator must exist as Poll after decrementing remaining to 0"
                        );
                    };
                    vec![Outgoing {
                        dest: client.src,
                        body: Body::PollOk {
                            in_reply_to: client.msg_id,
                            msgs: offsets,
                        },
                    }]
                } else {
                    vec![]
                }
            }
            PendingOp::CommitOffsetsRead { op, key, offset } => {
                // one of the reads for commit offsets has come back (committed/key) and we
                // want to go to offset
                let op_complete = {
                    let Some(Aggregator::Commit {
                        client: _,
                        remaining,
                    }) = self.aggregators.get_mut(&op)
                    else {
                        return vec![];
                    };
                    if value >= offset {
                        *remaining -= 1;
                        *remaining == 0
                    } else {
                        self.msg_id += 1;

                        let out = vec![Outgoing {
                            dest: "lin-kv".to_string(),
                            body: Body::Cas {
                                msg_id: self.msg_id,
                                key: format!("committed/{key}"),
                                from: value,
                                to: offset,
                                create_if_not_exists: Some(true),
                            },
                        }];
                        let _ = self
                            .pending_ops
                            .insert(self.msg_id, PendingOp::CommitOffsetsCAS { op, key, offset });
                        return out;
                    }
                };
                if op_complete {
                    let Some(Aggregator::Commit {
                        client,
                        remaining: _,
                    }) = self.aggregators.remove(&op)
                    else {
                        unreachable!(
                            "aggregator must exist as Commit after decrementing remaining to 0"
                        );
                    };
                    vec![Outgoing {
                        dest: client.src,
                        body: Body::CommitOffsetsOk {
                            in_reply_to: client.msg_id,
                        },
                    }]
                } else {
                    vec![]
                }
            }
            PendingOp::ListCommittedOffsetsRead { op, key } => {
                let op_complete = {
                    let Some(Aggregator::List {
                        client: _,
                        offsets,
                        remaining,
                    }) = self.aggregators.get_mut(&op)
                    else {
                        return vec![];
                    };
                    // simple return value from our listing, just need to add the value to
                    // offsets and then decrement remaining
                    offsets
                        .entry(key)
                        .and_modify(|v| *v = value)
                        .or_insert(value);
                    *remaining -= 1;
                    *remaining == 0
                };
                if op_complete {
                    let Some(Aggregator::List {
                        client,
                        offsets,
                        remaining: _,
                    }) = self.aggregators.remove(&op)
                    else {
                        unreachable!(
                            "aggregator must exist as List after decrementing remaining to 0"
                        );
                    };
                    vec![Outgoing {
                        dest: client.src,
                        body: Body::ListCommittedOffsetsOk {
                            in_reply_to: client.msg_id,
                            offsets,
                        },
                    }]
                } else {
                    vec![]
                }
            }
            PendingOp::SendCASOp { .. }
            | PendingOp::SendWriteOp { .. }
            | PendingOp::CommitOffsetsCAS { .. } => vec![],
        }
    }

    fn process_write_ok(&mut self, in_reply_to: MsgId) -> Vec<Outgoing<Body>> {
        // we only have one Write operation (writing a value to the log, so we can short circuit
        // well here)
        let Some(PendingOp::SendWriteOp { op, offset }) = self.pending_ops.remove(&in_reply_to)
        else {
            return vec![];
        };
        // just need to remove the aggregator to get our client and we can respond send_ok
        let Some(Aggregator::Send { client }) = self.aggregators.remove(&op) else {
            unreachable!("no Aggregator for Send operation that has completed");
        };
        vec![Outgoing {
            dest: client.src,
            body: Body::SendOk {
                in_reply_to: client.msg_id,
                offset,
            },
        }]
    }

    fn process_cas_ok(&mut self, in_reply_to: MsgId) -> Vec<Outgoing<Body>> {
        // only two operations use CAS (Send and CommitOffsets)
        let Some(pending_op) = self.pending_ops.remove(&in_reply_to) else {
            return vec![];
        };
        match pending_op {
            PendingOp::SendCASOp {
                op,
                key,
                msg,
                offset,
            } => {
                // we don't care about the aggregator (it only stores our client and we aren't
                // sending responses at this point)
                // we successfully received a CAS on head/key at the stored offset, so now we just
                // store the msg in the log
                self.msg_id += 1;
                self.pending_ops
                    .insert(self.msg_id, PendingOp::SendWriteOp { op, offset });
                vec![Outgoing {
                    dest: "lin-kv".to_string(),
                    body: Body::Write {
                        msg_id: self.msg_id,
                        key: format!("log/{key}/{offset}"),
                        value: msg,
                    },
                }]
            }
            PendingOp::CommitOffsetsCAS {
                op,
                key: _,
                offset: _,
            } => {
                // we have committed the offset for key (at committed/key) so we just need to mark
                // it in the aggregator and *maybe* finish off this operation
                let op_complete = {
                    let Some(Aggregator::Commit {
                        client: _,
                        remaining,
                    }) = self.aggregators.get_mut(&op)
                    else {
                        return vec![];
                    };
                    *remaining -= 1;
                    *remaining == 0
                };
                if op_complete {
                    let Some(Aggregator::Commit {
                        client,
                        remaining: _,
                    }) = self.aggregators.remove(&op)
                    else {
                        unreachable!(
                            "aggregator must exist as Commit after decrementing remaining to 0"
                        );
                    };
                    vec![Outgoing {
                        dest: client.src,
                        body: Body::CommitOffsetsOk {
                            in_reply_to: client.msg_id,
                        },
                    }]
                } else {
                    vec![]
                }
            }
            _ => vec![],
        }
    }

    fn process_kv_error(
        &mut self,
        in_reply_to: MsgId,
        code: ErrorCode,
        _text: String,
    ) -> Vec<Outgoing<Body>> {
        let Some(pending_op) = self.pending_ops.remove(&in_reply_to) else {
            return vec![];
        };
        // only places we can get errors in the lin-kv is on Cas operations (SendCASOp and
        // CommitOffsetsCAS) and on Read (SendReadHead, PollRead, CommitOffsetsRead, ListCommittedOffsetsRead)
        match pending_op {
            PendingOp::SendCASOp {
                op,
                key,
                msg,
                offset: _,
            } => {
                // the only error we get here is PreconditionFailed because we always set
                // create_if_not_exists to true; any other error is impossible
                // so our offset didn't hit, so we just start over this key, msg and do a new read
                let lin_key = format!("head/{key}");
                self.msg_id += 1;
                let _ = self
                    .pending_ops
                    .insert(self.msg_id, PendingOp::SendReadHead { op, key, msg });
                vec![Outgoing {
                    dest: "lin-kv".to_string(),
                    body: Body::Read {
                        msg_id: self.msg_id,
                        key: lin_key,
                    },
                }]
            }
            PendingOp::CommitOffsetsCAS { op, key, offset } => {
                // same as SendCASOp, its only if our offset didn't work, so we start over for this
                // _specific_ key and offset
                self.msg_id += 1;
                let out = vec![Outgoing {
                    dest: "lin-kv".to_string(),
                    body: Body::Read {
                        msg_id: self.msg_id,
                        key: format!("committed/{key}"),
                    },
                }];
                self.pending_ops.insert(
                    self.msg_id,
                    PendingOp::CommitOffsetsRead { op, key, offset },
                );
                out
            }
            PendingOp::SendReadHead { op, key, msg } => {
                // we only process KeyDoesNotExist in this situation (the first Read of the log's
                // head)
                if code != ErrorCode::KeyDoesNotExist {
                    return vec![];
                }
                self.msg_id += 1;
                // insert the new pending operation that will hold the key, msg, and requested
                // offset for the CAS response
                let out = vec![Outgoing {
                    dest: "lin-kv".to_string(),
                    body: Body::Cas {
                        msg_id: self.msg_id,
                        key: format!("head/{key}"),
                        // from needs to use some sentinel value other than 0 to ensure that two
                        // nodes aren't simultaneously trying to update to get offset 0. because if
                        // we have one node succeed to get the 0 index and another node comes in
                        // with from == 0, then it will also get a success message and think it
                        // owns offset 0 when in fact the first client does
                        from: usize::MAX,
                        to: 0,
                        create_if_not_exists: Some(true),
                    },
                }];
                self.pending_ops.insert(
                    self.msg_id,
                    PendingOp::SendCASOp {
                        op,
                        key,
                        msg,
                        offset: 0,
                    },
                );
                // send message
                out
            }
            PendingOp::PollRead { op, key, offset } => {
                // if poll read returns key does not exist, that means we have exhausted the list
                // for the particular key, so we mark that key complete (we don't keep sending more
                // reads for this key)
                // the operation may be complete if there are no remaining PollRead ops out
                if code != ErrorCode::KeyDoesNotExist {
                    return vec![];
                }
                let op_complete = {
                    let Some(Aggregator::Poll {
                        client: _,
                        offsets: _,
                        remaining,
                    }) = self.aggregators.get_mut(&op)
                    else {
                        return vec![];
                    };
                    *remaining -= 1;
                    *remaining == 0
                };
                if !op_complete {
                    // op is still ongoing, so leave it be
                    return vec![];
                }
                // otherwise, we can respond to the client
                let Some(Aggregator::Poll {
                    client,
                    offsets,
                    remaining: _,
                }) = self.aggregators.remove(&op)
                else {
                    unreachable!("aggregator must exist as Poll after decrementing remaining to 0");
                };
                vec![Outgoing {
                    dest: client.src,
                    body: Body::PollOk {
                        in_reply_to: client.msg_id,
                        msgs: offsets,
                    },
                }]
            }
            PendingOp::CommitOffsetsRead { op, key, offset } => {
                // for this one, the key doesn't exist for the committed/key -> offset mapping, so
                // we can continue with the Cas
                if code != ErrorCode::KeyDoesNotExist {
                    return vec![];
                }
                self.msg_id += 1;
                let out = vec![Outgoing {
                    dest: "lin-kv".to_string(),
                    body: Body::Cas {
                        msg_id: self.msg_id,
                        key: format!("committed/{key}"),
                        from: 0,
                        to: offset,
                        create_if_not_exists: Some(true),
                    },
                }];
                let _ = self
                    .pending_ops
                    .insert(self.msg_id, PendingOp::CommitOffsetsCAS { op, key, offset });
                out
            }
            PendingOp::ListCommittedOffsetsRead { op, key: _ } => {
                // if the key doesn't exist, we are allowed to omit it from the response, so we can
                // just update the remaining on this and check if we're done
                if code != ErrorCode::KeyDoesNotExist {
                    return vec![];
                }
                let op_complete = {
                    let Some(Aggregator::List {
                        client: _,
                        offsets: _,
                        remaining,
                    }) = self.aggregators.get_mut(&op)
                    else {
                        return vec![];
                    };
                    *remaining -= 1;
                    *remaining == 0
                };
                if !op_complete {
                    return vec![];
                }
                // we can respond to the client with our results
                let Some(Aggregator::List {
                    client,
                    offsets,
                    remaining: _,
                }) = self.aggregators.remove(&op)
                else {
                    unreachable!("aggregator must exist as List after decrementing remaining to 0")
                };
                vec![Outgoing {
                    dest: client.src,
                    body: Body::ListCommittedOffsetsOk {
                        in_reply_to: client.msg_id,
                        offsets,
                    },
                }]
            }
            // no errors with write expected
            PendingOp::SendWriteOp { .. } => vec![],
        }
    }
}

impl Node for KafkaNode {
    type Body = Body;

    fn new(_node_id: String, _node_ids: Vec<String>) -> Self {
        Self {
            msg_id: 0,
            op_id: 0,
            pending_ops: HashMap::new(),
            aggregators: HashMap::new(),
        }
    }

    fn handle(&mut self, src: String, body: Self::Body) -> Vec<Outgoing<Self::Body>> {
        match body {
            Body::SendMsg { msg_id, key, msg } => {
                // prepare a Read request for the head offset of the key
                let lin_key = format!("head/{}", key);
                let agg = Aggregator::Send {
                    client: ClientRequest { src, msg_id },
                };
                self.op_id += 1;
                let _ = self.aggregators.insert(self.op_id, agg);

                let op = PendingOp::SendReadHead {
                    op: self.op_id,
                    key,
                    msg,
                };
                self.msg_id += 1;
                let _ = self.pending_ops.insert(self.msg_id, op);
                vec![Outgoing {
                    dest: "lin-kv".to_string(),
                    body: Body::Read {
                        msg_id: self.msg_id,
                        key: lin_key, // the actual key on lin-kv to set
                    },
                }]
            }
            Body::Poll { msg_id, offsets } => {
                let aggregator = Aggregator::Poll {
                    client: ClientRequest { src, msg_id },
                    offsets: HashMap::new(),
                    remaining: offsets.len(),
                };
                self.op_id += 1;
                let _ = self.aggregators.insert(self.op_id, aggregator);
                // construct the messages and put each one in pending_ops
                // of note, we just start at the first provided offset and will continue reading
                // based on the response here
                let mut msgs = Vec::new();
                for (key, offset) in offsets {
                    self.msg_id += 1;
                    msgs.push(Outgoing {
                        dest: "lin-kv".to_string(),
                        body: Body::Read {
                            msg_id: self.msg_id,
                            key: format!("log/{key}/{offset}"),
                        },
                    });
                    self.pending_ops.insert(
                        self.msg_id,
                        PendingOp::PollRead {
                            op: self.op_id,
                            key,
                            offset,
                        },
                    );
                }
                msgs
            }
            Body::CommitOffsets { msg_id, offsets } => {
                let aggregator = Aggregator::Commit {
                    client: ClientRequest { src, msg_id },
                    remaining: offsets.len(),
                };
                self.op_id += 1;
                let _ = self.aggregators.insert(self.op_id, aggregator);

                // construct the first Read of the commit index for the keys provided
                let mut msgs = Vec::new();
                for (key, offset) in offsets {
                    self.msg_id += 1;
                    msgs.push(Outgoing {
                        dest: "lin-kv".to_string(),
                        body: Body::Read {
                            msg_id: self.msg_id,
                            key: format!("committed/{key}"),
                        },
                    });
                    self.pending_ops.insert(
                        self.msg_id,
                        PendingOp::CommitOffsetsRead {
                            op: self.op_id,
                            key,
                            offset,
                        },
                    );
                }
                msgs
            }
            Body::ListCommittedOffsets { msg_id, keys } => {
                let aggregator = Aggregator::List {
                    client: ClientRequest { src, msg_id },
                    offsets: HashMap::new(),
                    remaining: keys.len(),
                };
                self.op_id += 1;
                let _ = self.aggregators.insert(self.op_id, aggregator);

                let mut msgs = Vec::new();
                for key in keys {
                    self.msg_id += 1;
                    msgs.push(Outgoing {
                        dest: "lin-kv".to_string(),
                        body: Body::Read {
                            msg_id: self.msg_id,
                            key: format!("committed/{key}"),
                        },
                    });
                    self.pending_ops.insert(
                        self.msg_id,
                        PendingOp::ListCommittedOffsetsRead {
                            op: self.op_id,
                            key,
                        },
                    );
                }
                msgs
            }
            // need to now handle the different responses from lin-kv; really probably best to just
            // have them all read from pending_ops and call a function for each pending op type to
            // make those correct decisions
            Body::ReadOk { in_reply_to, value } => self.process_read_ok(in_reply_to, value),
            Body::CasOk { in_reply_to } => self.process_cas_ok(in_reply_to),
            Body::WriteOk { in_reply_to } => self.process_write_ok(in_reply_to),
            Body::Error {
                in_reply_to,
                code,
                text,
            } => self.process_kv_error(in_reply_to, code, text),
            Body::SendOk { .. }
            | Body::PollOk { .. }
            | Body::CommitOffsetsOk { .. }
            | Body::ListCommittedOffsetsOk { .. }
            | Body::Read { .. }
            | Body::Write { .. }
            | Body::Cas { .. } => {
                vec![]
            }
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    runtime_maelstrom::run::<KafkaNode>().await
}
