use std::collections::HashMap;

use runtime_maelstrom::{Node, Outgoing};
use serde::{Deserialize, Serialize};

/// An entry in the Txn list. This has to be an untagged enum to allow for the multi-typed list.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
enum TxnEntry {
    Entry(String, usize, Option<usize>),
}

#[derive(Clone, Debug, PartialEq, PartialOrd, Serialize, Deserialize)]
struct Tag(usize, String);

/// The Body for the txn RPC. A node makes a simple txn request and we will process the
/// transaction.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Body {
    Txn {
        msg_id: usize,
        txn: Vec<TxnEntry>,
    },

    TxnOk {
        in_reply_to: usize,
        txn: Vec<TxnEntry>,
    },
    PeerTxn {
        msg_id: usize,
        values: Vec<(Tag, usize, usize)>,
    },
    PeerTxnOk {
        in_reply_to: usize,
        acked: Vec<Tag>,
    },
}

/// A node that supports totally-available Read Uncommitted transactions for a key-value store. All
/// writes are unique within the test (we will only ever see Write(k, v) one time) and each
/// challenge will either up the isolation level or it will include partitions. We have to be
/// available during partitions but still support RU / RC (HAL ceiling tells us we can do this
/// during a partition because we don't need global consensus in order to proceed.)
struct TxnNode {
    /// This node's unique ID within the cluster
    node_id: String,

    /// Other nodes in the cluster
    node_ids: Vec<String>,

    /// Increasing msg_id for messages
    msg_id: usize,

    /// The key value store we expose with tracked Tags on values for keys
    store: HashMap<usize, (Tag, usize)>,

    /// Values we have to send to a peer on the next tick (unacked values per peer)
    outbox: HashMap<String, Vec<(Tag, usize, usize)>>,

    /// Separate sequence number for Txn IDs
    seq: usize,
}

impl Node for TxnNode {
    type Body = Body;

    fn new(node_id: String, node_ids: Vec<String>) -> Self {
        let outbox = HashMap::from_iter(
            node_ids
                .iter()
                .filter(|n| **n != node_id)
                .map(|n| (n.clone(), vec![])),
        );

        Self {
            node_id,
            node_ids,
            msg_id: 0,
            store: HashMap::new(),
            outbox,
            seq: 0,
        }
    }

    fn handle(&mut self, src: String, body: Self::Body) -> Vec<Outgoing<Self::Body>> {
        match body {
            Body::Txn { msg_id, mut txn } => {
                let mut scratch: HashMap<usize, usize> = HashMap::new();
                for t in txn.iter_mut() {
                    let TxnEntry::Entry(op, key, value) = t;
                    if op.as_str() == "r" {
                        // read op, read from scartch first
                        if let Some(v) = scratch.get(key) {
                            *value = Some(*v);
                        } else {
                            // not in scratch we read from the store
                            if let Some(v) = self.store.get(key) {
                                *value = Some(v.1);
                            }
                            // we don't have to branch an else here because reads already have
                            // value == None if the key doesn't exist and we checked
                        }
                    } else {
                        // write, add to scratch
                        let _ = scratch.insert(*key, value.unwrap());
                    }
                }
                // with our new transaction processed, now we add to the local store if we have a
                // newer Tag than the current value in the store and then send to every peer's
                // outbox
                for (k, v) in scratch {
                    self.seq += 1;
                    let tag = Tag(self.seq, self.node_id.clone());
                    self.store
                        .entry(k)
                        .and_modify(|(store_tag, value)| {
                            if *store_tag < tag {
                                // we have a newer tag, so we update it
                                *store_tag = tag.clone();
                                *value = v;
                            }
                        })
                        .or_insert((tag.clone(), v));
                    // every node still needs to know about this value, so we still send it
                    for n in &self.node_ids {
                        self.outbox
                            .entry(n.clone())
                            .and_modify(|l| l.push((tag.clone(), k, v)));
                    }
                }

                vec![Outgoing {
                    dest: src,
                    body: Body::TxnOk {
                        in_reply_to: msg_id,
                        txn,
                    },
                }]
            }
            Body::PeerTxn { msg_id, values } => {
                // check if we should update our store with writes from this txn
                for (tag, key, value) in &values {
                    self.store
                        .entry(*key)
                        .and_modify(|(store_tag, store_value)| {
                            if *store_tag < *tag {
                                // apply this value to our store
                                *store_tag = tag.clone();
                                *store_value = *value;
                            }
                        })
                        // we are first learning of this key, so we insert it no matter what
                        .or_insert((tag.clone(), *value));
                }
                vec![Outgoing {
                    dest: src,
                    body: Body::PeerTxnOk {
                        in_reply_to: msg_id,
                        acked: values.into_iter().map(|(tag, _k, _v)| tag).collect(),
                    },
                }]
            }
            Body::PeerTxnOk {
                in_reply_to: _,
                acked,
            } => {
                let Some(pending_msgs) = self.outbox.get_mut(&src) else {
                    unreachable!("Unknown node when querying for pending nodes!");
                };

                for tag in acked {
                    let _ = pending_msgs
                        .extract_if(.., |x| x.0 == tag)
                        .collect::<Vec<_>>();
                }
                vec![]
            }
            Body::TxnOk { .. } => vec![],
        }
    }

    fn tick_interval() -> std::time::Duration {
        std::time::Duration::from_millis(240)
    }

    fn tick(&mut self) -> Vec<Outgoing<Self::Body>> {
        self.outbox
            .iter()
            .filter_map(|(peer, pending)| {
                if pending.is_empty() {
                    None
                } else {
                    self.msg_id += 1;
                    Some(Outgoing {
                        dest: peer.clone(),
                        body: Body::PeerTxn {
                            msg_id: self.msg_id,
                            values: pending.clone(),
                        },
                    })
                }
            })
            .collect()
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    runtime_maelstrom::run::<TxnNode>().await
}
