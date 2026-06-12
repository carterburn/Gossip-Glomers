use std::collections::HashMap;

use runtime_maelstrom::{Node, Outgoing};
use serde::{Deserialize, Serialize};

/// An entry in the Txn list. This has to be an untagged enum to allow for the multi-typed list.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
enum TxnEntry {
    Entry(String, usize, Option<usize>),
}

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

    /// The key value store we expose
    store: HashMap<usize, usize>,
}

impl Node for TxnNode {
    type Body = Body;

    fn new(node_id: String, node_ids: Vec<String>) -> Self {
        Self {
            node_id,
            node_ids,
            msg_id: 0,
            store: HashMap::new(),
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
                                *value = Some(*v);
                            }
                            // we don't have to branch an else here because reads already have
                            // value == None if the key doesn't exist and we checked
                        }
                    } else {
                        // write, add to scratch
                        let _ = scratch.insert(*key, value.unwrap());
                    }
                }
                self.store.extend(scratch);
                vec![Outgoing {
                    dest: src,
                    body: Body::TxnOk {
                        in_reply_to: msg_id,
                        txn,
                    },
                }]
            }
            Body::TxnOk { .. } => vec![],
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    runtime_maelstrom::run::<TxnNode>().await
}
