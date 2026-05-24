use serde::{Deserialize, Serialize};

use std::collections::{HashMap, HashSet};

use runtime_maelstrom::{Node, Outgoing};

/// The Body of messages that are sent for this challenge. broadcast, read, and topology are
/// defined by the challenge as RPC messages that clients / maelstrom can send to this node.
/// Additional message bodies are custom defined for intra-node communication.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Body {
    /// The broadcast message sent from a client to have a value replicated throughout the cluster.
    Broadcast { msg_id: usize, message: usize },
    /// A response to the broadcast message as acknowledgement.
    BroadcastOk { in_reply_to: usize },
    /// The read message sent from a client to return all values that it has seen.
    Read { msg_id: usize },
    /// A response to the read RPC that returns all values the node has seen.
    ReadOk {
        in_reply_to: usize,
        messages: Vec<usize>,
    },
    /// A message sent from maelstrom to allow a node to learn the topology of the network's nodes.
    /// It is not required to use this information but it needs to be responded to with a
    /// topology_ok message.
    Topology {
        msg_id: usize,
        topology: HashMap<String, Vec<String>>,
    },
    /// A response to the topology message acknowledging receipt.
    TopologyOk { in_reply_to: usize },
    /// A message to propagate learned values to other nodes. In 3b, this doesn't require an ACK
    /// because there are no faults in the network.
    Propagate { msg_id: usize, messages: Vec<usize> },
    /// A message to ACK a propagate message so that the node that originated a Propagate can mark
    /// the values as received by this node.
    PropagateOk { in_reply_to: usize },
}

struct SentRecord {
    /// The msg_id of the Propagate message sent.
    msg_id: usize,

    /// The values sent in that message that are to be ACK'ed upon reply.
    messages: Vec<usize>,
}

/// A struct capable of performing gossip to spread values throughout a cluster of nodes.
struct BroadcastNode {
    /// This node's ID
    node_id: String,

    /// Our grid 'neighbors' that we will send our messages to and receive from. We don't care
    /// about EVERY node in the initial list, just the ones we are supposed to exchange messages
    /// between.
    neighbors: Vec<String>,

    /// Monotonically increasing counter for message IDs
    msg_id: usize,

    /// The set of values we will store to be able to respond to Read RPCs from clients.
    set: HashSet<usize>,

    /// The set of un-ACKed values from peers.
    unacked: HashMap<String, HashSet<usize>>,

    /// A record of the last Propagate Message sent to each peer.
    sent: HashMap<String, SentRecord>,
}

impl Node for BroadcastNode {
    type Body = Body;

    fn new(node_id: String, mut node_ids: Vec<String>) -> Self {
        // compute our grid neighbors
        node_ids.sort();
        // SAFETY: we will panic if for some reason we can't find our own ID; this
        // is reasonable behavior for us to kill the node / test if there is an error in the
        // Maelstrom protocol
        let node_index = node_ids.iter().position(|id| *id == node_id).unwrap();
        let n = node_ids.len();
        let w = (n as f64).sqrt().ceil() as usize;
        let row = node_index / w;
        let col = node_index % w;
        let row_range = (row * w)..=(row * w + w - 1);
        let mut row_neighbors: Vec<usize> = row_range
            .into_iter()
            .filter(|x| *x != node_index && *x < n)
            .collect();
        let col_neighbors: Vec<usize> =
            (col..n).step_by(w).filter(|id| *id != node_index).collect();
        row_neighbors.extend(col_neighbors);
        let neighbors: Vec<String> = row_neighbors
            .iter()
            .map(|idx| node_ids[*idx].clone())
            .collect();
        let unacked = HashMap::from_iter(neighbors.iter().map(|n| (n.clone(), HashSet::new())));
        Self {
            node_id,
            neighbors,
            msg_id: 0,
            set: HashSet::new(),
            unacked,
            sent: HashMap::new(),
        }
    }

    fn handle(&mut self, src: String, body: Self::Body) -> Vec<Outgoing<Self::Body>> {
        match body {
            Body::Broadcast { msg_id, message } => {
                // new value to add to our set and send to others
                // to guard against client retries, we only send the value to other clients if this
                // is a new value we haven't seen
                if self.set.insert(message) {
                    // time to propagate to other nodes
                    // add the value to unacked for each peer
                    for n in &self.neighbors {
                        if let Some(unacked_set) = self.unacked.get_mut(n) {
                            unacked_set.insert(message);
                        }
                    }
                }
                vec![Outgoing {
                    dest: src,
                    body: Body::BroadcastOk {
                        in_reply_to: msg_id,
                    },
                }]
            }
            Body::Propagate { msg_id, messages } => {
                // for every novel value in messages, we will forward to our neighbors (excluding
                // the src of this message, who would already have it)
                for v in messages {
                    if self.set.insert(v) {
                        for n in self.neighbors.iter().filter(|node_id| **node_id != src) {
                            if let Some(unacked_set) = self.unacked.get_mut(n) {
                                unacked_set.insert(v);
                            }
                        }
                    }
                }
                vec![Outgoing {
                    dest: src,
                    body: Body::PropagateOk {
                        in_reply_to: msg_id,
                    },
                }]
            }
            Body::PropagateOk { in_reply_to } => {
                // check if we are tracking the peer to ACK a message
                if let Some(record) = self.sent.get(&src) {
                    // if we have a SentRecord, we can clear out unacked for src if we are tracking
                    // that message
                    if record.msg_id == in_reply_to {
                        // clear out src's unacked (we bail if for some reason the src isn't keyed
                        // in unack)
                        let Some(peer_unacked) = self.unacked.get_mut(&src) else {
                            return vec![];
                        };
                        for v in &record.messages {
                            peer_unacked.remove(v);
                        }
                        self.sent.remove(&src);
                    }
                }
                // No messages are sent (no re-prop) from this, so we're done
                vec![]
            }
            Body::Read { msg_id } => {
                // return back our value set
                let messages: Vec<usize> = self.set.iter().copied().collect();
                vec![Outgoing {
                    dest: src,
                    body: Body::ReadOk {
                        in_reply_to: msg_id,
                        messages,
                    },
                }]
            }
            Body::Topology { msg_id, .. } => {
                // at this point (and likely even later) we don't care about the topology provided,
                // so we'll just respond with OK
                vec![Outgoing {
                    dest: src,
                    body: Body::TopologyOk {
                        in_reply_to: msg_id,
                    },
                }]
            }
            Body::BroadcastOk { .. } | Body::ReadOk { .. } | Body::TopologyOk { .. } => {
                eprintln!("Unexpected ACK message received by node");
                vec![]
            }
        }
    }

    fn tick_interval() -> std::time::Duration {
        std::time::Duration::from_millis(100)
    }

    fn tick(&mut self) -> Vec<Outgoing<Self::Body>> {
        // on ticks, we will check if any of the peers have unacked values and send those to peers
        // if they do
        let mut messages = Vec::with_capacity(self.neighbors.len());
        for (peer, unacked) in &self.unacked {
            if unacked.is_empty() {
                continue;
            }
            // we need to create a Message to send to this peer and store it in sent
            self.msg_id += 1;
            let values: Vec<usize> = unacked.iter().copied().collect();
            messages.push(Outgoing {
                dest: peer.clone(),
                body: Body::Propagate {
                    msg_id: self.msg_id,
                    messages: values.clone(),
                },
            });
            self.sent
                .entry(peer.clone())
                .and_modify(|record| {
                    record.msg_id = self.msg_id;
                    record.messages = values.clone();
                })
                .or_insert(SentRecord {
                    msg_id: self.msg_id,
                    messages: values,
                });
        }
        messages
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    runtime_maelstrom::run::<BroadcastNode>().await
}
