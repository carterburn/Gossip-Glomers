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

    /// Peer nodes within the cluster NOT including ourselves (there is never a reason to keep
    /// ourself in this list).
    nodes: Vec<String>,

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

    fn new(node_id: String, node_ids: Vec<String>) -> Self {
        let nodes: Vec<_> = node_ids
            .iter()
            .filter(|n_id| **n_id != node_id)
            .cloned()
            .collect();
        let unacked = HashMap::from_iter(nodes.iter().map(|n| (n.clone(), HashSet::new())));
        Self {
            node_id,
            nodes,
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
                    for n in &self.nodes {
                        if let Some(unacked_set) = self.unacked.get_mut(n) {
                            unacked_set.insert(message);
                        }
                    }
                    // NOTE: we could eagerly send here or just wait at most 100 ms for
                    // the next tick to do it; chose to wait until tick
                }
                vec![Outgoing {
                    dest: src,
                    body: Body::BroadcastOk {
                        in_reply_to: msg_id,
                    },
                }]
            }
            Body::Propagate { msg_id, messages } => {
                // for every value in messages, add to our set and reply that we received this
                // message
                self.set.extend(messages);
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
        let mut messages = Vec::with_capacity(self.nodes.len());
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
