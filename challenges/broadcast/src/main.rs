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
    Propagate { message: usize },
}

/// A struct capable of performing gossip to spread values throughout a cluster of nodes.
struct BroadcastNode {
    node_id: String,

    nodes: Vec<String>,

    msg_id: usize,

    set: HashSet<usize>,
}

impl Node for BroadcastNode {
    type Body = Body;

    fn new(node_id: String, node_ids: Vec<String>) -> Self {
        Self {
            node_id,
            nodes: node_ids,
            msg_id: 0,
            set: HashSet::new(),
        }
    }

    fn handle(&mut self, src: String, body: Self::Body) -> Vec<Outgoing<Self::Body>> {
        match body {
            Body::Broadcast { msg_id, message } => {
                // new value to add to our set and send to others
                // at most we will have N - 1 messages (all nodes excluding self) and 1 for the
                // reply to the client
                let mut result = Vec::with_capacity(self.nodes.len());
                if self.set.insert(message) {
                    // unique value, so we'll propagate; no need to propagate values we already
                    // know about and that we have told others about
                    for node in self.nodes.iter().filter(|n_id| **n_id != self.node_id) {
                        result.push(Outgoing {
                            dest: node.clone(),
                            body: Body::Propagate { message },
                        });
                    }
                }
                result.push(Outgoing {
                    dest: src,
                    body: Body::BroadcastOk {
                        in_reply_to: msg_id,
                    },
                });
                result
            }
            Body::Propagate { message } => {
                // add this value to our set and move on
                self.set.insert(message);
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
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    runtime_maelstrom::run::<BroadcastNode>().await
}
