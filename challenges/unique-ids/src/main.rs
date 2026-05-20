use runtime_maelstrom::{Node, Outgoing};
use serde::{Deserialize, Serialize};

/// The Body for the generate RPC. A node makes a simple generate request (with no arguments) and
/// we will respond with a globally unique ID for that request across all nodes in the cluster.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Body {
    Generate {
        msg_id: usize,
    },

    GenerateOk {
        id: String,
        msg_id: usize,
        in_reply_to: usize,
    },
}

/// A simple node capable of generating globally unique IDs across the cluster. Each node knows its
/// own node ID and will maintain a counter for this node's specific msg_id's for Message's it
/// generates. If the msg_id generation per message within a node is guaranteed to be unique (for
/// example, by just monotonically increasing with each input Message) and the node's ID as
/// identified by Maelstrom in the initialization of the cluster is unique across all nodes,
/// then the two together form a globally unique ID (unique within the node for msg_id, unique
/// within the cluster for node_id). The IDs will thus be of the form "<node_id>-<msg_id>".
struct UniqueIdNode {
    /// This node's unique ID within the cluster
    node_id: String,

    /// This is the msg_id used in the body of the response and will also serve as a second portion
    /// of the globally unique ID across the cluster when paired with the node's unique ID.
    msg_id: usize,
}

impl Node for UniqueIdNode {
    type Body = Body;

    fn new(node_id: String, _node_ids: Vec<String>) -> Self {
        Self { node_id, msg_id: 0 }
    }

    fn handle(&mut self, src: String, body: Self::Body) -> Vec<Outgoing<Self::Body>> {
        match body {
            Body::Generate { msg_id } => {
                self.msg_id += 1;
                vec![Outgoing {
                    dest: src,
                    body: Body::GenerateOk {
                        id: format!("{}-{}", self.node_id, self.msg_id),
                        msg_id: self.msg_id,
                        in_reply_to: msg_id,
                    },
                }]
            }
            Body::GenerateOk { .. } => {
                eprintln!("Unexpected GenerateOk Message received by UniqueIdNode: {body:?}");
                vec![]
            }
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    runtime_maelstrom::run::<UniqueIdNode>().await
}
