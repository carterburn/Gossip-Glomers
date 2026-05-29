use serde::{Deserialize, Serialize};

use std::collections::{HashMap, HashSet};

use runtime_maelstrom::{Node, Outgoing};

/// The Body of messages that are sent for this challenge. This type defines the RPC's the node
/// must respond to as well as the service (seq-kv) Body types.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Body {}

/// A helper struct to make a client ID into a unique number to avoid excessive clones of a String.
/// This is guaranteed based on the protocol that defines clients beginning with 'c'.
#[derive(Debug, Copy, Clone, Hash)]
struct ClientId(usize);

impl ClientId {
    fn new(s: &str) -> Self {
        Self(s.chars().map(|c| c as u8 as usize).sum::<usize>())
    }

    fn as_string(&self) -> String {
        let numeral = self.0 - 'c' as usize;
        format!("c{}", numeral)
    }
}

/// A unique identifier for each client request combing the client's ID and the specific message
/// ID.
#[derive(Debug, Hash)]
struct ClientTuple {
    /// The ID that we are tracking
    src: ClientId,

    /// The msg_id for the client's request
    tick: usize,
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
    /// The locally computed total for this node
    local_total: usize,

    /// The confirmed total we have published to the seq-kv
    confirmed: usize,

    /// Tracking of client read requests and if we have computed the response. We do not have
    /// guarantees that we will respond to all client read requests. We just guarantee that
    /// _eventually_ we will be able to and will have the correct value.
    read_ops: HashMap<ClientTuple, ReadRequestStats>,

    /// Mapping of various seq-kv msg_ids to a specific client read request in read_ops.
    /// Maps msg_id -> ClientTuple
    seq_requests: HashMap<usize, ClientTuple>,

    /// Tracking of client add requests and if we have completed the response to the client. This
    /// map will be drained when we have confirmed seq-kv has completed our publication.
    /// Maps ClientTuple -> desired total (in memory total computed at add time)
    pending_adds: HashMap<ClientTuple, usize>,

    /// Writes to the seq-kv that are in flight and not yet confirmed.
    /// Maps write msg_id -> value that was written
    writes_inflight: HashMap<usize, usize>,
}

impl Node for GCounterNode {
    type Body = Body;

    fn new(node_id: String, mut node_ids: Vec<String>) -> Self {
        Self {
            local_total: 0,
            confirmed: 0,
            read_ops: HashMap::new(),
            seq_requests: HashMap::new(),
            pending_adds: HashMap::new(),
            writes_inflight: HashMap::new(),
        }
    }

    fn handle(&mut self, src: String, body: Self::Body) -> Vec<Outgoing<Self::Body>> {
        match body {}
    }

    fn tick_interval() -> std::time::Duration {
        std::time::Duration::from_millis(100)
    }

    fn tick(&mut self) -> Vec<Outgoing<Self::Body>> {}
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    runtime_maelstrom::run::<GCounterNode>().await
}
