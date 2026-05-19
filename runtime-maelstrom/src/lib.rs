use std::{
    fmt::Debug,
    io::{BufRead, Error, Write},
};

use serde::{de::DeserializeOwned, Deserialize, Serialize};

/// A challenge node definition. Any type that implements this trait will implement its own logic
/// and types to participate in the protocol.
pub trait Node {
    type Body: Debug + Serialize + DeserializeOwned;

    fn new(node_id: String, node_ids: Vec<String>) -> Self;

    fn handle(&mut self, src: String, body: Self::Body) -> Vec<(String, Self::Body)>;
}

/// The message envelope for the Maelstrom protocol.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Message<B> {
    src: String,
    dest: String,
    body: B,
}

/// The init message body that is only used one time at startup with the Maelstrom protocol.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum InitBody {
    Init {
        msg_id: usize,
        node_id: String,
        node_ids: Vec<String>,
    },
    InitOk {
        in_reply_to: usize,
    },
}

/// The function to actually run the Maelstrom protocol. This is the I/O event loop that handles
/// I/O and will call Node::handle() upon each received message.
pub fn run<N: Node>() -> std::io::Result<()> {
    let mut stdin = std::io::stdin().lock();

    // read the init message from Maelstrom
    let mut init_buf = String::new();
    stdin.read_line(&mut init_buf)?;
    let init_msg: Message<InitBody> = serde_json::from_str(&init_buf).map_err(|e| {
        Error::other(format!(
            "Error deserializing init message: {init_buf} ({e})"
        ))
    })?;

    let InitBody::Init {
        msg_id,
        node_id,
        node_ids,
    } = init_msg.body
    else {
        panic!("Did not receive Init message as first message: {init_buf}");
    };

    eprintln!("Received init message. Node: {node_id} with peers: {node_ids:?}");

    let init_ok = Message {
        src: node_id.clone(),
        dest: init_msg.src,
        body: InitBody::InitOk {
            in_reply_to: msg_id,
        },
    };
    println!(
        "{}",
        serde_json::to_string(&init_ok)
            .map_err(|e| Error::other(format!("Unable to serialize init ok message ({e})")))?
    );
    let _ = std::io::stdout().flush();

    // Create the new node
    let mut node = N::new(node_id.clone(), node_ids);

    // Begin the handler loop where we receive messages and have the node handle it
    for line in stdin.lines() {
        let line = line.map_err(|_| Error::other("Error reading from stdin"))?;

        let Ok(msg): serde_json::Result<Message<N::Body>> = serde_json::from_str(&line) else {
            eprintln!("Deserialization error for string: {line}");
            continue;
        };

        // get the responses from the node
        let responses = node.handle(msg.src, msg.body);

        // serialize each response to the respective node
        for (dest, body) in responses {
            let reply = Message {
                src: node_id.clone(),
                dest,
                body,
            };
            println!(
                "{}",
                serde_json::to_string(&reply).map_err(|e| Error::other(format!(
                    "Error serializing reply: {reply:?} ({e})"
                )))?
            );
            let _ = std::io::stdout().flush();
        }
    }

    Ok(())
}
