use std::{fmt::Debug, io::Error};

use serde::{de::DeserializeOwned, Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufWriter, Stdout};

/// A simple struct to communicate an outgoing Body from a Node.
pub struct Outgoing<B> {
    pub dest: String,

    pub body: B,
}

/// A challenge node definition. Any type that implements this trait will implement its own logic
/// and types to participate in the protocol.
pub trait Node {
    type Body: Debug + Serialize + DeserializeOwned;

    fn new(node_id: String, node_ids: Vec<String>) -> Self;

    fn handle(&mut self, src: String, body: Self::Body) -> Vec<Outgoing<Self::Body>>;

    // Optional methods for tick intervals
    fn tick(&mut self) -> Vec<Outgoing<Self::Body>> {
        vec![]
    }

    fn tick_interval() -> std::time::Duration {
        std::time::Duration::from_secs(3600)
    }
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

/// Write a provided slice with a newline appended to Stdout and flush it.
async fn write_line(w: &mut BufWriter<Stdout>, buf: &[u8]) -> std::io::Result<()> {
    w.write_all(buf).await?;
    w.write_u8(b'\n').await
}

/// The function to actually run the Maelstrom protocol. This is the I/O event loop that handles
/// I/O and will call Node::handle() upon each received message. Users of the library should just
/// use #[tokio::main(flavor = "current_thread")] as the macro on main() since there is no
/// requirement for a multi-threaded runtime.
pub async fn run<N: Node>() -> std::io::Result<()> {
    let mut reader = tokio::io::BufReader::new(tokio::io::stdin());
    let mut writer = tokio::io::BufWriter::new(tokio::io::stdout());

    // read the init message from Maelstrom
    let mut init_buf = String::new();
    reader.read_line(&mut init_buf).await?;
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
    let serialized = serde_json::to_vec(&init_ok)
        .map_err(|e| Error::other(format!("Unable to serialize init ok message ({e})")))?;
    write_line(&mut writer, &serialized).await?;
    writer.flush().await?;

    // Create the new node
    let mut tick_interval = tokio::time::interval(N::tick_interval());
    let mut lines = reader.lines();

    let mut node = N::new(node_id.clone(), node_ids);

    // Begin the handler loop where we receive messages and have the node handle it
    loop {
        let responses = tokio::select! {
            line = lines.next_line() => {
                let Some(line) = line.map_err(|e| Error::other(format!("Error reading from stdin: {e}")))? else {
                    break; // stdin closed, we're done
                };
                let Ok(msg): serde_json::Result<Message<N::Body>> = serde_json::from_str(&line) else {
                    eprintln!("Deserialization error for string: {line}");
                    continue;
                };

                node.handle(msg.src, msg.body)
            },
            _ = tick_interval.tick() => {
                node.tick()
            },
        };

        for outgoing in responses {
            let reply = Message {
                src: node_id.clone(),
                dest: outgoing.dest,
                body: outgoing.body,
            };
            let serialized = serde_json::to_vec(&reply)
                .map_err(|e| Error::other(format!("Unable to serialize reply: {e}")))?;
            write_line(&mut writer, &serialized).await?;
        }
        writer.flush().await?;
    }

    Ok(())
}
