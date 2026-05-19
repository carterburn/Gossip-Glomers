use std::io::{BufRead, Write};

use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Message {
    src: String,
    dest: String,
    body: Body,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Body {
    Init {
        msg_id: usize,
        node_id: String,
        node_ids: Vec<String>,
    },
    InitOk {
        in_reply_to: usize,
    },
    Echo {
        msg_id: usize,
        echo: String,
    },
    EchoOk {
        msg_id: usize,
        in_reply_to: usize,
        echo: String,
    },
}

fn main() {
    let mut stdin = std::io::stdin().lock();
    // read init message
    let mut init_buf = String::new();
    stdin.read_line(&mut init_buf).unwrap();
    let init_msg: Message = serde_json::from_str(&init_buf).unwrap();
    let Message {
        src: init_src,
        dest: _,
        body:
            Body::Init {
                msg_id: init_msg_id,
                node_id,
                node_ids,
            },
    } = init_msg
    else {
        panic!("Didn't receive an init message first!");
    };
    eprintln!("Received init message. I am node {node_id} with neighbors: {node_ids:?}");

    let init_ok = Message {
        src: node_id.clone(),
        dest: init_src,
        body: Body::InitOk {
            in_reply_to: init_msg_id,
        },
    };
    println!("{}", serde_json::to_string(&init_ok).unwrap());
    let _ = std::io::stdout().flush();

    let mut next_id = 0;

    // now we start the loop to receive values
    for line in stdin.lines() {
        let line = line.unwrap();

        let Ok(msg): serde_json::Result<Message> = serde_json::from_str(&line) else {
            eprintln!("Deserialization error for message!");
            continue;
        };

        match msg.body {
            Body::Echo { msg_id, echo } => {
                // craft the message back
                next_id += 1;
                let echo_ok = Message {
                    src: node_id.clone(),
                    dest: msg.src,
                    body: Body::EchoOk {
                        msg_id: next_id,
                        in_reply_to: msg_id,
                        echo,
                    },
                };
                println!("{}", serde_json::to_string(&echo_ok).unwrap());
                let _ = std::io::stdout().flush();
            }
            Body::EchoOk { .. } | Body::Init { .. } | Body::InitOk { .. } => {
                // anything else received here is an error
                eprintln!("Unexpected message on stdin!");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_serialize() {
        let m = Message {
            src: "c1".to_string(),
            dest: "n1".to_string(),
            body: Body::Echo {
                msg_id: 1,
                echo: "Please echo 35".to_string(),
            },
        };
        assert_eq!(
            r#"{"src":"c1","dest":"n1","body":{"type":"echo","msg_id":1,"echo":"Please echo 35"}}"#,
            serde_json::to_string(&m).unwrap()
        );

        let r = Message {
            src: "n1".to_string(),
            dest: "c1".to_string(),
            body: Body::EchoOk {
                msg_id: 1,
                in_reply_to: 1,
                echo: "Please echo 35".to_string(),
            },
        };
        assert_eq!(
            r#"{"src":"n1","dest":"c1","body":{"type":"echo_ok","msg_id":1,"in_reply_to":1,"echo":"Please echo 35"}}"#,
            serde_json::to_string(&r).unwrap()
        );

        let i = Message {
            src: "c0".to_string(),
            dest: "n1".to_string(),
            body: Body::Init {
                msg_id: 1,
                node_id: "n3".to_string(),
                node_ids: vec!["n1".to_string(), "n2".to_string(), "n3".to_string()],
            },
        };
        assert_eq!(
            r#"{"src":"c0","dest":"n1","body":{"type":"init","msg_id":1,"node_id":"n3","node_ids":["n1","n2","n3"]}}"#,
            serde_json::to_string(&i).unwrap()
        );

        let ir = Message {
            src: "n1".to_string(),
            dest: "c0".to_string(),
            body: Body::InitOk { in_reply_to: 1 },
        };
        assert_eq!(
            r#"{"src":"n1","dest":"c0","body":{"type":"init_ok","in_reply_to":1}}"#,
            serde_json::to_string(&ir).unwrap()
        );
    }

    #[test]
    fn test_deserialize() {
        let s =
            r#"{"src":"c1","dest":"n1","body":{"type":"echo","msg_id":1,"echo":"Please echo 35"}}"#;
        let m = Message {
            src: "c1".to_string(),
            dest: "n1".to_string(),
            body: Body::Echo {
                msg_id: 1,
                echo: "Please echo 35".to_string(),
            },
        };
        assert_eq!(m, serde_json::from_str(s).unwrap());

        let s = r#"{"src":"n1","dest":"c1","body":{"type":"echo_ok","msg_id":1,"in_reply_to":1,"echo":"Please echo 35"}}"#;
        let r = Message {
            src: "n1".to_string(),
            dest: "c1".to_string(),
            body: Body::EchoOk {
                msg_id: 1,
                in_reply_to: 1,
                echo: "Please echo 35".to_string(),
            },
        };
        assert_eq!(r, serde_json::from_str(s).unwrap());

        let s = r#"{"src":"c0","dest":"n1","body":{"type":"init","msg_id":1,"node_id":"n3","node_ids":["n1","n2","n3"]}}"#;
        let i = Message {
            src: "c0".to_string(),
            dest: "n1".to_string(),
            body: Body::Init {
                msg_id: 1,
                node_id: "n3".to_string(),
                node_ids: vec!["n1".to_string(), "n2".to_string(), "n3".to_string()],
            },
        };
        assert_eq!(i, serde_json::from_str(s).unwrap());

        let s = r#"{"src":"n1","dest":"c0","body":{"type":"init_ok","in_reply_to":1}}"#;
        let ir = Message {
            src: "n1".to_string(),
            dest: "c0".to_string(),
            body: Body::InitOk { in_reply_to: 1 },
        };
        assert_eq!(ir, serde_json::from_str(s).unwrap());
    }
}
