use anyhow::{Context, Result, bail};
use serde_json::{Map, Value, json};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

pub fn uid(prefix: &str) -> String {
    format!("{prefix}-{}", Uuid::new_v4())
}

pub fn rpc(method: &str, params: Value, id: Option<&str>) -> Value {
    let mut message = json!({ "type":"json_rpc", "jsonrpc":"2.0", "method":method });
    if !params.is_null() {
        message["params"] = params;
    }
    if let Some(id) = id {
        message["id"] = json!(id);
    }
    message
}

pub fn ctl(kind: &str, fields: Value) -> Value {
    let mut message = fields.as_object().cloned().unwrap_or_else(Map::new);
    message.insert("type".into(), json!("control"));
    message.insert("control_type".into(), json!(kind));
    Value::Object(message)
}

pub fn err(id: Value, code: i32, message: impl Into<String>) -> Value {
    json!({ "type":"json_rpc", "jsonrpc":"2.0", "id":id, "error":{ "code":code, "message":message.into() } })
}

pub fn txt(text: impl Into<String>, failed: bool) -> Value {
    json!({ "content":[{"type":"text", "text":text.into()}], "isError":failed })
}

struct Boxed {
    pending: HashMap<String, oneshot::Sender<Value>>,
    closed: bool,
}

#[derive(Clone)]
pub struct Peer {
    tx: mpsc::Sender<Value>,
    box_: Arc<Mutex<Boxed>>,
}

struct Req {
    peer: Peer,
    id: String,
}

impl Drop for Req {
    fn drop(&mut self) {
        self.peer.box_.lock().unwrap().pending.remove(&self.id);
    }
}

impl Peer {
    pub fn new() -> (Self, mpsc::Receiver<Value>) {
        let (tx, rx) = mpsc::channel(128);
        let box_ = Arc::new(Mutex::new(Boxed {
            pending: HashMap::new(),
            closed: false,
        }));
        (Self { tx, box_ }, rx)
    }

    pub fn put(&self, value: Value) {
        let _ = self.tx.try_send(value);
    }

    pub fn rec(&self, value: Value) -> bool {
        if value.get("method").is_some() {
            return false;
        }
        let Some(id) = value["id"]
            .as_str()
            .or_else(|| value["request_id"].as_str())
        else {
            return false;
        };
        let sender = self.box_.lock().unwrap().pending.remove(id);
        sender.is_some_and(|sender| sender.send(value).is_ok())
    }

    pub fn end(&self) {
        let mut state = self.box_.lock().unwrap();
        state.closed = true;
        state.pending.clear();
    }

    pub async fn ask(&self, value: Value, wait: Duration) -> Result<Value> {
        let id = value["id"]
            .as_str()
            .or_else(|| value["request_id"].as_str())
            .context("Missing wire request ID")?
            .to_owned();
        let (send, receive) = oneshot::channel();
        {
            let mut state = self.box_.lock().unwrap();
            if state.closed {
                bail!("Studio connection closed");
            }
            state.pending.insert(id.clone(), send);
        }
        let _request = Req {
            peer: self.clone(),
            id,
        };
        tokio::time::timeout(wait, async {
            self.tx
                .send(value)
                .await
                .context("Studio connection closed")?;
            receive.await.context("Studio connection closed")
        })
        .await
        .context("Studio request timed out")?
    }
}
