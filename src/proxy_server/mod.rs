pub mod handler;
pub mod ws_client;

use crate::{
    fflags_lib::registry::Flags,
    protocol::{ctl, rpc, uid},
    ws_server::state::{Hub, WAIT},
};
use anyhow::{Context, Result, bail};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::watch;
use ws_client::Link;

#[derive(Clone)]
pub enum Port {
    Local(Hub),
    Remote(Link),
}

#[derive(Clone)]
pub struct Bridge {
    pub port: Port,
    pub flags: Flags,
    name: Arc<Mutex<Option<String>>>,
}

impl Bridge {
    pub fn new(port: Port, flags: Flags) -> Self {
        Self {
            port,
            flags,
            name: Arc::default(),
        }
    }

    pub fn sub(&self) -> watch::Receiver<Vec<Value>> {
        match &self.port {
            Port::Local(hub) => hub.tools.subscribe(),
            Port::Remote(link) => link.tools.subscribe(),
        }
    }

    pub fn nam(&self, name: &str) {
        *self.name.lock().unwrap() = Some(name.to_owned());
        match &self.port {
            Port::Local(hub) => hub.ann(name),
            Port::Remote(link) => link.nam(name),
        }
    }

    pub async fn lst(&self) -> Result<Vec<Value>> {
        match &self.port {
            Port::Local(hub) => Ok(hub.lst()),
            Port::Remote(link) => {
                let id = uid("ctrl-list-studios");
                let reply = link
                    .get()
                    .await?
                    .ask(
                        ctl(
                            "list_studios",
                            json!({
                                "request_id":id
                            }),
                        ),
                        Duration::from_secs(5),
                    )
                    .await?;
                Ok(reply["studios"].as_array().cloned().unwrap_or_default())
            }
        }
    }

    pub async fn run(&self, name: &str, args: Value, mut meta: Value) -> Result<Value> {
        if !meta.is_object() {
            meta = json!({});
        }
        if let Some(client) = self.name.lock().unwrap().as_ref() {
            meta["client_name"] = json!(client);
        }
        let message = rpc(
            "tools/call",
            json!({
                "name":name, "arguments":args, "_meta":meta,
            }),
            Some(&uid(&format!("tool-{name}"))),
        );
        let reply = match &self.port {
            Port::Local(hub) => hub.fwd(message).await,
            Port::Remote(link) => link.get().await?.ask(message, WAIT).await?,
        };
        if let Some(error) = reply["error"]["message"].as_str() {
            bail!("{error}");
        }
        reply
            .get("result")
            .cloned()
            .context("Studio reply did not contain a result")
    }
}
