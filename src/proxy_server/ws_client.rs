use crate::{
    cache::tools::Cache,
    protocol::{Peer, ctl},
};
use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::watch;
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};
use uuid::Uuid;

#[derive(Clone)]
pub struct Link {
    pub tools: watch::Sender<Vec<Value>>,
    peer: watch::Sender<Option<Peer>>,
    name: Arc<Mutex<Option<String>>>,
}

impl Link {
    pub fn new(cache: &Cache) -> Self {
        let (tools, _) = watch::channel(cache.get());
        let (peer, _) = watch::channel(None);
        Self {
            tools,
            peer,
            name: Arc::default(),
        }
    }

    pub fn nam(&self, name: &str) {
        let mut current = self.name.lock().unwrap();
        *current = Some(name.to_owned());
        if let Some(peer) = self.peer.borrow().as_ref() {
            peer.put(ctl("client_connected", json!({"name":name})));
        }
    }

    pub async fn get(&self) -> Result<Peer> {
        let mut peer = self.peer.subscribe();
        let result = tokio::time::timeout(Duration::from_secs(3), peer.wait_for(Option::is_some))
            .await
            .context("Could not reach the Studio MCP host")??;
        result.clone().context("Studio MCP host disconnected")
    }

    pub async fn run(self, port: u16, token: Arc<str>, reannounce: bool, verbose: bool) {
        let id = Uuid::new_v4().to_string();
        let mut first = true;
        loop {
            match self.con(port, &token, &id, first || reannounce).await {
                Ok(()) => first = false,
                Err(error) if verbose => eprintln!("Studio proxy connection: {error}"),
                Err(_) => {}
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    async fn con(&self, port: u16, token: &str, id: &str, announce: bool) -> Result<()> {
        let mut request = format!("ws://127.0.0.1:{port}/proxy").into_client_request()?;
        request
            .headers_mut()
            .insert("Authorization", token.parse()?);
        let (socket, _) =
            tokio::time::timeout(Duration::from_secs(3), connect_async(request)).await??;
        let (mut output, mut input) = socket.split();
        let (peer, mut outgoing) = Peer::new();
        peer.put(ctl("proxy_hello", json!({"id":id})));
        {
            let name = self.name.lock().unwrap();
            if announce && let Some(name) = name.as_ref() {
                peer.put(ctl("client_connected", json!({"name":name})));
            }
            self.peer.send_replace(Some(peer.clone()));
        }
        tokio::select! {
            _ = async {
                while let Some(Ok(message)) = input.next().await {
                    let Message::Text(text) = message else { continue; };
                    let Ok(value) = serde_json::from_str::<Value>(&text) else { continue; };
                    if value["control_type"] == "tools_updated" {
                        if let Some(catalog) = value["tools"].as_array() {
                            self.tools.send_if_modified(|tools| {
                                if tools == catalog { return false; }
                                tools.clone_from(catalog);
                                true
                            });
                        }
                    } else {
                        peer.rec(value);
                    }
                }
            } => {}
            _ = async {
                while let Some(value) = outgoing.recv().await {
                    if output.send(Message::Text(value.to_string().into())).await.is_err() { break; }
                }
            } => {}
        }
        peer.end();
        self.peer.send_replace(None);
        self.tools.send_if_modified(|tools| {
            if tools.is_empty() {
                return false;
            }
            tools.clear();
            true
        });
        Ok(())
    }
}
