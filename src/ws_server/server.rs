use super::state::{Hub, Studio, WAIT};
use crate::{
    auth,
    protocol::{Peer, ctl, rpc, uid},
};
use anyhow::{Result, ensure};
use axum::{
    Json, Router,
    extract::{
        State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::sync::{mpsc, watch};
use uuid::Uuid;

pub fn app(hub: Hub) -> Router {
    Router::new()
        .route("/health", get(hlt))
        .route("/studio", get(stu))
        .route("/proxy", get(pxy))
        .route("/capture", post(cap))
        .with_state(hub)
}

async fn hlt(State(hub): State<Hub>) -> String {
    let rooms = hub.rooms.lock().unwrap();
    format!(
        "OK\nStudios: {}\nProxies: {}\nTools cached: {}\n",
        rooms.studios.len(),
        rooms.proxies + 1,
        hub.tools.borrow().len()
    )
}

fn chk(hub: &Hub, headers: &HeaderMap) -> bool {
    auth::eq(
        &hub.token,
        headers
            .get("Authorization")
            .and_then(|value| value.to_str().ok()),
    )
}

async fn cap(State(hub): State<Hub>, headers: HeaderMap, Json(record): Json<Value>) -> StatusCode {
    if !chk(&hub, &headers) {
        return StatusCode::UNAUTHORIZED;
    }
    hub.cap(record);
    StatusCode::NO_CONTENT
}

async fn stu(State(hub): State<Hub>, headers: HeaderMap, ws: WebSocketUpgrade) -> Response {
    if !chk(&hub, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    ws.max_message_size(16 * 1024 * 1024)
        .on_upgrade(move |socket| soc(hub, socket, true))
}

async fn pxy(State(hub): State<Hub>, headers: HeaderMap, ws: WebSocketUpgrade) -> Response {
    if !chk(&hub, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    ws.max_message_size(16 * 1024 * 1024)
        .on_upgrade(move |socket| soc(hub, socket, false))
}

async fn soc(hub: Hub, socket: WebSocket, studio: bool) {
    let (peer, mut outgoing) = Peer::new();
    let (mut sink, mut stream) = socket.split();
    let (incoming, receive) = mpsc::channel(128);
    let mut task = if studio {
        tokio::spawn(ses(hub.clone(), peer.clone(), receive))
    } else {
        tokio::spawn(prx(hub.clone(), peer.clone(), receive))
    };
    let finished = tokio::select! {
        _ = &mut task => true,
        _ = async {
            while let Some(Ok(message)) = stream.next().await {
                let Message::Text(text) = message else { continue };
                let Ok(value) = serde_json::from_str::<Value>(&text) else { continue };
                if !peer.rec(value.clone()) && incoming.try_send(value).is_err() { break; }
            }
        } => false,
        _ = async {
            while let Some(value) = outgoing.recv().await {
                if sink.send(Message::Text(value.to_string().into())).await.is_err() { break; }
            }
        } => false,
    };
    peer.end();
    drop(incoming);
    if !finished {
        let _ = task.await;
    }
}

async fn ini(peer: &Peer, generation: &str) -> Result<Value> {
    let reply = peer
        .ask(
            rpc(
                "initialize",
                json!({
                    "protocolVersion":"2024-11-05",
                    "capabilities":{"roots":{"listChanged":true}},
                    "clientInfo":{"name":"StudioMCP","version":"1.0.0"}
                }),
                Some(&format!("init-{generation}")),
            ),
            WAIT,
        )
        .await?;
    ensure!(
        reply["result"].is_object(),
        "Studio declined initialization"
    );
    peer.put(rpc("notifications/initialized", Value::Null, None));
    Ok(reply["result"].clone())
}

async fn cat(hub: &Hub, peer: &Peer, id: &str, generation: &str) -> Result<()> {
    let request = uid(&format!("init-tools-{id}"));
    let reply = peer
        .ask(rpc("tools/list", Value::Null, Some(&request)), WAIT)
        .await?;
    let Some(tools) = reply["result"]["tools"].as_array() else {
        anyhow::bail!("Studio did not return a tool catalog");
    };
    let mut rooms = hub.rooms.lock().unwrap();
    if let Some(studio) = rooms.studios.get_mut(id)
        && studio.generation == generation
    {
        studio.tools = tools
            .iter()
            .filter(|tool| tool["name"].is_string())
            .cloned()
            .collect();
        rooms.live_catalog = true;
        hub.syn(&rooms);
    }
    Ok(())
}

async fn ses(hub: Hub, peer: Peer, mut receive: mpsc::Receiver<Value>) {
    let generation = Uuid::new_v4().to_string();
    let hello = match ini(&peer, &generation).await {
        Ok(hello) => hello,
        Err(error) => {
            hub.log(&format!("Studio handshake failed: {error}"));
            return;
        }
    };
    let id = hello["_meta"]["studio_id"]
        .as_str()
        .unwrap_or(&generation)
        .to_owned();
    let name = hello["_meta"]["studio_name"]
        .as_str()
        .or_else(|| hello["studio_name"].as_str());
    hub.rooms.lock().unwrap().studios.insert(
        id.clone(),
        Studio {
            peer: peer.clone(),
            name: name.map(str::to_owned),
            generation: generation.clone(),
            tools: Vec::new(),
            capture: false,
        },
    );
    if let Err(error) = cat(&hub, &peer, &id, &generation).await {
        hub.log(&format!("Could not list Studio tools: {error}"));
    }
    while let Some(message) = receive.recv().await {
        let method = message["method"].as_str();
        if method == Some("notifications/tools/list_changed") {
            if let Err(error) = cat(&hub, &peer, &id, &generation).await {
                hub.log(&format!("Could not refresh Studio tools: {error}"));
            }
        } else if method == Some("ping") && !message["id"].is_null() {
            peer.put(json!({"type":"json_rpc", "jsonrpc":"2.0", "id":message["id"], "result":{}}));
        } else if let Some(studio) = hub.rooms.lock().unwrap().studios.get_mut(&id)
            && studio.generation == generation
        {
            if let Some(name) = message["params"]["studio_name"].as_str() {
                studio.name = Some(name.to_owned());
            }
            if method == Some("notifications/roblox/captureState") {
                studio.capture = message["params"]["enabled"].as_bool().unwrap_or(false);
            }
        }
    }
    let mut rooms = hub.rooms.lock().unwrap();
    if rooms
        .studios
        .get(&id)
        .is_some_and(|studio| studio.generation == generation)
    {
        rooms.studios.remove(&id);
        hub.syn(&rooms);
    }
}

fn upd(peer: &Peer, tools: &mut watch::Receiver<Vec<Value>>) {
    let tools = tools.borrow_and_update();
    peer.put(ctl("tools_updated", json!({ "tools": &*tools })));
}

async fn prx(hub: Hub, peer: Peer, mut receive: mpsc::Receiver<Value>) {
    hub.rooms.lock().unwrap().proxies += 1;
    let mut tools = hub.tools.subscribe();
    let permits = std::sync::Arc::new(tokio::sync::Semaphore::new(32));
    upd(&peer, &mut tools);
    loop {
        tokio::select! {
            changed = tools.changed() => {
                if changed.is_err() { break; }
                upd(&peer, &mut tools);
            }
            message = receive.recv() => {
                let Some(message) = message else { break };
                match message["control_type"].as_str() {
                    Some("list_studios") => peer.put(ctl("list_studios_response", json!({
                        "request_id":message["request_id"], "studios":hub.lst()
                    }))),
                    Some("ping") => peer.put(ctl("pong", json!({"request_id":message["request_id"]}))),
                    Some("client_connected") => {
                        if let Some(name) = message["name"].as_str() { hub.ann(name); }
                    }
                    _ if message["method"] == "tools/call" && !message["id"].is_null() => {
                        if let Ok(permit) = permits.clone().try_acquire_owned() {
                            let (peer, hub) = (peer.clone(), hub.clone());
                            tokio::spawn(async move {
                                let _permit = permit;
                                peer.put(hub.fwd(message).await);
                            });
                        } else {
                            peer.put(crate::protocol::err(message["id"].clone(), -32000, "Studio is busy"));
                        }
                    }
                    _ => {}
                }
            }
        }
    }
    hub.rooms.lock().unwrap().proxies -= 1;
}
