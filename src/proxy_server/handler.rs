use super::Bridge;
use crate::{protocol::txt, telemetry::Stats};
use anyhow::Result;
use serde_json::{Value, json};
use std::{sync::Arc, time::Instant};
use tokio::{
    io::{self, AsyncBufReadExt, AsyncWriteExt, BufReader, Stdout},
    task::JoinSet,
};

const DISCOVERY: &str = "list_roblox_studios";
const VERSIONS: &[&str] = &["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"];

pub async fn run(bridge: Bridge, verbose: bool) -> Result<()> {
    let mut input = BufReader::new(io::stdin()).lines();
    let mut stdout = io::stdout();
    let mut tools = bridge.sub();
    let mut ready = false;
    let mut calls = JoinSet::new();
    let stats = Arc::new(Stats::default());
    loop {
        tokio::select! {
            changed = tools.changed() => {
                if changed.is_ok() && ready {
                    out(&mut stdout, json!({"jsonrpc":"2.0", "method":"notifications/tools/list_changed"})).await?;
                }
            }
            Some(result) = calls.join_next(), if !calls.is_empty() => {
                out(&mut stdout, result?).await?;
            }
            read = input.next_line() => {
                let Some(line) = read? else { break; };
                if line.trim().is_empty() { continue; }
                let message = match serde_json::from_str::<Value>(&line) {
                    Ok(message) => message,
                    Err(_) => {
                        out(&mut stdout, err(Value::Null, -32700, "Parse error")).await?;
                        continue;
                    }
                };
                if message["method"] == "notifications/initialized" && message.get("id").is_none() {
                    ready = true;
                    continue;
                }
                if message["method"] == "tools/call" && message.get("id").is_some() && message["jsonrpc"] == "2.0" {
                    if calls.len() < 64 {
                        let bridge = bridge.clone();
                        let stats = stats.clone();
                        calls.spawn(async move {
                            let start = Instant::now();
                            let reply = cal(&bridge, &message).await;
                            stats.add(start.elapsed(), reply["result"]["isError"] == true || reply.get("error").is_some());
                            reply
                        });
                    } else {
                        out(&mut stdout, err(message["id"].clone(), -32000, "Too many pending calls")).await?;
                    }
                    continue;
                }
                let catalog = tools.borrow().clone();
                if let Some(reply) = req(&bridge, &catalog, &message) {
                    out(&mut stdout, reply).await?;
                }
            }
        }
    }
    while let Some(result) = calls.join_next().await {
        out(&mut stdout, result?).await?;
    }
    if verbose {
        stats.log();
    }
    Ok(())
}

async fn out(stdout: &mut Stdout, value: Value) -> Result<()> {
    stdout.write_all(value.to_string().as_bytes()).await?;
    stdout.write_all(b"\n").await?;
    stdout.flush().await?;
    Ok(())
}

fn err(id: Value, code: i32, message: &str) -> Value {
    json!({"jsonrpc":"2.0", "id":id, "error":{"code":code, "message":message}})
}

fn res(id: Value, result: Value) -> Value {
    json!({"jsonrpc":"2.0", "id":id, "result":result})
}

fn req(bridge: &Bridge, tools: &[Value], message: &Value) -> Option<Value> {
    let id = message["id"].clone();
    let Some(method) = message["method"]
        .as_str()
        .filter(|_| message["jsonrpc"] == "2.0")
    else {
        return Some(err(id, -32600, "Invalid Request"));
    };
    message.get("id")?;
    let params = &message["params"];
    let result = match method {
        "initialize" => {
            let Some(requested) = params["protocolVersion"].as_str() else {
                return Some(err(id, -32602, "A protocolVersion is required"));
            };
            bridge.nam(
                params["clientInfo"]["name"]
                    .as_str()
                    .unwrap_or("Unknown client"),
            );
            let version = if VERSIONS.contains(&requested) {
                requested
            } else {
                VERSIONS[0]
            };
            json!({
                "protocolVersion":version,
                "capabilities":{"tools":{"listChanged":true}},
                "serverInfo":{"name":"RobloxStudio","version":"1.0.0"},
                "instructions":"Select a connected instance with list_roblox_studios before calling Studio tools."
            })
        }
        "ping" => json!({}),
        "tools/list" => json!({"tools":sch(tools)}),
        _ => return Some(err(id, -32601, "Method not found")),
    };
    Some(res(id, result))
}

fn sch(tools: &[Value]) -> Vec<Value> {
    let mut tools: Vec<_> = tools
        .iter()
        .filter(|tool| tool["name"].as_str().is_some_and(|name| name != DISCOVERY))
        .cloned()
        .collect();
    for tool in &mut tools {
        let schema = &mut tool["inputSchema"];
        if !schema.is_object() {
            *schema = json!({"type":"object"});
        }
        if !schema["properties"].is_object() {
            schema["properties"] = json!({});
        }
        schema["properties"]["studio_id"] = json!({
            "type":"string", "description":"Studio ID from list_roblox_studios."
        });
        if !schema["required"].is_array() {
            schema["required"] = json!([]);
        }
        let required = schema["required"].as_array_mut().unwrap();
        if !required.iter().any(|field| field == "studio_id") {
            required.push(json!("studio_id"));
        }
    }
    tools.push(json!({
        "name":DISCOVERY,
        "description":"List connected Roblox Studio instances and their routing IDs.",
        "inputSchema":{"type":"object", "properties":{}},
        "annotations":{"title":"List Roblox Studios", "readOnlyHint":true,
            "destructiveHint":false, "idempotentHint":true, "openWorldHint":false}
    }));
    tools
}

async fn cal(bridge: &Bridge, message: &Value) -> Value {
    let id = message["id"].clone();
    let params = &message["params"];
    let args = if params["arguments"].is_null() {
        json!({})
    } else {
        params["arguments"].clone()
    };
    let Some(name) = params["name"].as_str().filter(|_| args.is_object()) else {
        return err(id, -32602, "Provide a tool name and an arguments object");
    };
    let meta = params["_meta"].clone();
    let result = if name == DISCOVERY {
        lst(bridge, meta).await
    } else {
        bridge.run(name, args, meta).await
    };
    res(
        id,
        result.unwrap_or_else(|error| txt(error.to_string(), true)),
    )
}

async fn lst(bridge: &Bridge, meta: Value) -> Result<Value> {
    let mut studios = bridge.lst().await?;
    if bridge.flags.fanout {
        futures_util::future::join_all(studios.iter_mut().map(|studio| nfo(bridge, studio, &meta)))
            .await;
    }
    Ok(txt(json!({ "studios":studios }).to_string(), false))
}

async fn nfo(bridge: &Bridge, studio: &mut Value, meta: &Value) {
    let Some(id) = studio["id"].as_str().filter(|_| studio["name"].is_null()) else {
        return;
    };
    let request = bridge.run(DISCOVERY, json!({"studio_id":id}), meta.clone());
    let Ok(Ok(reply)) = tokio::time::timeout(std::time::Duration::from_secs(2), request).await
    else {
        return;
    };
    let Some(items) = reply["content"].as_array() else {
        return;
    };
    for text in items.iter().filter_map(|item| item["text"].as_str()) {
        let Ok(value) = serde_json::from_str::<Value>(text) else {
            continue;
        };
        let name = value["studios"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|row| row["id"] == id)
            .and_then(|row| row["name"].as_str());
        if let Some(name) = name {
            studio["name"] = json!(name);
            break;
        }
    }
}
