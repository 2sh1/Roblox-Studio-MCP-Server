use crate::{
    cache::tools::Cache,
    fflags_lib::registry::Flags,
    protocol::{Peer, ctl, err, uid},
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::watch;

pub const WAIT: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub struct Studio {
    pub peer: Peer,
    pub name: Option<String>,
    pub generation: String,
    pub tools: Vec<Value>,
    pub capture: bool,
}

#[derive(Default)]
pub struct Rooms {
    pub studios: BTreeMap<String, Studio>,
    pub proxies: usize,
    pub live_catalog: bool,
}

#[derive(Clone)]
pub struct Hub {
    pub rooms: Arc<Mutex<Rooms>>,
    pub tools: watch::Sender<Vec<Value>>,
    pub flags: Flags,
    pub token: Arc<str>,
    pub cache: Cache,
    pub verbose: bool,
}

impl Hub {
    pub fn new(token: Arc<str>, flags: Flags, cache: Cache, verbose: bool) -> Self {
        let (tools, _) = watch::channel(cache.get());
        Self {
            rooms: Arc::default(),
            tools,
            flags,
            token,
            cache,
            verbose,
        }
    }

    pub fn lst(&self) -> Vec<Value> {
        self.rooms
            .lock()
            .unwrap()
            .studios
            .iter()
            .map(|(id, studio)| json!({ "id":id, "name":studio.name }))
            .collect()
    }

    pub fn syn(&self, rooms: &Rooms) {
        if !rooms.live_catalog {
            return;
        }
        let mut names = BTreeSet::new();
        let next: Vec<_> = rooms
            .studios
            .values()
            .flat_map(|studio| studio.tools.iter())
            .filter(|tool| names.insert(tool["name"].as_str().unwrap_or("").to_owned()))
            .cloned()
            .collect();
        if self.tools.send_if_modified(|tools| {
            if *tools == next {
                return false;
            }
            tools.clone_from(&next);
            true
        }) && !next.is_empty()
            && let Err(error) = self.cache.set(&next)
        {
            self.log(&format!("Tool cache write failed: {error}"));
        }
    }

    pub fn log(&self, message: &str) {
        if self.verbose {
            eprintln!("{message}");
        }
    }

    pub fn cap(&self, record: Value) {
        if !self.flags.capture {
            return;
        }
        let rooms = self.rooms.lock().unwrap();
        let enabled = |studio: &&Studio| studio.capture;
        let requested = record["studio_id"].as_str();
        let mut available = rooms.studios.values().filter(enabled);
        let studio = if let Some(id) = requested {
            rooms.studios.get(id).filter(enabled)
        } else {
            let first = available.next();
            if available.next().is_none() {
                first
            } else {
                None
            }
        };
        if let Some(studio) = studio {
            studio.peer.put(crate::protocol::rpc(
                "notifications/roblox/captureRecord",
                record,
                None,
            ));
        }
    }

    pub fn ann(&self, name: &str) {
        let rooms = self.rooms.lock().unwrap();
        for studio in rooms.studios.values() {
            studio
                .peer
                .put(ctl("client_connected", json!({"name":name})));
        }
    }

    pub async fn fwd(&self, mut message: Value) -> Value {
        let id = message["id"].clone();
        let target = message["params"]["arguments"]["studio_id"].as_str();
        let route = {
            let rooms = self.rooms.lock().unwrap();
            let chosen = match target {
                Some(id) => rooms.studios.get_key_value(id),
                None if rooms.studios.len() == 1 => rooms.studios.first_key_value(),
                None => None,
            };
            chosen.map(|(key, studio)| (key.to_owned(), studio.peer.clone()))
        };
        let Some((studio, peer)) = route else {
            return err(
                id,
                -32000,
                if target.is_some() {
                    "The requested Studio instance is disconnected."
                } else if self.lst().is_empty() {
                    "No Roblox Studio instances are connected."
                } else {
                    "Provide the studio_id from list_roblox_studios."
                },
            );
        };
        // Client request IDs are local to the client, not to the Studio socket.
        message["id"] = json!(uid("tool"));
        let params = &mut message["params"];
        if !params.is_object() {
            return err(id, -32602, "Expected tool parameters.");
        }
        if params["arguments"].is_null() {
            params["arguments"] = json!({});
        }
        if !params["arguments"].is_object() {
            return err(id, -32602, "Expected a tool arguments object.");
        }
        params["arguments"]["studio_id"] = json!(studio);
        match peer.ask(message, WAIT).await {
            Ok(mut reply) => {
                reply["id"] = id;
                reply
            }
            Err(error) => err(id, -32000, error.to_string()),
        }
    }
}
