use serde_json::{Value, json};
use std::{
    fs,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};
use uuid::Uuid;

#[derive(Clone)]
pub struct Cache(PathBuf);

pub fn new(root: &Path) -> Cache {
    Cache(root.join("StudioMCP-Rebuilt").join("tools-cache.json"))
}

impl Cache {
    pub fn get(&self) -> Vec<Value> {
        fs::read(&self.0)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
            .and_then(|value| value["tools"].as_array().cloned())
            .unwrap_or_default()
    }

    pub fn set(&self, tools: &[Value]) -> anyhow::Result<()> {
        let file = &self.0;
        if let Some(folder) = file.parent() {
            fs::create_dir_all(folder)?;
        }
        let temp = file.with_extension(format!("{}.tmp", Uuid::new_v4()));
        let date = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        let raw = serde_json::to_vec(&json!({ "tools": tools, "date": date }))?;
        fs::write(&temp, raw)?;
        let result = fs::rename(&temp, file);
        if result.is_err() {
            let _ = fs::remove_file(temp);
        }
        Ok(result?)
    }
}
