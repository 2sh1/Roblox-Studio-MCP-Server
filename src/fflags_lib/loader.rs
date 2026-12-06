use super::{cell::bit, registry::Flags};
use serde_json::Value;
use std::{env, fs, path::PathBuf};

pub fn get() -> Flags {
    let mut flags = Flags::default();
    let Some(folder) = env::var_os("ROBLOX_CLIENT_SETTINGS_DIR").map(PathBuf::from) else {
        return flags;
    };
    for file in ["ClientAppSettings.json", "StudioAppSettings.json"] {
        let Ok(raw) = fs::read(folder.join(file)) else {
            continue;
        };
        let Ok(config) = serde_json::from_slice::<Value>(&raw) else {
            continue;
        };
        flags.capture = bit(&config["FFlagStudioMCPCaptureHook"], flags.capture);
        flags.fanout = bit(&config["FFlagStudioMCPListStudiosFanOut"], flags.fanout);
        flags.reannounce = bit(
            &config["FFlagStudioMCPReannounceClientOnReconnect"],
            flags.reannounce,
        );
    }
    flags
}
