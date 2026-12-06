use anyhow::{Context, Result, ensure};
use std::{
    fs,
    io::ErrorKind,
    path::{Path, PathBuf},
};
use subtle::ConstantTimeEq;
use uuid::Uuid;

pub fn dir() -> Result<PathBuf> {
    let local = std::env::var_os("LOCALAPPDATA")
        .map(PathBuf::from)
        .or_else(dirs::data_local_dir);
    Ok(local
        .context("Cannot locate the local application data directory")?
        .join("Roblox"))
}

pub fn key(root: &Path) -> Result<String> {
    let folder = root.join("StudioMCP");
    let file = folder.join("auth.token");
    fs::create_dir_all(&folder)?;
    if !file.try_exists()? {
        let candidate = folder.join(format!("auth.{}.tmp", Uuid::new_v4()));
        fs::write(
            &candidate,
            format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple()),
        )?;
        // Publish the complete token without replacing one written by another process.
        let result = fs::hard_link(&candidate, &file);
        fs::remove_file(candidate)?;
        if let Err(error) = result
            && error.kind() != ErrorKind::AlreadyExists
        {
            return Err(error.into());
        }
    }
    let raw = fs::read_to_string(file)?;
    let token = raw.trim();
    ensure!(
        token.len() == 64 && token.bytes().all(|byte| byte.is_ascii_hexdigit()),
        "Invalid Studio MCP token file"
    );
    Ok(format!("Bearer {token}"))
}

pub fn eq(expected: &str, actual: Option<&str>) -> bool {
    actual.is_some_and(|value| bool::from(expected.as_bytes().ct_eq(value.as_bytes())))
}
