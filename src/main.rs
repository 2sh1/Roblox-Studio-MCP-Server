mod auth;
mod cache;
mod crash_reporting;
mod fflags_lib;
mod protocol;
mod proxy_server;
mod telemetry;
mod ws_server;

use anyhow::{Context, Result, ensure};
use clap::Parser;
use std::env;

#[derive(Parser)]
#[command(
    name = "StudioMCP-Rebuilt",
    version,
    about = "MCP bridge for Roblox Studio"
)]
struct Cli {
    #[arg(short, long, help = "Enable diagnostic logging")]
    verbose: bool,
    #[arg(short, long, help = "Use standard input and output")]
    stdio: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Cli::parse();
    crash_reporting::set(args.verbose);
    let port = env::var("MCP_PROXY_HTTP_PORT").unwrap_or_else(|_| "13469".into());
    let port = port.parse::<u16>().context("Invalid MCP_PROXY_HTTP_PORT")?;
    ensure!(port != 0, "Invalid MCP_PROXY_HTTP_PORT");
    let root = auth::dir()?;
    let token = auth::key(&root)?;
    let flags = fflags_lib::loader::get();
    let cache = cache::tools::new(&root);
    let bridge = ws_server::host::run(port, token, flags, cache, args.verbose).await?;
    proxy_server::handler::run(bridge, args.verbose).await
}
