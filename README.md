# Roblox Studio MCP Server Rebuild

This is the source code for an independent Rust rebuild of the Roblox Studio MCP server. It connects MCP clients to Roblox Studio over standard input and output and forwards tool calls to the selected Studio instance.

## Features

- Discover connected Roblox Studio instances with `list_roblox_studios`.
- List the tools exposed by Studio and route calls using `studio_id`.
- Run as a local host on `127.0.0.1:13469` or connect to an existing Studio MCP host.

## Build on Windows

Install Rust with the MSVC toolchain and the Visual Studio C++ Build Tools, then run:

```powershell
cargo build --release --locked
```

## Connect

Open a place in Roblox Studio and enable **Studio as MCP server** in Assistant settings. Configure your MCP client to launch `target/release/StudioMCP-Rebuilt.exe` with `--stdio`.

The bridge was tested with simulated Studio sessions and with the original executable in both host and proxy roles. Testing with a live Roblox Studio session is pending.
