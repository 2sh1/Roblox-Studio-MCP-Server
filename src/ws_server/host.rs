use super::{server, state::Hub};
use crate::{
    cache::tools::Cache,
    fflags_lib::registry::Flags,
    proxy_server::{Bridge, Port, ws_client::Link},
};
use std::{io::ErrorKind, net::Ipv4Addr, sync::Arc};
use tokio::net::TcpListener;

pub async fn run(
    port: u16,
    token: String,
    flags: Flags,
    cache: Cache,
    verbose: bool,
) -> anyhow::Result<Bridge> {
    let token: Arc<str> = token.into();
    let bridge = match TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await {
        Ok(listener) => {
            let hub = Hub::new(token, flags, cache, verbose);
            hub.log(&format!("Studio bridge listening on 127.0.0.1:{port}"));
            let router = server::app(hub.clone());
            tokio::spawn(async move {
                if let Err(error) = axum::serve(listener, router).await {
                    eprintln!("Studio host error: {error}");
                }
            });
            Port::Local(hub)
        }
        Err(error) if error.kind() == ErrorKind::AddrInUse => {
            let link = Link::new(&cache);
            tokio::spawn(link.clone().run(port, token, flags.reannounce, verbose));
            Port::Remote(link)
        }
        Err(error) => return Err(error.into()),
    };
    Ok(Bridge::new(bridge, flags))
}
