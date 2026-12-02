mod app;
mod web;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use clap::Parser;
use engine::{Discoverability, DiscoveryModeOption, EventEmitter, NodeService};
use iroh::endpoint::RelayMode;
use tokio::sync::mpsc;
use tracing::info;

use app::App;

#[derive(Parser, Debug)]
#[command(about = "Headless DashBeam receiver: pairs like a normal device, auto-accepts from paired devices")]
struct Args {
    /// identity.key and the paired-device store live here; keep it across restarts.
    #[arg(long, env = "DASHBEAM_DATA_DIR")]
    data_dir: PathBuf,
    /// Received files land in <download-dir>/<device name>/. The web page can override it.
    #[arg(long, env = "DASHBEAM_DOWNLOAD_DIR")]
    download_dir: PathBuf,
    #[arg(long, env = "DASHBEAM_DEVICE_NAME", default_value = "DashBeam Server")]
    device_name: String,
    /// Open the pairing window at start even if devices are already paired.
    #[arg(long, env = "DASHBEAM_PAIR")]
    pair: bool,
    #[arg(long, env = "DASHBEAM_PAIR_MINUTES", default_value_t = 15)]
    pair_minutes: u64,
    /// Serve the web page on this port (HA ingress). Off when unset.
    #[arg(long, env = "DASHBEAM_WEB_PORT")]
    web_port: Option<u16>,
    /// Only this peer address may use the web page (HA ingress proxy). Unset = anyone.
    #[arg(long, env = "DASHBEAM_WEB_ALLOW")]
    web_allow: Option<std::net::IpAddr>,
    /// Folders the web page may browse, separated by ';'. Defaults to the download dir.
    #[arg(long, env = "DASHBEAM_BROWSE_ROOTS", value_delimiter = ';')]
    browse_roots: Vec<PathBuf>,
}

pub struct Event {
    pub name: String,
    pub payload: Option<String>,
}

/// The engine calls the emitter synchronously from its own tasks, so it only
/// forwards; all decisions happen in the async event loop.
struct ChannelEmitter(mpsc::UnboundedSender<Event>);

impl EventEmitter for ChannelEmitter {
    fn emit_event(&self, event_name: &str) -> Result<(), String> {
        self.0
            .send(Event { name: event_name.into(), payload: None })
            .map_err(|e| e.to_string())
    }

    fn emit_event_with_payload(&self, event_name: &str, payload: &str) -> Result<(), String> {
        self.0
            .send(Event { name: event_name.into(), payload: Some(payload.into()) })
            .map_err(|e| e.to_string())
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .init();
    let args = Args::parse();
    std::fs::create_dir_all(&args.data_dir)?;

    let (tx, mut events) = mpsc::unbounded_channel();
    let node = NodeService::start(
        &args.data_dir,
        RelayMode::Default,
        DiscoveryModeOption::Default,
        // PairedOnly: no LAN "nearby" invites from strangers, paired presence still runs.
        Discoverability::PairedOnly,
        Some(Arc::new(ChannelEmitter(tx))),
    )
    .await
    .context("start node")?;
    node.set_device_display_name(&args.device_name)?;
    info!(endpoint_id = %node.device_info().endpoint_id, name = %args.device_name, "node started");

    let app = App::new(node, &args.data_dir, &args.download_dir, args.browse_roots.clone())?;
    info!(dir = %app.download_dir().display(), "receiving into");

    let paired = app.node.list_paired()?;
    for d in &paired {
        info!(name = %d.display_name, id = %d.endpoint_id, status = ?d.pairing_status, trusted = d.trusted, "paired device");
    }
    app.trust_all_active();

    if args.pair || paired.is_empty() {
        app.open_pairing(args.pair_minutes).await?;
    }

    let worker = app.clone();
    tokio::spawn(async move { worker.run_receive_queue().await });

    if let Some(port) = args.web_port {
        let web_app = app.clone();
        let allow = args.web_allow;
        tokio::spawn(async move {
            if let Err(e) = web::serve(web_app, port, allow).await {
                tracing::error!("web server stopped: {e:#}");
            }
        });
    }

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break,
            Some(event) = events.recv() => app.handle_event(event).await,
        }
    }

    info!("shutting down");
    tokio::time::timeout(Duration::from_secs(10), app.node.shutdown()).await.ok();
    Ok(())
}
