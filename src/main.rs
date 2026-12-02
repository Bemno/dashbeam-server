mod app;
mod locales;
mod settings;
mod web;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use clap::Parser;
use engine::{DiscoveryModeOption, EventEmitter, NodeService, RelayModeOption};
use tokio::sync::mpsc;
use tracing::{info, warn};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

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
    /// The web page can override it.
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

pub const DEBUG_FILTER: &str = "debug,iroh=info,swarm_discovery=info,noq_proto=warn,hyper=info,h2=info";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let base_filter = std::env::var("RUST_LOG").unwrap_or_else(|_| "info".into());
    let args = Args::parse();
    // reqwest shares iroh's rustls build, which has no process-wide provider chosen.
    let _ = rustls::crypto::ring::default_provider().install_default();
    std::fs::create_dir_all(&args.data_dir)?;
    let settings = settings::load(&args.data_dir);

    let start_filter = if settings.debug { DEBUG_FILTER.to_string() } else { base_filter.clone() };
    let (filter, reload) = tracing_subscriber::reload::Layer::new(EnvFilter::new(&start_filter));
    tracing_subscriber::registry()
        .with(filter)
        .with(tracing_subscriber::fmt::layer())
        .init();
    let set_debug = Box::new(move |on: bool| {
        let f = if on { DEBUG_FILTER } else { base_filter.as_str() };
        let _ = reload.modify(|filter| *filter = EnvFilter::new(f));
    });

    let (relay_mode, discovery_mode) = match app::node_network(&settings).await {
        Ok(net) => net,
        Err(e) => {
            warn!("network settings unusable, using public defaults: {e:#}");
            (RelayModeOption::Default, DiscoveryModeOption::Default)
        }
    };

    let (tx, mut events) = mpsc::unbounded_channel();
    let node = NodeService::start(
        &args.data_dir,
        relay_mode.into(),
        discovery_mode,
        settings.discoverability,
        Some(Arc::new(ChannelEmitter(tx))),
    )
    .await
    .context("start node")?;
    let name = settings.device_name.clone().unwrap_or(args.device_name.clone());
    node.set_device_display_name(&name)?;
    info!(endpoint_id = %node.device_info().endpoint_id, %name, "node started");

    let pair_minutes = settings.pair_minutes.unwrap_or(args.pair_minutes);
    let app = App::new(node, &args.data_dir, &args.download_dir, args.browse_roots.clone(), settings, set_debug)?;
    info!(dir = %app.download_dir().display(), "receiving into");

    let paired = app.node.list_paired()?;
    for d in &paired {
        info!(name = %d.display_name, id = %d.endpoint_id, status = ?d.pairing_status, trusted = d.trusted, "paired device");
    }

    if args.pair || paired.is_empty() {
        app.open_pairing(pair_minutes).await?;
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
