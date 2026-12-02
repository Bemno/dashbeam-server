use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, Context};
use engine::{
    AddrInfoOptions, Discoverability, DiscoveryModeOption, FileMetadata, NodeService,
    PairedDeviceInfo, PairingStatus, ReceiveOptions, RelayModeOption, SendOptions,
};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tracing::{error, info, warn};

use crate::settings::{self, DiscoverySettings, RelaySettings, Settings};
use crate::Event;

const LOG_LEN: usize = 100;
/// How long a sent share stays open for the receiver to pull it.
const SEND_WINDOW: Duration = Duration::from_secs(60 * 60);
/// A device whose `paired_at` is this fresh counts as the one `device-paired` was about.
const NEW_PAIRING: u64 = 120_000;

#[derive(Clone)]
pub struct App(Arc<Inner>);

impl std::ops::Deref for App {
    type Target = Inner;
    fn deref(&self) -> &Inner {
        &self.0
    }
}

pub struct Inner {
    pub node: NodeService,
    data_dir: PathBuf,
    default_download_dir: PathBuf,
    download_dir: RwLock<PathBuf>,
    pub browse_roots: Vec<PathBuf>,
    settings: RwLock<Settings>,
    set_debug: Box<dyn Fn(bool) + Send + Sync>,
    http: reqwest::Client,
    log: Mutex<VecDeque<LogEntry>>,
    pairing: Mutex<Option<Pairing>>,
    receiving: Mutex<Option<String>>,
    sends: Mutex<Vec<SendStatus>>,
    next_id: AtomicU64,
    jobs_tx: mpsc::UnboundedSender<Invite>,
    jobs_rx: tokio::sync::Mutex<mpsc::UnboundedReceiver<Invite>>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct LogEntry {
    pub at: u64,
    pub text: String,
}

#[derive(Clone, Serialize)]
pub struct Pairing {
    pub code: String,
    pub expires_at: u64,
}

#[derive(Clone, Serialize)]
pub struct SendStatus {
    pub id: u64,
    pub device_id: String,
    pub device: String,
    pub name: String,
    pub size: u64,
    pub state: String,
    pub done: bool,
    pub at: u64,
}

struct Invite {
    ticket: String,
    endpoint_id: String,
    folder: String,
    size: u64,
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Relay and discovery for the node itself, resolved like the app does at start.
pub async fn node_network(s: &Settings) -> anyhow::Result<(RelayModeOption, DiscoveryModeOption)> {
    let (relay, _) = engine::resolve_node_relay_mode(s.relay.arg()).await.map_err(|e| anyhow!(e))?;
    let discovery = engine::build_discovery_mode(s.discovery.arg()).map_err(|e| anyhow!(e))?;
    Ok((relay, discovery))
}

impl App {
    pub fn new(
        node: NodeService,
        data_dir: &Path,
        default_download_dir: &Path,
        browse_roots: Vec<PathBuf>,
        settings: Settings,
        set_debug: Box<dyn Fn(bool) + Send + Sync>,
    ) -> anyhow::Result<Self> {
        let download_dir = settings
            .download_dir
            .clone()
            .unwrap_or_else(|| default_download_dir.to_path_buf());
        std::fs::create_dir_all(&download_dir)
            .with_context(|| format!("create {}", download_dir.display()))?;
        // iroh-blobs export fails with a bare Io error on relative target paths.
        let download_dir = canonical(&download_dir)?;

        let roots = if browse_roots.is_empty() {
            vec![download_dir.clone()]
        } else {
            browse_roots.iter().filter_map(|r| canonical(r).ok()).collect()
        };

        let log: VecDeque<LogEntry> = if settings.keep_history {
            std::fs::read(data_dir.join("history.json"))
                .ok()
                .and_then(|b| serde_json::from_slice(&b).ok())
                .unwrap_or_default()
        } else {
            VecDeque::new()
        };

        let (jobs_tx, jobs_rx) = mpsc::unbounded_channel();
        Ok(App(Arc::new(Inner {
            node,
            data_dir: data_dir.to_path_buf(),
            default_download_dir: default_download_dir.to_path_buf(),
            download_dir: RwLock::new(download_dir),
            browse_roots: roots,
            settings: RwLock::new(settings),
            set_debug,
            http: reqwest::Client::new(),
            log: Mutex::new(log),
            pairing: Mutex::new(None),
            receiving: Mutex::new(None),
            sends: Mutex::new(Vec::new()),
            next_id: AtomicU64::new(1),
            jobs_tx,
            jobs_rx: tokio::sync::Mutex::new(jobs_rx),
        })))
    }

    pub fn settings(&self) -> Settings {
        self.settings.read().unwrap().clone()
    }

    fn update_settings(&self, f: impl FnOnce(&mut Settings)) -> anyhow::Result<()> {
        let mut s = self.settings.write().unwrap();
        f(&mut s);
        settings::save(&self.data_dir, &s)
    }

    pub fn download_dir(&self) -> PathBuf {
        self.download_dir.read().unwrap().clone()
    }

    pub fn set_download_dir(&self, dir: &Path) -> anyhow::Result<()> {
        let dir = self.inside_roots(dir)?;
        anyhow::ensure!(dir.is_dir(), "inte en mapp");
        self.update_settings(|s| s.download_dir = Some(dir.clone()))?;
        *self.download_dir.write().unwrap() = dir.clone();
        self.log(format!("Mottagarmapp ändrad till {}", dir.display()));
        Ok(())
    }

    pub fn reset_download_dir(&self) -> anyhow::Result<()> {
        std::fs::create_dir_all(&self.default_download_dir)?;
        let dir = canonical(&self.default_download_dir)?;
        self.update_settings(|s| s.download_dir = None)?;
        *self.download_dir.write().unwrap() = dir.clone();
        self.log(format!("Mottagarmapp återställd till {}", dir.display()));
        Ok(())
    }

    pub fn set_device_name(&self, name: &str) -> anyhow::Result<()> {
        let name = name.trim();
        anyhow::ensure!(!name.is_empty() && name.chars().count() <= 64, "ogiltigt namn");
        self.node.set_device_display_name(name)?;
        self.update_settings(|s| s.device_name = Some(name.to_string()))?;
        self.log(format!("Enhetsnamnet ändrat till {name}"));
        Ok(())
    }

    pub async fn set_discoverability(&self, d: Discoverability) -> anyhow::Result<()> {
        self.node.set_discoverability(d).await?;
        self.update_settings(|s| s.discoverability = d)
    }

    pub fn set_general(&self, trust_new: bool, pair_minutes: u64, keep_history: bool, debug: bool) -> anyhow::Result<()> {
        (self.set_debug)(debug);
        if !keep_history {
            let _ = std::fs::remove_file(self.data_dir.join("history.json"));
        }
        self.update_settings(|s| {
            s.trust_new_devices = trust_new;
            s.pair_minutes = Some(pair_minutes.clamp(1, 1440));
            s.keep_history = keep_history;
            s.debug = debug;
        })
    }

    pub fn set_notify(&self, persistent: bool, service: Option<String>) -> anyhow::Result<()> {
        let service = service.filter(|s| !s.trim().is_empty());
        if let Some(s) = &service {
            anyhow::ensure!(s.starts_with("notify.") && !s.contains('/'), "ogiltig notify-tjänst");
        }
        self.update_settings(|s| {
            s.notify_persistent = persistent;
            s.notify_service = service;
        })
    }

    pub async fn set_network(&self, relay: RelaySettings, discovery: DiscoverySettings) -> anyhow::Result<()> {
        engine::build_relay_mode(relay.arg()).map_err(|e| anyhow!(e))?;
        let candidate = Settings { relay, discovery, ..self.settings() };
        let (relay_mode, discovery_mode) = node_network(&candidate).await?;
        self.node.reconfigure_network(relay_mode.into(), discovery_mode).await?;
        self.update_settings(|s| {
            s.relay = candidate.relay.clone();
            s.discovery = candidate.discovery.clone();
        })?;
        self.log("Nätverksinställningarna ändrade".into());
        Ok(())
    }

    /// Relay and discovery for one transfer, with the configured fallback.
    async fn transfer_network(&self) -> anyhow::Result<(RelayModeOption, DiscoveryModeOption)> {
        let s = self.settings();
        let (relay, fell_back) = engine::resolve_relay_mode_with_fallback(s.relay.arg())
            .await
            .map_err(|e| anyhow!(e))?;
        if fell_back {
            self.log("Egna relay-servrar svarar inte, använder publika".into());
        }
        let discovery = engine::build_discovery_mode(s.discovery.arg()).map_err(|e| anyhow!(e))?;
        Ok((relay, discovery))
    }

    /// Resolves `path` and refuses anything outside the browse roots.
    pub fn inside_roots(&self, path: &Path) -> anyhow::Result<PathBuf> {
        let path = canonical(path)?;
        anyhow::ensure!(
            self.browse_roots.iter().any(|r| path.starts_with(r)),
            "utanför tillåtna mappar"
        );
        Ok(path)
    }

    pub fn log(&self, text: String) {
        info!("{text}");
        let mut log = self.log.lock().unwrap();
        log.push_front(LogEntry { at: now_ms(), text });
        log.truncate(LOG_LEN);
        if self.settings.read().unwrap().keep_history {
            if let Ok(json) = serde_json::to_vec(&*log) {
                let _ = std::fs::write(self.data_dir.join("history.json"), json);
            }
        }
    }

    pub fn clear_log(&self) {
        self.log.lock().unwrap().clear();
        let _ = std::fs::remove_file(self.data_dir.join("history.json"));
    }

    pub fn log_entries(&self) -> Vec<LogEntry> {
        self.log.lock().unwrap().iter().cloned().collect()
    }

    pub fn pairing(&self) -> Option<Pairing> {
        let mut p = self.pairing.lock().unwrap();
        if p.as_ref().is_some_and(|p| p.expires_at < now_ms()) {
            *p = None;
        }
        p.clone()
    }

    pub fn receiving(&self) -> Option<String> {
        self.receiving.lock().unwrap().clone()
    }

    pub fn sends(&self) -> Vec<SendStatus> {
        self.sends.lock().unwrap().clone()
    }

    pub async fn open_pairing(&self, minutes: u64) -> anyhow::Result<Pairing> {
        let code = self
            .node
            .start_pairing_host(Some(minutes * 60))
            .await
            .context("open pairing window")?;
        let pairing = Pairing { code: code.clone(), expires_at: now_ms() + minutes * 60_000 };
        *self.pairing.lock().unwrap() = Some(pairing.clone());
        self.log(format!("Parning öppen i {minutes} min"));
        info!("pairing code:\n\n{code}\n");
        Ok(pairing)
    }

    pub async fn close_pairing(&self) {
        self.node.stop_pairing_host().await;
        *self.pairing.lock().unwrap() = None;
        self.log("Parning stängd".into());
    }

    /// Trusts only the device just paired, so a device the user turned off stays off.
    fn trust_new_pairings(&self) {
        let Ok(devices) = self.node.list_paired() else { return };
        let now = now_ms();
        for d in devices.iter().filter(|d| {
            d.pairing_status == PairingStatus::Active
                && !d.trusted
                && now.saturating_sub(d.paired_at) < NEW_PAIRING
        }) {
            match self.node.trust_paired(&d.endpoint_id, true) {
                Ok(_) => info!(name = %d.display_name, "marked trusted"),
                Err(e) => warn!(name = %d.display_name, "trust failed: {e:#}"),
            }
        }
    }

    fn device(&self, endpoint_id: &str) -> Option<PairedDeviceInfo> {
        self.node
            .list_paired()
            .ok()?
            .into_iter()
            .find(|d| d.endpoint_id.eq_ignore_ascii_case(endpoint_id))
    }

    pub async fn handle_event(&self, event: Event) {
        let payload = event.payload.as_deref().unwrap_or("");
        let json: serde_json::Value = serde_json::from_str(payload).unwrap_or_default();
        match event.name.as_str() {
            "device-paired" => {
                *self.pairing.lock().unwrap() = None;
                if self.settings().trust_new_devices {
                    self.trust_new_pairings();
                }
                let name = json["display_name"].as_str().unwrap_or("?");
                self.log(format!("Parad med {name}"));
                self.notify("DashBeam", &format!("Parad med {name}")).await;
            }
            "pairing-host-expired" => {
                *self.pairing.lock().unwrap() = None;
                self.log("Parningsfönstret gick ut".into());
            }
            "device-unpaired" => {
                let name = json["display_name"]
                    .as_str()
                    .or(json["endpoint_id"].as_str())
                    .unwrap_or("?");
                self.log(format!("Parning borttagen: {name}"));
            }
            "paired-invite-received" => self.on_invite(&json),
            "paired-invite-response" => {
                if json["response"] == "declined" {
                    let id = json["endpoint_id"].as_str().unwrap_or("");
                    self.update_send_for_device(id, "Nekad av mottagaren");
                }
            }
            "receive-progress" | "paired-device-presence" | "nearby-device-found"
            | "nearby-device-identified" | "nearby-device-lost" => {
                tracing::debug!(name = %event.name, %payload)
            }
            _ => info!(name = %event.name, %payload, "event"),
        }
    }

    fn on_invite(&self, json: &serde_json::Value) {
        let (Some(endpoint_id), Some(ticket)) =
            (json["remote_endpoint_id"].as_str(), json["blob_ticket"].as_str())
        else {
            return;
        };
        let size = json["total_size"].as_u64().unwrap_or(0);
        let Some(device) = self
            .device(endpoint_id)
            .filter(|d| d.pairing_status == PairingStatus::Active && d.trusted)
        else {
            self.log(format!(
                "Ignorerade fil från {} (inte parad och betrodd)",
                json["sender_name"].as_str().unwrap_or(endpoint_id)
            ));
            return;
        };
        let fallback: String = endpoint_id.chars().take(12).collect();
        let folder = engine::sanitize_folder_name(device.display_name.trim(), &fallback);
        self.log(format!(
            "{} skickar {} fil(er), {}",
            device.display_name,
            json["file_count"].as_u64().unwrap_or(0),
            human_size(size)
        ));
        let _ = self.jobs_tx.send(Invite {
            ticket: ticket.to_string(),
            endpoint_id: endpoint_id.to_string(),
            folder,
            size,
        });
    }

    /// One download at a time, like the app: a second accepted invite waits its turn.
    pub async fn run_receive_queue(&self) {
        let mut jobs = self.jobs_rx.lock().await;
        while let Some(invite) = jobs.recv().await {
            self.receive(invite).await;
        }
    }

    async fn receive(&self, invite: Invite) {
        // Best-effort, like the app: the sender learns "accepted", the transfer runs regardless.
        if let Err(e) = self.node.respond_paired_invite(&invite.endpoint_id, true).await {
            warn!("respond_paired_invite: {e:#}");
        }
        let output_dir = self.download_dir().join(&invite.folder);
        *self.receiving.lock().unwrap() =
            Some(format!("{} ({})", invite.folder, human_size(invite.size)));
        let result = async {
            let (relay_mode, discovery_mode) = self.transfer_network().await?;
            let options = ReceiveOptions {
                output_dir: Some(output_dir.clone()),
                relay_mode,
                discovery_mode,
                magic_ipv4_addr: None,
                magic_ipv6_addr: None,
            };
            let (_keep_open, cancel_rx) = tokio::sync::oneshot::channel();
            engine::download(invite.ticket, options, None, cancel_rx).await
        }
        .await;
        *self.receiving.lock().unwrap() = None;
        match result {
            Ok(r) => {
                self.log(format!("Mottaget från {}: {} → {}", invite.folder, r.message, output_dir.display()));
                self.notify(
                    "DashBeam",
                    &format!("Fil från {} ({}) sparad i {}", invite.folder, human_size(invite.size), output_dir.display()),
                )
                .await;
            }
            Err(e) => {
                error!("download failed: {e:#}");
                self.log(format!("Mottagning från {} misslyckades: {e:#}", invite.folder));
            }
        }
    }

    pub fn outbox_dir(&self) -> PathBuf {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        self.data_dir.join("outbox").join(format!("{}-{id}", now_ms()))
    }

    /// Starts a share and invites the device; `cleanup` is deleted when the share ends.
    pub fn send(&self, device_id: String, paths: Vec<PathBuf>, cleanup: Option<PathBuf>) -> anyhow::Result<()> {
        let device = self
            .device(&device_id)
            .filter(|d| d.pairing_status == PairingStatus::Active)
            .context("okänd eller inte aktiv enhet")?;
        anyhow::ensure!(!paths.is_empty(), "inga filer valda");
        let (count, size) = paths.iter().fold((0u32, 0u64), |(c, s), p| {
            let (pc, ps) = count_files(p);
            (c + pc, s + ps)
        });
        let name = if paths.len() == 1 {
            paths[0].file_name().unwrap_or_default().to_string_lossy().into_owned()
        } else {
            format!("{} objekt", paths.len())
        };
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        {
            let mut sends = self.sends.lock().unwrap();
            sends.insert(
                0,
                SendStatus {
                    id,
                    device_id: device.endpoint_id.clone(),
                    device: device.display_name.clone(),
                    name: name.clone(),
                    size,
                    state: "Förbereder".into(),
                    done: false,
                    at: now_ms(),
                },
            );
            sends.truncate(20);
        }
        self.log(format!("Skickar {name} ({}) till {}", human_size(size), device.display_name));

        let app = self.clone();
        tokio::spawn(async move {
            let outcome = app.run_send(id, &device, paths, name, count, size).await;
            let (state, line) = match outcome {
                Ok(state) => (state.clone(), format!("Skicka till {}: {state}", device.display_name)),
                Err(e) => (format!("Fel: {e:#}"), format!("Skicka till {} misslyckades: {e:#}", device.display_name)),
            };
            app.set_send(id, &state, true);
            app.log(line);
            if let Some(dir) = cleanup {
                let _ = tokio::fs::remove_dir_all(dir).await;
            }
        });
        Ok(())
    }

    async fn run_send(
        &self,
        id: u64,
        device: &PairedDeviceInfo,
        paths: Vec<PathBuf>,
        name: String,
        count: u32,
        size: u64,
    ) -> anyhow::Result<String> {
        let (relay_mode, discovery_mode) = self.transfer_network().await?;
        let options = SendOptions {
            relay_mode,
            discovery_mode,
            ticket_type: AddrInfoOptions::RelayAndAddresses,
            magic_ipv4_addr: None,
            magic_ipv6_addr: None,
        };
        let metadata = FileMetadata {
            file_name: name,
            item_count: paths.len() as u32,
            size,
            thumbnail: None,
            mime_type: None,
            items: None,
        };
        let share = engine::start_share_items(paths, options, &None, Some(metadata)).await?;
        self.set_send(id, "Väntar på mottagaren", false);
        let delivered = self
            .node
            .invite_paired_device(&device.endpoint_id, &share.ticket, count, size)
            .await?;
        anyhow::ensure!(delivered, "enheten svarar inte (är appen igång?)");

        let started = Instant::now();
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            if share.completed_peers() > 0 {
                return Ok("Klar".into());
            }
            if self.send_state(id).is_some_and(|s| s.starts_with("Nekad")) {
                return Ok("Nekad av mottagaren".into());
            }
            if started.elapsed() > SEND_WINDOW {
                return Ok("Tidsgräns, mottagaren hämtade aldrig".into());
            }
        }
    }

    fn send_state(&self, id: u64) -> Option<String> {
        self.sends.lock().unwrap().iter().find(|s| s.id == id).map(|s| s.state.clone())
    }

    fn set_send(&self, id: u64, state: &str, done: bool) {
        if let Some(s) = self.sends.lock().unwrap().iter_mut().find(|s| s.id == id) {
            s.state = state.into();
            s.done = done;
        }
    }

    fn update_send_for_device(&self, endpoint_id: &str, state: &str) {
        if let Some(s) = self
            .sends
            .lock()
            .unwrap()
            .iter_mut()
            .find(|s| !s.done && s.device_id.eq_ignore_ascii_case(endpoint_id))
        {
            s.state = state.into();
        }
    }

    fn supervisor_token() -> Option<String> {
        std::env::var("SUPERVISOR_TOKEN").ok().filter(|t| !t.is_empty())
    }

    /// Home Assistant notifications; a no-op outside the add-on.
    pub async fn notify(&self, title: &str, message: &str) {
        let Some(token) = Self::supervisor_token() else { return };
        let s = self.settings();
        let body = serde_json::json!({ "title": title, "message": message });
        let mut targets = Vec::new();
        if s.notify_persistent {
            targets.push("persistent_notification/create".to_string());
        }
        if let Some(service) = s.notify_service.as_deref().and_then(|n| n.strip_prefix("notify.")) {
            targets.push(format!("notify/{service}"));
        }
        for target in targets {
            let r = self
                .http
                .post(format!("http://supervisor/core/api/services/{target}"))
                .bearer_auth(&token)
                .json(&body)
                .send()
                .await;
            if let Err(e) = r.and_then(|r| r.error_for_status()) {
                warn!("notify {target}: {e}");
            }
        }
    }

    /// `notify.*` services Home Assistant offers, for the settings dropdown.
    pub async fn notify_services(&self) -> Vec<String> {
        let Some(token) = Self::supervisor_token() else { return Vec::new() };
        let Ok(r) = self
            .http
            .get("http://supervisor/core/api/services")
            .bearer_auth(token)
            .send()
            .await
        else {
            return Vec::new();
        };
        let Ok(domains) = r.json::<Vec<serde_json::Value>>().await else { return Vec::new() };
        let mut names: Vec<String> = domains
            .iter()
            .filter(|d| d["domain"] == "notify")
            .flat_map(|d| d["services"].as_object().map(|m| m.keys().cloned().collect::<Vec<_>>()).unwrap_or_default())
            .filter(|n| n != "persistent_notification" && n != "send_message")
            .map(|n| format!("notify.{n}"))
            .collect();
        names.sort();
        names
    }
}

fn canonical(path: &Path) -> anyhow::Result<PathBuf> {
    let p = std::fs::canonicalize(path).with_context(|| format!("{} finns inte", path.display()))?;
    // Windows canonicalize adds \\?\, which the iroh export and the UI do not want.
    #[cfg(windows)]
    let p = PathBuf::from(p.to_string_lossy().trim_start_matches(r"\\?\").to_string());
    Ok(p)
}

fn count_files(path: &Path) -> (u32, u64) {
    let Ok(meta) = std::fs::metadata(path) else { return (0, 0) };
    if meta.is_file() {
        return (1, meta.len());
    }
    let Ok(entries) = std::fs::read_dir(path) else { return (0, 0) };
    entries.flatten().fold((0, 0), |(c, s), e| {
        let (ec, es) = count_files(&e.path());
        (c + ec, s + es)
    })
}

pub fn human_size(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "kB", "MB", "GB", "TB"];
    let mut v = bytes as f64;
    let mut u = 0;
    while v >= 1000.0 && u < UNITS.len() - 1 {
        v /= 1000.0;
        u += 1;
    }
    if u == 0 { format!("{bytes} B") } else { format!("{v:.1} {}", UNITS[u]) }
}
