use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;

use axum::extract::{ConnectInfo, DefaultBodyLimit, Multipart, Query, Request, State};
use axum::http::StatusCode;
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::io::AsyncWriteExt;

use crate::app::App;

struct ApiError(anyhow::Error);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (StatusCode::BAD_REQUEST, format!("{:#}", self.0)).into_response()
    }
}

impl<E: Into<anyhow::Error>> From<E> for ApiError {
    fn from(e: E) -> Self {
        ApiError(e.into())
    }
}

type ApiResult<T> = Result<T, ApiError>;

pub async fn serve(app: App, port: u16, allow: Option<IpAddr>) -> anyhow::Result<()> {
    let router = Router::new()
        .route("/", get(|| async { Html(include_str!("index.html")) }))
        .route("/api/status", get(status))
        .route("/api/pair/open", post(pair_open))
        .route("/api/pair/close", post(pair_close))
        .route("/api/devices/trust", post(trust))
        .route("/api/devices/forget", post(forget))
        .route("/api/browse", get(browse))
        .route("/api/mkdir", post(mkdir))
        .route("/api/download-dir", post(set_download_dir))
        .route("/api/send/path", post(send_path))
        .route("/api/send/upload", post(send_upload))
        .route("/api/settings", get(get_settings))
        .route("/api/settings/name", post(set_name))
        .route("/api/settings/language", post(set_language))
        .route("/locales/{lang}", get(locale))
        .route("/api/settings/relay-status", get(relay_status))
        .route("/api/settings/discoverability", post(set_discoverability))
        .route("/api/settings/general", post(set_general))
        .route("/api/settings/notify", post(set_notify))
        .route("/api/settings/network", post(set_network))
        .route("/api/settings/verify-relays", post(verify_relays))
        .route("/api/settings/verify-discovery", post(verify_discovery))
        .route("/api/download-dir/reset", post(reset_download_dir))
        .route("/api/log/clear", post(clear_log))
        .layer(DefaultBodyLimit::disable())
        // Ingress is the only way in on HA: everything else on the LAN is refused.
        .layer(middleware::from_fn(move |ConnectInfo(peer): ConnectInfo<SocketAddr>, req: Request, next: Next| async move {
            if allow.is_some_and(|ip| ip != peer.ip()) {
                return StatusCode::FORBIDDEN.into_response();
            }
            next.run(req).await
        }))
        .with_state(app);
    let listener = tokio::net::TcpListener::bind(("0.0.0.0", port)).await?;
    tracing::info!(port, ?allow, "web page listening");
    axum::serve(listener, router.into_make_service_with_connect_info::<SocketAddr>()).await?;
    Ok(())
}

async fn status(State(app): State<App>) -> ApiResult<Json<serde_json::Value>> {
    let info = app.node.device_info();
    let pairing = app.pairing().map(|p| {
        let qr = qrcode::QrCode::new(p.code.as_bytes())
            .map(|q| {
                q.render::<qrcode::render::svg::Color>()
                    .min_dimensions(220, 220)
                    .build()
            })
            .unwrap_or_default();
        json!({ "code": p.code, "expires_at": p.expires_at, "qr": qr })
    });
    Ok(Json(json!({
        "version": env!("CARGO_PKG_VERSION"),
        "name": info.display_name,
        "endpoint_id": info.endpoint_id,
        "network_ready": app.node.is_network_ready(),
        "download_dir": app.download_dir(),
        "roots": app.browse_roots,
        "pairing": pairing,
        "devices": app.node.list_paired()?,
        "receiving": app.receiving(),
        "sends": app.sends(),
        "log": app.log_entries(),
        "now": crate::app::now_ms(),
    })))
}

#[derive(Deserialize)]
struct PairOpen {
    minutes: Option<u64>,
}

async fn pair_open(State(app): State<App>, Json(b): Json<PairOpen>) -> ApiResult<Json<serde_json::Value>> {
    let minutes = b.minutes.or(app.settings().pair_minutes).unwrap_or(15);
    let p = app.open_pairing(minutes.clamp(1, 1440)).await?;
    Ok(Json(json!(p)))
}

async fn pair_close(State(app): State<App>) -> StatusCode {
    app.close_pairing().await;
    StatusCode::NO_CONTENT
}

#[derive(Deserialize)]
struct Trust {
    id: String,
    trusted: bool,
}

async fn trust(State(app): State<App>, Json(b): Json<Trust>) -> ApiResult<StatusCode> {
    let d = app.node.trust_paired(&b.id, b.trusted)?;
    app.log(if b.trusted { "trustOn" } else { "trustOff" }, json!({ "name": d.display_name }));
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
struct Id {
    id: String,
}

async fn forget(State(app): State<App>, Json(b): Json<Id>) -> ApiResult<StatusCode> {
    app.node.forget_paired(&b.id).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
struct BrowseQuery {
    path: Option<PathBuf>,
}

#[derive(Serialize)]
struct Entry {
    name: String,
    path: PathBuf,
    dir: bool,
    size: u64,
    modified: u64,
}

async fn browse(State(app): State<App>, Query(q): Query<BrowseQuery>) -> ApiResult<Json<serde_json::Value>> {
    let Some(path) = q.path.filter(|p| !p.as_os_str().is_empty()) else {
        let entries: Vec<Entry> = app
            .browse_roots
            .iter()
            .map(|r| Entry {
                name: r.display().to_string(),
                path: r.clone(),
                dir: true,
                size: 0,
                modified: 0,
            })
            .collect();
        return Ok(Json(json!({ "path": null, "parent": null, "entries": entries })));
    };
    let path = app.inside_roots(&path)?;
    let mut entries = Vec::new();
    for e in std::fs::read_dir(&path)?.flatten() {
        let Ok(meta) = e.metadata() else { continue };
        let name = e.file_name().to_string_lossy().into_owned();
        if name.starts_with('.') {
            continue;
        }
        entries.push(Entry {
            name,
            path: e.path(),
            dir: meta.is_dir(),
            size: if meta.is_dir() { 0 } else { meta.len() },
            modified: meta
                .modified()
                .ok()
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0),
        });
    }
    entries.sort_by(|a, b| b.dir.cmp(&a.dir).then(a.name.to_lowercase().cmp(&b.name.to_lowercase())));
    let parent = path
        .parent()
        .filter(|p| app.browse_roots.iter().any(|r| p.starts_with(r)))
        .map(|p| p.to_path_buf());
    Ok(Json(json!({ "path": path, "parent": parent, "entries": entries })))
}

#[derive(Deserialize)]
struct Mkdir {
    path: PathBuf,
    name: String,
}

async fn mkdir(State(app): State<App>, Json(b): Json<Mkdir>) -> ApiResult<Json<serde_json::Value>> {
    let parent = app.inside_roots(&b.path)?;
    let name = engine::sanitize_folder_name(b.name.trim(), "");
    if name.is_empty() {
        return Err(anyhow::anyhow!("err.invalidName").into());
    }
    let dir = parent.join(name);
    std::fs::create_dir_all(&dir)?;
    Ok(Json(json!({ "path": dir })))
}

#[derive(Deserialize)]
struct PathBody {
    path: PathBuf,
}

async fn set_download_dir(State(app): State<App>, Json(b): Json<PathBody>) -> ApiResult<StatusCode> {
    app.set_download_dir(&b.path)?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
struct SendPath {
    device: String,
    paths: Vec<PathBuf>,
}

async fn send_path(State(app): State<App>, Json(b): Json<SendPath>) -> ApiResult<StatusCode> {
    let paths = b
        .paths
        .iter()
        .map(|p| app.inside_roots(p))
        .collect::<anyhow::Result<Vec<_>>>()?;
    app.send(b.device, paths, None)?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
struct DeviceQuery {
    device: String,
}

async fn send_upload(
    State(app): State<App>,
    Query(q): Query<DeviceQuery>,
    mut multipart: Multipart,
) -> ApiResult<StatusCode> {
    let dir = app.outbox_dir();
    tokio::fs::create_dir_all(&dir).await?;
    let result = async {
        let mut paths = Vec::new();
        while let Some(mut field) = multipart.next_field().await? {
            let Some(name) = field
                .file_name()
                .and_then(|n| std::path::Path::new(n).file_name())
                .map(|n| n.to_owned())
            else {
                continue;
            };
            let path = dir.join(name);
            let mut file = tokio::fs::File::create(&path).await?;
            while let Some(chunk) = field.chunk().await? {
                file.write_all(&chunk).await?;
            }
            file.flush().await?;
            paths.push(path);
        }
        app.send(q.device, paths, Some(dir.clone()))
    }
    .await;
    if result.is_err() {
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }
    result?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_settings(State(app): State<App>) -> Json<serde_json::Value> {
    let s = app.settings();
    Json(json!({
        "settings": s,
        "notify_services": app.notify_services().await,
        "in_home_assistant": std::env::var("SUPERVISOR_TOKEN").is_ok_and(|t| !t.is_empty()),
        "language": app.language().await,
        "ha_language": app.ha_language(),
        "languages": serde_json::from_str::<serde_json::Value>(crate::locales::LANGUAGES).unwrap_or_default(),
    }))
}

async fn locale(axum::extract::Path(lang): axum::extract::Path<String>) -> Response {
    let lang = lang.trim_end_matches(".json");
    match crate::locales::file(crate::locales::resolve(lang)) {
        Some(f) => ([(axum::http::header::CONTENT_TYPE, "application/json")], f).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

#[derive(Deserialize)]
struct Language {
    language: Option<String>,
}

async fn set_language(State(app): State<App>, Json(b): Json<Language>) -> ApiResult<StatusCode> {
    if let Some(l) = b.language.as_deref().filter(|l| *l != "auto") {
        if crate::locales::file(l).is_none() {
            return Err(anyhow::anyhow!("err.invalidName").into());
        }
    }
    app.set_language(b.language)?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
struct Name {
    name: String,
}

async fn set_name(State(app): State<App>, Json(b): Json<Name>) -> ApiResult<StatusCode> {
    app.set_device_name(&b.name)?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
struct DiscoverabilityBody {
    value: engine::Discoverability,
}

async fn set_discoverability(State(app): State<App>, Json(b): Json<DiscoverabilityBody>) -> ApiResult<StatusCode> {
    app.set_discoverability(b.value).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
struct General {
    trust_new_devices: bool,
    pair_minutes: u64,
    keep_history: bool,
    debug: bool,
}

async fn set_general(State(app): State<App>, Json(b): Json<General>) -> ApiResult<StatusCode> {
    app.set_general(b.trust_new_devices, b.pair_minutes, b.keep_history, b.debug)?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
struct Notify {
    persistent: bool,
    service: Option<String>,
    test: Option<bool>,
}

async fn set_notify(State(app): State<App>, Json(b): Json<Notify>) -> ApiResult<StatusCode> {
    app.set_notify(b.persistent, b.service)?;
    if b.test == Some(true) {
        app.notify("notify.test", &[]).await;
    }
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
struct Network {
    relay: crate::settings::RelaySettings,
    discovery: crate::settings::DiscoverySettings,
}

async fn set_network(State(app): State<App>, Json(b): Json<Network>) -> ApiResult<StatusCode> {
    app.set_network(b.relay, b.discovery).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn verify_relays(Json(b): Json<crate::settings::RelaySettings>) -> ApiResult<Json<serde_json::Value>> {
    let arg = b.arg().ok_or_else(|| anyhow::anyhow!("err.customRelayFirst"))?;
    let r = engine::verify_relays(arg).await.map_err(|e| anyhow::anyhow!(e))?;
    Ok(Json(json!(r)))
}

async fn verify_discovery(Json(b): Json<crate::settings::DiscoverySettings>) -> ApiResult<Json<serde_json::Value>> {
    let arg = b.arg().ok_or_else(|| anyhow::anyhow!("err.customDiscoveryFirst"))?;
    let r = engine::verify_discovery(arg).await.map_err(|e| anyhow::anyhow!(e))?;
    Ok(Json(json!(r)))
}

async fn relay_status(State(app): State<App>) -> ApiResult<Json<serde_json::Value>> {
    let r = engine::get_relay_status(app.settings().relay.arg()).await.map_err(|e| anyhow::anyhow!(e))?;
    Ok(Json(json!(r)))
}

async fn reset_download_dir(State(app): State<App>) -> ApiResult<StatusCode> {
    app.reset_download_dir()?;
    Ok(StatusCode::NO_CONTENT)
}

async fn clear_log(State(app): State<App>) -> StatusCode {
    app.clear_log();
    StatusCode::NO_CONTENT
}
