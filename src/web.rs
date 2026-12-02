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
    let p = app.open_pairing(b.minutes.unwrap_or(15).clamp(1, 1440)).await?;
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
    app.log(format!(
        "{}: {}",
        d.display_name,
        if b.trusted { "tar emot automatiskt" } else { "tar inte emot längre" }
    ));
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
        return Err(anyhow::anyhow!("ogiltigt namn").into());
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
