use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::{self, Next};
use axum::response::sse::{Event, Sse};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::VecDeque;
use std::convert::Infallible;
use std::io::Write;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use subtle::ConstantTimeEq;
use tokio::net::TcpListener;
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio_stream::StreamExt;
use tokio_stream::wrappers::BroadcastStream;

const DASHBOARD_HTML: &str = include_str!("dashboard.html");
const DASHBOARD_CSS: &str = include_str!("dashboard.css");
const DASHBOARD_JS: &str = include_str!("dashboard.js");

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct DashboardSnapshot {
    pub server: ServerSnapshot,
    pub pool: Option<PoolSummary>,
    pub peers: Vec<PeerSnapshot>,
    pub discovery: DiscoverySnapshot,
    pub transactions: TransactionSnapshot,
    pub resources: ResourceSnapshot,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct PoolSummary {
    pub active: usize,
    pub dialing: usize,
    pub queued: usize,
    pub rejected: usize,
    pub total_attempts: u64,
    pub total_connections: u64,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct ServerSnapshot {
    pub state: String,
    pub version: String,
    #[serde(default)]
    pub local_dev: bool,
    pub uptime_seconds: u64,
    pub network_id: u64,
    pub genesis_hash: String,
    pub head_block: u64,
    pub head_timestamp: u64,
    pub execution_rpc_configured: bool,
    pub execution_head: Option<crate::execution_head::ExecutionHead>,
    pub execution_rpc_error: Option<String>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct PeerSnapshot {
    pub node_id: String,
    pub endpoint: String,
    pub state: String,
    pub client_id: Option<String>,
    pub eth_version: Option<u16>,
    pub last_activity_seconds_ago: Option<u64>,
    pub reconnect_attempts: Option<u64>,
    pub messages_received: u64,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct DiscoverySnapshot {
    pub state: String,
    pub verified_candidates: usize,
    pub rejected_candidates: Option<u64>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct TransactionSnapshot {
    pub eth_messages_received: u64,
    pub announcement_messages: u64,
    pub hashes_announced: u64,
    pub unique_transactions: u64,
    pub duplicate_announcements: u64,
    pub bodies_received: u64,
    pub fetch_requests: u64,
    pub requests_served: u64,
    pub relayed_bodies: u64,
    pub relayed_announcements: u64,
    pub relay_queue_drops: Option<u64>,
    pub cached_transactions: u64,
    pub pending_relay_bytes: Option<usize>,
}

#[derive(Clone, Debug, Serialize)]
pub struct HistoryPoint {
    pub timestamp: u64,
    pub connected_peers: usize,
    pub eth_messages_received: u64,
    pub relay_queue_drops: Option<u64>,
    pub cpu_percent: Option<f32>,
    pub resident_memory_bytes: Option<u64>,
}

#[derive(Clone, Debug, Serialize)]
pub struct ActivityEvent {
    pub timestamp: u64,
    pub category: String,
    pub message: String,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct ResourceSnapshot {
    pub process_cpu_percent: Option<f32>,
    pub resident_memory_bytes: Option<u64>,
}

pub fn update_health(snapshot: &mut DashboardSnapshot, shutting_down: bool) {
    let connected = snapshot.peers.iter().any(|peer| peer.state == "connected");
    let rpc_ok = if !snapshot.server.execution_rpc_configured {
        true
    } else if let Some(head) = &snapshot.server.execution_head {
        match std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
            Ok(now) => {
                let now = now.as_secs();
                snapshot.server.execution_rpc_error.is_none()
                    && now.saturating_sub(head.observed_at) <= 60
                    && (snapshot.server.network_id != 1
                        || (now.saturating_sub(head.timestamp) <= 300
                            && head.timestamp <= now.saturating_add(60)))
            }
            Err(error) => {
                tracing::error!(%error, "cannot evaluate health: invalid clock");
                false
            }
        }
    } else {
        false
    };
    snapshot.server.state = if shutting_down {
        "stopping"
    } else if connected
        && rpc_ok
        && !matches!(
            snapshot.discovery.state.as_str(),
            "starting" | "failed" | "stopped"
        )
    {
        "healthy"
    } else {
        "degraded"
    }
    .to_owned();
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum PeerAction {
    Add { enode: String },
    Disconnect { node_id: String },
    Reconnect { node_id: String },
    Ban { node_id: String, ttl_seconds: u64 },
    Unban { node_id: String },
    Discovery { pause: bool },
}

pub struct PeerCommand {
    pub action: PeerAction,
    pub reply: oneshot::Sender<Result<String, String>>,
}

#[derive(Clone)]
pub struct ControlPlane {
    snapshot: Arc<RwLock<DashboardSnapshot>>,
    events: broadcast::Sender<String>,
    viewer_token: Option<[u8; 32]>,
    operator_tokens: Vec<Credential>,
    local_dev: bool,
    audit: Option<Arc<Mutex<std::fs::File>>>,
    shutdown: Arc<AtomicBool>,
    rate: Arc<Mutex<RateLimits>>,
    next_command_id: Arc<AtomicU64>,
    commands: Option<mpsc::Sender<PeerCommand>>,
    history: Arc<RwLock<VecDeque<HistoryPoint>>>,
    activity: Arc<RwLock<VecDeque<ActivityEvent>>>,
    log_filter: Option<
        tracing_subscriber::reload::Handle<
            tracing_subscriber::EnvFilter,
            tracing_subscriber::Registry,
        >,
    >,
}

struct RateLimits {
    window_start: std::time::Instant,
    failures: u32,
    actions: u32,
}

#[derive(Clone)]
struct Credential {
    name: String,
    hash: [u8; 32],
}

#[derive(Clone)]
struct Actor(String);

impl ControlPlane {
    pub fn new(snapshot: DashboardSnapshot, shutdown: Arc<AtomicBool>) -> Self {
        let (events, _) = broadcast::channel(64);
        Self {
            snapshot: Arc::new(RwLock::new(snapshot)),
            events,
            viewer_token: None,
            operator_tokens: Vec::new(),
            local_dev: false,
            audit: None,
            shutdown,
            rate: Arc::new(Mutex::new(RateLimits {
                window_start: std::time::Instant::now(),
                failures: 0,
                actions: 0,
            })),
            next_command_id: Arc::new(AtomicU64::new(1)),
            commands: None,
            history: Arc::new(RwLock::new(VecDeque::new())),
            activity: Arc::new(RwLock::new(VecDeque::new())),
            log_filter: None,
        }
    }

    pub fn set_commands(&mut self, commands: mpsc::Sender<PeerCommand>) {
        self.commands = Some(commands);
    }

    pub fn set_log_filter(
        &mut self,
        filter: tracing_subscriber::reload::Handle<
            tracing_subscriber::EnvFilter,
            tracing_subscriber::Registry,
        >,
    ) {
        self.log_filter = Some(filter);
    }

    pub fn record_event(&self, category: &str, message: impl Into<String>) {
        let timestamp = match std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
            Ok(now) => now.as_secs(),
            Err(error) => {
                tracing::error!(%error, "cannot record control-plane event: invalid clock");
                return;
            }
        };
        let mut events = self
            .activity
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if events.len() >= 200 {
            events.pop_front();
        }
        events.push_back(ActivityEvent {
            timestamp,
            category: category.to_owned(),
            message: message.into().chars().take(512).collect(),
        });
    }

    pub fn configure_auth(
        &mut self,
        viewer_file: Option<&Path>,
        operator_file: Option<&Path>,
        audit_file: Option<&Path>,
        local_dev: bool,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            !local_dev || (viewer_file.is_none() && operator_file.is_none()),
            "local development mode cannot be combined with token files"
        );
        self.viewer_token = viewer_file.map(read_token_hash).transpose()?;
        self.operator_tokens = operator_file
            .map(read_operator_tokens)
            .transpose()?
            .unwrap_or_default();
        if !self.operator_tokens.is_empty() && audit_file.is_none() {
            anyhow::bail!("an audit file is required when the operator token is configured");
        }
        if self.operator_tokens.is_empty() && audit_file.is_some() && !local_dev {
            anyhow::bail!("an operator token is required when an audit file is configured");
        }
        if self.viewer_token.is_some_and(|viewer| {
            self.operator_tokens
                .iter()
                .any(|operator| operator.hash == viewer)
        }) {
            anyhow::bail!("viewer and operator tokens must be different");
        }
        self.audit = audit_file
            .map(|path| {
                let mut options = std::fs::OpenOptions::new();
                options.create(true).append(true);
                #[cfg(unix)]
                {
                    use std::os::unix::fs::OpenOptionsExt;
                    options.mode(0o600);
                }
                options.open(path).map(|file| Arc::new(Mutex::new(file)))
            })
            .transpose()?;
        self.local_dev = local_dev;
        self.update(|snapshot| snapshot.server.local_dev = local_dev);
        Ok(())
    }

    pub fn snapshot(&self) -> DashboardSnapshot {
        self.snapshot
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    pub fn update(&self, update: impl FnOnce(&mut DashboardSnapshot)) {
        let mut snapshot = self
            .snapshot
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        update(&mut snapshot);
    }

    pub async fn bind(address: SocketAddr) -> anyhow::Result<TcpListener> {
        anyhow::ensure!(
            address.ip().is_loopback(),
            "control-plane listener must bind to a loopback address"
        );
        Ok(TcpListener::bind(address).await?)
    }

    pub async fn serve(&self, listener: TcpListener) -> anyhow::Result<()> {
        let address = listener.local_addr()?;
        tracing::info!(%address, "control plane listening");
        let app = Router::new()
            .route("/", get(dashboard))
            .route("/dashboard.css", get(dashboard_css))
            .route("/dashboard.js", get(dashboard_js))
            .route("/healthz", get(health))
            .route("/api/v1/status", get(status))
            .route("/api/v1/events", get(events))
            .route("/api/v1/history", get(history))
            .route("/api/v1/activity-events", get(activity))
            .route("/api/v1/activity", get(activity))
            .route("/api/v1/actions/shutdown", post(shutdown))
            .route("/api/v1/actions/peer", post(peer_action))
            .route("/api/v1/actions/log-level", post(log_level))
            .route("/metrics", get(metrics))
            .layer(DefaultBodyLimit::max(16 * 1024))
            .with_state(self.clone())
            .layer(middleware::from_fn_with_state(
                (address.port(), self.clone()),
                validate_local_request,
            ));
        let publisher = self.clone();
        let publishing = tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
            loop {
                interval.tick().await;
                let snapshot = publisher.snapshot();
                match std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
                    Ok(now) => {
                        let point = HistoryPoint {
                            timestamp: now.as_secs(),
                            connected_peers: snapshot
                                .peers
                                .iter()
                                .filter(|peer| peer.state == "connected")
                                .count(),
                            eth_messages_received: snapshot.transactions.eth_messages_received,
                            relay_queue_drops: snapshot.transactions.relay_queue_drops,
                            cpu_percent: snapshot.resources.process_cpu_percent,
                            resident_memory_bytes: snapshot.resources.resident_memory_bytes,
                        };
                        let mut history = publisher
                            .history
                            .write()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        if history.len() >= 600 {
                            history.pop_front();
                        }
                        history.push_back(point);
                    }
                    Err(error) => tracing::error!(%error, "system clock is invalid"),
                }
                if publisher.events.receiver_count() == 0 {
                    continue;
                }
                match serde_json::to_string(&snapshot) {
                    Ok(event) => {
                        let _ = publisher.events.send(event);
                    }
                    Err(error) => {
                        tracing::error!(%error, "failed to serialize control-plane snapshot")
                    }
                }
            }
        });
        let result = axum::serve(listener, app).await;
        publishing.abort();
        result?;
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LogLevelAction {
    level: String,
}

async fn log_level(
    State(control_plane): State<ControlPlane>,
    Extension(actor): Extension<Actor>,
    Json(action): Json<LogLevelAction>,
) -> impl IntoResponse {
    if !matches!(
        action.level.as_str(),
        "off" | "error" | "warn" | "info" | "debug" | "trace"
    ) {
        return (StatusCode::BAD_REQUEST, "invalid log level".to_owned());
    }
    let Some(filter) = &control_plane.log_filter else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "log filter unavailable".to_owned(),
        );
    };
    let now = match std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
        Ok(now) => now.as_secs(),
        Err(_) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                "system clock is invalid".to_owned(),
            );
        }
    };
    if let Err(error) = write_audit(
        &control_plane,
        &serde_json::json!({"timestamp":now,"role":"operator","actor":actor.0,"action":"log_level","level":action.level,"result":"requested"}),
    ) {
        tracing::error!(%error, "failed to write control-plane audit log");
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "audit log write failed".to_owned(),
        );
    }
    let result = filter.reload(tracing_subscriber::EnvFilter::new(&action.level));
    let (status, message) = match result {
        Ok(()) => (StatusCode::OK, "log level updated".to_owned()),
        Err(error) => {
            tracing::error!(%error, "log filter reload failed");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "log filter reload failed".to_owned(),
            )
        }
    };
    if let Err(error) = write_audit(
        &control_plane,
        &serde_json::json!({"timestamp":now,"role":"operator","actor":actor.0,"action":"log_level","level":action.level,"result":message}),
    ) {
        tracing::error!(%error, "failed to write control-plane action result");
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "action result could not be audited; outcome may be unknown".to_owned(),
        );
    }
    control_plane.record_event("action", format!("log level {}: {message}", action.level));
    (status, message)
}

fn write_audit(control_plane: &ControlPlane, entry: &serde_json::Value) -> anyhow::Result<()> {
    if control_plane.local_dev && control_plane.audit.is_none() {
        tracing::warn!(%entry, "local development action (no audit file configured)");
        return Ok(());
    }
    let audit = control_plane
        .audit
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("audit log is unavailable"))?;
    let mut file = audit
        .lock()
        .map_err(|_| anyhow::anyhow!("audit log lock failed"))?;
    serde_json::to_writer(&mut *file, entry)?;
    writeln!(file)?;
    file.flush()?;
    Ok(())
}

async fn peer_action(
    State(control_plane): State<ControlPlane>,
    Extension(actor): Extension<Actor>,
    Json(action): Json<PeerAction>,
) -> impl IntoResponse {
    let Some(commands) = &control_plane.commands else {
        return (
            StatusCode::CONFLICT,
            "peer actions require multi-peer mode".to_owned(),
        );
    };
    let timestamp = match std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
        Ok(time) => time.as_secs(),
        Err(error) => {
            tracing::error!(%error, "system clock is invalid");
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                "system clock is invalid".to_owned(),
            );
        }
    };
    let id = control_plane
        .next_command_id
        .fetch_add(1, Ordering::Relaxed);
    let audit_entry = serde_json::json!({"timestamp": timestamp, "id": id, "role": "operator", "actor":actor.0, "action": action, "result": "requested"});
    if let Err(error) = write_audit(&control_plane, &audit_entry) {
        tracing::error!(%error, "failed to write control-plane audit log");
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "audit log write failed".to_owned(),
        );
    }
    let (reply, response) = oneshot::channel();
    let command = PeerCommand { action, reply };
    let (status, message) = if commands.try_send(command).is_err() {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "command queue unavailable or full".to_owned(),
        )
    } else {
        match tokio::time::timeout(std::time::Duration::from_secs(5), response).await {
            Ok(Ok(Ok(message))) => (StatusCode::ACCEPTED, message),
            Ok(Ok(Err(message))) => (StatusCode::CONFLICT, message),
            Ok(Err(_)) => (
                StatusCode::SERVICE_UNAVAILABLE,
                "command receiver stopped".to_owned(),
            ),
            Err(_) => (
                StatusCode::GATEWAY_TIMEOUT,
                "command timed out; its outcome may be unknown".to_owned(),
            ),
        }
    };
    let completion = serde_json::json!({"timestamp": timestamp, "id": id, "role": "operator", "actor":actor.0, "action": audit_entry["action"], "result": message, "http_status": status.as_u16()});
    if let Err(error) = write_audit(&control_plane, &completion) {
        tracing::error!(%error, "failed to write control-plane action result");
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "action result could not be audited; outcome may be unknown".to_owned(),
        );
    }
    let action_name = audit_entry["action"]["action"]
        .as_str()
        .unwrap_or("unknown");
    control_plane.record_event("action", format!("{action_name}: {message}"));
    (status, format!("command {id}: {message}"))
}

fn read_token_hash(path: &Path) -> anyhow::Result<[u8; 32]> {
    let token = std::fs::read_to_string(path)?;
    hash_token(token.trim_end_matches(['\r', '\n']))
}

fn hash_token(token: &str) -> anyhow::Result<[u8; 32]> {
    anyhow::ensure!(
        (32..=1024).contains(&token.len()) && token.bytes().all(|b| b.is_ascii_graphic()),
        "token must contain 32 to 1024 printable non-whitespace ASCII characters"
    );
    Ok(Sha256::digest(token.as_bytes()).into())
}

fn read_operator_tokens(path: &Path) -> anyhow::Result<Vec<Credential>> {
    let contents = std::fs::read_to_string(path)?;
    let lines: Vec<_> = contents.lines().collect();
    anyhow::ensure!(
        !lines.is_empty() && lines.len() <= 64,
        "operator file must contain 1 to 64 credentials"
    );
    let mut credentials: Vec<Credential> = Vec::new();
    for line in lines {
        let (name, token) = match line.split_once(':') {
            Some((name, token)) => (name, token),
            None if contents.lines().count() == 1 => ("operator", line),
            None => anyhow::bail!("multiple operator credentials must use name:token format"),
        };
        anyhow::ensure!(
            !name.is_empty()
                && name.len() <= 64
                && name
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-'),
            "invalid operator name"
        );
        let hash = hash_token(token)?;
        anyhow::ensure!(
            !credentials
                .iter()
                .any(|entry| entry.name == name || entry.hash == hash),
            "operator names and tokens must be unique"
        );
        credentials.push(Credential {
            name: name.to_owned(),
            hash,
        });
    }
    Ok(credentials)
}

fn token_matches(headers: &HeaderMap, expected: Option<&[u8; 32]>) -> bool {
    let Some(expected) = expected else {
        return false;
    };
    let Some(token) = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
    else {
        return false;
    };
    let digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
    bool::from(digest.ct_eq(expected))
}

fn operator_identity(headers: &HeaderMap, credentials: &[Credential]) -> Option<String> {
    let token = headers
        .get(axum::http::header::AUTHORIZATION)?
        .to_str()
        .ok()?
        .strip_prefix("Bearer ")?;
    let digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
    let mut identity = None;
    for credential in credentials {
        if bool::from(digest.ct_eq(&credential.hash)) {
            identity = Some(credential.name.clone());
        }
    }
    identity
}

async fn shutdown(
    State(control_plane): State<ControlPlane>,
    Extension(actor): Extension<Actor>,
) -> impl IntoResponse {
    let timestamp = match std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
        Ok(time) => time.as_secs(),
        Err(_) => return (StatusCode::SERVICE_UNAVAILABLE, "system clock is invalid"),
    };
    if let Err(error) = write_audit(
        &control_plane,
        &serde_json::json!({"timestamp":timestamp,"role":"operator","actor":actor.0,"action":"shutdown","result":"accepted"}),
    ) {
        tracing::error!(%error, "failed to write control-plane audit log");
        return (StatusCode::SERVICE_UNAVAILABLE, "audit log write failed");
    }
    control_plane.shutdown.store(true, Ordering::Relaxed);
    control_plane.record_event("action", "graceful shutdown requested");
    (StatusCode::ACCEPTED, "shutdown requested")
}

async fn dashboard() -> Html<&'static str> {
    Html(DASHBOARD_HTML)
}

async fn dashboard_css() -> impl IntoResponse {
    (
        [(axum::http::header::CONTENT_TYPE, "text/css; charset=utf-8")],
        DASHBOARD_CSS,
    )
}

async fn dashboard_js() -> impl IntoResponse {
    (
        [(
            axum::http::header::CONTENT_TYPE,
            "text/javascript; charset=utf-8",
        )],
        DASHBOARD_JS,
    )
}

async fn health(State(control_plane): State<ControlPlane>) -> impl IntoResponse {
    let status = control_plane.snapshot().server.state;
    let code = if status == "healthy" {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (code, Json(serde_json::json!({ "state": status })))
}

async fn status(State(control_plane): State<ControlPlane>) -> Json<DashboardSnapshot> {
    Json(control_plane.snapshot())
}

async fn history(State(control_plane): State<ControlPlane>) -> Json<Vec<HistoryPoint>> {
    Json(
        control_plane
            .history
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .cloned()
            .collect(),
    )
}

async fn activity(State(control_plane): State<ControlPlane>) -> Json<Vec<ActivityEvent>> {
    Json(
        control_plane
            .activity
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .rev()
            .cloned()
            .collect(),
    )
}

async fn metrics(State(control_plane): State<ControlPlane>) -> impl IntoResponse {
    (
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; version=0.0.4",
        )],
        render_prometheus(&control_plane.snapshot()),
    )
}

fn render_prometheus(snapshot: &DashboardSnapshot) -> String {
    use std::fmt::Write;

    let mut out = String::new();
    let mut peers_by_state: std::collections::BTreeMap<&str, u64> = Default::default();
    for peer in &snapshot.peers {
        *peers_by_state.entry(peer.state.as_str()).or_default() += 1;
    }

    let _ = writeln!(out, "# TYPE sentinel_uptime_seconds gauge");
    let _ = writeln!(
        out,
        "sentinel_uptime_seconds {}",
        snapshot.server.uptime_seconds
    );
    let _ = writeln!(out, "# TYPE sentinel_head_block gauge");
    let _ = writeln!(out, "sentinel_head_block {}", snapshot.server.head_block);
    let _ = writeln!(out, "# TYPE sentinel_peers gauge");
    for (state, count) in &peers_by_state {
        let _ = writeln!(out, "sentinel_peers{{state=\"{state}\"}} {count}");
    }
    let _ = writeln!(
        out,
        "# TYPE sentinel_discovery_candidate_events_total counter"
    );
    let _ = writeln!(
        out,
        "sentinel_discovery_candidate_events_total {}",
        snapshot.discovery.verified_candidates
    );
    if let Some(value) = snapshot.discovery.rejected_candidates {
        let _ = writeln!(
            out,
            "# TYPE sentinel_discovery_rejected_candidates_total counter"
        );
        let _ = writeln!(out, "sentinel_discovery_rejected_candidates_total {value}");
    }

    let counters = [
        (
            "sentinel_transaction_announcement_messages_total",
            snapshot.transactions.announcement_messages,
        ),
        (
            "sentinel_transaction_hashes_announced_total",
            snapshot.transactions.hashes_announced,
        ),
        (
            "sentinel_transactions_unique_total",
            snapshot.transactions.unique_transactions,
        ),
        (
            "sentinel_transaction_duplicate_announcements_total",
            snapshot.transactions.duplicate_announcements,
        ),
        (
            "sentinel_transaction_bodies_received_total",
            snapshot.transactions.bodies_received,
        ),
        (
            "sentinel_transaction_fetch_requests_total",
            snapshot.transactions.fetch_requests,
        ),
        (
            "sentinel_transaction_requests_served_total",
            snapshot.transactions.requests_served,
        ),
        (
            "sentinel_relayed_bodies_total",
            snapshot.transactions.relayed_bodies,
        ),
        (
            "sentinel_relayed_announcements_total",
            snapshot.transactions.relayed_announcements,
        ),
    ];
    for (name, value) in counters {
        let _ = writeln!(out, "# TYPE {name} counter");
        let _ = writeln!(out, "{name} {value}");
    }

    let gauges = [(
        "sentinel_cached_transactions",
        snapshot.transactions.cached_transactions as f64,
    )];
    for (name, value) in gauges {
        let _ = writeln!(out, "# TYPE {name} gauge");
        let _ = writeln!(out, "{name} {value}");
    }
    for (name, value) in [
        (
            "sentinel_relay_queue_drops_total",
            snapshot.transactions.relay_queue_drops.map(|v| v as f64),
        ),
        (
            "sentinel_pending_relay_bytes",
            snapshot.transactions.pending_relay_bytes.map(|v| v as f64),
        ),
        (
            "sentinel_process_resident_memory_bytes",
            snapshot.resources.resident_memory_bytes.map(|v| v as f64),
        ),
        (
            "sentinel_process_cpu_percent",
            snapshot.resources.process_cpu_percent.map(f64::from),
        ),
    ] {
        if let Some(value) = value {
            let _ = writeln!(out, "{name} {value}");
        }
    }
    out
}

async fn events(
    State(control_plane): State<ControlPlane>,
) -> Sse<impl tokio_stream::Stream<Item = Result<Event, Infallible>>> {
    let stream =
        BroadcastStream::new(control_plane.events.subscribe()).filter_map(
            |message| match message {
                Ok(snapshot) => Some(Ok(Event::default().event("snapshot").data(snapshot))),
                Err(tokio_stream::wrappers::errors::BroadcastStreamRecvError::Lagged(_)) => {
                    Some(Ok(Event::default().event("resync").data("{}")))
                }
            },
        );
    Sse::new(stream)
}

async fn validate_local_request(
    State((port, control_plane)): State<(u16, ControlPlane)>,
    mut request: Request,
    next: Next,
) -> Response {
    let headers = request.headers();
    if !valid_host(headers, port) || !valid_origin(headers, port) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let is_write = request.method() != axum::http::Method::GET;
    let public_asset = matches!(
        request.uri().path(),
        "/" | "/dashboard.css" | "/dashboard.js"
    );
    let auth_required = is_write
        || (!public_asset
            && (control_plane.viewer_token.is_some() || !control_plane.operator_tokens.is_empty()));
    if auth_required {
        let mut limits = match control_plane.rate.lock() {
            Ok(limits) => limits,
            Err(_) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
        };
        reset_limits(&mut limits);
        if limits.failures >= 20 {
            return StatusCode::TOO_MANY_REQUESTS.into_response();
        }
    }
    if is_write {
        let actor = if control_plane.local_dev {
            "local-dev".to_owned()
        } else {
            let Some(actor) = operator_identity(headers, &control_plane.operator_tokens) else {
                return auth_failure(&control_plane);
            };
            actor
        };
        if headers
            .get("x-sentinel-action")
            .and_then(|v| v.to_str().ok())
            != Some("1")
            || headers
                .get(axum::http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                != Some("application/json")
        {
            return StatusCode::FORBIDDEN.into_response();
        }
        let allowed = {
            let mut limits = match control_plane.rate.lock() {
                Ok(limits) => limits,
                Err(_) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
            };
            reset_limits(&mut limits);
            limits.actions += 1;
            limits.actions <= 20
        };
        if !allowed {
            return StatusCode::TOO_MANY_REQUESTS.into_response();
        }
        request.extensions_mut().insert(Actor(actor));
    } else if !public_asset
        && (control_plane.viewer_token.is_some() || !control_plane.operator_tokens.is_empty())
        && !token_matches(headers, control_plane.viewer_token.as_ref())
        && operator_identity(headers, &control_plane.operator_tokens).is_none()
    {
        return auth_failure(&control_plane);
    }
    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    headers.insert(
        axum::http::header::CACHE_CONTROL,
        "no-store".parse().unwrap(),
    );
    headers.insert(
        axum::http::header::X_CONTENT_TYPE_OPTIONS,
        "nosniff".parse().unwrap(),
    );
    headers.insert(
        axum::http::header::CONTENT_SECURITY_POLICY,
        "default-src 'self'; script-src 'self'; style-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'"
            .parse().unwrap(),
    );
    response
}

fn reset_limits(limits: &mut RateLimits) {
    if limits.window_start.elapsed() >= std::time::Duration::from_secs(60) {
        limits.window_start = std::time::Instant::now();
        limits.failures = 0;
        limits.actions = 0;
    }
}

fn auth_failure(control_plane: &ControlPlane) -> Response {
    let mut limits = match control_plane.rate.lock() {
        Ok(limits) => limits,
        Err(_) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
    };
    reset_limits(&mut limits);
    limits.failures = limits.failures.saturating_add(1);
    if limits.failures > 20 {
        StatusCode::TOO_MANY_REQUESTS.into_response()
    } else {
        StatusCode::UNAUTHORIZED.into_response()
    }
}

fn valid_host(headers: &HeaderMap, port: u16) -> bool {
    let Some(host) = headers
        .get(axum::http::header::HOST)
        .and_then(|value| value.to_str().ok())
    else {
        return false;
    };
    host == format!("localhost:{port}")
        || host == format!("127.0.0.1:{port}")
        || host == format!("[::1]:{port}")
        || (port == 80 && (host == "localhost" || host == "127.0.0.1" || host == "[::1]"))
}

fn valid_origin(headers: &HeaderMap, port: u16) -> bool {
    let Some(value) = headers.get(axum::http::header::ORIGIN) else {
        return true;
    };
    let Ok(origin) = value.to_str() else {
        return false;
    };
    origin == format!("http://localhost:{port}")
        || origin == format!("http://127.0.0.1:{port}")
        || origin == format!("http://[::1]:{port}")
        || (port == 80
            && (origin == "http://localhost"
                || origin == "http://127.0.0.1"
                || origin == "http://[::1]"))
}

pub fn default_bind_address() -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8765)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn health_requires_peer_and_fresh_configured_rpc() {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let mut snapshot = DashboardSnapshot {
            server: ServerSnapshot {
                network_id: 1,
                execution_rpc_configured: true,
                execution_head: Some(crate::execution_head::ExecutionHead {
                    number: 42,
                    hash: "test".to_owned(),
                    timestamp: now,
                    observed_at: now,
                }),
                ..ServerSnapshot::default()
            },
            peers: vec![PeerSnapshot {
                state: "connected".to_owned(),
                ..PeerSnapshot::default()
            }],
            ..DashboardSnapshot::default()
        };
        update_health(&mut snapshot, false);
        assert_eq!(snapshot.server.state, "healthy");
        snapshot.discovery.state = "starting".to_owned();
        update_health(&mut snapshot, false);
        assert_eq!(snapshot.server.state, "degraded");
        snapshot.discovery.state = "running".to_owned();
        snapshot.server.execution_head.as_mut().unwrap().observed_at = now - 61;
        update_health(&mut snapshot, false);
        assert_eq!(snapshot.server.state, "degraded");
        snapshot.server.execution_head.as_mut().unwrap().observed_at = now;
        snapshot.server.execution_head.as_mut().unwrap().timestamp = now - 301;
        update_health(&mut snapshot, false);
        assert_eq!(snapshot.server.state, "degraded");
        update_health(&mut snapshot, true);
        assert_eq!(snapshot.server.state, "stopping");
    }

    #[test]
    fn control_plane_snapshot_updates_and_clones() {
        let control_plane = ControlPlane::new(
            DashboardSnapshot::default(),
            Arc::new(AtomicBool::new(false)),
        );
        control_plane.update(|snapshot| snapshot.server.state = "healthy".to_owned());
        assert_eq!(control_plane.snapshot().server.state, "healthy");
    }

    #[test]
    fn only_loopback_host_and_origin_are_accepted() {
        let headers = HeaderMap::from_iter([
            (axum::http::header::HOST, "localhost:8765".parse().unwrap()),
            (
                axum::http::header::ORIGIN,
                "http://localhost:8765".parse().unwrap(),
            ),
        ]);
        assert!(valid_host(&headers, 8765));
        assert!(valid_origin(&headers, 8765));

        let mut hostile = headers;
        hostile.insert(
            axum::http::header::HOST,
            "evil.example:8765".parse().unwrap(),
        );
        assert!(!valid_host(&hostile, 8765));
    }

    #[test]
    fn prometheus_rendering_groups_peers_and_exposes_relay_counters() {
        let snapshot = DashboardSnapshot {
            peers: vec![
                PeerSnapshot {
                    state: "connected".to_owned(),
                    ..PeerSnapshot::default()
                },
                PeerSnapshot {
                    state: "connected".to_owned(),
                    ..PeerSnapshot::default()
                },
                PeerSnapshot {
                    state: "reconnecting".to_owned(),
                    ..PeerSnapshot::default()
                },
            ],
            transactions: TransactionSnapshot {
                relay_queue_drops: Some(3),
                ..TransactionSnapshot::default()
            },
            discovery: DiscoverySnapshot {
                rejected_candidates: Some(7),
                ..DiscoverySnapshot::default()
            },
            ..DashboardSnapshot::default()
        };
        let body = render_prometheus(&snapshot);
        assert!(body.contains("sentinel_peers{state=\"connected\"} 2\n"));
        assert!(body.contains("sentinel_peers{state=\"reconnecting\"} 1\n"));
        assert!(body.contains("sentinel_relay_queue_drops_total 3\n"));
        assert!(body.contains("sentinel_discovery_rejected_candidates_total 7\n"));
    }

    #[tokio::test]
    async fn serves_status_and_rejects_cross_origin_requests() {
        let control_plane = ControlPlane::new(
            DashboardSnapshot {
                server: ServerSnapshot {
                    state: "healthy".to_owned(),
                    network_id: 1,
                    ..ServerSnapshot::default()
                },
                ..DashboardSnapshot::default()
            },
            Arc::new(AtomicBool::new(false)),
        );
        control_plane.record_event("test", "example event");
        let listener = ControlPlane::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            control_plane.serve(listener).await.unwrap();
        });
        let client = reqwest::Client::new();
        let endpoint = format!("http://{address}/api/v1/status");

        let status: DashboardSnapshot = client
            .get(&endpoint)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(status.server.state, "healthy");
        assert_eq!(status.server.network_id, 1);

        let activity = client
            .get(format!("http://{address}/api/v1/activity-events"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json::<serde_json::Value>()
            .await
            .unwrap();
        let legacy_activity = client
            .get(format!("http://{address}/api/v1/activity"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json::<serde_json::Value>()
            .await
            .unwrap();
        assert_eq!(activity, legacy_activity);
        assert_eq!(activity[0]["message"], "example event");

        let rejected = client
            .get(&endpoint)
            .header("Origin", "http://example.test")
            .send()
            .await
            .unwrap();
        assert_eq!(rejected.status(), StatusCode::FORBIDDEN);
        let action = format!("http://{address}/api/v1/actions/shutdown");
        let rejected = client
            .post(action)
            .header("X-Sentinel-Action", "1")
            .json(&serde_json::json!({}))
            .send()
            .await
            .unwrap();
        assert_eq!(rejected.status(), StatusCode::UNAUTHORIZED);
        assert!(
            ControlPlane::bind("0.0.0.0:0".parse().unwrap())
                .await
                .is_err()
        );
        server.abort();
    }

    #[tokio::test]
    async fn local_dev_allows_actions_without_token_but_keeps_request_checks() {
        let directory = tempfile::tempdir().unwrap();
        for persist_audit in [false, true] {
            let audit = directory.path().join("local-audit.jsonl");
            let shutdown_flag = Arc::new(AtomicBool::new(false));
            let mut panel =
                ControlPlane::new(DashboardSnapshot::default(), Arc::clone(&shutdown_flag));
            let audit_file = persist_audit.then_some(audit.as_path());
            panel.configure_auth(None, None, audit_file, true).unwrap();
            let listener = ControlPlane::bind("127.0.0.1:0".parse().unwrap())
                .await
                .unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move { panel.serve(listener).await.unwrap() });
            let client = reqwest::Client::new();
            let base = format!("http://{address}");
            let snapshot: DashboardSnapshot = client
                .get(format!("{base}/api/v1/status"))
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            assert!(snapshot.server.local_dev);
            let action = format!("{base}/api/v1/actions/shutdown");
            let response = client
                .post(&action)
                .json(&serde_json::json!({}))
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::FORBIDDEN);
            let response = client
                .post(&action)
                .header("X-Sentinel-Action", "1")
                .header("Origin", "http://example.test")
                .json(&serde_json::json!({}))
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::FORBIDDEN);
            assert!(!shutdown_flag.load(Ordering::Relaxed));
            let response = client
                .post(&action)
                .header("X-Sentinel-Action", "1")
                .json(&serde_json::json!({}))
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::ACCEPTED);
            assert!(shutdown_flag.load(Ordering::Relaxed));
            if persist_audit {
                let entry: serde_json::Value = serde_json::from_str(
                    std::fs::read_to_string(&audit)
                        .unwrap()
                        .lines()
                        .last()
                        .unwrap(),
                )
                .unwrap();
                assert_eq!(entry["actor"], "local-dev");
                assert_eq!(entry["action"], "shutdown");
            }
            server.abort();
        }
    }

    #[test]
    fn local_dev_rejects_token_configuration() {
        let mut panel = ControlPlane::new(
            DashboardSnapshot::default(),
            Arc::new(AtomicBool::new(false)),
        );
        assert!(
            panel
                .configure_auth(Some(Path::new("unused")), None, None, true)
                .is_err()
        );
        assert!(
            panel
                .configure_auth(None, Some(Path::new("unused")), None, true)
                .is_err()
        );
    }

    #[tokio::test]
    async fn operator_actions_require_token_csrf_headers_and_audit() {
        use tracing_subscriber::prelude::*;
        let directory = tempfile::tempdir().unwrap();
        let viewer_file = directory.path().join("viewer");
        let operator_file = directory.path().join("operator");
        let audit_file = directory.path().join("audit.jsonl");
        let viewer = "v".repeat(32);
        let operator = "o".repeat(32);
        std::fs::write(&viewer_file, &viewer).unwrap();
        std::fs::write(
            &operator_file,
            format!("alice:{operator}\nbob:{}", "b".repeat(32)),
        )
        .unwrap();
        let shutdown_flag = Arc::new(AtomicBool::new(false));
        let mut panel = ControlPlane::new(DashboardSnapshot::default(), Arc::clone(&shutdown_flag));
        panel
            .configure_auth(
                Some(&viewer_file),
                Some(&operator_file),
                Some(&audit_file),
                false,
            )
            .unwrap();
        let (filter, handle) =
            tracing_subscriber::reload::Layer::new(tracing_subscriber::EnvFilter::new("info"));
        let _subscriber = tracing_subscriber::registry().with(filter);
        panel.set_log_filter(handle);
        let (commands, mut receiver) = mpsc::channel::<PeerCommand>(1);
        panel.set_commands(commands);
        let responder = tokio::spawn(async move {
            let command = receiver.recv().await.unwrap();
            assert!(matches!(command.action, PeerAction::Add { .. }));
            command.reply.send(Ok("peer queued".to_owned())).unwrap();
        });
        let listener = ControlPlane::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { panel.serve(listener).await.unwrap() });
        let client = reqwest::Client::new();
        let base = format!("http://{address}");
        let dashboard = client.get(&base).send().await.unwrap();
        assert_eq!(dashboard.status(), StatusCode::OK);
        assert!(
            !dashboard.headers()[axum::http::header::CONTENT_SECURITY_POLICY]
                .to_str()
                .unwrap()
                .contains("'unsafe-inline'")
        );
        assert_eq!(
            client
                .get(format!("{base}/dashboard.js"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert_eq!(
            client
                .get(format!("{base}/dashboard.css"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert_eq!(
            client
                .get(format!("{base}/api/v1/status"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            client
                .get(format!("{base}/api/v1/status"))
                .bearer_auth(&viewer)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert_eq!(
            client
                .post(format!("{base}/api/v1/actions/log-level"))
                .bearer_auth(&operator)
                .header("X-Sentinel-Action", "1")
                .json(&serde_json::json!({"level":"debug"}))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert_eq!(
            client
                .post(format!("{base}/api/v1/actions/peer"))
                .bearer_auth(&operator)
                .header("X-Sentinel-Action", "1")
                .json(&serde_json::json!({"action":"add","enode":"enode://test"}))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::ACCEPTED
        );
        responder.await.unwrap();
        assert_eq!(
            client
                .get(format!("{base}/api/v1/status"))
                .bearer_auth("b".repeat(32))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        let action = format!("{base}/api/v1/actions/shutdown");
        assert_eq!(
            client
                .post(&action)
                .bearer_auth(&viewer)
                .header("X-Sentinel-Action", "1")
                .json(&serde_json::json!({}))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            client
                .post(&action)
                .bearer_auth(&operator)
                .json(&serde_json::json!({}))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::FORBIDDEN
        );
        assert!(!shutdown_flag.load(Ordering::Relaxed));
        assert_eq!(
            client
                .post(&action)
                .bearer_auth(&operator)
                .header("X-Sentinel-Action", "1")
                .json(&serde_json::json!({}))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::ACCEPTED
        );
        assert!(shutdown_flag.load(Ordering::Relaxed));
        let line = std::fs::read_to_string(audit_file).unwrap();
        let entry: serde_json::Value = serde_json::from_str(line.lines().last().unwrap()).unwrap();
        assert_eq!(entry["action"], "shutdown");
        assert_eq!(entry["role"], "operator");
        assert_eq!(entry["actor"], "alice");
        assert!(!line.contains(&operator));
        for _ in 0..20 {
            let _ = client
                .get(format!("{base}/api/v1/status"))
                .bearer_auth("invalid")
                .send()
                .await
                .unwrap();
        }
        assert_eq!(
            client
                .get(format!("{base}/api/v1/status"))
                .bearer_auth(&viewer)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::TOO_MANY_REQUESTS
        );
        server.abort();
    }
}
