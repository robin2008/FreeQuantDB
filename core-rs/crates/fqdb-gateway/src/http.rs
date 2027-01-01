use std::collections::HashMap;
use std::convert::Infallible;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use axum::body::{Body, HttpBody};
use axum::extract::State;
use axum::http::{header, HeaderMap, HeaderValue, Method, Request, StatusCode};
use axum::response::sse::{Event, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use axum::Router;
use fqdb_store::{read_settings, write_settings, RootFileLock, WorkerRoot};
use http_body_util::BodyExt;
use hyper::server::conn::http1;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::service::TowerToHyperService;
use serde_json::{json, Map, Value};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, Semaphore};
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::Stream;

use crate::leases::GatewayLeases;
use crate::policy::{authorize, permission_flags, RequestFacts};

const PROTOCOL: &str = "2";
const BODY_LIMIT: usize = 2 * 1024 * 1024;
const HEADER_LIMIT: usize = 64 * 1024;
const CONNECTION_LIMIT: usize = 256;
const IO_TIMEOUT: Duration = Duration::from_secs(15);
const SHUTDOWN_DRAIN: Duration = Duration::from_secs(5);

pub struct GatewayConfig {
    pub root: PathBuf,
    pub port: u16,
    pub frontend: PathBuf,
}

struct Shared {
    root: PathBuf,
    token: String,
    port: u16,
    frontend: PathBuf,
    leases: Mutex<GatewayLeases>,
    stopping: AtomicBool,
    provider: AtomicBool,
    provider_gate: Mutex<()>,
    published: Mutex<Option<Vec<u8>>>,
    guard: Mutex<WorkerRoot>,
    shutdown: watch::Sender<bool>,
    adopt_stop: AtomicBool,
}

pub fn run_service(config: GatewayConfig) -> Result<(), String> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    runtime.block_on(run_service_async(config))
}

async fn run_service_async(config: GatewayConfig) -> Result<(), String> {
    let root = config.root;
    let _owner = RootFileLock::acquire_timeout(
        &root.join(".state/state/service.lock"),
        Duration::from_secs(0),
    )
    .map_err(|e| e.to_string())?;
    fqdb_store::initialize_sqlite(
        root.join(".state/state/index.sqlite3")
            .to_str()
            .ok_or("Invalid database path")?,
    )
    .map_err(|e| e.to_string())?;

    let settings = read_settings(&root.join(".state/config.json")).unwrap_or_else(|_| json!({}));
    let auto_seed = settings
        .get("auto_seed")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let listener = TcpListener::bind(("127.0.0.1", config.port))
        .await
        .map_err(|e| e.to_string())?;
    let port = listener.local_addr().map_err(|e| e.to_string())?.port();
    let token = crate::leases_token();
    let (shutdown, _) = watch::channel(false);
    let shared = Arc::new(Shared {
        root: root.clone(),
        token: token.clone(),
        port,
        frontend: config.frontend,
        leases: Mutex::new(GatewayLeases::new()),
        stopping: AtomicBool::new(false),
        provider: AtomicBool::new(auto_seed),
        provider_gate: Mutex::new(()),
        published: Mutex::new(None),
        guard: Mutex::new(WorkerRoot::new(&root).map_err(|e| e.to_string())?),
        shutdown,
        adopt_stop: AtomicBool::new(false),
    });
    publish(&shared, &token)?;
    let adopt_shared = Arc::clone(&shared);
    let adoption = tokio::task::spawn_blocking(move || {
        let _ = fqdb_catalog::adopt_root_until(&adopt_shared.root, &adopt_shared.adopt_stop);
    });

    let app = Router::new()
        .fallback(any(dispatch))
        .layer(tower_http::limit::RequestBodyLimitLayer::new(BODY_LIMIT))
        .layer(axum::extract::DefaultBodyLimit::max(BODY_LIMIT))
        .with_state(Arc::clone(&shared));
    let slots = Arc::new(Semaphore::new(CONNECTION_LIMIT));
    let mut shutdown_rx = shared.shutdown.subscribe();
    let mut connections = tokio::task::JoinSet::new();
    let fatal = loop {
        tokio::select! {
            changed = shutdown_rx.changed() => {
                let _ = changed;
                break None;
            }
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, _)) => {
                        let Ok(permit) = Arc::clone(&slots).try_acquire_owned() else {
                            drop(stream);
                            continue;
                        };
                        let app = app.clone();
                        let shutdown_rx = shared.shutdown.subscribe();
                        connections.spawn(async move {
                            let _permit = permit;
                            serve_connection(stream, app, shutdown_rx).await;
                        });
                    }
                    Err(error) if transient_accept(&error) => {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    Err(error) => break Some(error.to_string()),
                }
            }
            Some(_) = connections.join_next(), if !connections.is_empty() => {}
        }
    };

    let drain = async { while connections.join_next().await.is_some() {} };
    let _ = tokio::time::timeout(SHUTDOWN_DRAIN, drain).await;
    connections.abort_all();
    shared.adopt_stop.store(true, Ordering::SeqCst);
    let _ = tokio::time::timeout(Duration::from_secs(5), adoption).await;
    withdraw(&shared);
    match fatal {
        Some(error) => Err(format!("Public gateway listener failed: {error}")),
        None => Ok(()),
    }
}

async fn serve_connection(stream: TcpStream, app: Router, mut shutdown: watch::Receiver<bool>) {
    let io = TokioIo::new(stream);
    let mut builder = http1::Builder::new();
    builder
        .timer(TokioTimer::new())
        .header_read_timeout(IO_TIMEOUT)
        .max_header_size(HEADER_LIMIT);
    let service = TowerToHyperService::new(app);
    let mut connection = std::pin::pin!(builder.serve_connection(io, service));
    tokio::select! {
        _ = connection.as_mut() => {}
        changed = shutdown.changed() => {
            let _ = changed;
            connection.as_mut().graceful_shutdown();
            let _ = connection.await;
        }
    }
}

fn transient_accept(error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        std::io::ErrorKind::WouldBlock
            | std::io::ErrorKind::Interrupted
            | std::io::ErrorKind::ConnectionAborted
            | std::io::ErrorKind::TimedOut
    ) || matches!(error.raw_os_error(), Some(11 | 23 | 24 | 10024))
}

fn publish(shared: &Shared, token: &str) -> Result<(), String> {
    let record = json!({
        "url": format!("http://127.0.0.1:{}", shared.port),
        "pid": std::process::id(),
        "token": token,
    });
    let bytes = serde_json::to_vec(&record).map_err(|e| e.to_string())?;
    let path = shared.root.join(".state/state/service.json");
    let directory = path.parent().ok_or("Invalid service record path")?;
    fs::create_dir_all(directory).map_err(|e| e.to_string())?;
    let temporary = directory.join(format!(
        ".service-{}-{}.tmp",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0)
    ));
    let write_result = (|| {
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&temporary).map_err(|e| e.to_string())?;
        file.write_all(&bytes).map_err(|e| e.to_string())?;
        file.sync_all().map_err(|e| e.to_string())?;
        if let Err(error) = fs::rename(&temporary, &path) {
            if path.exists() {
                fs::remove_file(&path).map_err(|e| e.to_string())?;
                fs::rename(&temporary, &path).map_err(|e| e.to_string())?;
            } else {
                return Err(error.to_string());
            }
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o600))
                .map_err(|e| e.to_string())?;
        }
        Ok(())
    })();
    if write_result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    write_result?;
    *shared.published.lock().unwrap() = Some(bytes);
    Ok(())
}

fn persist_settings(root: &Path, updates: &Value) -> Result<Value, String> {
    let config = root.join(".state/config.json");
    let _lock = RootFileLock::acquire(&config.with_file_name("config.json.lock"))
        .map_err(|e| e.to_string())?;
    write_settings(&config, updates).map_err(|e| e.to_string())
}

fn withdraw(shared: &Shared) {
    let path = shared.root.join(".state/state/service.json");
    if let Some(published) = shared.published.lock().unwrap().clone() {
        if fs::read(&path).ok().as_deref() == Some(published.as_slice()) {
            let _ = fs::remove_file(path);
        }
    }
}

async fn dispatch(State(shared): State<Arc<Shared>>, request: Request<Body>) -> Response {
    let method = request.method().clone();
    let uri = request.uri().clone();
    let path = uri.path().to_string();
    let query = query_map(uri.query().unwrap_or(""));
    let headers = request.headers().clone();
    let host = header_text(&headers, header::HOST).unwrap_or_default();
    let origin = header_text(&headers, header::ORIGIN);
    let fetch_site = header_text(&headers, "sec-fetch-site");
    let cookie_name = format!("fqdb_{}", cookie_port(&host, shared.port));
    let owner = header_text(&headers, header::AUTHORIZATION)
        .and_then(|value| value.strip_prefix("Bearer ").map(str::to_string))
        .is_some_and(|token| token == shared.token);
    let browser = if owner {
        false
    } else {
        cookie_value(
            header_text(&headers, header::COOKIE).as_deref(),
            &cookie_name,
        )
        .is_some_and(|cookie| shared.leases.lock().unwrap().authenticated(&cookie))
    };
    let authenticated = owner || browser;
    let host_only = host
        .split(':')
        .next()
        .unwrap_or(&host)
        .trim_matches(|ch| ch == '[' || ch == ']')
        .to_string();
    let gate = authorize(&RequestFacts {
        path: path.clone(),
        host: host_only,
        base: format!("http://{host}"),
        origin,
        fetch_site,
        authenticated,
    });
    if gate.status != 200 {
        return finish(
            method,
            json_response(
                gate.status,
                json!({"error": gate.error.unwrap_or_default()}),
                true,
            ),
        );
    }
    if shared.stopping.load(Ordering::SeqCst) {
        return finish(
            method,
            json_response(
                503,
                json!({"error": "worker_stopping", "retryable": true}),
                true,
            ),
        );
    }
    if gate.check_root && shared.guard.lock().unwrap().checked().is_err() {
        return finish(
            method,
            json_response(
                503,
                json!({"error": "Data directory unavailable", "type": "DataRootUnavailable"}),
                true,
            ),
        );
    }

    if method == Method::GET || method == Method::HEAD {
        return finish(
            method,
            handle_get(
                shared,
                &path,
                &query,
                gate.management,
                &cookie_name,
                authenticated,
            )
            .await,
        );
    }
    if method == Method::POST {
        let body = match tokio::time::timeout(IO_TIMEOUT, request.into_body().collect()).await {
            Ok(Ok(collected)) => collected.to_bytes(),
            Ok(Err(_)) => {
                return json_response(400, json!({"error": "Invalid request body"}), true);
            }
            Err(_) => {
                return json_response(408, json!({"error": "Request body timed out"}), true);
            }
        };
        if body.len() > BODY_LIMIT {
            return json_response(413, json!({"error": "Request body exceeds 2 MiB"}), true);
        }
        let payload: Value = match serde_json::from_slice(&body) {
            Ok(Value::Object(map)) => Value::Object(map),
            _ => {
                return json_response(422, json!({"detail": "Expected a JSON object"}), true);
            }
        };
        return handle_post(shared, &path, payload, owner).await;
    }
    json_response(404, json!({"detail": "Not Found"}), true)
}

async fn handle_get(
    shared: Arc<Shared>,
    path: &str,
    query: &HashMap<String, String>,
    management: bool,
    cookie_name: &str,
    authenticated: bool,
) -> Response {
    if path == "/healthz" {
        return json_response(200, json!({"pid": std::process::id()}), true);
    }
    if path == "/" {
        let session = query.get("session").cloned().unwrap_or_default();
        if !authenticated || query.contains_key("session") {
            let credential = shared.leases.lock().unwrap().exchange(&session);
            if credential.is_none() && !authenticated {
                return text_response(401, "请运行 fqdb gateway --url-only 获取一次性管理链接。");
            }
            let mut response = Response::builder()
                .status(StatusCode::SEE_OTHER)
                .header(header::LOCATION, "/")
                .header("X-FQDB-Protocol-Version", PROTOCOL)
                .body(Body::empty())
                .unwrap();
            if let Some(credential) = credential {
                let cookie =
                    format!("{cookie_name}={credential}; Path=/; HttpOnly; SameSite=Strict");
                response
                    .headers_mut()
                    .insert(header::SET_COOKIE, HeaderValue::from_str(&cookie).unwrap());
            }
            return response;
        }
        return serve_static(&shared, "index.html");
    }
    if let Some(name) = path.strip_prefix("/static/") {
        return serve_static(&shared, name);
    }
    if path == "/api/health" {
        return json_response(200, health_body(&shared), true);
    }
    if path == "/api/status" {
        return json_response(200, status_body(&shared), true);
    }
    if path == "/api/logs" {
        return json_response(
            200,
            json!({"text": "Foreground service: logs are written to its terminal"}),
            true,
        );
    }
    if path == "/api/reports" {
        return json_response(200, json!([]), true);
    }
    if let Some(name) = path.strip_prefix("/api/console/") {
        return json_response(200, console_body(&shared, name, management), true);
    }
    if let Some(session) = path.strip_prefix("/api/gateway/") {
        return serve_events(shared, session).await;
    }
    json_response(404, json!({"detail": "Not Found"}), true)
}

async fn catalog_action(
    action: impl FnOnce() -> Result<Value, fqdb_catalog::CatalogError> + Send + 'static,
) -> Response {
    match tokio::task::spawn_blocking(action).await {
        Ok(Ok(value)) => json_response(200, value, true),
        Ok(Err(error)) => json_response(400, json!({"error": error.to_string()}), true),
        Err(error) => json_response(500, json!({"error": error.to_string()}), true),
    }
}

async fn handle_post(shared: Arc<Shared>, path: &str, body: Value, owner: bool) -> Response {
    if let Some(name) = path.strip_prefix("/api/action/") {
        return match name {
            "gateway_open" => {
                let ttl = if owner {
                    body.get("ttl_seconds")
                        .and_then(Value::as_u64)
                        .unwrap_or(30)
                } else {
                    30
                };
                let ticket = shared.leases.lock().unwrap().open(owner, ttl);
                json_response(
                    200,
                    json!({
                        "session_id": ticket.session_id,
                        "active": ticket.active,
                        "browser_seen": ticket.browser_seen,
                        "background": true,
                        "auto_seed": auto_seed(&shared),
                    }),
                    true,
                )
            }
            "gateway_heartbeat" => {
                let id = body.get("session_id").and_then(Value::as_str).unwrap_or("");
                let browser = body
                    .get("browser")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let (active, seen) = shared.leases.lock().unwrap().heartbeat(id, browser);
                let mut payload =
                    json!({"session_id": id, "active": active, "auto_seed": auto_seed(&shared)});
                if let Some(seen) = seen {
                    payload["browser_seen"] = json!(seen);
                }
                json_response(200, payload, true)
            }
            "gateway_close" => {
                let id = body.get("session_id").and_then(Value::as_str).unwrap_or("");
                let grace = body.get("grace").and_then(Value::as_f64).unwrap_or(0.0);
                match shared.leases.lock().unwrap().close(id, grace) {
                    Ok(()) => {
                        json_response(200, json!({"status": "closed", "gateway": true}), true)
                    }
                    Err(error) => json_response(400, json!({"error": error}), true),
                }
            }
            "shutdown" => {
                shared.stopping.store(true, Ordering::SeqCst);
                let _ = shared.shutdown.send(true);
                json_response(200, json!({"status": "stopping"}), true)
            }
            "provider_start" => {
                let _gate = shared.provider_gate.lock().unwrap();
                match persist_settings(&shared.root, &json!({"auto_seed": true, "provider": true}))
                {
                    Ok(_) => {
                        shared.provider.store(true, Ordering::SeqCst);
                        let mut view = status_body(&shared);
                        view["provider"] = json!(true);
                        view["enabled"] = json!(true);
                        view["service_running"] = json!(true);
                        json_response(200, view, true)
                    }
                    Err(error) => json_response(400, json!({"error": error}), true),
                }
            }
            "provider_stop" => {
                let _gate = shared.provider_gate.lock().unwrap();
                match persist_settings(
                    &shared.root,
                    &json!({"auto_seed": false, "provider": false}),
                ) {
                    Ok(_) => {
                        shared.provider.store(false, Ordering::SeqCst);
                        let mut view = status_body(&shared);
                        view["provider"] = json!(false);
                        view["enabled"] = json!(false);
                        view["service_running"] = json!(true);
                        json_response(200, view, true)
                    }
                    Err(error) => json_response(400, json!({"error": error}), true),
                }
            }
            "settings" => match persist_settings(&shared.root, &body) {
                Ok(settings) => json_response(200, json!({"settings": settings}), true),
                Err(error) => json_response(400, json!({"error": error}), true),
            },
            "catalog_source_save" => {
                let root = shared.root.clone();
                catalog_action(move || fqdb_catalog::save_source(&root, &body)).await
            }
            "catalog_source_test" => {
                let root = shared.root.clone();
                catalog_action(move || {
                    let source = body.get("source").and_then(Value::as_str).unwrap_or("");
                    let base = fqdb_catalog::handle("catalog.location", &json!({"source": source}))
                        .unwrap_or_else(|| {
                            Err(fqdb_catalog::CatalogError::new("Invalid catalog source"))
                        })?;
                    fqdb_catalog::handle(
                        "catalog.test_mirror",
                        &json!({"root": root, "base": base, "source": source}),
                    )
                    .unwrap()
                    .map(|value| value.get("value").cloned().unwrap_or(value))
                })
                .await
            }
            "catalog_refresh" | "source" => {
                let root = shared.root.clone();
                catalog_action(move || {
                    let result = fqdb_catalog::handle(
                        "catalog.refresh",
                        &json!({
                            "root": root,
                            "source": body.get("source"),
                            "default_source": std::env::var("FQDB_DEFAULT_CATALOG_SOURCE").unwrap_or_default(),
                        }),
                    )
                    .unwrap()?;
                    Ok(result.get("value").cloned().unwrap_or(result))
                })
                .await
            }
            "catalog_import" => {
                let root = shared.root.clone();
                catalog_action(move || {
                    let result = fqdb_catalog::handle(
                        "catalog.import_files",
                        &json!({
                            "root": root,
                            "source": body.get("source"),
                            "relative": body.get("relative"),
                            "primary": "",
                        }),
                    )
                    .unwrap()?;
                    Ok(result.get("value").cloned().unwrap_or(result))
                })
                .await
            }
            "catalog_scan" => {
                let root = shared.root.clone();
                let deep = body.get("deep").cloned().unwrap_or(json!(false));
                catalog_action(move || {
                    let result = fqdb_catalog::handle(
                        "catalog.scan_files",
                        &json!({"root": root, "readonly": false, "deep": deep}),
                    )
                    .unwrap()?;
                    fqdb_catalog::adopt_root(&root)?;
                    Ok(result.get("value").cloned().unwrap_or(result))
                })
                .await
            }
            other => {
                let capability = capability_for_action(other);
                json_response(
                    501,
                    json!({"error": "capability_unavailable", "capability": capability}),
                    true,
                )
            }
        };
    }
    if path == "/api/query" || path == "/api/console/plan" {
        return json_response(
            501,
            json!({"error": "capability_unavailable", "capability": "publication"}),
            true,
        );
    }
    json_response(404, json!({"detail": "Not Found"}), true)
}

async fn serve_events(shared: Arc<Shared>, session: &str) -> Response {
    let connection = shared.leases.lock().unwrap().attach(session);
    let Some(connection) = connection else {
        return json_response(410, json!({"error": "Gateway session has ended"}), true);
    };
    let session = session.to_string();
    let (tx, rx) = tokio::sync::mpsc::channel(4);
    tokio::spawn(async move {
        for _ in 0..1800 {
            if shared.stopping.load(Ordering::SeqCst) {
                break;
            }
            let (active, seen) = shared.leases.lock().unwrap().heartbeat(&session, true);
            let mut payload =
                json!({"session_id": session, "active": active, "auto_seed": auto_seed(&shared)});
            if let Some(seen) = seen {
                payload["browser_seen"] = json!(seen);
            }
            if tx
                .send(Ok::<_, Infallible>(
                    Event::default().data(payload.to_string()),
                ))
                .await
                .is_err()
                || !active
            {
                break;
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        shared.leases.lock().unwrap().detach(&session, &connection);
    });
    let mut response = Sse::new(EventStream(ReceiverStream::new(rx))).into_response();
    response.headers_mut().insert(
        "X-FQDB-Protocol-Version",
        HeaderValue::from_static(PROTOCOL),
    );
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

struct EventStream(ReceiverStream<Result<Event, Infallible>>);

impl Stream for EventStream {
    type Item = Result<Event, Infallible>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.0).poll_next(cx)
    }
}

fn health_body(shared: &Shared) -> Value {
    json!({
        "data_dir": shared.root.to_string_lossy(),
        "status": "running",
        "pid": std::process::id(),
        "container": false,
        "protocol_version": 2,
        "version": "0.2.9",
        "capabilities": capabilities(),
    })
}

fn status_body(shared: &Shared) -> Value {
    let settings = settings_view(shared);
    json!({
        "settings": settings["settings"],
        "default_catalog_source": settings["default_catalog_source"],
        "data_dir": settings["data_dir"],
        "subscriptions": [],
        "transfers": [],
        "provider": shared.provider.load(Ordering::SeqCst),
        "provider_parent_pid": null,
        "provision": {},
        "provider_issues": [],
        "tasks": [],
        "datasets": [],
        "data_root_in_use": true,
        "service_running": !shared.stopping.load(Ordering::SeqCst),
        "management": {"priority": {"rules": []}},
    })
}

fn settings_view(shared: &Shared) -> Value {
    let mut settings =
        read_settings(&shared.root.join(".state/config.json")).unwrap_or_else(|_| json!({}));
    if let Some(object) = settings.as_object_mut() {
        object.remove("source_adapters");
    }
    json!({
        "settings": settings,
        "default_catalog_source": "",
        "data_dir": shared.root.to_string_lossy(),
        "subscriptions": [],
    })
}

fn console_body(shared: &Shared, name: &str, management: bool) -> Value {
    match name {
        "settings" | "features" => {
            let mut result = Map::new();
            for (key, value) in permission_flags(management, cfg!(target_os = "linux")) {
                result.insert(key.to_string(), json!(value));
            }
            if name == "settings" {
                let view = settings_view(shared);
                if let Some(object) = view.as_object() {
                    for (key, value) in object {
                        result.insert(key.clone(), value.clone());
                    }
                }
            }
            result.insert("capabilities".into(), capabilities());
            Value::Object(result)
        }
        "runtime" => status_body(shared),
        "layout" => layout_body(shared),
        "summary" => json!({
            "datasets": [],
            "totals": {},
            "snapshot": {"state": "ready", "generation": "m2"}
        }),
        "overview_status" => json!({
            "state": "ready",
            "generation": "m2",
            "summary": {"datasets": [], "totals": {}}
        }),
        "coverage_downloads" => json!({"activity": []}),
        "tasks" => json!({"tasks": [], "total": 0}),
        "dataset" | "browse" | "instruments" | "schema" | "audit" | "package" => json!({
            "scope": "",
            "rows": [],
            "datasets": [],
            "symbols": [],
            "entries": []
        }),
        "upload_peers" => json!({"peers": []}),
        "upgrade" => json!({"available": false}),
        _ => json!({"detail": "Not Found"}),
    }
}

fn layout_body(shared: &Shared) -> Value {
    let mut paths = Map::new();
    for name in ["data", "catalog", "state", "staging", "imports", "logs"] {
        let path = if name == "data" || name == "catalog" {
            shared.root.join(name)
        } else {
            shared.root.join(".state").join(name)
        };
        paths.insert(
            name.to_string(),
            json!({"path": path.to_string_lossy(), "exists": path.is_dir()}),
        );
    }
    json!({
        "data_dir": shared.root.to_string_lossy(),
        "paths": paths,
        "layout": "current",
        "format_version": 2,
        "storage_can_switch": std::env::var_os("FQDB_DATA_DIR").is_none(),
        "default_data_dir": dirs_home_fqdb(),
        "desktop_choose": false,
        "desktop_open": false,
        "mount": {"location": "", "root": "", "filesystem": "", "network": false, "smb": false},
        "execution": {"mode": "local", "effective_mode": "local", "local_filesystem_bypass": false},
        "worker_version": "0.2.9",
    })
}

fn dirs_home_fqdb() -> String {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(|home| {
            PathBuf::from(home)
                .join(".fqdb")
                .to_string_lossy()
                .into_owned()
        })
        .unwrap_or_else(|| ".fqdb".into())
}

fn capabilities() -> Value {
    json!({
        "easytier": false,
        "ssh_worker": false,
        "publication": false,
        "upgrade": false,
        "webtorrent": true,
        "concat": true,
    })
}

fn capability_for_action(name: &str) -> &'static str {
    if name.starts_with("easytier_") {
        "easytier"
    } else if name.starts_with("execution_") {
        "ssh_worker"
    } else if name.starts_with("upgrade_") {
        "upgrade"
    } else {
        "publication"
    }
}

fn auto_seed(shared: &Shared) -> bool {
    read_settings(&shared.root.join(".state/config.json"))
        .ok()
        .and_then(|value| value.get("auto_seed").and_then(Value::as_bool))
        .unwrap_or(true)
}

fn serve_static(shared: &Shared, name: &str) -> Response {
    if !valid_asset(name) {
        return StatusCode::NOT_FOUND.into_response();
    }
    let path = shared.frontend.join(name);
    match fs::read(&path) {
        Ok(bytes) => Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, mime_for(name))
            .header("X-FQDB-Protocol-Version", PROTOCOL)
            .header("X-Content-Type-Options", "nosniff")
            .header(
                "Content-Security-Policy",
                "default-src 'self'; style-src 'self'; script-src 'self'; frame-ancestors 'none'",
            )
            .header("Referrer-Policy", "no-referrer")
            .header(header::CACHE_CONTROL, "no-store")
            .body(Body::from(bytes))
            .unwrap(),
        Err(_) => StatusCode::NOT_FOUND.into_response(),
    }
}

fn valid_asset(name: &str) -> bool {
    let Some((stem, ext)) = name.rsplit_once('.') else {
        return false;
    };
    matches!(ext, "html" | "js" | "css" | "svg" | "png" | "woff2" | "txt")
        && stem.split('/').all(|part| {
            !part.is_empty()
                && part
                    .chars()
                    .all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '-')
        })
}

fn mime_for(name: &str) -> &'static str {
    match name.rsplit_once('.').map(|(_, ext)| ext) {
        Some("html") => "text/html; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("js") => "text/javascript; charset=utf-8",
        Some("svg") => "image/svg+xml",
        Some("png") => "image/png",
        Some("woff2") => "font/woff2",
        _ => "application/octet-stream",
    }
}

fn json_response(status: u16, body: Value, protocol: bool) -> Response {
    let bytes = serde_json::to_vec(&body).unwrap_or_else(|_| b"{}".to_vec());
    let mut response = Response::builder()
        .status(StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR))
        .header(header::CONTENT_TYPE, "application/json")
        .header("X-Content-Type-Options", "nosniff")
        .header(header::CACHE_CONTROL, "no-store")
        .body(Body::from(bytes))
        .unwrap();
    if protocol {
        response.headers_mut().insert(
            "X-FQDB-Protocol-Version",
            HeaderValue::from_static(PROTOCOL),
        );
    }
    response
}

fn text_response(status: u16, body: &str) -> Response {
    Response::builder()
        .status(StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR))
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .header("X-FQDB-Protocol-Version", PROTOCOL)
        .body(Body::from(body.to_string()))
        .unwrap()
}

fn finish(method: Method, mut response: Response) -> Response {
    if method == Method::HEAD {
        let len = response
            .headers()
            .get(header::CONTENT_LENGTH)
            .cloned()
            .or_else(|| response.body().size_hint().exact().map(HeaderValue::from));
        *response.body_mut() = Body::empty();
        if let Some(len) = len {
            response.headers_mut().insert(header::CONTENT_LENGTH, len);
        }
    }
    response
}

fn header_text(headers: &HeaderMap, name: impl header::AsHeaderName) -> Option<String> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string)
}

fn query_map(query: &str) -> HashMap<String, String> {
    let mut params = HashMap::new();
    for pair in query.split('&').filter(|item| !item.is_empty()) {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        params.insert(key.to_string(), value.to_string());
    }
    params
}

fn cookie_port(host: &str, fallback: u16) -> u16 {
    host.rsplit_once(':')
        .and_then(|(_, port)| port.parse().ok())
        .unwrap_or(fallback)
}

fn cookie_value(header: Option<&str>, name: &str) -> Option<String> {
    let header = header?;
    for part in header.split(';') {
        let part = part.trim();
        if let Some(value) = part.strip_prefix(&format!("{name}=")) {
            return Some(value.to_string());
        }
    }
    None
}

pub fn locate_frontend() -> PathBuf {
    if let Ok(explicit) = std::env::var("FQDB_FRONTEND") {
        return PathBuf::from(explicit);
    }
    let mut candidates = Vec::new();
    if let Ok(exe) = std::env::current_exe() {
        for ancestor in exe.ancestors() {
            candidates.push(ancestor.join("frontend"));
        }
    }
    if let Ok(cwd) = std::env::current_dir() {
        candidates.push(cwd.join("frontend"));
        candidates.push(cwd.join("../frontend"));
    }
    candidates
        .into_iter()
        .find(|path| path.join("index.html").is_file())
        .unwrap_or_else(|| PathBuf::from("frontend"))
}

pub fn service_root(root: &Path) -> Result<PathBuf, String> {
    if root.is_absolute() {
        return Ok(root.to_path_buf());
    }
    let cwd = std::env::current_dir().map_err(|e| e.to_string())?;
    let joined = cwd.join(root);
    let mut out = PathBuf::new();
    for component in joined.components() {
        match component {
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    Ok(out)
}

pub fn prepare_root(root: &Path) -> Result<PathBuf, String> {
    let root = service_root(root)?;
    fs::create_dir_all(root.join(".state/state")).map_err(|e| e.to_string())?;
    fs::create_dir_all(root.join(".state/logs")).map_err(|e| e.to_string())?;
    Ok(root)
}
