use std::collections::HashMap;
use std::fs;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use fqdb_store::{read_settings, write_settings, RootFileLock, WorkerRoot};
use serde_json::{json, Map, Value};
use tiny_http::{Header, Method, Request, Response, StatusCode};

use crate::leases::GatewayLeases;
use crate::policy::{authorize, permission_flags, RequestFacts};

const PROTOCOL: &str = "2";
const BODY_LIMIT: usize = 2 * 1024 * 1024;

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
}

pub fn run_service(config: GatewayConfig) -> Result<(), String> {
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
    let intake = crate::intake::IntakeControl::new();
    let (server, port) =
        crate::intake::start_public_listener(config.port, &root, Arc::clone(&intake))?;
    let token = crate::leases_token();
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
    });
    publish(&shared, &token)?;

    while !shared.stopping.load(Ordering::SeqCst) && !intake.fatal() {
        match server.recv_timeout(Duration::from_millis(200)) {
            Ok(Some(request)) => {
                let shared = Arc::clone(&shared);
                thread::spawn(move || handle(shared, request));
            }
            Ok(None) => {}
            Err(_) => break,
        }
    }
    intake.begin_shutdown_flush();
    intake.wait_for_shutdown_flush();
    intake.stop_listener();
    withdraw(&shared);
    if intake.fatal() {
        Err("Public gateway listener failed".into())
    } else {
        Ok(())
    }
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

fn handle(shared: Arc<Shared>, mut request: Request) {
    let method = request.method().clone();
    let url = request.url().to_string();
    let (path, query) = split_url(&url);
    let headers = header_map(&request);
    let host = headers.get("host").cloned().unwrap_or_default();
    let origin = headers.get("origin").cloned();
    let fetch_site = headers.get("sec-fetch-site").cloned();
    let cookie_name = format!("fqdb_{}", cookie_port(&host, shared.port));
    let owner = headers
        .get("authorization")
        .and_then(|value| value.strip_prefix("Bearer "))
        .is_some_and(|token| token == shared.token);
    let browser = if owner {
        false
    } else {
        cookie_value(headers.get("cookie").map(String::as_str), &cookie_name)
            .is_some_and(|cookie| shared.leases.lock().unwrap().authenticated(&cookie))
    };
    let authenticated = owner || browser;
    let base = format!("http://{host}");
    let host_only = host
        .split(':')
        .next()
        .unwrap_or(&host)
        .trim_matches(|ch| ch == '[' || ch == ']');
    let gate = authorize(&RequestFacts {
        path: path.clone(),
        host: host_only.to_string(),
        base,
        origin,
        fetch_site,
        authenticated,
    });
    if gate.status != 200 {
        respond_json(
            request,
            gate.status,
            json!({"error": gate.error.unwrap_or_default()}),
            true,
        );
        return;
    }
    if shared.stopping.load(Ordering::SeqCst) {
        respond_json(
            request,
            503,
            json!({"error": "worker_stopping", "retryable": true}),
            true,
        );
        return;
    }
    if gate.check_root && shared.guard.lock().unwrap().checked().is_err() {
        respond_json(
            request,
            503,
            json!({"error": "Data directory unavailable", "type": "DataRootUnavailable"}),
            true,
        );
        return;
    }
    if gate.needs_gateway && path != "/" {
        // The resident listener keeps the gateway available for the process lifetime.
    }

    if method == Method::Get || method == Method::Head {
        handle_get(
            shared,
            request,
            &path,
            &query,
            authenticated,
            gate.management,
            &cookie_name,
            owner,
        );
        return;
    }
    if method == Method::Post {
        let mut body = Vec::new();
        if request
            .as_reader()
            .take((BODY_LIMIT + 1) as u64)
            .read_to_end(&mut body)
            .is_err()
        {
            respond_json(request, 400, json!({"error": "Invalid request body"}), true);
            return;
        }
        if body.len() > BODY_LIMIT {
            respond_json(
                request,
                413,
                json!({"error": "Request body exceeds 2 MiB"}),
                true,
            );
            return;
        }
        let payload: Value = match serde_json::from_slice(&body) {
            Ok(Value::Object(map)) => Value::Object(map),
            _ => {
                respond_json(
                    request,
                    422,
                    json!({"detail": "Expected a JSON object"}),
                    true,
                );
                return;
            }
        };
        handle_post(shared, request, &path, payload, owner, gate.management);
        return;
    }
    respond_json(request, 404, json!({"detail": "Not Found"}), true);
}

#[allow(clippy::too_many_arguments)]
fn handle_get(
    shared: Arc<Shared>,
    request: Request,
    path: &str,
    query: &HashMap<String, String>,
    authenticated: bool,
    management: bool,
    cookie_name: &str,
    _owner: bool,
) {
    if path == "/healthz" {
        respond_json(request, 200, json!({"pid": std::process::id()}), true);
        return;
    }
    if path == "/" {
        let session = query.get("session").cloned().unwrap_or_default();
        if !authenticated || query.contains_key("session") {
            let credential = shared.leases.lock().unwrap().exchange(&session);
            if credential.is_none() && !authenticated {
                respond_text(
                    request,
                    401,
                    "请运行 fqdb gateway --url-only 获取一次性管理链接。",
                );
                return;
            }
            let mut response = Response::empty(303)
                .with_header(header("Location", "/"))
                .with_header(header("X-FQDB-Protocol-Version", PROTOCOL));
            if let Some(credential) = credential {
                response.add_header(header(
                    "Set-Cookie",
                    &format!("{cookie_name}={credential}; Path=/; HttpOnly; SameSite=Strict"),
                ));
            }
            let _ = request.respond(response);
            return;
        }
        serve_static(&shared, request, "index.html", false);
        return;
    }
    if let Some(name) = path.strip_prefix("/static/") {
        serve_static(&shared, request, name, true);
        return;
    }
    if path == "/api/health" {
        respond_json(request, 200, health_body(&shared), true);
        return;
    }
    if path == "/api/status" {
        respond_json(request, 200, status_body(&shared), true);
        return;
    }
    if path == "/api/logs" {
        respond_json(
            request,
            200,
            json!({"text": "Foreground service: logs are written to its terminal"}),
            true,
        );
        return;
    }
    if path == "/api/reports" {
        respond_json(request, 200, json!([]), true);
        return;
    }
    if let Some(name) = path.strip_prefix("/api/console/") {
        respond_json(request, 200, console_body(&shared, name, management), true);
        return;
    }
    if let Some(session) = path.strip_prefix("/api/gateway/") {
        serve_events(shared, request, session);
        return;
    }
    respond_json(request, 404, json!({"detail": "Not Found"}), true);
}

fn handle_post(
    shared: Arc<Shared>,
    request: Request,
    path: &str,
    body: Value,
    owner: bool,
    management: bool,
) {
    if let Some(name) = path.strip_prefix("/api/action/") {
        match name {
            "gateway_open" => {
                let ttl = if owner {
                    body.get("ttl_seconds")
                        .and_then(Value::as_u64)
                        .unwrap_or(30)
                } else {
                    30
                };
                let ticket = shared.leases.lock().unwrap().open(owner, ttl);
                respond_json(
                    request,
                    200,
                    json!({
                        "session_id": ticket.session_id,
                        "active": ticket.active,
                        "browser_seen": ticket.browser_seen,
                        "background": true,
                        "auto_seed": auto_seed(&shared),
                    }),
                    true,
                );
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
                respond_json(request, 200, payload, true);
            }
            "gateway_close" => {
                let id = body.get("session_id").and_then(Value::as_str).unwrap_or("");
                let grace = body.get("grace").and_then(Value::as_f64).unwrap_or(0.0);
                match shared.leases.lock().unwrap().close(id, grace) {
                    Ok(()) => respond_json(
                        request,
                        200,
                        json!({"status": "closed", "gateway": true}),
                        true,
                    ),
                    Err(error) => respond_json(request, 400, json!({"error": error}), true),
                }
            }
            "shutdown" => {
                respond_json(request, 200, json!({"status": "stopping"}), true);
                shared.stopping.store(true, Ordering::SeqCst);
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
                        respond_json(request, 200, view, true);
                    }
                    Err(error) => {
                        respond_json(request, 400, json!({"error": error}), true);
                    }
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
                        respond_json(request, 200, view, true);
                    }
                    Err(error) => {
                        respond_json(request, 400, json!({"error": error}), true);
                    }
                }
            }
            "settings" => match persist_settings(&shared.root, &body) {
                Ok(settings) => respond_json(request, 200, json!({"settings": settings}), true),
                Err(error) => respond_json(request, 400, json!({"error": error}), true),
            },
            other => {
                let capability = capability_for_action(other);
                respond_json(
                    request,
                    501,
                    json!({"error": "capability_unavailable", "capability": capability}),
                    true,
                );
            }
        }
        let _ = management;
        return;
    }
    if path == "/api/query" || path == "/api/console/plan" {
        respond_json(
            request,
            501,
            json!({"error": "capability_unavailable", "capability": "publication"}),
            true,
        );
        return;
    }
    respond_json(request, 404, json!({"detail": "Not Found"}), true);
}

fn serve_events(shared: Arc<Shared>, request: Request, session: &str) {
    let connection = shared.leases.lock().unwrap().attach(session);
    let Some(connection) = connection else {
        respond_json(
            request,
            410,
            json!({"error": "Gateway session has ended"}),
            true,
        );
        return;
    };
    let mut writer = request.into_writer();
    let header = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\nCache-Control: no-store\r\nX-FQDB-Protocol-Version: {PROTOCOL}\r\nX-Accel-Buffering: no\r\n\r\n"
    );
    if writer.write_all(header.as_bytes()).is_err() {
        shared.leases.lock().unwrap().detach(session, &connection);
        return;
    }
    for _ in 0..1800 {
        if shared.stopping.load(Ordering::SeqCst) {
            break;
        }
        let (active, seen) = shared.leases.lock().unwrap().heartbeat(session, true);
        let mut payload =
            json!({"session_id": session, "active": active, "auto_seed": auto_seed(&shared)});
        if let Some(seen) = seen {
            payload["browser_seen"] = json!(seen);
        }
        let frame = format!("data: {payload}\n\n");
        if writer
            .write_all(frame.as_bytes())
            .and_then(|_| writer.flush())
            .is_err()
            || !active
        {
            break;
        }
        thread::sleep(Duration::from_secs(2));
    }
    shared.leases.lock().unwrap().detach(session, &connection);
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

fn serve_static(shared: &Shared, request: Request, name: &str, _cached: bool) {
    if !valid_asset(name) {
        let _ = request.respond(Response::empty(404));
        return;
    }
    let path = shared.frontend.join(name);
    match fs::read(&path) {
        Ok(bytes) => {
            let mime = mime_for(name);
            let response = Response::from_data(bytes)
                .with_header(header("Content-Type", mime))
                .with_header(header("X-FQDB-Protocol-Version", PROTOCOL))
                .with_header(header("X-Content-Type-Options", "nosniff"))
                .with_header(header(
                    "Content-Security-Policy",
                    "default-src 'self'; style-src 'self'; script-src 'self'; frame-ancestors 'none'",
                ))
                .with_header(header("Referrer-Policy", "no-referrer"))
                .with_header(header("Cache-Control", "no-store"));
            let _ = request.respond(response);
        }
        Err(_) => {
            let _ = request.respond(Response::empty(404));
        }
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

fn respond_json(request: Request, status: u16, body: Value, protocol: bool) {
    let bytes = serde_json::to_vec(&body).unwrap_or_else(|_| b"{}".to_vec());
    let mut response = Response::from_data(bytes)
        .with_status_code(StatusCode(status))
        .with_header(header("Content-Type", "application/json"))
        .with_header(header("X-Content-Type-Options", "nosniff"))
        .with_header(header("Cache-Control", "no-store"));
    if protocol {
        response.add_header(header("X-FQDB-Protocol-Version", PROTOCOL));
    }
    let _ = request.respond(response);
}

fn respond_text(request: Request, status: u16, body: &str) {
    let response = Response::from_string(body)
        .with_status_code(StatusCode(status))
        .with_header(header("Content-Type", "text/plain; charset=utf-8"))
        .with_header(header("X-FQDB-Protocol-Version", PROTOCOL));
    let _ = request.respond(response);
}

fn header(name: &str, value: &str) -> Header {
    Header::from_bytes(name.as_bytes(), value.as_bytes()).unwrap()
}

fn header_map(request: &Request) -> HashMap<String, String> {
    request
        .headers()
        .iter()
        .map(|header| {
            (
                header.field.as_str().to_string().to_ascii_lowercase(),
                header.value.as_str().to_string(),
            )
        })
        .collect()
}

fn split_url(url: &str) -> (String, HashMap<String, String>) {
    let (path, query) = url.split_once('?').unwrap_or((url, ""));
    let mut params = HashMap::new();
    for pair in query.split('&').filter(|item| !item.is_empty()) {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        params.insert(key.to_string(), value.to_string());
    }
    (path.to_string(), params)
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
