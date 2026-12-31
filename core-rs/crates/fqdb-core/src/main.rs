use std::io::{self, BufRead, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use fqdb_gateway::{locate_frontend, prepare_root, run_service, GatewayConfig};
use fqdb_store::{handle_management, RootFileLock, StoreError};
use serde_json::{json, Value};

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.len() == 2 && args[0] == "--hold-lock" {
        if let Err(error) = hold_lock(&args[1]) {
            eprintln!("{error}");
            std::process::exit(1);
        }
        return;
    }
    if args.first().map(String::as_str) == Some("service") {
        if let Err(error) = service_run(&args[1..]) {
            eprintln!("{error}");
            std::process::exit(1);
        }
        return;
    }
    if !args.is_empty() {
        eprintln!("usage: fqdb-core | fqdb-core service run --data-dir PATH");
        std::process::exit(2);
    }
    if let Err(error) = serve() {
        eprintln!("fqdb-core stdin loop failed: {error}");
        std::process::exit(1);
    }
}

fn hold_lock(path: &str) -> Result<(), StoreError> {
    let _lock = RootFileLock::acquire(Path::new(path))?;
    println!("held");
    let mut sink = String::new();
    let _ = io::stdin().read_line(&mut sink);
    Ok(())
}

fn service_run(args: &[String]) -> Result<(), String> {
    let root = parse_data_dir(args)?;
    let root = prepare_root(&root)?;
    let port = std::env::var("FQDB_WEB_PORT")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);
    run_service(GatewayConfig {
        root,
        port,
        frontend: locate_frontend(),
    })
}

fn parse_data_dir(args: &[String]) -> Result<PathBuf, String> {
    if args.first().map(String::as_str) != Some("run") {
        return Err("Usage: service run --data-dir PATH".into());
    }
    let mut index = 1;
    while index < args.len() {
        if args[index] == "--data-dir" || args[index] == "-d" {
            return args
                .get(index + 1)
                .map(PathBuf::from)
                .ok_or_else(|| "Usage: service run --data-dir PATH".into());
        }
        index += 1;
    }
    Err("Usage: service run --data-dir PATH".into())
}

fn serve() -> io::Result<()> {
    let stdin = io::stdin();
    let mut stdout = io::stdout();
    for line in stdin.lock().lines() {
        let line = line?;
        if line.starts_with('!') {
            continue;
        }
        let (id, payload) = split_frame(&line);
        let response = respond(payload);
        write_frame(&mut stdout, id, &response)?;
    }
    Ok(())
}

fn split_frame(line: &str) -> (&str, &str) {
    match line.split_once('\t') {
        Some((id, payload)) => (id, payload),
        None => ("", line),
    }
}

fn respond(payload: &str) -> Value {
    let request: Value = match serde_json::from_str(payload) {
        Ok(value) => value,
        Err(_) => return json!({"error": "工作台处理请求失败。"}),
    };
    if request.get("kind").and_then(Value::as_str) == Some("management") {
        return management(&request);
    }
    json!({"error": "Invalid management operation"})
}

fn management(request: &Value) -> Value {
    let Some(operation) = request.get("operation").and_then(Value::as_str) else {
        return json!({"error": "Invalid management operation"});
    };
    let Some(args) = request.get("args").filter(|value| value.is_object()) else {
        return json!({"error": "Invalid management operation"});
    };
    let result = match operation {
        "worker.endpoint" => worker_endpoint(args),
        "worker.start" => worker_start(args),
        "worker.alive" => Ok(json!(pid_alive(args))),
        _ => handle_management(operation, args),
    };
    match result {
        Ok(result) => json!({"result": result}),
        Err(error) => json!({"error": client_error(&error)}),
    }
}

fn worker_endpoint(args: &Value) -> Result<Value, StoreError> {
    let root = PathBuf::from(required_root(args)?);
    Ok(read_endpoint(&root).unwrap_or(Value::Null))
}

fn worker_start(args: &Value) -> Result<Value, StoreError> {
    let root = PathBuf::from(required_root(args)?);
    if let Some(endpoint) = read_endpoint(&root) {
        return Ok(json!({"endpoint": endpoint}));
    }
    let port = args.get("port").and_then(Value::as_u64).unwrap_or(0);
    let _startup = RootFileLock::acquire(&root.join(".state/state/startup.lock"))?;
    if let Some(endpoint) = read_endpoint(&root) {
        return Ok(json!({"endpoint": endpoint}));
    }
    let exe = std::env::current_exe().map_err(StoreError::from)?;
    let log = root.join(".state/logs/service.log");
    if let Some(parent) = log.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let log_file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log)?;
    let mut command = Command::new(exe);
    command
        .args(["service", "run", "--data-dir"])
        .arg(&root)
        .env("FQDB_WEB_PORT", port.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::from(log_file.try_clone()?))
        .stderr(Stdio::from(log_file));
    command.spawn().map_err(StoreError::from)?;
    let deadline = Instant::now() + Duration::from_secs(45);
    while Instant::now() < deadline {
        if let Some(endpoint) = read_endpoint(&root) {
            return Ok(json!({"endpoint": endpoint}));
        }
        thread::sleep(Duration::from_millis(100));
    }
    Err(StoreError::storage(format!(
        "Service failed to start; see {}",
        log.display()
    )))
}

fn read_endpoint(root: &Path) -> Option<Value> {
    let path = root.join(".state/state/service.json");
    let record: Value = serde_json::from_slice(&std::fs::read(path).ok()?).ok()?;
    let url = record.get("url")?.as_str()?;
    let token = record.get("token")?.as_str()?;
    let pid = record.get("pid")?.as_u64()?;
    if !pid_is_alive(pid) {
        return None;
    }
    let health = ureq_health(url, token)?;
    if health.get("pid").and_then(Value::as_u64) == Some(pid)
        && health.get("data_dir").and_then(Value::as_str) == root.to_str()
    {
        Some(record)
    } else {
        None
    }
}

fn ureq_health(url: &str, token: &str) -> Option<Value> {
    // Minimal HTTP GET without adding another client crate.
    let without_scheme = url.strip_prefix("http://")?;
    let (host, port) = without_scheme.split_once(':')?;
    let mut stream = std::net::TcpStream::connect((host, port.parse::<u16>().ok()?)).ok()?;
    stream.set_read_timeout(Some(Duration::from_secs(1))).ok()?;
    let request = format!(
        "GET /api/health HTTP/1.1\r\nHost: {host}:{port}\r\nAuthorization: Bearer {token}\r\nConnection: close\r\n\r\n"
    );
    use std::io::{Read, Write};
    stream.write_all(request.as_bytes()).ok()?;
    let mut body = String::new();
    stream.read_to_string(&mut body).ok()?;
    let json = body.split("\r\n\r\n").nth(1)?;
    serde_json::from_str(json).ok()
}

fn pid_alive(args: &Value) -> bool {
    args.get("pid")
        .and_then(Value::as_u64)
        .is_some_and(pid_is_alive)
}

fn pid_is_alive(pid: u64) -> bool {
    #[cfg(unix)]
    {
        Path::new(&format!("/proc/{pid}")).exists()
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
        true
    }
}

fn required_root(args: &Value) -> Result<&str, StoreError> {
    args.get("root")
        .and_then(Value::as_str)
        .ok_or_else(|| StoreError::invalid("Invalid data root"))
}

fn client_error(error: &StoreError) -> String {
    if error.is_client_error() {
        error.client_message()
    } else {
        "工作台处理请求失败。".into()
    }
}

fn write_frame(stdout: &mut io::Stdout, id: &str, response: &Value) -> io::Result<()> {
    write!(stdout, "{id}\t")?;
    serde_json::to_writer(&mut *stdout, response)?;
    stdout.write_all(b"\n")?;
    stdout.flush()
}
