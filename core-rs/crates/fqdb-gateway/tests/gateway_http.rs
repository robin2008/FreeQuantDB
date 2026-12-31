use std::fs;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use fqdb_gateway::{prepare_root, run_service, GatewayConfig};
use serde_json::Value;

struct Service {
    root: tempfile::TempDir,
    port: u16,
    token: String,
    thread: Option<thread::JoinHandle<Result<(), String>>>,
}

impl Service {
    fn start() -> Self {
        let root = tempfile::tempdir().unwrap();
        let frontend = root.path().join("frontend");
        fs::create_dir_all(&frontend).unwrap();
        fs::write(frontend.join("index.html"), "<html></html>").unwrap();
        let data = prepare_root(&root.path().join("data")).unwrap();
        fs::create_dir_all(data.join("data")).unwrap();
        fs::create_dir_all(data.join("catalog")).unwrap();
        fs::write(
            data.join(".state/root-id.json"),
            "\"0123456789abcdef0123456789abcdef\"",
        )
        .unwrap();
        let thread = thread::spawn({
            let data = data.clone();
            move || {
                run_service(GatewayConfig {
                    root: data,
                    port: 0,
                    frontend,
                })
            }
        });
        let record = data.join(".state/state/service.json");
        let deadline = Instant::now() + Duration::from_secs(10);
        let (port, token) = loop {
            if let Ok(bytes) = fs::read(&record) {
                let value: Value = serde_json::from_slice(&bytes).unwrap();
                let url = value["url"].as_str().unwrap();
                let port = url.rsplit(':').next().unwrap().parse().unwrap();
                break (port, value["token"].as_str().unwrap().to_string());
            }
            if thread.is_finished() {
                panic!("service exited: {:?}", thread.join());
            }
            assert!(Instant::now() < deadline, "service did not publish");
            thread::sleep(Duration::from_millis(50));
        };
        Self {
            root,
            port,
            token,
            thread: Some(thread),
        }
    }

    fn data(&self) -> PathBuf {
        self.root.path().join("data")
    }

    fn shutdown(&mut self) {
        let _ = request(
            self.port,
            "POST",
            "/api/action/shutdown",
            Some(&self.token),
            Some("{}"),
        );
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        if self.thread.is_some() {
            self.shutdown();
        }
    }
}

fn request(
    port: u16,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: Option<&str>,
) -> (u16, String) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut message = format!("{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n");
    if let Some(token) = token {
        message.push_str(&format!("Authorization: Bearer {token}\r\n"));
    }
    if let Some(body) = body {
        message.push_str(&format!(
            "Content-Type: application/json\r\nContent-Length: {}\r\n",
            body.len()
        ));
    }
    message.push_str("Connection: close\r\n\r\n");
    if let Some(body) = body {
        message.push_str(body);
    }
    stream.write_all(message.as_bytes()).unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).unwrap();
    let status = raw
        .split_whitespace()
        .nth(1)
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);
    let body = raw.split("\r\n\r\n").nth(1).unwrap_or("").to_string();
    (status, body)
}

#[test]
fn slow_headers_are_closed_after_the_header_timeout() {
    let service = Service::start();
    let mut stream = TcpStream::connect(("127.0.0.1", service.port)).unwrap();
    stream
        .write_all(b"GET /healthz HTTP/1.1\r\nHost: ")
        .unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    let started = Instant::now();
    let mut buf = [0u8; 16];
    let _ = stream.read(&mut buf);
    assert!(started.elapsed() >= Duration::from_secs(14));
    assert!(started.elapsed() < Duration::from_secs(20));
}

#[test]
fn slow_bodies_are_rejected_after_the_body_timeout() {
    let service = Service::start();
    let mut stream = TcpStream::connect(("127.0.0.1", service.port)).unwrap();
    let request = format!(
        "POST /api/action/settings HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nAuthorization: Bearer {}\r\nContent-Length: 2\r\n\r\n",
        service.port, service.token
    );
    stream.write_all(request.as_bytes()).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    let started = Instant::now();
    let mut raw = String::new();
    let _ = stream.read_to_string(&mut raw);
    assert!(started.elapsed() >= Duration::from_secs(14));
    assert!(raw.contains("408") || raw.is_empty() || raw.contains("timed out"));
}

#[test]
fn oversized_headers_are_rejected() {
    let service = Service::start();
    let mut stream = TcpStream::connect(("127.0.0.1", service.port)).unwrap();
    let mut request = format!(
        "GET /healthz HTTP/1.1\r\nHost: 127.0.0.1:{}\r\n",
        service.port
    );
    request.push_str(&format!("X-Fill: {}\r\n\r\n", "a".repeat(70 * 1024)));
    stream.write_all(request.as_bytes()).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut raw = String::new();
    let _ = stream.read_to_string(&mut raw);
    assert!(raw.contains("431") || raw.is_empty());
}

#[test]
fn head_healthz_returns_headers_without_a_body() {
    let service = Service::start();
    let mut stream = TcpStream::connect(("127.0.0.1", service.port)).unwrap();
    let request = format!(
        "HEAD /healthz HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nConnection: close\r\n\r\n",
        service.port
    );
    stream.write_all(request.as_bytes()).unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).unwrap();
    assert!(raw.starts_with("HTTP/1.1 200"));
    let body = raw.split("\r\n\r\n").nth(1).unwrap_or("");
    assert!(body.is_empty(), "{raw}");
}

#[test]
fn connection_cap_closes_the_extra_client() {
    let service = Service::start();
    let mut held = Vec::new();
    for _ in 0..256 {
        let mut stream = TcpStream::connect(("127.0.0.1", service.port)).unwrap();
        stream.write_all(b"GET /healthz HTTP/1.1\r\n").unwrap();
        held.push(stream);
    }
    thread::sleep(Duration::from_millis(200));
    let mut extra = TcpStream::connect(("127.0.0.1", service.port)).unwrap();
    extra
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let _ = extra.write_all(
        format!(
            "GET /healthz HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nConnection: close\r\n\r\n",
            service.port
        )
        .as_bytes(),
    );
    let mut raw = String::new();
    let read = extra.read_to_string(&mut raw);
    assert!(
        read.is_err() || raw.is_empty() || !raw.contains("200"),
        "{raw}"
    );
    drop(held);
}

#[test]
fn shutdown_returns_stopping_before_the_service_exits() {
    let mut service = Service::start();
    let (status, body) = request(
        service.port,
        "POST",
        "/api/action/shutdown",
        Some(&service.token),
        Some("{}"),
    );
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("stopping"), "{body}");
    let thread = service.thread.take().unwrap();
    thread.join().unwrap().unwrap();
    assert!(!service.data().join(".state/state/service.json").exists());
}

#[test]
fn concurrent_provider_start_and_stop_keep_saved_and_live_state_aligned() {
    let service = Arc::new(Service::start());
    let mut workers = Vec::new();
    for action in [
        "provider_start",
        "provider_stop",
        "provider_start",
        "provider_stop",
    ] {
        let service = Arc::clone(&service);
        workers.push(thread::spawn(move || {
            request(
                service.port,
                "POST",
                &format!("/api/action/{action}"),
                Some(&service.token),
                Some("{}"),
            )
        }));
    }
    for worker in workers {
        let (status, body) = worker.join().unwrap();
        assert_eq!(status, 200, "{body}");
    }
    let (_, status_body) = request(
        service.port,
        "GET",
        "/api/status",
        Some(&service.token),
        None,
    );
    let status: Value = serde_json::from_str(status_body.trim()).unwrap();
    let saved: Value =
        serde_json::from_slice(&fs::read(service.data().join(".state/config.json")).unwrap())
            .unwrap();
    assert_eq!(status["provider"], saved["auto_seed"]);
    assert_eq!(status["provider"], saved["provider"]);
}
