//! Public loopback listener that bounds request intake before tiny_http reads bodies.

use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use tiny_http::Server;

const CONNECTION_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_CONNECTIONS: usize = 256;

pub fn start_public_listener(
    port: u16,
    stopping: Arc<AtomicBool>,
) -> Result<(Server, u16), String> {
    let public = TcpListener::bind(("127.0.0.1", port)).map_err(|e| e.to_string())?;
    public.set_nonblocking(true).map_err(|e| e.to_string())?;
    let public_port = public.local_addr().map_err(|e| e.to_string())?.port();
    let server = Server::http("127.0.0.1:0").map_err(|e| e.to_string())?;
    let backend = server
        .server_addr()
        .to_ip()
        .ok_or_else(|| "Internal gateway listener is unavailable".to_string())?;
    let active = Arc::new(AtomicUsize::new(0));
    thread::spawn(move || accept_loop(public, backend, stopping, active));
    Ok((server, public_port))
}

fn accept_loop(
    listener: TcpListener,
    backend: SocketAddr,
    stopping: Arc<AtomicBool>,
    active: Arc<AtomicUsize>,
) {
    while !stopping.load(Ordering::SeqCst) {
        match listener.accept() {
            Ok((client, _)) => {
                if active.load(Ordering::SeqCst) >= MAX_CONNECTIONS {
                    let _ = client.shutdown(Shutdown::Both);
                    continue;
                }
                active.fetch_add(1, Ordering::SeqCst);
                let active = Arc::clone(&active);
                thread::spawn(move || {
                    let _guard = ConnectionGuard(active);
                    let _ = proxy_connection(client, backend);
                });
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(50));
            }
            Err(_) => break,
        }
    }
}

struct ConnectionGuard(Arc<AtomicUsize>);

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

fn proxy_connection(client: TcpStream, backend: SocketAddr) -> std::io::Result<()> {
    client.set_nodelay(true)?;
    client.set_read_timeout(Some(CONNECTION_TIMEOUT))?;
    client.set_write_timeout(Some(CONNECTION_TIMEOUT))?;
    let upstream = TcpStream::connect(backend)?;
    upstream.set_nodelay(true)?;
    upstream.set_write_timeout(Some(CONNECTION_TIMEOUT))?;
    let phase = Arc::new(Mutex::new(Phase::ReadingRequest));
    let mut client_reader = client.try_clone()?;
    let mut backend_writer = upstream.try_clone()?;
    let request_phase = Arc::clone(&phase);
    let request_thread = thread::spawn(move || {
        let _ = copy_requests(&mut client_reader, &mut backend_writer, &request_phase);
        let _ = backend_writer.shutdown(Shutdown::Write);
    });
    let mut backend_reader = upstream;
    let mut client_writer = client;
    let _ = copy_responses(&mut backend_reader, &mut client_writer, &phase);
    let _ = client_writer.shutdown(Shutdown::Both);
    let _ = request_thread.join();
    Ok(())
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Phase {
    ReadingRequest,
    ReadingResponse,
}

fn copy_requests(
    client: &mut TcpStream,
    backend: &mut TcpStream,
    phase: &Mutex<Phase>,
) -> std::io::Result<()> {
    let mut parser = MessageParser::request();
    let mut buf = [0u8; 8192];
    loop {
        client.set_read_timeout(Some(CONNECTION_TIMEOUT))?;
        let read = match client.read(&mut buf) {
            Ok(0) => return Ok(()),
            Ok(n) => n,
            Err(error)
                if error.kind() == std::io::ErrorKind::TimedOut
                    || error.kind() == std::io::ErrorKind::WouldBlock =>
            {
                if *phase.lock().unwrap() == Phase::ReadingResponse {
                    continue;
                }
                return Err(error);
            }
            Err(error) => return Err(error),
        };
        backend.write_all(&buf[..read])?;
        parser.push(&buf[..read]);
        if parser.complete() {
            *phase.lock().unwrap() = Phase::ReadingResponse;
            parser = MessageParser::request();
        }
    }
}

fn copy_responses(
    backend: &mut TcpStream,
    client: &mut TcpStream,
    phase: &Mutex<Phase>,
) -> std::io::Result<()> {
    let mut parser = MessageParser::response();
    let mut buf = [0u8; 8192];
    loop {
        let read = match backend.read(&mut buf) {
            Ok(0) => return Ok(()),
            Ok(n) => n,
            Err(error) => return Err(error),
        };
        client.write_all(&buf[..read])?;
        parser.push(&buf[..read]);
        if parser.complete() {
            *phase.lock().unwrap() = Phase::ReadingRequest;
            parser = MessageParser::response();
        }
    }
}

struct MessageParser {
    buf: Vec<u8>,
    headers_done: bool,
    body: BodyMode,
    remaining: usize,
    chunk: ChunkState,
    complete: bool,
    response: bool,
}

enum BodyMode {
    None,
    Length,
    Chunked,
    UntilClose,
}

enum ChunkState {
    Size,
    Data,
    Trailer,
}

impl MessageParser {
    fn request() -> Self {
        Self::new(false)
    }

    fn response() -> Self {
        Self::new(true)
    }

    fn new(response: bool) -> Self {
        Self {
            buf: Vec::new(),
            headers_done: false,
            body: BodyMode::None,
            remaining: 0,
            chunk: ChunkState::Size,
            complete: false,
            response,
        }
    }

    fn complete(&self) -> bool {
        self.complete
    }

    fn push(&mut self, bytes: &[u8]) {
        if self.complete {
            return;
        }
        self.buf.extend_from_slice(bytes);
        if !self.headers_done {
            let Some(end) = find_headers_end(&self.buf) else {
                return;
            };
            self.headers_done = true;
            self.configure_body(end);
            self.buf.drain(..end);
            if self.complete {
                self.buf.clear();
                return;
            }
        }
        self.consume_body();
        if self.complete {
            self.buf.clear();
        }
    }

    fn configure_body(&mut self, header_end: usize) {
        let headers = String::from_utf8_lossy(&self.buf[..header_end]);
        if self.response {
            let status = headers
                .lines()
                .next()
                .and_then(|line| line.split_whitespace().nth(1))
                .and_then(|code| code.parse::<u16>().ok())
                .unwrap_or(200);
            if matches!(status, 100..=199 | 204 | 304) {
                self.body = BodyMode::None;
                self.complete = true;
                return;
            }
        }
        if header_has(&headers, "transfer-encoding", "chunked") {
            self.body = BodyMode::Chunked;
            self.chunk = ChunkState::Size;
            return;
        }
        if let Some(length) = content_length(&headers) {
            if length == 0 {
                self.body = BodyMode::None;
                self.complete = true;
            } else {
                self.body = BodyMode::Length;
                self.remaining = length;
            }
            return;
        }
        if self.response {
            self.body = BodyMode::UntilClose;
        } else {
            self.body = BodyMode::None;
            self.complete = true;
        }
    }

    fn consume_body(&mut self) {
        match self.body {
            BodyMode::None => {
                self.complete = true;
            }
            BodyMode::Length => {
                if self.buf.len() >= self.remaining {
                    self.complete = true;
                } else {
                    self.remaining -= self.buf.len();
                    self.buf.clear();
                }
            }
            BodyMode::Chunked => self.consume_chunked(),
            BodyMode::UntilClose => {}
        }
    }

    fn consume_chunked(&mut self) {
        loop {
            match self.chunk {
                ChunkState::Size => {
                    let Some(line_end) = find_crlf(&self.buf) else {
                        return;
                    };
                    let line = String::from_utf8_lossy(&self.buf[..line_end]);
                    let size =
                        usize::from_str_radix(line.split(';').next().unwrap_or("").trim(), 16)
                            .unwrap_or(0);
                    self.buf.drain(..line_end + 2);
                    if size == 0 {
                        self.chunk = ChunkState::Trailer;
                    } else {
                        self.remaining = size + 2;
                        self.chunk = ChunkState::Data;
                    }
                }
                ChunkState::Data => {
                    if self.buf.len() < self.remaining {
                        self.remaining -= self.buf.len();
                        self.buf.clear();
                        return;
                    }
                    self.buf.drain(..self.remaining);
                    self.chunk = ChunkState::Size;
                }
                ChunkState::Trailer => {
                    if self.buf.starts_with(b"\r\n") {
                        self.complete = true;
                        return;
                    }
                    let Some(line_end) = find_crlf(&self.buf) else {
                        return;
                    };
                    self.buf.drain(..line_end + 2);
                }
            }
        }
    }
}

fn find_headers_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4)
        .position(|window| window == b"\r\n\r\n")
        .map(|index| index + 4)
}

fn find_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(2).position(|window| window == b"\r\n")
}

fn header_has(headers: &str, name: &str, value: &str) -> bool {
    headers.lines().any(|line| {
        line.split_once(':').is_some_and(|(key, item)| {
            key.eq_ignore_ascii_case(name) && item.to_ascii_lowercase().contains(value)
        })
    })
}

fn content_length(headers: &str) -> Option<usize> {
    headers.lines().find_map(|line| {
        line.split_once(':').and_then(|(key, item)| {
            key.eq_ignore_ascii_case("content-length")
                .then(|| item.trim().parse().ok())
                .flatten()
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpStream;
    use std::time::Instant;

    #[test]
    fn stalled_request_body_times_out() {
        let stopping = Arc::new(AtomicBool::new(false));
        let (server, port) = start_public_listener(0, Arc::clone(&stopping)).unwrap();
        thread::spawn(move || {
            while let Ok(Some(request)) = server.recv_timeout(Duration::from_millis(200)) {
                let _ = request.respond(tiny_http::Response::from_string("ok"));
            }
        });
        let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        client
            .write_all(b"POST / HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 1\r\n\r\n")
            .unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(20)))
            .unwrap();
        let started = Instant::now();
        let mut buf = [0u8; 16];
        let _ = client.read(&mut buf);
        assert!(started.elapsed() >= Duration::from_secs(14));
        assert!(started.elapsed() < Duration::from_secs(20));
        stopping.store(true, Ordering::SeqCst);
    }
}
