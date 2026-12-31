//! Public loopback listener that bounds request intake before tiny_http reads bodies.

use std::collections::VecDeque;
use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

#[cfg(unix)]
use sha2::{Digest, Sha256};
use tiny_http::Server;

const CONNECTION_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_CONNECTIONS: usize = 256;
const MAX_FRAMING_BYTES: usize = 64 * 1024;
const SHUTDOWN_FLUSH: Duration = Duration::from_secs(2);

pub struct IntakeControl {
    listener_stopping: AtomicBool,
    service_stopping: AtomicBool,
    fatal: AtomicBool,
    flushed: Mutex<bool>,
    flush_ready: Condvar,
}

impl IntakeControl {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            listener_stopping: AtomicBool::new(false),
            service_stopping: AtomicBool::new(false),
            fatal: AtomicBool::new(false),
            flushed: Mutex::new(false),
            flush_ready: Condvar::new(),
        })
    }

    pub fn fatal(&self) -> bool {
        self.fatal.load(Ordering::SeqCst)
    }

    pub fn begin_shutdown_flush(&self) {
        self.service_stopping.store(true, Ordering::SeqCst);
    }

    pub fn wait_for_shutdown_flush(&self) {
        let deadline = Instant::now() + SHUTDOWN_FLUSH;
        let mut flushed = self.flushed.lock().unwrap();
        while !*flushed {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            let (guard, timeout) = self.flush_ready.wait_timeout(flushed, remaining).unwrap();
            flushed = guard;
            if timeout.timed_out() {
                break;
            }
        }
    }

    pub fn stop_listener(&self) {
        self.listener_stopping.store(true, Ordering::SeqCst);
    }

    fn mark_fatal(&self) {
        self.fatal.store(true, Ordering::SeqCst);
        self.service_stopping.store(true, Ordering::SeqCst);
        self.listener_stopping.store(true, Ordering::SeqCst);
    }

    fn note_response_flushed(&self) {
        if self.service_stopping.load(Ordering::SeqCst) {
            *self.flushed.lock().unwrap() = true;
            self.flush_ready.notify_all();
        }
    }
}

enum Backend {
    Tcp(std::net::SocketAddr),
    #[cfg(unix)]
    Unix(PathBuf),
}

enum Upstream {
    Tcp(TcpStream),
    #[cfg(unix)]
    Unix(std::os::unix::net::UnixStream),
}

impl Upstream {
    fn try_clone(&self) -> io::Result<Self> {
        match self {
            Self::Tcp(stream) => stream.try_clone().map(Self::Tcp),
            #[cfg(unix)]
            Self::Unix(stream) => stream.try_clone().map(Self::Unix),
        }
    }

    fn set_write_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        match self {
            Self::Tcp(stream) => stream.set_write_timeout(timeout),
            #[cfg(unix)]
            Self::Unix(stream) => stream.set_write_timeout(timeout),
        }
    }

    fn shutdown_write(&self) {
        match self {
            Self::Tcp(stream) => {
                let _ = stream.shutdown(Shutdown::Write);
            }
            #[cfg(unix)]
            Self::Unix(stream) => {
                let _ = stream.shutdown(Shutdown::Write);
            }
        }
    }
}

impl Read for Upstream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Tcp(stream) => stream.read(buf),
            #[cfg(unix)]
            Self::Unix(stream) => stream.read(buf),
        }
    }
}

impl Write for Upstream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Self::Tcp(stream) => stream.write(buf),
            #[cfg(unix)]
            Self::Unix(stream) => stream.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Tcp(stream) => stream.flush(),
            #[cfg(unix)]
            Self::Unix(stream) => stream.flush(),
        }
    }
}

pub fn start_public_listener(
    port: u16,
    root: &Path,
    control: Arc<IntakeControl>,
) -> Result<(Server, u16), String> {
    let public = TcpListener::bind(("127.0.0.1", port)).map_err(|e| e.to_string())?;
    public.set_nonblocking(true).map_err(|e| e.to_string())?;
    let public_port = public.local_addr().map_err(|e| e.to_string())?.port();
    let (server, backend, socket_path) = bind_backend(root)?;
    let active = Arc::new(AtomicUsize::new(0));
    thread::spawn(move || accept_loop(public, backend, socket_path, control, active));
    Ok((server, public_port))
}

fn bind_backend(root: &Path) -> Result<(Server, Backend, Option<PathBuf>), String> {
    #[cfg(unix)]
    {
        if let Some(path) = unix_socket_path(root) {
            let _ = std::fs::remove_file(&path);
            let server = Server::http_unix(&path).map_err(|e| e.to_string())?;
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
                .map_err(|e| e.to_string())?;
            return Ok((server, Backend::Unix(path.clone()), Some(path)));
        }
    }
    let server = Server::http("127.0.0.1:0").map_err(|e| e.to_string())?;
    let backend = server
        .server_addr()
        .to_ip()
        .ok_or_else(|| "Internal gateway listener is unavailable".to_string())?;
    let _ = root;
    Ok((server, Backend::Tcp(backend), None))
}

#[cfg(unix)]
fn unix_socket_path(root: &Path) -> Option<PathBuf> {
    let digest = Sha256::digest(root.to_string_lossy().as_bytes());
    let name = format!(
        "g{:02x}{:02x}{:02x}{:02x}.sock",
        digest[0], digest[1], digest[2], digest[3]
    );
    let path = root.join(".state/state").join(name);
    (path.as_os_str().len() < 100).then_some(path)
}

fn accept_loop(
    listener: TcpListener,
    backend: Backend,
    socket_path: Option<PathBuf>,
    control: Arc<IntakeControl>,
    active: Arc<AtomicUsize>,
) {
    while !control.listener_stopping.load(Ordering::SeqCst) {
        match listener.accept() {
            Ok((client, _)) => {
                if active.load(Ordering::SeqCst) >= MAX_CONNECTIONS {
                    let _ = client.shutdown(Shutdown::Both);
                    continue;
                }
                active.fetch_add(1, Ordering::SeqCst);
                let active = Arc::clone(&active);
                let backend = clone_backend(&backend);
                let control = Arc::clone(&control);
                thread::spawn(move || {
                    let _guard = ConnectionGuard(active);
                    let _ = proxy_connection(client, &backend, &control);
                });
            }
            Err(error) if transient_accept(&error) => {
                thread::sleep(Duration::from_millis(50));
            }
            Err(_) => {
                control.mark_fatal();
                break;
            }
        }
    }
    if let Some(path) = socket_path {
        let _ = std::fs::remove_file(path);
    }
}

fn clone_backend(backend: &Backend) -> Backend {
    match backend {
        Backend::Tcp(addr) => Backend::Tcp(*addr),
        #[cfg(unix)]
        Backend::Unix(path) => Backend::Unix(path.clone()),
    }
}

fn transient_accept(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::WouldBlock
            | io::ErrorKind::Interrupted
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::TimedOut
    ) || matches!(error.raw_os_error(), Some(11 | 23 | 24 | 10024))
}

struct ConnectionGuard(Arc<AtomicUsize>);

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

fn connect_backend(backend: &Backend) -> io::Result<Upstream> {
    match backend {
        Backend::Tcp(addr) => TcpStream::connect(addr).map(Upstream::Tcp),
        #[cfg(unix)]
        Backend::Unix(path) => std::os::unix::net::UnixStream::connect(path).map(Upstream::Unix),
    }
}

fn proxy_connection(
    client: TcpStream,
    backend: &Backend,
    control: &IntakeControl,
) -> io::Result<()> {
    client.set_nonblocking(false)?;
    client.set_nodelay(true)?;
    client.set_read_timeout(Some(CONNECTION_TIMEOUT))?;
    client.set_write_timeout(Some(CONNECTION_TIMEOUT))?;
    let upstream = connect_backend(backend)?;
    upstream.set_write_timeout(Some(CONNECTION_TIMEOUT))?;
    let phase = Arc::new(Mutex::new(Phase::ReadingRequest));
    let methods = Arc::new(Mutex::new(VecDeque::new()));
    let mut client_reader = client.try_clone()?;
    let mut backend_writer = upstream.try_clone()?;
    let request_phase = Arc::clone(&phase);
    let request_methods = Arc::clone(&methods);
    let request_thread = thread::spawn(move || {
        let _ = copy_requests(
            &mut client_reader,
            &mut backend_writer,
            &request_phase,
            &request_methods,
        );
        backend_writer.shutdown_write();
    });
    let mut backend_reader = upstream;
    let mut client_writer = client;
    let _ = copy_responses(
        &mut backend_reader,
        &mut client_writer,
        &phase,
        &methods,
        control,
    );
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
    backend: &mut Upstream,
    phase: &Mutex<Phase>,
    methods: &Mutex<VecDeque<bool>>,
) -> io::Result<()> {
    let mut parser = MessageParser::request();
    let mut buf = [0u8; 8192];
    loop {
        client.set_read_timeout(Some(CONNECTION_TIMEOUT))?;
        let read = match client.read(&mut buf) {
            Ok(0) => return Ok(()),
            Ok(n) => n,
            Err(error)
                if error.kind() == io::ErrorKind::TimedOut
                    || error.kind() == io::ErrorKind::WouldBlock =>
            {
                if *phase.lock().unwrap() == Phase::ReadingResponse {
                    continue;
                }
                return Err(error);
            }
            Err(error) => return Err(error),
        };
        parser.push(&buf[..read])?;
        if parser.complete() {
            methods.lock().unwrap().push_back(parser.head_request());
            *phase.lock().unwrap() = Phase::ReadingResponse;
            parser = MessageParser::request();
        }
        backend.write_all(&buf[..read])?;
    }
}

fn copy_responses(
    backend: &mut Upstream,
    client: &mut TcpStream,
    phase: &Mutex<Phase>,
    methods: &Mutex<VecDeque<bool>>,
    control: &IntakeControl,
) -> io::Result<()> {
    let mut parser = MessageParser::response();
    let mut buf = [0u8; 8192];
    loop {
        let read = match backend.read(&mut buf) {
            Ok(0) => return Ok(()),
            Ok(n) => n,
            Err(error) => return Err(error),
        };
        client.write_all(&buf[..read])?;
        if !parser.headers_done() {
            if let Some(head) = methods.lock().unwrap().front().copied() {
                parser.set_head_response(head);
            }
        }
        parser.push(&buf[..read])?;
        if parser.complete() {
            methods.lock().unwrap().pop_front();
            *phase.lock().unwrap() = Phase::ReadingRequest;
            control.note_response_flushed();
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
    head_response: bool,
    head_request_seen: bool,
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
            head_response: false,
            head_request_seen: false,
        }
    }

    fn complete(&self) -> bool {
        self.complete
    }

    fn headers_done(&self) -> bool {
        self.headers_done
    }

    fn set_head_response(&mut self, head: bool) {
        self.head_response = head;
    }

    fn head_request(&self) -> bool {
        self.head_request_seen
    }

    fn push(&mut self, bytes: &[u8]) -> io::Result<()> {
        if self.complete {
            return Ok(());
        }
        self.buf.extend_from_slice(bytes);
        if !self.headers_done {
            let Some(end) = find_headers_end(&self.buf) else {
                return self.check_framing();
            };
            if !self.response {
                self.head_request_seen = request_is_head(&self.buf[..end]);
            }
            self.headers_done = true;
            self.configure_body(end);
            self.buf.drain(..end);
            if self.complete {
                self.buf.clear();
                return Ok(());
            }
        }
        self.consume_body();
        if self.complete {
            self.buf.clear();
        }
        self.check_framing()
    }

    fn check_framing(&self) -> io::Result<()> {
        let unbounded = !self.headers_done || matches!(self.body, BodyMode::Chunked);
        if !self.complete && unbounded && self.buf.len() > MAX_FRAMING_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "HTTP framing exceeds the intake limit",
            ));
        }
        Ok(())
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
            if self.head_response || matches!(status, 100..=199 | 204 | 304) {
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

fn request_is_head(headers: &[u8]) -> bool {
    String::from_utf8_lossy(headers)
        .lines()
        .next()
        .is_some_and(|line| line.starts_with("HEAD "))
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
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join(".state/state")).unwrap();
        let control = IntakeControl::new();
        let (server, port) = start_public_listener(0, root.path(), Arc::clone(&control)).unwrap();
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
        control.stop_listener();
    }
}
