//! Resident HTTP gateway: login leases, protocol headers, and read-only workbench routes.

mod http;
mod intake;
mod leases;
mod policy;

pub use http::{locate_frontend, prepare_root, run_service, service_root, GatewayConfig};

pub fn leases_token() -> String {
    use base64::Engine;
    let mut bytes = [0u8; 32];
    getrandom::getrandom(&mut bytes).expect("os random");
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

pub const PROTOCOL_VERSION: u8 = 2;
