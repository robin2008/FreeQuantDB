use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use base64::Engine;
use sha2::{Digest, Sha256};

const TICKET_TTL: Duration = Duration::from_secs(30);
const GRACE: Duration = Duration::from_secs(3);
const SESSION_LIFETIME: Duration = Duration::from_secs(12 * 60 * 60);

#[derive(Clone, Debug)]
pub struct Ticket {
    pub session_id: String,
    pub active: bool,
    pub browser_seen: bool,
}

struct Lease {
    deadline: Instant,
    redeem_until: Instant,
    browser: bool,
    claimed: bool,
    connections: HashSet<String>,
}

pub struct GatewayLeases {
    tickets: HashMap<String, Lease>,
    browsers: HashMap<String, Instant>,
    browser_order: Vec<String>,
}

impl GatewayLeases {
    pub fn new() -> Self {
        Self {
            tickets: HashMap::new(),
            browsers: HashMap::new(),
            browser_order: Vec::new(),
        }
    }

    pub fn open(&mut self, owner: bool, ttl_seconds: u64) -> Ticket {
        self.expire();
        let ttl = Duration::from_secs(ttl_seconds.clamp(30, 3600));
        let id = token(24);
        let now = Instant::now();
        self.tickets.insert(
            id.clone(),
            Lease {
                deadline: now + ttl,
                redeem_until: now + ttl,
                browser: false,
                claimed: !owner,
                connections: HashSet::new(),
            },
        );
        Ticket {
            session_id: id,
            active: true,
            browser_seen: false,
        }
    }

    pub fn exchange(&mut self, ticket: &str) -> Option<String> {
        if !self.claim(ticket) {
            return None;
        }
        self.expire();
        if self.browsers.len() >= 256 {
            if let Some(oldest) = self.browser_order.first().cloned() {
                self.browsers.remove(&oldest);
                self.browser_order.remove(0);
            }
        }
        let cookie = token(32);
        let digest = sha256_hex(&cookie);
        self.browsers
            .insert(digest.clone(), Instant::now() + SESSION_LIFETIME);
        self.browser_order.push(digest);
        Some(cookie)
    }

    pub fn authenticated(&mut self, cookie: &str) -> bool {
        if cookie.is_empty() {
            return false;
        }
        let digest = sha256_hex(cookie);
        match self.browsers.get(&digest).copied() {
            Some(deadline) if Instant::now() < deadline => true,
            Some(_) => {
                self.forget_browser(&digest);
                false
            }
            None => false,
        }
    }

    pub fn heartbeat(&mut self, id: &str, browser: bool) -> (bool, Option<bool>) {
        self.expire();
        let Some(lease) = self.tickets.get_mut(id) else {
            return (false, None);
        };
        if browser || !lease.browser {
            lease.deadline = Instant::now() + TICKET_TTL;
        }
        lease.browser |= browser;
        (true, Some(lease.browser))
    }

    pub fn attach(&mut self, id: &str) -> Option<String> {
        self.expire();
        let lease = self.tickets.get_mut(id)?;
        let link = token(12);
        lease.connections.insert(link.clone());
        lease.browser = true;
        lease.deadline = Instant::now() + TICKET_TTL;
        Some(link)
    }

    pub fn detach(&mut self, id: &str, connection: &str) {
        if let Some(lease) = self.tickets.get_mut(id) {
            if lease.connections.remove(connection) && lease.connections.is_empty() {
                lease.deadline = Instant::now() + GRACE;
            }
        }
    }

    pub fn close(&mut self, id: &str, grace: f64) -> Result<(), String> {
        if !(0.0..=3.0).contains(&grace) {
            return Err("Gateway close grace must be between 0 and 3 seconds".into());
        }
        if let Some(lease) = self.tickets.get_mut(id) {
            if lease.connections.len() <= 1 {
                lease.deadline = Instant::now() + Duration::from_secs_f64(grace);
            }
        }
        Ok(())
    }

    fn claim(&mut self, id: &str) -> bool {
        self.expire();
        let Some(lease) = self.tickets.get_mut(id) else {
            return false;
        };
        if lease.browser || lease.claimed || Instant::now() >= lease.redeem_until {
            return false;
        }
        lease.claimed = true;
        true
    }

    fn expire(&mut self) {
        let now = Instant::now();
        self.tickets.retain(|_, lease| now < lease.deadline);
        self.browsers.retain(|_, deadline| now < *deadline);
        self.browser_order
            .retain(|digest| self.browsers.contains_key(digest));
    }

    fn forget_browser(&mut self, digest: &str) {
        self.browsers.remove(digest);
        self.browser_order.retain(|item| item != digest);
    }
}

fn token(length: usize) -> String {
    let mut bytes = vec![0u8; length];
    getrandom::getrandom(&mut bytes).expect("os random");
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

fn sha256_hex(value: &str) -> String {
    let digest = Sha256::digest(value.as_bytes());
    let mut out = String::with_capacity(64);
    for byte in digest {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_cap_evicts_the_oldest_browser() {
        let mut leases = GatewayLeases::new();
        let mut cookies = Vec::new();
        for _ in 0..256 {
            let ticket = leases.open(true, 30);
            cookies.push(leases.exchange(&ticket.session_id).expect("cookie"));
        }
        let extra = leases.open(true, 30);
        let newest = leases.exchange(&extra.session_id).expect("cookie");
        assert!(!leases.authenticated(&cookies[0]));
        assert!(leases.authenticated(&cookies[1]));
        assert!(leases.authenticated(&newest));
    }
}
