use std::collections::BTreeMap;

#[derive(Clone, Debug)]
pub struct RequestFacts {
    pub path: String,
    pub host: String,
    pub base: String,
    pub origin: Option<String>,
    pub fetch_site: Option<String>,
    pub authenticated: bool,
}

#[derive(Clone, Debug)]
pub struct Access {
    pub status: u16,
    pub error: Option<String>,
    pub management: bool,
    pub check_root: bool,
    #[allow(dead_code)]
    pub needs_gateway: bool,
}

pub fn authorize(request: &RequestFacts) -> Access {
    let path = request.path.as_str();
    if !path.starts_with('/')
        || path.contains('%')
        || path.contains(';')
        || path.contains("//")
        || path.contains("/../")
        || path.contains("/./")
    {
        return denied(400, "Invalid request path");
    }
    if !accepted_host(&request.host) {
        return denied(403, "Untrusted host");
    }
    if let Some(origin) = request.origin.as_deref() {
        if !origin.is_empty() && origin != request.base {
            return denied(403, "Cross-origin control is disabled");
        }
    }
    if request.fetch_site.as_deref() == Some("cross-site") {
        return denied(403, "Cross-site access is disabled");
    }
    if path.starts_with("/api/") && !request.authenticated {
        return denied(401, "Service token required");
    }
    let asset = path.starts_with("/static/");
    Access {
        status: 200,
        error: None,
        management: request.authenticated,
        check_root: !asset,
        needs_gateway: path == "/"
            || asset
            || path.starts_with("/api/console/")
            || path.starts_with("/api/query"),
    }
}

pub fn permission_flags(management: bool, linux: bool) -> BTreeMap<&'static str, bool> {
    BTreeMap::from([
        ("easytier_can_manage", management),
        ("local_data_can_delete", management),
        ("easytier_can_join_public", management),
        ("easytier_can_host", management),
        ("easytier_can_isolate", management && linux),
    ])
}

fn denied(status: u16, error: &str) -> Access {
    Access {
        status,
        error: Some(error.to_string()),
        management: false,
        check_root: false,
        needs_gateway: false,
    }
}

fn accepted_host(host: &str) -> bool {
    if host.is_empty() {
        return false;
    }
    let mut host = host;
    if host.starts_with('[') && host.ends_with(']') && host.contains(':') {
        host = &host[1..host.len() - 1];
    }
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    if host.contains(':') {
        return host
            .chars()
            .all(|ch| ch.is_ascii_hexdigit() || ch == ':' || ch == '.');
    }
    let parts: Vec<&str> = host.split('.').collect();
    parts.len() == 4
        && parts.iter().all(|part| {
            !part.is_empty()
                && part.len() <= 3
                && part.chars().all(|ch| ch.is_ascii_digit())
                && part.parse::<u16>().ok().is_some_and(|value| value <= 255)
        })
}
