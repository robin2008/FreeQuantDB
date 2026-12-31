use crate::error::{fail, Result};

pub fn parse(input: Option<&serde_json::Value>) -> Result<(String, String)> {
    let Some(serde_json::Value::String(uri)) = input else {
        return fail("Invalid or oversized magnet link");
    };
    parse_uri(uri)
}

pub fn parse_uri(uri: &str) -> Result<(String, String)> {
    if uri.chars().count() > 16_384 {
        return fail("Invalid or oversized magnet link");
    }
    let trimmed = uri.trim_start_matches(|ch: char| ch <= ' ');
    let cleaned: String = trimmed
        .chars()
        .filter(|ch| *ch != '\t' && *ch != '\r' && *ch != '\n')
        .collect();
    let Some(prefix) = cleaned.get(..7) else {
        return fail("Invalid magnet link");
    };
    if !prefix.eq_ignore_ascii_case("magnet:") {
        return fail("Invalid magnet link");
    }
    let mut value = cleaned[7..].to_string();
    if let Some(fragment) = value.find('#') {
        if fragment != value.len() - 1 {
            return fail("Invalid magnet link");
        }
        value.truncate(fragment);
    }
    if !value.is_empty() && !value.starts_with('?') {
        return fail("Invalid magnet link");
    }
    let query = if value.is_empty() { "" } else { &value[1..] };
    let mut topics = Vec::new();
    let mut options = Vec::new();
    for field in query.split('&') {
        let (name, payload) = field.split_once('=').unwrap_or((field, ""));
        let decoded_name = decode(name);
        if !is_topic(&decoded_name) {
            if !field.is_empty() {
                options.push(field.to_string());
            }
            continue;
        }
        let decoded = decode(payload);
        let Some(identity) = v1_identity(&decoded) else {
            return fail("Only valid v1 btih magnet hashes are supported");
        };
        topics.push(identity);
    }
    if topics.is_empty() {
        return fail("Magnet requires one unambiguous v1 info-hash");
    }
    let identity = topics[0].clone();
    if topics.iter().any(|topic| topic != &identity) {
        return fail("Magnet requires one unambiguous v1 info-hash");
    }
    let mut normalized = format!("magnet:?xt=urn:btih:{identity}");
    if !options.is_empty() {
        normalized.push('&');
        normalized.push_str(&options.join("&"));
    }
    Ok((normalized, identity))
}

fn is_topic(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    if lower == "xt" {
        return true;
    }
    lower
        .strip_prefix("xt.")
        .is_some_and(|rest| rest.chars().all(|ch| ch.is_ascii_digit()))
}

fn v1_identity(payload: &str) -> Option<String> {
    let lower = payload.to_ascii_lowercase();
    let hash = lower.strip_prefix("urn:btih:")?;
    if hash.len() == 40 && hash.chars().all(|ch| ch.is_ascii_hexdigit()) {
        return Some(hash.to_string());
    }
    if hash.len() == 32 && hash.chars().all(|ch| matches!(ch, 'a'..='z' | '2'..='7')) {
        return base32_hex(hash);
    }
    None
}

fn base32_hex(input: &str) -> Option<String> {
    let mut bits = 0u32;
    let mut count = 0;
    let mut bytes = Vec::new();
    for ch in input.chars() {
        let value = match ch {
            'a'..='z' => ch as u32 - 'a' as u32,
            '2'..='7' => ch as u32 - '2' as u32 + 26,
            _ => return None,
        };
        bits = (bits << 5) | value;
        count += 5;
        if count >= 8 {
            count -= 8;
            bytes.push(((bits >> count) & 0xff) as u8);
        }
    }
    if bytes.len() != 20 {
        return None;
    }
    Some(bytes.iter().fold(String::new(), |mut out, byte| {
        use std::fmt::Write;
        let _ = write!(out, "{byte:02x}");
        out
    }))
}

fn decode(text: &str) -> String {
    let mut safe = String::new();
    let chars: Vec<char> = text.chars().collect();
    let mut index = 0;
    while index < chars.len() {
        if chars[index] == '%'
            && (index + 2 >= chars.len()
                || !chars[index + 1].is_ascii_hexdigit()
                || !chars[index + 2].is_ascii_hexdigit())
        {
            safe.push_str("%25");
        } else {
            safe.push(chars[index]);
        }
        index += 1;
    }
    percent_decode(&safe)
}

fn percent_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::new();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' && index + 2 < bytes.len() {
            let hex = std::str::from_utf8(&bytes[index + 1..index + 3]).unwrap_or("");
            if let Ok(value) = u8::from_str_radix(hex, 16) {
                out.push(value);
                index += 3;
                continue;
            }
        }
        out.push(bytes[index]);
        index += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}
