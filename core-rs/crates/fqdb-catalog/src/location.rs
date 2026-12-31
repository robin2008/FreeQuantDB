use std::path::{Path, PathBuf};

use crate::error::{fail, Result};

pub const OFFICIAL: &str =
    "https://raw.githubusercontent.com/FactorMatrix/FreeQuantDB/main/catalog/index.json";

pub fn default_source() -> String {
    std::env::var("FQDB_DEFAULT_CATALOG_SOURCE")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| OFFICIAL.to_string())
}

pub fn root(value: &str) -> Result<String> {
    if let Some(scheme) = scheme(value) {
        let protocol = scheme.to_ascii_lowercase();
        if protocol != "http" && protocol != "https" {
            return fail("Catalog sources must be local paths or HTTP(S) URLs");
        }
        let without_query = value.split(['?', '#']).next().unwrap_or(value);
        let rest = without_query
            .split_once("://")
            .map(|(_, rest)| rest)
            .unwrap_or("");
        if rest.contains('@') {
            return fail("Catalog mirror requires a host and cannot embed credentials");
        }
        let host = rest.split('/').next().unwrap_or("");
        if host.is_empty() {
            return fail("Catalog mirror requires a host and cannot embed credentials");
        }
        let host_name = host.split(':').next().unwrap_or(host);
        if host_name.eq_ignore_ascii_case("github.com")
            || host_name.eq_ignore_ascii_case("www.github.com")
        {
            return fail("Use a GitHub Raw catalog URL, not a repository/blob HTML page");
        }
        let path = rest
            .find('/')
            .map(|index| rest[index..].trim_end_matches('/'))
            .unwrap_or("");
        let path = path
            .strip_suffix("/index.json")
            .unwrap_or(path)
            .trim_end_matches('/');
        return Ok(format!("{protocol}://{host}{path}"));
    }
    let mut path = PathBuf::from(value);
    if value.starts_with("~/") || value.starts_with("~\\") {
        if let Some(home) = std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE")) {
            path = Path::new(&home).join(&value[2..]);
        }
    }
    let absolute = if path.is_absolute() {
        path
    } else {
        std::env::current_dir()?.join(path)
    };
    let resolved = if absolute.exists() {
        absolute.canonicalize().unwrap_or(absolute)
    } else {
        absolute
    };
    if resolved.file_name().and_then(|name| name.to_str()) == Some("index.json") {
        Ok(resolved
            .parent()
            .unwrap_or(&resolved)
            .to_string_lossy()
            .into_owned())
    } else {
        Ok(resolved.to_string_lossy().into_owned())
    }
}

fn scheme(value: &str) -> Option<&str> {
    let (scheme, _) = value.split_once(':')?;
    if scheme.len() > 1
        && scheme
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '+' | '.' | '-'))
        && scheme
            .chars()
            .next()
            .is_some_and(|ch| ch.is_ascii_alphabetic())
    {
        Some(scheme)
    } else {
        None
    }
}

pub fn github_archive(source: &str) -> Option<(String, String)> {
    let rest = source.strip_prefix("https://raw.githubusercontent.com/")?;
    let mut parts = rest.split('/');
    let owner = parts.next()?;
    let repo = parts.next()?;
    let reference = parts.next()?;
    let directory = parts.collect::<Vec<_>>().join("/");
    if [owner, repo, reference]
        .iter()
        .any(|part| part.is_empty() || *part == "." || *part == "..")
    {
        return None;
    }
    let prefix = if directory.is_empty() {
        format!("{repo}-{reference}/")
    } else {
        format!("{repo}-{reference}/{directory}/")
    };
    Some((
        format!("https://codeload.github.com/{owner}/{repo}/zip/{reference}"),
        prefix,
    ))
}
