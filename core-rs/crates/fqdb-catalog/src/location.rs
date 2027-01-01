use std::path::{Path, PathBuf};

use url::Url;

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
        let parsed = Url::parse(without_query)
            .map_err(|_| crate::error::CatalogError::new("Invalid catalog URL"))?;
        if parsed.host().is_none() || !parsed.username().is_empty() || parsed.password().is_some() {
            return fail("Catalog mirror requires a host and cannot embed credentials");
        }
        let host = parsed.host_str().unwrap_or("");
        if host.eq_ignore_ascii_case("github.com") || host.eq_ignore_ascii_case("www.github.com") {
            return fail("Use a GitHub Raw catalog URL, not a repository/blob HTML page");
        }
        let authority = without_query
            .split_once("://")
            .map(|(_, rest)| rest.split('/').next().unwrap_or(""))
            .unwrap_or("");
        if authority.is_empty() {
            return fail("Catalog mirror requires a host and cannot embed credentials");
        }
        let path = parsed.path().trim_end_matches('/');
        let path = path.strip_suffix("/index.json").unwrap_or(path);
        let path = path.trim_end_matches('/');
        return Ok(format!("{protocol}://{authority}{path}"));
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

#[cfg(test)]
mod tests {
    use super::root;

    #[test]
    fn mirror_urls_require_a_hostname() {
        assert!(root("https://:443/index.json").is_err());
        assert!(root("https://example.test/catalog/index.json").is_ok());
        assert_eq!(
            root("https://[::1]/catalog/index.json").unwrap(),
            "https://[::1]/catalog"
        );
    }
}
