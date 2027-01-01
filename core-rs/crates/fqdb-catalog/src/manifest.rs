use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use chrono::{Datelike, NaiveDate};
use serde_json::{json, Map, Value};

use crate::error::{fail, Result};
use crate::magnet;

pub const SCHEMA_VERSION: i64 = 6;
pub const MAX_SCOPE_DEPTH: usize = 16;

#[derive(Clone, Debug)]
pub struct Period {
    pub kind: &'static str,
    pub start: NaiveDate,
    pub end: NaiveDate,
    pub text: String,
}

pub fn validate_scope(raw: Option<&Value>) -> Result<String> {
    let Some(Value::String(scope)) = raw else {
        return fail("Dataset scope must be a relative slash-separated path");
    };
    if scope.is_empty() || scope.starts_with('/') || scope.ends_with('/') {
        return fail(
            "Dataset scope must be a canonical relative path without leading or trailing slashes",
        );
    }
    if scope.contains('\\') || scope.contains(':') {
        return fail("Dataset scope contains illegal path separators");
    }
    let parts: Vec<&str> = scope.split('/').collect();
    if parts.is_empty() || parts.len() > MAX_SCOPE_DEPTH || !parts.iter().all(|part| segment(part))
    {
        return fail(format!(
            "Dataset scope must contain 1..{MAX_SCOPE_DEPTH} valid path segments"
        ));
    }
    Ok(scope.clone())
}

pub fn segment(value: &str) -> bool {
    let mut chars = value.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    value.len() <= 64
        && (first.is_ascii_lowercase() || first.is_ascii_digit())
        && chars.all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '_' || ch == '-')
}

pub fn bounds(raw: Option<&Value>) -> Result<Period> {
    let Some(Value::String(period)) = raw else {
        return fail("Invalid market package period");
    };
    bounds_str(period)
}

pub fn bounds_str(period: &str) -> Result<Period> {
    if !(period.len() == 4 || period.len() == 6 || period.len() == 8)
        || !period.chars().all(|ch| ch.is_ascii_digit())
    {
        return fail("Invalid market package period");
    }
    let year: i32 = period[..4].parse().unwrap_or(0);
    if year == 0 {
        return fail("Invalid market package date");
    }
    let date = |month: u32, day: u32| match NaiveDate::from_ymd_opt(year, month, day) {
        Some(value) => Ok(value),
        None => fail("Invalid market package date"),
    };
    if period.len() == 4 {
        return Ok(Period {
            kind: "year",
            start: date(1, 1)?,
            end: date(12, 31)?,
            text: period.to_string(),
        });
    }
    let month: u32 = period[4..6].parse().unwrap_or(0);
    let start = date(month, 1)?;
    if period.len() == 6 {
        let end = start
            .with_day(start.num_days_in_month() as u32)
            .ok_or_else(|| crate::error::CatalogError::new("Invalid market package date"))?;
        return Ok(Period {
            kind: "month",
            start,
            end,
            text: period.to_string(),
        });
    }
    let day: u32 = period[6..8].parse().unwrap_or(0);
    let exact = date(month, day)?;
    Ok(Period {
        kind: "day",
        start: exact,
        end: exact,
        text: period.to_string(),
    })
}

pub fn package_path(scope: &str, period: &str) -> Result<String> {
    let scope = validate_scope(Some(&Value::String(scope.to_string())))?;
    let bounds = bounds_str(period)?;
    let folder = if period.len() == 4 {
        format!("{scope}/{}", &period[..4])
    } else {
        format!("{scope}/{}/{}", &period[..4], &period[4..6])
    };
    let _ = bounds;
    Ok(format!("{folder}/{period}.parquet.json"))
}

pub fn scope_of_package(raw: &str) -> Result<String> {
    if !raw.ends_with(".parquet.json") {
        return fail("Expected a Parquet package descriptor path");
    }
    if raw.starts_with('/') || raw.ends_with('/') || raw.contains('\\') || raw.contains(':') {
        return fail("Noncanonical Parquet package descriptor path");
    }
    let parts: Vec<&str> = raw.split('/').collect();
    let name = parts[parts.len() - 1];
    let period = &name[..name.len() - 13];
    let range = bounds_str(period)?;
    let archive = if period.len() == 4 { 2 } else { 3 };
    if parts.len() <= archive {
        return fail("Noncanonical Parquet package descriptor path");
    }
    let scope = parts[..parts.len() - archive].join("/");
    validate_scope(Some(&Value::String(scope.clone())))?;
    if package_path(&scope, &range.text)? != raw {
        return fail("Noncanonical Parquet package descriptor path");
    }
    Ok(scope)
}

pub fn dataset_identity(path: &str) -> Result<String> {
    if !path.ends_with("/index.json") {
        return fail("Expected a dataset index path");
    }
    if path == "/index.json" {
        return fail("Root catalog index.json is not a dataset descriptor");
    }
    validate_scope(Some(&Value::String(path[..path.len() - 11].to_string())))
}

pub fn canonical_date(text: &str) -> Option<NaiveDate> {
    let canonical = text.len() == 10
        && text.bytes().enumerate().all(|(index, byte)| match index {
            4 | 7 => byte == b'-',
            _ => byte.is_ascii_digit(),
        });
    if !canonical || text.starts_with("0000") {
        return None;
    }
    NaiveDate::parse_from_str(text, "%Y-%m-%d").ok()
}

pub fn parse_date(value: Option<&Value>) -> Option<NaiveDate> {
    let Value::String(text) = value? else {
        return None;
    };
    canonical_date(text)
}

fn integer(value: Option<&Value>) -> Option<i128> {
    match value? {
        Value::Number(number) => number
            .as_i64()
            .map(i128::from)
            .or_else(|| number.as_u64().map(i128::from)),
        _ => None,
    }
}

fn fields<'a>(
    input: Option<&'a Value>,
    required: &[&str],
    optional: &[&str],
    error: &str,
) -> Result<&'a Map<String, Value>> {
    let Some(Value::Object(map)) = input else {
        return fail(error);
    };
    if !required.iter().all(|key| map.contains_key(*key))
        || !map
            .keys()
            .all(|key| required.contains(&key.as_str()) || optional.contains(&key.as_str()))
    {
        return fail(error);
    }
    Ok(map)
}

pub fn normalize_labels(value: Option<&Value>) -> Result<BTreeMap<String, String>> {
    let Some(Value::Object(map)) = value else {
        return fail("Catalog labels must be a JSON object");
    };
    let mut flat = BTreeMap::new();
    for (key, value) in map {
        if !segment(key) {
            return fail("Catalog label keys must be single directory segment names");
        }
        let Some(Value::String(label)) = Some(value) else {
            return fail(format!(
                "Catalog label for '{key}' must be a non-blank display string"
            ));
        };
        if label.trim().is_empty() {
            return fail(format!(
                "Catalog label for '{key}' must be a non-blank display string"
            ));
        }
        flat.insert(key.clone(), label.clone());
    }
    Ok(flat)
}

pub fn dataset(path: &str, payload: Option<&Value>) -> Result<Map<String, Value>> {
    let scope = dataset_identity(path)?;
    let data = fields(
        payload,
        &["schema_version", "name", "fields"],
        &[
            "instrument_column",
            "time_column",
            "kind",
            "archive_timezone",
            "provided_range",
            "period_states",
        ],
        "Invalid dataset descriptor fields",
    )?;
    if integer(data.get("schema_version")) != Some(SCHEMA_VERSION as i128) {
        return fail("不支持的目录协议版本：预期 schema_version=6");
    }
    let Some(Value::Array(cols)) = data.get("fields") else {
        return fail("Dataset fields must be a list of distinct column names");
    };
    let mut seen = HashSet::new();
    if cols.is_empty()
        || !cols.iter().all(|col| {
            col.as_str()
                .is_some_and(|name| !name.trim().is_empty() && seen.insert(name.to_string()))
        })
    {
        return fail("Dataset fields must be a list of distinct column names");
    }
    if data
        .get("name")
        .and_then(Value::as_str)
        .is_none_or(|name| name.trim().is_empty())
    {
        return fail("Dataset must have a display name");
    }
    let inst = data.get("instrument_column");
    let time = data.get("time_column");
    if let Some(value) = inst.filter(|value| !value.is_null()) {
        let Some(name) = value.as_str().filter(|name| !name.trim().is_empty()) else {
            return fail("Dataset instrument_column must reference a field in fields");
        };
        if !cols.iter().any(|col| col.as_str() == Some(name)) {
            return fail("Dataset instrument_column must reference a field in fields");
        }
    }
    if let Some(value) = time.filter(|value| !value.is_null()) {
        let Some(name) = value.as_str().filter(|name| !name.trim().is_empty()) else {
            return fail("Dataset time_column must reference a field in fields");
        };
        if !cols.iter().any(|col| col.as_str() == Some(name)) {
            return fail("Dataset time_column must reference a field in fields");
        }
    }
    if inst.and_then(Value::as_str).is_some()
        && time.and_then(Value::as_str).is_some()
        && inst == time
    {
        return fail("Dataset instrument_column and time_column must name distinct fields");
    }
    if let Some(kind) = data.get("kind").filter(|value| !value.is_null()) {
        if !kind.as_str().is_some_and(segment) {
            return fail(
                "Dataset kind must be a valid identifier matching [a-z0-9][a-z0-9_-]{0,63}",
            );
        }
    }
    if let Some(zone) = data
        .get("archive_timezone")
        .filter(|value| !value.is_null())
    {
        let Some(name) = zone.as_str().filter(|name| !name.trim().is_empty()) else {
            return fail("Dataset archive_timezone must be a valid IANA timezone");
        };
        if name.parse::<chrono_tz::Tz>().is_err() {
            return fail("Dataset archive_timezone must be a valid IANA timezone");
        }
    }
    if let Some(range) = data.get("provided_range").filter(|value| !value.is_null()) {
        let bounds = fields(
            Some(range),
            &["start_date", "end_date"],
            &[],
            "Invalid dataset provided_range",
        )?;
        let start = parse_date(bounds.get("start_date"));
        let end = parse_date(bounds.get("end_date"));
        if start.is_none() || end.is_none() || start > end {
            return fail("Invalid dataset provided_range");
        }
    }
    if let Some(states) = data.get("period_states").filter(|value| !value.is_null()) {
        let Some(Value::Object(map)) = Some(states) else {
            return fail("Dataset period_states must map compact periods to integer 0");
        };
        validate_period_states(map)?;
    }
    let mut id = Map::new();
    id.insert("scope".into(), json!(scope));
    id.insert("path".into(), json!(path));
    Ok(id)
}

pub fn validate_period_states(states: &Map<String, Value>) -> Result<Vec<Period>> {
    let mut ranges = Vec::new();
    for (key, value) in states {
        let period = bounds_str(key)?;
        if integer(Some(value)) != Some(0) {
            return fail(format!(
                "Dataset period_states value must be integer 0 for period {key}"
            ));
        }
        ranges.push(period);
    }
    ranges.sort_by(|left, right| left.start.cmp(&right.start).then(left.end.cmp(&right.end)));
    for pair in ranges.windows(2) {
        if pair[1].start <= pair[0].end {
            return fail(format!(
                "Dataset period_states periods must not overlap: {}..{} vs {}..{}",
                pair[0].start, pair[0].end, pair[1].start, pair[1].end
            ));
        }
    }
    Ok(ranges)
}

#[allow(dead_code)]
pub fn declared_empty(states: &Map<String, Value>, day: &str) -> bool {
    let key = day.replace('-', "");
    states.contains_key(&key) || states.contains_key(&key[..6]) || states.contains_key(&key[..4])
}

#[allow(dead_code)]
pub fn empty_days(
    states: &Map<String, Value>,
    first: &str,
    last: &str,
) -> Result<BTreeSet<String>> {
    let mut days = BTreeSet::new();
    for key in states.keys() {
        let period = bounds_str(key)?;
        let mut start = period.start;
        if first > start.to_string().as_str() {
            start = canonical_date(first)
                .ok_or_else(|| crate::error::CatalogError::new("Invalid market package date"))?;
        }
        let mut end = period.end;
        if last < end.to_string().as_str() {
            end = canonical_date(last)
                .ok_or_else(|| crate::error::CatalogError::new("Invalid market package date"))?;
        }
        let mut day = start;
        while day <= end {
            days.insert(day.to_string());
            day = day
                .succ_opt()
                .ok_or_else(|| crate::error::CatalogError::new("Invalid market package date"))?;
        }
    }
    Ok(days)
}

#[allow(dead_code)]
pub fn compress_zero_dates(dates: &[NaiveDate]) -> BTreeMap<String, i64> {
    let remaining: BTreeSet<NaiveDate> = dates.iter().copied().collect();
    let mut out = BTreeMap::new();
    let years: BTreeSet<i32> = remaining.iter().map(|day| day.year()).collect();
    for year in years {
        let start = NaiveDate::from_ymd_opt(year, 1, 1).unwrap();
        let end = NaiveDate::from_ymd_opt(year, 12, 31).unwrap();
        if full_range(&remaining, start, end) {
            out.insert(format!("{year:04}"), 0);
            continue;
        }
        for month in 1..=12 {
            let start = NaiveDate::from_ymd_opt(year, month, 1).unwrap();
            let end = start.with_day(start.num_days_in_month() as u32).unwrap();
            if full_range(&remaining, start, end) {
                out.insert(format!("{year:04}{month:02}"), 0);
            } else {
                let mut day = start;
                while day <= end {
                    if remaining.contains(&day) {
                        out.insert(format!("{year:04}{month:02}{:02}", day.day()), 0);
                    }
                    day = day.succ_opt().unwrap();
                }
            }
        }
    }
    out
}

fn full_range(dates: &BTreeSet<NaiveDate>, start: NaiveDate, end: NaiveDate) -> bool {
    let mut day = start;
    while day <= end {
        if !dates.contains(&day) {
            return false;
        }
        day = match day.succ_opt() {
            Some(next) => next,
            None => return false,
        };
    }
    true
}

pub fn check_no_overlaps(packages: &[Period], zeros: &[Period]) -> Result<()> {
    let mut sorted = packages.to_vec();
    sorted.sort_by(|left, right| left.start.cmp(&right.start).then(left.end.cmp(&right.end)));
    for pair in sorted.windows(2) {
        if pair[1].start <= pair[0].end {
            return fail("Active package natural periods must not overlap");
        }
    }
    for zero in zeros {
        for package in &sorted {
            let disjoint = zero.end < package.start || zero.start > package.end;
            if !disjoint {
                return fail(format!(
                    "period_states overlaps active package natural period: {}..{} vs {}..{}",
                    zero.start, zero.end, package.start, package.end
                ));
            }
        }
    }
    Ok(())
}

pub fn root(payload: Option<&Value>) -> Result<()> {
    let data = fields(
        payload,
        &["schema_version", "datasets", "packages"],
        &[],
        "Expected version 6 catalog index",
    )?;
    if integer(data.get("schema_version")) != Some(6) {
        return fail("不支持的目录协议版本：预期 schema_version=6");
    }
    for key in ["datasets", "packages"] {
        let Some(Value::Array(list)) = data.get(key) else {
            return fail(format!("Invalid or duplicate {key} paths in catalog index"));
        };
        let mut seen = HashSet::new();
        if list.len() > 100_000
            || !list.iter().all(|item| {
                item.as_str()
                    .is_some_and(|path| seen.insert(path.to_string()))
            })
        {
            return fail(format!("Invalid or duplicate {key} paths in catalog index"));
        }
    }
    let mut scopes = HashSet::new();
    for path in data["datasets"].as_array().unwrap() {
        scopes.insert(dataset_identity(path.as_str().unwrap())?);
    }
    let mut by_scope: HashMap<String, Vec<Period>> = HashMap::new();
    for path in data["packages"].as_array().unwrap() {
        let path = path.as_str().unwrap();
        let scope = scope_of_package(path)?;
        if !scopes.contains(&scope) {
            return fail(format!("Package references an unlisted dataset: {path}"));
        }
        let name = path.rsplit('/').next().unwrap();
        let period = &name[..name.len() - 13];
        by_scope.entry(scope).or_default().push(bounds_str(period)?);
    }
    for ranges in by_scope.values() {
        check_no_overlaps(ranges, &[])?;
    }
    Ok(())
}

pub fn parse_package(
    path: &str,
    payload: Option<&Value>,
    strict: bool,
    required: bool,
) -> Result<Map<String, Value>> {
    let scope = scope_of_package(path)?;
    let name = path.rsplit('/').next().unwrap();
    let period = name[..name.len() - 13].to_string();
    let range = bounds_str(&period)?;
    let data = fields(
        payload,
        &[
            "start_date",
            "end_date",
            "rows",
            "data_days",
            "size_bytes",
            "daily_rows",
        ],
        &[
            "instruments",
            "magnet",
            "sha256",
            "row_date_runs",
            "row_date_order",
            "rollup",
        ],
        "Invalid package descriptor fields",
    )?;
    if let Some(sha) = data.get("sha256") {
        if !sha.as_str().is_some_and(|text| {
            text.len() == 64
                && text
                    .chars()
                    .all(|ch| ch.is_ascii_hexdigit() && !ch.is_ascii_uppercase())
        }) {
            return fail("Invalid package SHA-256");
        }
    }
    let start = parse_date(data.get("start_date"));
    let end = parse_date(data.get("end_date"));
    if start.is_none() || end.is_none() {
        return fail("Package dates must use YYYY-MM-DD");
    }
    if start != Some(range.start) || end != Some(range.end) {
        return fail(format!(
            "Package start_date and end_date must match the full natural period: {}..{}",
            range.start, range.end
        ));
    }
    for key in ["rows", "data_days", "size_bytes"] {
        if integer(data.get(key)).is_none_or(|value| value <= 0) {
            return fail(format!(
                "Package statistics must be positive integers: {key}"
            ));
        }
    }
    let rows = integer(data.get("rows")).unwrap();
    let data_days = integer(data.get("data_days")).unwrap();
    if let Some(instruments) = data.get("instruments") {
        let Some(count) = integer(Some(instruments)).filter(|value| *value > 0) else {
            return fail("Package instruments must be a positive integer");
        };
        if count > rows {
            return fail("Package instrument count exceeds rows");
        }
    }
    let span = (range.end - range.start).num_days() + 1;
    if data_days > rows || data_days > span as i128 {
        return fail("Package data_days count exceeds its coverage");
    }
    let Some(Value::Object(daily)) = data.get("daily_rows") else {
        return fail("Package daily_rows must map the covered dates to row counts");
    };
    if daily.is_empty() || daily.len() as i64 > span {
        return fail("Package daily_rows must map the covered dates to row counts");
    }
    let mut total = 0i128;
    let mut positive = 0i128;
    let mut positive_daily = BTreeMap::new();
    for (key, value) in daily {
        let day = parse_date(Some(&Value::String(key.clone())));
        let count = integer(Some(value));
        if day.is_none()
            || day < Some(range.start)
            || day > Some(range.end)
            || count.is_none_or(|value| value < 0)
        {
            return fail("Invalid package daily_rows date or count");
        }
        let count = count.unwrap();
        total += count;
        if count > 0 {
            positive += 1;
            positive_daily.insert(key.clone(), count);
        }
    }
    if positive == 0 || data_days != positive || rows != total {
        return fail("Package daily_rows must match its data_days and rows statistics");
    }
    if let Some(order) = data.get("row_date_order") {
        if order.as_str() != Some("daily_rows") {
            return fail(format!("Unsupported row_date_order: {order}"));
        }
    }
    if let Some(runs) = data.get("row_date_runs") {
        let totals = validate_row_date_runs(runs, &range, rows)?;
        if totals != positive_daily {
            return fail("row_date_runs aggregated counts must match positive daily_rows entries");
        }
    }
    let mut hash = None;
    let mut error = None;
    if data.contains_key("magnet") || required {
        match magnet::parse(data.get("magnet")) {
            Ok((_, identity)) => hash = Some(identity),
            Err(failure) => error = Some(failure.to_string()),
        }
    }
    if let Some(message) = &error {
        if strict || required {
            return fail(format!("Invalid package magnet: {message}"));
        }
    }
    if data.contains_key("rollup") {
        if !data.contains_key("sha256") || hash.is_none() {
            return fail("Rollup package requires a target SHA-256 and magnet");
        }
        rollup(&period, data.get("rollup"))?;
        if let Some(Value::Array(parts)) =
            data.get("rollup").and_then(|recipe| recipe.get("inputs"))
        {
            for part in parts {
                let info = part.get("info_hash").and_then(Value::as_str).unwrap_or("");
                if hash.as_deref() == Some(info) {
                    return fail(
                        "Rollup input conflicts with the advertised parent coverage or identity",
                    );
                }
            }
        }
    }
    let file = format!("data/{}", &path[..path.len() - 5]);
    let mut result = Map::new();
    result.insert("scope".into(), json!(scope));
    result.insert("path".into(), json!(path));
    result.insert("period".into(), json!(period));
    result.insert("period_kind".into(), json!(range.kind));
    result.insert("file".into(), json!(file));
    result.insert("data_file".into(), json!(file));
    result.insert(
        "info_hash".into(),
        hash.clone().map(Value::String).unwrap_or(Value::Null),
    );
    result.insert(
        "magnet_status".into(),
        json!(if error.is_some() {
            "invalid"
        } else if hash.is_none() {
            "missing"
        } else {
            "available"
        }),
    );
    result.insert(
        "magnet_error".into(),
        error.map(Value::String).unwrap_or(Value::Null),
    );
    Ok(result)
}

fn validate_row_date_runs(
    raw: &Value,
    range: &Period,
    expected: i128,
) -> Result<BTreeMap<String, i128>> {
    let Some(Value::Array(list)) = Some(raw) else {
        return fail("row_date_runs must be a non-empty list of [date, positive_count] pairs");
    };
    if list.is_empty() {
        return fail("row_date_runs must be a non-empty list of [date, positive_count] pairs");
    }
    let mut totals = BTreeMap::new();
    let mut sum = 0i128;
    let mut previous = None;
    for item in list {
        let Some(Value::Array(pair)) = Some(item) else {
            return fail("Each row_date_runs entry must be a [date, count] pair");
        };
        if pair.len() != 2 {
            return fail("Each row_date_runs entry must be a [date, count] pair");
        }
        let day = parse_date(pair.first());
        let count = integer(pair.get(1));
        if day.is_none() || day < Some(range.start) || day > Some(range.end) {
            return fail("row_date_runs date falls outside package natural period");
        }
        if count.is_none_or(|value| value <= 0) {
            return fail("row_date_runs count must be a positive integer");
        }
        if previous == day {
            return fail("row_date_runs must merge consecutive entries with the same date");
        }
        previous = day;
        let count = count.unwrap();
        sum += count;
        *totals.entry(day.unwrap().to_string()).or_insert(0) += count;
    }
    if sum != expected {
        return fail("row_date_runs counts must sum to package rows");
    }
    Ok(totals)
}

pub fn rollup(parent: &str, recipe: Option<&Value>) -> Result<()> {
    if parent.len() != 4 && parent.len() != 6 {
        return fail("Rollups require a year or month parent");
    }
    let range = bounds_str(parent)?;
    let data = fields(
        recipe,
        &["format", "pyarrow", "piece_size", "inputs"],
        &[],
        "Invalid rollup recipe fields",
    )?;
    if data.get("format").and_then(Value::as_str) != Some("fqdb-parquet-v1")
        || data.get("pyarrow").and_then(Value::as_str) != Some("26.0.1")
        || integer(data.get("piece_size")) != Some(262144)
    {
        return fail("Unsupported rollup writer or piece size");
    }
    let Some(Value::Array(parts)) = data.get("inputs") else {
        return fail("Invalid number of rollup inputs");
    };
    let span = (range.end - range.start).num_days() + 1;
    if parts.is_empty() || parts.len() as i64 > span {
        return fail("Invalid number of rollup inputs");
    }
    let mut ids = HashSet::new();
    let mut previous = None;
    for child in parts {
        let part = fields(
            Some(child),
            &["period", "sha256", "info_hash"],
            &[],
            "Invalid rollup input fields",
        )?;
        let Some(period) = part.get("period").and_then(Value::as_str) else {
            return fail("Rollup input must be a subperiod of its parent");
        };
        if !(period.len() == 6 || period.len() == 8)
            || period.len() <= parent.len()
            || !period.starts_with(parent)
        {
            return fail("Rollup input must be a subperiod of its parent");
        }
        let dates = bounds_str(period)?;
        if previous.is_some_and(|end| dates.start <= end) {
            return fail("Rollup inputs must be ordered and must not overlap");
        }
        let sha = part.get("sha256").and_then(Value::as_str).unwrap_or("");
        let info = part.get("info_hash").and_then(Value::as_str).unwrap_or("");
        if sha.len() != 64
            || info.len() != 40
            || !sha
                .bytes()
                .all(|ch| ch.is_ascii_digit() || (b'a'..=b'f').contains(&ch))
            || !info
                .bytes()
                .all(|ch| ch.is_ascii_digit() || (b'a'..=b'f').contains(&ch))
            || !ids.insert(info.to_string())
        {
            return fail("Invalid or duplicate rollup input identity");
        }
        previous = Some(dates.end);
    }
    Ok(())
}

pub fn identity_tuple(path: &str) -> Result<Value> {
    let scope = scope_of_package(path)?;
    let name = path.rsplit('/').next().unwrap();
    let period = &name[..name.len() - 13];
    let range = bounds_str(period)?;
    Ok(json!([
        {
            "scope": scope,
            "period": period,
            "period_kind": range.kind,
            "path": path,
        },
        range.start.to_string(),
        range.end.to_string()
    ]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn production_empty_day_helpers_match_protocol_cases() {
        let mut states = Map::new();
        states.insert("2023".into(), json!(0));
        states.insert("202402".into(), json!(0));
        states.insert("20240302".into(), json!(0));
        assert!(declared_empty(&states, "2023-11-12"));
        let days = empty_days(&states, "2024-02-28", "2024-03-02").unwrap();
        assert_eq!(
            days.into_iter().collect::<Vec<_>>(),
            vec!["2024-02-28", "2024-02-29", "2024-03-02"]
        );
    }

    #[test]
    fn production_compressor_emits_maximal_periods() {
        let mut dates = Vec::new();
        let mut day = NaiveDate::from_ymd_opt(2024, 1, 1).unwrap();
        let end = NaiveDate::from_ymd_opt(2024, 12, 31).unwrap();
        while day <= end {
            dates.push(day);
            day = day.succ_opt().unwrap();
        }
        let compressed = compress_zero_dates(&dates);
        assert_eq!(compressed.get("2024"), Some(&0));
        assert_eq!(compressed.len(), 1);
    }

    #[test]
    fn integer_fields_reject_floats_and_timezones_use_the_database() {
        assert!(integer(Some(&json!(6.0))).is_none());
        assert_eq!(integer(Some(&json!(6))), Some(6));
        let invalid_zone = json!({
            "schema_version": 6,
            "name": "Synthetic",
            "fields": ["close"],
            "archive_timezone": "Mars/Olympus"
        });
        assert!(dataset("demo/table/index.json", Some(&invalid_zone)).is_err());
        let gmt = json!({
            "schema_version": 6,
            "name": "Synthetic",
            "fields": ["close"],
            "archive_timezone": "GMT"
        });
        assert!(dataset("demo/table/index.json", Some(&gmt)).is_ok());
    }

    #[test]
    fn package_dates_require_canonical_yyyy_mm_dd() {
        assert!(parse_date(Some(&json!("2024-01-01"))).is_some());
        assert!(parse_date(Some(&json!("2024- 1-01"))).is_none());
        assert!(canonical_date("2024- 1-01").is_none());
    }
}
