use std::collections::BTreeSet;
use std::fs::File;
use std::path::Path;

use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::record::Field;
use serde_json::{json, Map, Value};

use crate::error::Result;
use crate::manifest;
use crate::paths::{readable, stamp_file};

pub fn inspect_package(
    root: &Path,
    dataset: &Map<String, Value>,
    row: &Map<String, Value>,
    file_stat: bool,
    deep: bool,
    readonly: bool,
) -> Result<Map<String, Value>> {
    let relative = row.get("file").and_then(Value::as_str).unwrap_or("");
    let mut expected = Map::new();
    for key in [
        "size_bytes",
        "rows",
        "instruments",
        "data_days",
        "start_date",
        "end_date",
    ] {
        if let Some(value) = row.get(key) {
            expected.insert(key.to_string(), value.clone());
        }
    }
    expected.insert(
        "fields".into(),
        dataset.get("fields").cloned().unwrap_or(Value::Null),
    );
    let mut observed = Map::new();
    let mut read = "missing";
    let mut error = None;
    let mut stat = None;
    match readable(root, relative) {
        Ok(path) => {
            if let Some((size, mtime)) = stamp_file(&path) {
                observed.insert("size_bytes".into(), json!(size));
                stat = Some((size, mtime));
                let cached = if deep {
                    None
                } else {
                    saved_inspection(root, relative, dataset, size, mtime)
                };
                let inspected = if let Some(facts) = cached {
                    Ok(facts)
                } else {
                    read_parquet(&path, dataset)
                };
                match inspected {
                    Ok(facts) => {
                        for (key, value) in facts {
                            observed.insert(key, value);
                        }
                        read = "observed";
                        if !readonly {
                            let _ =
                                store_inspection(root, relative, dataset, size, mtime, &observed);
                        }
                    }
                    Err(failure) => {
                        read = "invalid";
                        error = Some(failure.to_string());
                    }
                }
            }
        }
        Err(failure) if failure.is_missing() => {}
        Err(failure) => {
            read = "invalid";
            error = Some(failure.to_string());
        }
    }
    let verified = verify(relative, row, &expected, &observed, read, error.as_deref());
    let mut result = row.clone();
    result.insert("expected".into(), Value::Object(expected));
    result.insert("observed".into(), Value::Object(observed));
    for (key, value) in verified {
        result.insert(key, value);
    }
    if file_stat {
        if let Some((size, mtime)) = stat {
            result.insert("_file_stat".into(), json!([size, mtime]));
        }
    }
    Ok(result)
}

fn read_parquet(path: &Path, dataset: &Map<String, Value>) -> Result<Map<String, Value>> {
    let file = File::open(path)?;
    let reader = SerializedFileReader::new(file).map_err(crate::error::CatalogError::new)?;
    let schema = reader.metadata().file_metadata().schema_descr();
    let fields: Vec<Value> = (0..schema.num_columns())
        .map(|index| json!(schema.column(index).name()))
        .collect();
    let rows = reader.metadata().file_metadata().num_rows();
    let mut out = Map::new();
    out.insert("fields".into(), Value::Array(fields));
    out.insert("rows".into(), json!(rows));
    let instrument = dataset.get("instrument_column").and_then(Value::as_str);
    let time = dataset.get("time_column").and_then(Value::as_str);
    if instrument.is_some() || time.is_some() {
        let mut instruments = BTreeSet::new();
        let mut days = BTreeSet::new();
        let iter = reader
            .get_row_iter(None)
            .map_err(crate::error::CatalogError::new)?;
        for row in iter {
            let row = row.map_err(crate::error::CatalogError::new)?;
            if let Some(column) = instrument {
                if let Some((_, field)) = row
                    .get_column_iter()
                    .find(|(name, _)| name.as_str() == column)
                {
                    instruments.insert(field_text(field));
                }
            }
            if let Some(column) = time {
                if let Some((_, field)) = row
                    .get_column_iter()
                    .find(|(name, _)| name.as_str() == column)
                {
                    let zone = dataset
                        .get("archive_timezone")
                        .and_then(Value::as_str)
                        .unwrap_or("UTC");
                    let day = match zone.parse::<chrono_tz::Tz>() {
                        Ok(parsed) => field_date_in(field, parsed),
                        Err(_) => field_date(field),
                    };
                    if let Some(day) = day {
                        days.insert(day);
                    }
                }
            }
        }
        if instrument.is_some() {
            out.insert("instruments".into(), json!(instruments.len()));
        }
        if time.is_some() {
            out.insert("data_days".into(), json!(days.len()));
            if let Some(first) = days.iter().next() {
                out.insert("start_date".into(), json!(first));
            }
            if let Some(last) = days.iter().next_back() {
                out.insert("end_date".into(), json!(last));
            }
        }
    }
    Ok(out)
}

fn field_text(field: &Field) -> String {
    match field {
        Field::Str(value) => value.clone(),
        Field::Long(value) => value.to_string(),
        Field::Int(value) => value.to_string(),
        other => format!("{other:?}"),
    }
}

fn field_date(field: &Field) -> Option<String> {
    field_date_in(field, chrono::Utc)
}

fn field_date_in<Tz: chrono::TimeZone>(field: &Field, zone: Tz) -> Option<String>
where
    Tz::Offset: std::fmt::Display,
{
    match field {
        Field::Str(value) => {
            let day = value.get(..10)?;
            crate::manifest::canonical_date(day).map(|parsed| parsed.to_string())
        }
        Field::Date(days) => {
            chrono::NaiveDate::from_num_days_from_ce_opt(*days + 719_163).map(|day| day.to_string())
        }
        Field::TimestampMillis(value) => zone
            .timestamp_millis_opt(*value)
            .single()
            .map(|stamp| stamp.date_naive().to_string()),
        Field::TimestampMicros(value) => zone
            .timestamp_micros(*value)
            .single()
            .map(|stamp| stamp.date_naive().to_string()),
        Field::Long(value) => chrono::NaiveDate::from_num_days_from_ce_opt(*value as i32 + 719_163)
            .map(|day| day.to_string()),
        _ => None,
    }
}

fn saved_inspection(
    root: &Path,
    relative: &str,
    dataset: &Map<String, Value>,
    size: u64,
    mtime: i64,
) -> Option<Map<String, Value>> {
    let path = root.join(".state/catalog/inspections").join(format!(
        "{}.json",
        crate::json::sha256_hex(relative.as_bytes())
    ));
    let bytes = std::fs::read(path).ok()?;
    if bytes.len() > 65_536 {
        return None;
    }
    let saved = crate::json::decode_object(&bytes).ok()?;
    let fingerprint = saved.get("fingerprint")?.as_array()?;
    if fingerprint.first()?.as_u64()? != size || fingerprint.get(1)?.as_i64()? != mtime {
        return None;
    }
    if fingerprint.len() < 5
        || fingerprint.get(2) != dataset.get("instrument_column")
        || fingerprint.get(3) != dataset.get("time_column")
        || fingerprint.get(4) != dataset.get("archive_timezone")
    {
        return None;
    }
    saved.get("observed")?.as_object().cloned()
}

fn store_inspection(
    root: &Path,
    relative: &str,
    dataset: &Map<String, Value>,
    size: u64,
    mtime: i64,
    observed: &Map<String, Value>,
) -> Result<()> {
    let dir = root.join(".state/catalog/inspections");
    std::fs::create_dir_all(&dir)?;
    let body = json!({
        "fingerprint": [
            size,
            mtime,
            dataset.get("instrument_column"),
            dataset.get("time_column"),
            dataset.get("archive_timezone"),
        ],
        "observed": observed,
    });
    fqdb_store::write_atomic(
        &dir.join(format!(
            "{}.json",
            crate::json::sha256_hex(relative.as_bytes())
        )),
        &serde_json::to_vec(&body)?,
        false,
    )?;
    Ok(())
}

fn verify(
    path: &str,
    row: &Map<String, Value>,
    expected: &Map<String, Value>,
    observed: &Map<String, Value>,
    read: &str,
    error: Option<&str>,
) -> Map<String, Value> {
    let mut issues = Vec::new();
    let mut local = "available";
    let mut coverage = "pending";
    if read == "missing" {
        local = "missing";
    } else if read == "invalid" {
        local = "invalid";
        issues.push(issue(
            path,
            "parquet",
            error.unwrap_or("Invalid Parquet file"),
            expected,
            observed,
        ));
    } else {
        for key in ["size_bytes", "fields", "rows"] {
            if expected.get(key) != observed.get(key)
                && !(key == "size_bytes" && numbers_equal(expected.get(key), observed.get(key)))
                && !(key == "rows" && numbers_equal(expected.get(key), observed.get(key)))
            {
                issues.push(issue(
                    path,
                    key,
                    &format!("Parquet {key} differs"),
                    expected.get(key).unwrap_or(&Value::Null),
                    observed.get(key).unwrap_or(&Value::Null),
                ));
            }
        }
        coverage = if observed.contains_key("data_days") {
            "verified"
        } else {
            "pending"
        };
        if observed.contains_key("instruments")
            && expected.contains_key("instruments")
            && !numbers_equal(expected.get("instruments"), observed.get("instruments"))
        {
            issues.push(issue(
                path,
                "instruments",
                "Parquet instruments differs",
                expected.get("instruments").unwrap_or(&Value::Null),
                observed.get("instruments").unwrap_or(&Value::Null),
            ));
            coverage = "mismatch";
        }
        if let (Some(expected_days), Some(observed_days)) =
            (expected.get("data_days"), observed.get("data_days"))
        {
            if !numbers_equal(Some(expected_days), Some(observed_days)) {
                issues.push(issue(
                    path,
                    "data_days",
                    "Parquet data_days differs",
                    expected_days,
                    observed_days,
                ));
                coverage = "mismatch";
            }
        }
        if let (Some(obs), Some(exp)) = (
            observed.get("start_date").and_then(Value::as_str),
            expected.get("start_date").and_then(Value::as_str),
        ) {
            if obs < exp {
                issues.push(issue(
                    path,
                    "start_date",
                    "Parquet start_date falls before package natural period",
                    &json!(exp),
                    &json!(obs),
                ));
                coverage = "mismatch";
            }
        }
        if let (Some(obs), Some(exp)) = (
            observed.get("end_date").and_then(Value::as_str),
            expected.get("end_date").and_then(Value::as_str),
        ) {
            if obs > exp {
                issues.push(issue(
                    path,
                    "end_date",
                    "Parquet end_date falls after package natural period",
                    &json!(exp),
                    &json!(obs),
                ));
                coverage = "mismatch";
            }
        }
        if !issues.is_empty() {
            local = "invalid";
        }
    }
    if let Some(magnet_error) = row
        .get("magnet_error")
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
    {
        issues.push(issue(
            row.get("path").and_then(Value::as_str).unwrap_or(path),
            "magnet",
            magnet_error,
            &Value::Null,
            &Value::Null,
        ));
    }
    let mut out = Map::new();
    out.insert("local_status".into(), json!(local));
    out.insert("coverage_status".into(), json!(coverage));
    out.insert("issues".into(), Value::Array(issues));
    let _ = manifest::SCHEMA_VERSION;
    out
}

fn numbers_equal(left: Option<&Value>, right: Option<&Value>) -> bool {
    match (left.and_then(Value::as_i64), right.and_then(Value::as_i64)) {
        (Some(a), Some(b)) => a == b,
        _ => left == right,
    }
}

fn issue(
    path: &str,
    code: &str,
    message: &str,
    expected: &dyn AsExpected,
    observed: &dyn AsExpected,
) -> Value {
    json!({
        "path": path,
        "code": code,
        "message": message,
        "expected": expected.as_value(),
        "observed": observed.as_value(),
    })
}

trait AsExpected {
    fn as_value(&self) -> Value;
}
impl AsExpected for Value {
    fn as_value(&self) -> Value {
        self.clone()
    }
}
impl AsExpected for Map<String, Value> {
    fn as_value(&self) -> Value {
        Value::Object(self.clone())
    }
}
impl AsExpected for &Value {
    fn as_value(&self) -> Value {
        (*self).clone()
    }
}
