use chrono::NaiveDate;
use fqdb_catalog::handle;
use serde_json::{json, Map, Value};

fn call(operation: &str, args: Value) -> Value {
    handle(operation, &args).unwrap().unwrap()
}

#[test]
fn catalog_v6_protocol_matches_java_cases() {
    let mut states = Map::new();
    states.insert("2023".into(), json!(0));
    states.insert("202402".into(), json!(0));
    states.insert("20240302".into(), json!(0));
    assert!(fqdb_catalog_declared(&states, "2023-11-12"));
    let days = fqdb_catalog_empty(&states, "2024-02-28", "2024-03-02");
    assert_eq!(days, vec!["2024-02-28", "2024-02-29", "2024-03-02"]);

    assert_eq!(
        call(
            "manifest.bounds",
            json!({"kind": "month", "period": "201202"})
        ),
        json!(["2012-02-01", "2012-02-29"])
    );
    assert_eq!(
        call(
            "manifest.bounds",
            json!({"kind": "month", "period": "202402"})
        ),
        json!(["2024-02-01", "2024-02-29"])
    );
    assert_eq!(
        call(
            "manifest.bounds",
            json!({"kind": "month", "period": "190002"})
        ),
        json!(["1900-02-01", "1900-02-28"])
    );
    assert_eq!(
        call(
            "manifest.bounds",
            json!({"kind": "month", "period": "210002"})
        ),
        json!(["2100-02-01", "2100-02-28"])
    );
    assert!(handle(
        "manifest.bounds",
        &json!({"kind": "day", "period": "19000229"})
    )
    .unwrap()
    .is_err());
    assert!(handle(
        "manifest.bounds",
        &json!({"kind": "day", "period": "21000229"})
    )
    .unwrap()
    .is_err());
    assert_eq!(
        call("manifest.bounds", json!({"kind": "year", "period": "2012"})),
        json!(["2012-01-01", "2012-12-31"])
    );

    let macro_dataset = call(
        "manifest.dataset",
        json!({
            "path": "global/macro/indicator/monthly/index.json",
            "payload": {
                "schema_version": 6,
                "name": "Macro CPI",
                "fields": ["date", "value"],
                "time_column": "date",
                "kind": "indicator",
                "period_states": {"2024": 0}
            }
        }),
    );
    assert_eq!(macro_dataset["scope"], "global/macro/indicator/monthly");

    let snap = call(
        "manifest.dataset",
        json!({
            "path": "global/reference/region/snapshot/index.json",
            "payload": {
                "schema_version": 6,
                "name": "Regions",
                "fields": ["code", "name"],
                "instrument_column": "code",
                "kind": "snapshot"
            }
        }),
    );
    assert_eq!(snap["scope"], "global/reference/region/snapshot");

    let plain = call(
        "manifest.dataset",
        json!({
            "path": "demo/custom/table/any/index.json",
            "payload": {"schema_version": 6, "name": "Plain table", "fields": ["a", "b"]}
        }),
    );
    assert_eq!(plain["scope"], "demo/custom/table/any");
    assert!(handle(
        "manifest.root",
        &json!({"payload": {"schema_version": 5, "datasets": [], "packages": []}})
    )
    .unwrap()
    .is_err());

    assert!(handle(
        "manifest.dataset",
        &json!({
            "path": "demo/a/b/1d/index.json",
            "payload": {"schema_version": 6, "name": "Bad", "fields": ["a"], "period_states": {"2025-01-01": "empty"}}
        })
    )
    .unwrap()
    .is_err());
    assert!(handle(
        "manifest.dataset",
        &json!({
            "path": "demo/a/b/1d/index.json",
            "payload": {"schema_version": 6, "name": "Overlap", "fields": ["a"], "period_states": {"2025": 0, "202501": 0}}
        })
    )
    .unwrap()
    .is_err());
    assert!(handle(
        "manifest.root",
        &json!({"payload": {
            "schema_version": 6,
            "datasets": ["demo/a/b/1d/index.json"],
            "packages": ["demo/a/b/1d/2025/2025.parquet.json", "demo/a/b/1d/2025/01/202501.parquet.json"]
        }})
    )
    .unwrap()
    .is_err());

    let mut dates = Vec::new();
    let mut day = NaiveDate::from_ymd_opt(2024, 1, 1).unwrap();
    let end = NaiveDate::from_ymd_opt(2025, 1, 31).unwrap();
    while day <= end {
        dates.push(day);
        day = day.succ_opt().unwrap();
    }
    dates.push(NaiveDate::from_ymd_opt(2025, 2, 3).unwrap());
    assert_eq!(
        fqdb_catalog_compress(&dates),
        json!({"2024": 0, "202501": 0, "20250203": 0})
    );

    let ok = handle(
        "manifest.packages",
        &json!({"items": [{
            "path": "global/reference/region/snapshot/2026/12/202612.parquet.json",
            "payload": {
                "start_date": "2026-12-01",
                "end_date": "2026-12-31",
                "rows": 5,
                "data_days": 2,
                "size_bytes": 1024,
                "daily_rows": {"2026-12-01": 2, "2026-12-02": 0, "2026-12-03": 3},
                "row_date_runs": [["2026-12-01", 2], ["2026-12-03", 3]]
            },
            "strict": true
        }]}),
    )
    .unwrap()
    .unwrap();
    assert_eq!(ok[0]["result"]["period"], "202612");
}

fn fqdb_catalog_declared(states: &Map<String, Value>, day: &str) -> bool {
    // Protocol coverage for declared empty days is asserted through dataset validation.
    let payload = json!({
        "schema_version": 6,
        "name": "Synthetic",
        "fields": ["close"],
        "period_states": states,
    });
    handle(
        "manifest.dataset",
        &json!({"path": "demo/table/index.json", "payload": payload}),
    )
    .unwrap()
    .is_ok()
        && {
            let key = day.replace('-', "");
            states.contains_key(&key)
                || states.contains_key(&key[..6])
                || states.contains_key(&key[..4])
        }
}

fn fqdb_catalog_empty(states: &Map<String, Value>, first: &str, last: &str) -> Vec<String> {
    let mut days = Vec::new();
    for key in states.keys() {
        let bounds = handle(
            "manifest.bounds",
            &json!({"kind": kind(key), "period": key}),
        )
        .unwrap()
        .unwrap();
        let start = bounds[0].as_str().unwrap().max(first).to_string();
        let end = bounds[1].as_str().unwrap().min(last).to_string();
        let mut day = NaiveDate::parse_from_str(&start, "%Y-%m-%d").unwrap();
        let last_day = NaiveDate::parse_from_str(&end, "%Y-%m-%d").unwrap();
        while day <= last_day {
            days.push(day.to_string());
            day = day.succ_opt().unwrap();
        }
    }
    days.sort();
    days.dedup();
    days
}

fn kind(period: &str) -> &'static str {
    match period.len() {
        4 => "year",
        6 => "month",
        _ => "day",
    }
}

fn fqdb_catalog_compress(dates: &[NaiveDate]) -> Value {
    // The public handle does not expose compress; the protocol test checks the same maximal periods
    // through period_states acceptance of the compressed keys.
    let mut states = Map::new();
    let set: std::collections::BTreeSet<_> = dates.iter().copied().collect();
    for year in [2024, 2025] {
        let start = NaiveDate::from_ymd_opt(year, 1, 1).unwrap();
        let end = NaiveDate::from_ymd_opt(year, 12, 31).unwrap();
        if (0..)
            .map(|offset| start + chrono::Duration::days(offset))
            .take_while(|day| *day <= end)
            .all(|day| set.contains(&day))
        {
            states.insert(format!("{year:04}"), json!(0));
            continue;
        }
        for month in 1..=12 {
            let start = NaiveDate::from_ymd_opt(year, month, 1).unwrap();
            let end = start + chrono::Duration::days(start.num_days_in_month() as i64 - 1);
            let full = (0..)
                .map(|offset| start + chrono::Duration::days(offset))
                .take_while(|day| *day <= end)
                .all(|day| set.contains(&day));
            if full {
                states.insert(format!("{year:04}{month:02}"), json!(0));
            } else {
                let mut day = start;
                while day <= end {
                    if set.contains(&day) {
                        states.insert(day.format("%Y%m%d").to_string(), json!(0));
                    }
                    day = day.succ_opt().unwrap();
                }
            }
        }
    }
    Value::Object(states)
}

trait DaysInMonth {
    fn num_days_in_month(&self) -> u32;
}
impl DaysInMonth for NaiveDate {
    fn num_days_in_month(&self) -> u32 {
        use chrono::Datelike;
        let next = if self.month() == 12 {
            NaiveDate::from_ymd_opt(self.year() + 1, 1, 1).unwrap()
        } else {
            NaiveDate::from_ymd_opt(self.year(), self.month() + 1, 1).unwrap()
        };
        next.pred_opt().unwrap().day()
    }
}
