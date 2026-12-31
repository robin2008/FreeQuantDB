use std::io::{self, BufRead, Write};

use fqdb_store::{handle_management, RootFileLock, StoreError};
use serde_json::{json, Value};

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.len() == 2 && args[0] == "--hold-lock" {
        if let Err(error) = hold_lock(&args[1]) {
            eprintln!("{error}");
            std::process::exit(1);
        }
        return;
    }
    if !args.is_empty() {
        eprintln!("fqdb-core M1 accepts no arguments; send stdin frames as <id>\\t<json>");
        std::process::exit(2);
    }
    if let Err(error) = serve() {
        eprintln!("fqdb-core stdin loop failed: {error}");
        std::process::exit(1);
    }
}

fn hold_lock(path: &str) -> Result<(), StoreError> {
    let _lock = RootFileLock::acquire(std::path::Path::new(path))?;
    println!("held");
    let mut sink = String::new();
    let _ = io::stdin().read_line(&mut sink);
    Ok(())
}

fn serve() -> io::Result<()> {
    let stdin = io::stdin();
    let mut stdout = io::stdout();
    for line in stdin.lock().lines() {
        let line = line?;
        if line.starts_with('!') {
            continue;
        }
        let (id, payload) = split_frame(&line);
        let response = respond(payload);
        write_frame(&mut stdout, id, &response)?;
    }
    Ok(())
}

fn split_frame(line: &str) -> (&str, &str) {
    match line.split_once('\t') {
        Some((id, payload)) => (id, payload),
        None => ("", line),
    }
}

fn respond(payload: &str) -> Value {
    let request: Value = match serde_json::from_str(payload) {
        Ok(value) => value,
        Err(_) => return json!({"error": "工作台处理请求失败。"}),
    };
    if request.get("kind").and_then(Value::as_str) == Some("management") {
        return management(&request);
    }
    json!({"error": "Invalid management operation"})
}

fn management(request: &Value) -> Value {
    let Some(operation) = request.get("operation").and_then(Value::as_str) else {
        return json!({"error": "Invalid management operation"});
    };
    let Some(args) = request.get("args").filter(|value| value.is_object()) else {
        return json!({"error": "Invalid management operation"});
    };
    match handle_management(operation, args) {
        Ok(result) => json!({"result": result}),
        Err(error) => json!({"error": client_error(&error)}),
    }
}

fn client_error(error: &StoreError) -> String {
    if error.is_client_error() {
        error.client_message()
    } else {
        "工作台处理请求失败。".into()
    }
}

fn write_frame(stdout: &mut io::Stdout, id: &str, response: &Value) -> io::Result<()> {
    write!(stdout, "{id}\t")?;
    serde_json::to_writer(&mut *stdout, response)?;
    stdout.write_all(b"\n")?;
    stdout.flush()
}
