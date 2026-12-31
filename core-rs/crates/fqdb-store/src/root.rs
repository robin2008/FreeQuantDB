use std::fs;
use std::path::{Path, PathBuf};

use serde_json::{json, Map, Value};
use uuid::Uuid;

use crate::atomic::create_immutable;
use crate::error::StoreError;
use crate::evidence::{checked, directory_identity, exists_nofollow, is_directory_nofollow, stamp};
use crate::lock::RootFileLock;
use crate::mount;
use crate::settings;

const INTERNAL: &[&str] = &["state", "staging", "imports", "logs"];

pub fn handle(operation: &str, args: &Value) -> Result<Value, StoreError> {
    match operation {
        "root.resolve" => Ok(json!({"root": resolve(args)?.root.to_string_lossy()})),
        "root.saved" => {
            let saved = registry(required_str(args, "registry")?)?
                .get("data_dir")
                .cloned();
            Ok(match saved {
                Some(Value::String(root)) => json!({"root": root}),
                _ => json!({}),
            })
        }
        "root.open" => open(args),
        "root.check" => access(args, |root, state| {
            check(root, state)?;
            Ok(Value::Object(state.clone()))
        }),
        "root.ensure" => access(args, ensure),
        "root.remember" => access(args, |root, state| {
            check(root, state)?;
            remember(root, state, args)
        }),
        "root.read" => access(args, |root, state| {
            if state.get("known").and_then(Value::as_bool) == Some(true)
                || state.get("snapshot").is_some()
            {
                check(root, state)?;
            }
            read(root)
        }),
        "root.write" => write(args),
        "registry.initialize" => {
            let path = args
                .get("path")
                .and_then(Value::as_str)
                .ok_or_else(|| StoreError::invalid("Invalid database path"))?;
            Ok(json!(crate::sqlite::initialize(path)?))
        }
        _ => Err(StoreError::invalid("Invalid management operation")),
    }
}

struct Selection {
    root: PathBuf,
    requested: PathBuf,
    cwd: PathBuf,
    saved: Option<String>,
    old: String,
    explicit: Option<String>,
    environment: Option<String>,
    roots: Map<String, Value>,
    aliases: Map<String, Value>,
}

fn resolve(args: &Value) -> Result<Selection, StoreError> {
    let user = registry(required_str(args, "registry")?)?;
    let saved = user
        .get("data_dir")
        .and_then(Value::as_str)
        .map(str::to_string);
    let environment = optional_str(args, "environment");
    let process = optional_str(args, "process");
    let explicit = optional_str(args, "explicit");
    let mut old = process.clone();
    if old.is_none() {
        old = environment
            .as_ref()
            .filter(|value| !value.is_empty())
            .cloned()
            .or_else(|| saved.clone());
    }
    if old.is_none() {
        old = optional_str(args, "default");
    }
    let old = old.ok_or_else(|| StoreError::invalid("Invalid data directory selection"))?;
    let roots = object_map(user.get("data_roots"))?;
    let aliases = object_map(user.get("data_aliases"))?;
    let cwd = PathBuf::from(required_str(args, "cwd")?);
    let requested = requested(&cwd, explicit.as_deref().unwrap_or(&old))?;
    let root = resolved(&requested, saved.as_deref(), &roots, &aliases)?;
    Ok(Selection {
        root,
        requested,
        cwd,
        saved,
        old,
        explicit,
        environment,
        roots,
        aliases,
    })
}

fn open(args: &Value) -> Result<Value, StoreError> {
    let choice = resolve(args)?;
    let mut state = Map::new();
    state.insert("root".into(), json!(choice.root.to_string_lossy()));
    state.insert(
        "requested".into(),
        json!(choice.requested.to_string_lossy()),
    );
    let known = choice
        .roots
        .contains_key(&choice.root.to_string_lossy().to_string())
        || choice.saved.as_deref() == Some(choice.root.to_string_lossy().as_ref());
    state.insert("known".into(), json!(known));
    state.insert(
        "expected".into(),
        choice
            .roots
            .get(&choice.root.to_string_lossy().to_string())
            .cloned()
            .unwrap_or(Value::Null),
    );
    let result = (|| {
        if state.get("expected").map(Value::is_null).unwrap_or(true) {
            mount::check_configured(&choice.requested)?;
            if choice.root != choice.requested {
                mount::check_configured(&choice.root)?;
            }
        }
        if known {
            check(&choice.root, &mut state)?;
        }
        Ok(())
    })();
    if let Err(error) = result {
        return Err(unavailable_from(&choice.root, error));
    }
    if let Some(flags) = args.get("selection").and_then(Value::as_object) {
        let mut previous = Vec::new();
        if flags.get("persist").and_then(Value::as_bool) == Some(true) {
            match requested(&choice.cwd, &choice.old).and_then(|path| {
                resolved(
                    &path,
                    choice.saved.as_deref(),
                    &choice.roots,
                    &choice.aliases,
                )
            }) {
                Ok(previous_root) => previous.push(previous_root.to_string_lossy().to_string()),
                Err(error) => {
                    if choice.explicit.is_none() {
                        return Err(error);
                    }
                }
            }
            if let Some(saved) = &choice.saved {
                previous.push(saved.clone());
            }
            previous.retain(|item| item != &choice.root.to_string_lossy().to_string());
            previous.dedup();
        }
        let mut options = flags.clone();
        options.insert("root".into(), json!(choice.explicit.is_some()));
        options.insert("saved".into(), json!(choice.saved.is_some()));
        options.insert(
            "envRoot".into(),
            json!(choice
                .environment
                .as_ref()
                .map(|value| !value.is_empty())
                .unwrap_or(false)),
        );
        state.insert(
            "selection".into(),
            json!(selection_steps(&options, &previous)),
        );
    }
    state.insert("layout".into(), json!(layout(&choice.root)?));
    Ok(Value::Object(state))
}

fn access(
    args: &Value,
    operation: impl FnOnce(&Path, &mut Map<String, Value>) -> Result<Value, StoreError>,
) -> Result<Value, StoreError> {
    let mut state = args
        .get("state")
        .and_then(Value::as_object)
        .cloned()
        .ok_or_else(|| StoreError::invalid("Invalid management operation"))?;
    let root = PathBuf::from(
        state
            .get("root")
            .and_then(Value::as_str)
            .ok_or_else(|| StoreError::invalid("Invalid management operation"))?,
    );
    operation(&root, &mut state).map_err(|error| unavailable_from(&root, error))
}

fn ensure(root: &Path, state: &mut Map<String, Value>) -> Result<Value, StoreError> {
    if state.get("known").and_then(Value::as_bool) == Some(true) || exists_nofollow(root) {
        check(root, state)?;
    } else {
        fs::create_dir_all(root)?;
    }
    let _pin = fs::File::open(root).ok();
    directory_identity(root)?;
    layout(root)?;
    let hidden = checked(root, ".state")?;
    fs::create_dir_all(&hidden)?;
    let _lock = RootFileLock::acquire(&hidden.join("layout.lock"))?;
    check(root, state)?;
    let existing = layout(root)?;
    for name in ["catalog", "data"] {
        fs::create_dir_all(checked(root, name)?)?;
    }
    for name in INTERNAL {
        fs::create_dir_all(checked(root, &format!(".state/{name}"))?)?;
    }
    if existing == "empty" {
        create_immutable(
            &hidden.join("layout.json"),
            &serde_json::to_vec(&json!({"schema_version": 3, "mode": "canonical"}))?,
        )?;
    }
    let marker = checked(root, ".state/root-id.json")?;
    if !exists_nofollow(&marker) {
        let token = Uuid::new_v4().simple().to_string();
        create_immutable(&marker, &serde_json::to_vec(&token)?)?;
    }
    let config = checked(root, ".state/config.json")?;
    if !exists_nofollow(&config) {
        create_immutable(&config, &settings::default_document()?)?;
    }
    state.insert("layout".into(), json!("canonical"));
    check(root, state)?;
    Ok(Value::Object(state.clone()))
}

fn remember(
    root: &Path,
    state: &mut Map<String, Value>,
    args: &Value,
) -> Result<Value, StoreError> {
    let identity = state
        .get("identity")
        .cloned()
        .ok_or_else(|| StoreError::unavailable(root, "the data root has not been initialized"))?;
    if identity.is_null() {
        return Err(StoreError::unavailable(
            root,
            "the data root has not been initialized",
        ));
    }
    let key = root.to_string_lossy().to_string();
    let alias = state
        .get("requested")
        .and_then(Value::as_str)
        .unwrap_or(&key)
        .to_string();
    let registry_path = required_str(args, "registry")?;
    let select = args.get("select").and_then(Value::as_bool) == Some(true);
    let old = registry(registry_path)?;
    let roots = object_map(old.get("data_roots"))?;
    let aliases = object_map(old.get("data_aliases"))?;
    let alias_matches =
        alias == key || aliases.get(&alias).and_then(Value::as_str) == Some(key.as_str());
    let selected = !select || old.get("data_dir").and_then(Value::as_str) == Some(key.as_str());
    if roots.get(&key) != Some(&identity) || !alias_matches || !selected {
        let file = PathBuf::from(registry_path);
        if let Some(parent) = file.parent() {
            fs::create_dir_all(parent)?;
        }
        let lock_name = format!(
            "{}.lock",
            file.file_name()
                .and_then(|name| name.to_str())
                .unwrap_or("config.json")
        );
        let _lock = RootFileLock::acquire(&file.with_file_name(lock_name))?;
        check(root, state)?;
        let outcome = settings::remember(&json!({
            "path": registry_path,
            "root": key,
            "alias": alias,
            "identity": identity,
            "select": select,
        }))?;
        match outcome.get("status").and_then(Value::as_str) {
            Some("different_storage") => {
                return Err(StoreError::unavailable(
                    root,
                    "another process recorded different storage for this path",
                ))
            }
            Some("different_alias") => {
                return Err(StoreError::unavailable(
                    Path::new(&alias),
                    "another process recorded different storage for this alias",
                ))
            }
            _ => {}
        }
    }
    state.insert("known".into(), json!(true));
    state.insert("expected".into(), identity);
    Ok(Value::Object(state.clone()))
}

fn write(args: &Value) -> Result<Value, StoreError> {
    access(args, |root, state| {
        check(root, state)?;
        let config = checked(root, ".state/config.json")?;
        let _lock = RootFileLock::acquire(&config.with_file_name("config.json.lock"))?;
        check(root, state)?;
        let updates = args.get("updates").cloned().unwrap_or(json!({}));
        Ok(json!({"settings": settings::write_at(&config, &updates)?}))
    })
}

fn read(root: &Path) -> Result<Value, StoreError> {
    let file = root.join(".state/config.json");
    match checked(root, ".state/config.json").and_then(|path| settings::read_at(&path)) {
        Ok(settings) => Ok(json!({"settings": settings})),
        Err(error) => Err(StoreError::invalid(format!(
            "Invalid data root configuration: {}: {error}",
            file.display()
        ))),
    }
}

fn registry(location: &str) -> Result<Value, StoreError> {
    let path = PathBuf::from(location);
    match fs::read(&path) {
        Ok(bytes) => {
            let user: Value = serde_json::from_slice(&bytes).map_err(|error| {
                StoreError::invalid(format!(
                    "Invalid user configuration {}: {error}",
                    path.display()
                ))
            })?;
            if !user.is_object()
                || user
                    .get("data_roots")
                    .map(|value| !value.is_object())
                    .unwrap_or(false)
                || user
                    .get("data_aliases")
                    .map(|value| !value.is_object())
                    .unwrap_or(false)
            {
                return Err(StoreError::invalid(
                    "expected a configuration object and a data root registry",
                ));
            }
            if let Some(data_dir) = user.get("data_dir") {
                if !data_dir.is_null() {
                    match data_dir.as_str() {
                        Some(value) if Path::new(value).is_absolute() => {}
                        _ => return Err(StoreError::invalid("data_dir must be an absolute path")),
                    }
                }
            }
            Ok(user)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(json!({})),
        Err(error) => Err(StoreError::invalid(format!(
            "Invalid user configuration {}: {error}",
            path.display()
        ))),
    }
}

fn requested(cwd: &Path, name: &str) -> Result<PathBuf, StoreError> {
    if name.is_empty() {
        return Err(StoreError::invalid(
            "An explicit data directory cannot be empty",
        ));
    }
    Ok(normalize(&cwd.join(name)))
}

fn resolved(
    requested: &Path,
    saved: Option<&str>,
    roots: &Map<String, Value>,
    aliases: &Map<String, Value>,
) -> Result<PathBuf, StoreError> {
    let key = requested.to_string_lossy();
    if roots.contains_key(key.as_ref()) || saved == Some(key.as_ref()) {
        return Ok(requested.to_path_buf());
    }
    let root = canonical(requested, 0).map_err(|error| unavailable_from(requested, error))?;
    if let Some(alias) = aliases.get(key.as_ref()).and_then(Value::as_str) {
        if root.to_string_lossy() != alias {
            return Err(StoreError::unavailable(
                requested,
                format!("the recorded directory alias no longer points to {alias}"),
            ));
        }
    }
    Ok(root)
}

fn canonical(path: &Path, depth: usize) -> Result<PathBuf, StoreError> {
    if depth > 64 {
        return Err(StoreError::storage(format!(
            "Too many symbolic links in {}",
            path.display()
        )));
    }
    match fs::canonicalize(path) {
        Ok(real) => Ok(real),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            if fs::symlink_metadata(path)
                .map(|meta| meta.file_type().is_symlink())
                .unwrap_or(false)
            {
                let target = fs::read_link(path)?;
                let next = if target.is_absolute() {
                    target
                } else {
                    path.parent().unwrap_or(path).join(target)
                };
                return canonical(&normalize(&next), depth + 1);
            }
            let Some(parent) = path.parent() else {
                return Err(error.into());
            };
            let name = path
                .file_name()
                .ok_or_else(|| StoreError::storage(format!("Invalid path {}", path.display())))?;
            Ok(canonical(parent, depth + 1)?.join(name))
        }
        Err(error) => Err(error.into()),
    }
}

fn layout(root: &Path) -> Result<&'static str, StoreError> {
    let mut obsolete: Vec<&str> = INTERNAL.to_vec();
    obsolete.extend(["bundles", "config.json", ".fqdb-layout.lock"]);
    obsolete.retain(|name| exists_nofollow(&root.join(name)));
    if !obsolete.is_empty() {
        return Err(StoreError::invalid(format!(
            "Unsupported obsolete data layout: {obsolete:?}; use a data root with a magnet catalog"
        )));
    }
    let marker = root.join(".state/layout.json");
    if !exists_nofollow(&marker) {
        if exists_nofollow(&root.join(".state/config.json")) {
            return Err(StoreError::invalid(
                "Unrecognized data root: current layout marker is missing",
            ));
        }
        return Ok("empty");
    }
    let value: Value = serde_json::from_slice(&fs::read(&marker)?)
        .map_err(|_| StoreError::invalid("Invalid current layout marker"))?;
    if value != json!({"schema_version": 3, "mode": "canonical"}) {
        return Err(StoreError::invalid(
            "Unsupported data layout; expected the magnet catalog layout (version 3)",
        ));
    }
    Ok("canonical")
}

fn check(root: &Path, state: &mut Map<String, Value>) -> Result<(), StoreError> {
    verify(root, state).map_err(|error| match error {
        StoreError::Unavailable { .. } => error,
        other => StoreError::unavailable(root, other.client_message()),
    })
}

fn verify(root: &Path, state: &mut Map<String, Value>) -> Result<(), StoreError> {
    if let Some(snapshot) = state.get("snapshot") {
        if snapshot != &stamps(root)? {
            return Err(StoreError::unavailable(
                root,
                "the data directory or its mount has changed",
            ));
        }
        return Ok(());
    }
    if !is_directory_nofollow(root)? {
        return Err(StoreError::unavailable(
            root,
            format!("{} is not a directory", root.display()),
        ));
    }
    let identity = directory_identity(root)?;
    if state.get("known").and_then(Value::as_bool) == Some(true)
        && state.get("expected").map(Value::is_null).unwrap_or(true)
        && layout(root)? != "canonical"
    {
        return Err(StoreError::unavailable(
            root,
            "the configured data layout is missing",
        ));
    }
    let marker = checked(root, ".state/root-id.json")?;
    if stamp(&marker)?.is_none() {
        if state
            .get("expected")
            .map(|value| !value.is_null())
            .unwrap_or(false)
        {
            return Err(StoreError::unavailable(
                root,
                "the recorded data root marker is missing",
            ));
        }
        return Ok(());
    }
    let token: String = serde_json::from_slice(&fs::read(&marker)?)
        .map_err(|_| StoreError::unavailable(root, "the data root marker is invalid"))?;
    if token.len() != 32 || !token.chars().all(|ch| matches!(ch, '0'..='9' | 'a'..='f')) {
        return Err(StoreError::unavailable(
            root,
            "the data root marker is invalid",
        ));
    }
    let storage = json!({
        "token": token,
        "mount": mount::identity(root, identity.0)?,
    });
    if let Some(expected) = state.get("expected") {
        if !expected.is_null() && expected != &storage {
            return Err(StoreError::unavailable(
                root,
                "the path no longer identifies the recorded storage",
            ));
        }
    }
    state.insert("identity".into(), storage);
    state.insert("snapshot".into(), stamps(root)?);
    Ok(())
}

fn stamps(root: &Path) -> Result<Value, StoreError> {
    let mut result = Vec::new();
    for dir in [
        root.to_path_buf(),
        root.join(".state"),
        root.join("data"),
        root.join("catalog"),
    ] {
        let (dev, ino) = directory_identity(&dir)?;
        result.push(json!([dev.to_string(), ino.to_string()]));
    }
    let attributes = stamp(&root.join(".state/root-id.json"))?
        .ok_or_else(|| StoreError::unavailable(root, "the recorded data root marker is missing"))?;
    result.push(json!([
        attributes.dev.to_string(),
        attributes.ino.to_string(),
        attributes.ctime_ns.to_string()
    ]));
    Ok(Value::Array(result))
}

fn selection_steps(options: &Map<String, Value>, previous: &[String]) -> Vec<Value> {
    let activate = on(options, "activate");
    let persist = on(options, "persist");
    let save = persist || activate && !on(options, "saved") && !on(options, "envRoot");
    let mut actions = Vec::new();
    if save || activate || on(options, "opens_service") {
        actions.push(json!({"action": "remember"}));
    }
    if persist && !previous.is_empty() {
        if activate {
            actions.push(json!({"action": "ensure"}));
        }
        for root in previous {
            actions.push(json!({"action": "release", "root": root}));
        }
    }
    if activate {
        actions.push(json!({"action": "activate", "explicit": on(options, "root") || on(options, "envRoot")}));
    }
    if save {
        actions.push(json!({"action": "save"}));
    }
    actions
}

fn on(options: &Map<String, Value>, key: &str) -> bool {
    options.get(key).and_then(Value::as_bool) == Some(true)
}

fn object_map(value: Option<&Value>) -> Result<Map<String, Value>, StoreError> {
    match value {
        None => Ok(Map::new()),
        Some(Value::Object(map)) => Ok(map.clone()),
        Some(_) => Err(StoreError::invalid(
            "expected a configuration object and a data root registry",
        )),
    }
}

fn required_str<'a>(args: &'a Value, key: &str) -> Result<&'a str, StoreError> {
    args.get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| StoreError::invalid(format!("Invalid {key}")))
}

fn optional_str(args: &Value, key: &str) -> Option<String> {
    match args.get(key) {
        Some(Value::String(value)) => Some(value.clone()),
        _ => None,
    }
}

fn unavailable_from(root: &Path, error: StoreError) -> StoreError {
    match error {
        StoreError::Unavailable { .. } => error,
        other => StoreError::unavailable(root, other.client_message()),
    }
}

fn normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for component in path.components() {
        match component {
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}
