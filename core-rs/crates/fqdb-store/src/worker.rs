use std::path::{Path, PathBuf};
use std::time::Instant;

use crate::error::StoreError;
use crate::evidence::{directory_identity, stamp};

pub struct WorkerRoot {
    root: PathBuf,
    identity: Vec<Vec<u64>>,
    managed: bool,
    verified_at: Instant,
}

impl WorkerRoot {
    pub fn new(root: impl AsRef<Path>) -> Result<Self, StoreError> {
        Self::open(root.as_ref(), true)
    }

    pub fn for_native_session(root: impl AsRef<Path>) -> Result<Self, StoreError> {
        let root = root.as_ref();
        Self::open(root, root.join(".state/root-id.json").exists())
    }

    fn open(root: &Path, managed: bool) -> Result<Self, StoreError> {
        let root = absolutize(root);
        let identity = inspect(&root, managed)?;
        Ok(Self {
            root,
            identity,
            managed,
            verified_at: Instant::now(),
        })
    }

    pub fn require_database(&self, path: &Path) -> Result<(), StoreError> {
        if self.root.join(".state/state/index.sqlite3") != absolutize(path) {
            return Err(self.unavailable("the job database is outside this data directory"));
        }
        Ok(())
    }

    pub fn managed(&self) -> bool {
        self.managed
    }

    pub fn available(&self) -> bool {
        inspect(&self.root, self.managed)
            .map(|identity| identity == self.identity)
            .unwrap_or(false)
    }

    pub fn checked(&mut self) -> Result<&Path, StoreError> {
        if self.identity != inspect(&self.root, self.managed)? {
            return Err(self.unavailable("the data directory or its mount has changed"));
        }
        self.verified_at = Instant::now();
        Ok(&self.root)
    }

    pub fn checked_recently(&mut self, max_age: std::time::Duration) -> Result<&Path, StoreError> {
        if !max_age.is_zero() && self.verified_at.elapsed() < max_age {
            return Ok(&self.root);
        }
        self.checked()
    }

    fn unavailable(&self, detail: &str) -> StoreError {
        StoreError::unavailable(&self.root, detail)
    }
}

fn inspect(root: &Path, managed: bool) -> Result<Vec<Vec<u64>>, StoreError> {
    let result = (|| {
        if !managed {
            let (dev, ino) = directory_identity(root)?;
            return Ok(vec![vec![dev, ino]]);
        }
        let mut identity = Vec::new();
        for dir in [
            root.to_path_buf(),
            root.join(".state"),
            root.join("data"),
            root.join("catalog"),
        ] {
            let (dev, ino) = directory_identity(&dir)?;
            identity.push(vec![dev, ino]);
        }
        let marker = root.join(".state/root-id.json");
        let Some(file) = stamp(&marker)? else {
            return Err(StoreError::storage(
                "the recorded data root marker is missing",
            ));
        };
        identity.push(vec![file.dev, file.ino, file.ctime_ns as u64]);
        Ok(identity)
    })();
    result.map_err(|error: StoreError| {
        StoreError::unavailable(
            root,
            match error {
                StoreError::Unavailable { detail, .. } => detail,
                other => other.to_string(),
            },
        )
    })
}

fn absolutize(path: &Path) -> PathBuf {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("."))
            .join(path)
    };
    let mut out = PathBuf::new();
    for component in absolute.components() {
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
