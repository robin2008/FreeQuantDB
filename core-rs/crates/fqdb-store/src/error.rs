use std::path::{Path, PathBuf};

use thiserror::Error;

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("Data directory unavailable: {root}. {detail}. Restore its storage or select another data directory.")]
    Unavailable { root: PathBuf, detail: String },
    #[error("{0}")]
    Invalid(String),
    #[error("{0}")]
    Storage(String),
    #[error("Timed out waiting for the data root lock")]
    LockBusy,
}

impl StoreError {
    pub fn unavailable(root: impl AsRef<Path>, detail: impl Into<String>) -> Self {
        Self::Unavailable {
            root: root.as_ref().to_path_buf(),
            detail: detail.into(),
        }
    }

    pub fn invalid(message: impl Into<String>) -> Self {
        Self::Invalid(message.into())
    }

    pub fn storage(error: impl std::fmt::Display) -> Self {
        Self::Storage(error.to_string())
    }

    pub fn client_message(&self) -> String {
        self.to_string()
    }

    pub fn is_client_error(&self) -> bool {
        matches!(
            self,
            Self::Unavailable { .. } | Self::Invalid(_) | Self::Storage(_) | Self::LockBusy
        )
    }
}

impl From<std::io::Error> for StoreError {
    fn from(error: std::io::Error) -> Self {
        Self::storage(error)
    }
}

impl From<rusqlite::Error> for StoreError {
    fn from(error: rusqlite::Error) -> Self {
        Self::storage(error)
    }
}

impl From<serde_json::Error> for StoreError {
    fn from(error: serde_json::Error) -> Self {
        Self::storage(error)
    }
}
