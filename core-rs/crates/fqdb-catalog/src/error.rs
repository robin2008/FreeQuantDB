use std::io;

#[derive(Debug, thiserror::Error)]
pub enum CatalogError {
    #[error("{message}")]
    Invalid { message: String },
    #[error("{message}")]
    Missing { message: String },
    #[error("{message}")]
    Transport { message: String },
    #[error("{message}")]
    Http { status: u16, message: String },
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Sqlite(#[from] rusqlite::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("{message}")]
    Store {
        message: String,
        #[source]
        source: fqdb_store::StoreError,
    },
}

impl CatalogError {
    pub fn new(message: impl std::fmt::Display) -> Self {
        Self::Invalid {
            message: message.to_string(),
        }
    }

    pub fn missing(message: impl Into<String>) -> Self {
        Self::Missing {
            message: message.into(),
        }
    }

    pub fn transport(message: impl Into<String>) -> Self {
        Self::Transport {
            message: message.into(),
        }
    }

    pub fn http(status: u16, message: impl Into<String>) -> Self {
        Self::Http {
            status,
            message: message.into(),
        }
    }

    pub fn is_missing(&self) -> bool {
        matches!(self, Self::Missing { .. })
            || matches!(self, Self::Io(error) if error.kind() == io::ErrorKind::NotFound)
    }

    pub fn is_transport(&self) -> bool {
        matches!(self, Self::Transport { .. })
    }

    pub fn http_status(&self) -> Option<u16> {
        match self {
            Self::Http { status, .. } => Some(*status),
            _ => None,
        }
    }
}

impl From<fqdb_store::StoreError> for CatalogError {
    fn from(error: fqdb_store::StoreError) -> Self {
        Self::Store {
            message: error.client_message(),
            source: error,
        }
    }
}

pub type Result<T> = std::result::Result<T, CatalogError>;

pub fn fail<T>(message: impl std::fmt::Display) -> Result<T> {
    Err(CatalogError::new(message))
}
