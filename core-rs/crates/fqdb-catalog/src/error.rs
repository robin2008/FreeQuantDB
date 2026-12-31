use std::fmt;

#[derive(Debug)]
pub struct CatalogError(pub String);

impl CatalogError {
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl fmt::Display for CatalogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for CatalogError {}

impl From<std::io::Error> for CatalogError {
    fn from(error: std::io::Error) -> Self {
        Self(error.to_string())
    }
}

impl From<rusqlite::Error> for CatalogError {
    fn from(error: rusqlite::Error) -> Self {
        Self(error.to_string())
    }
}

impl From<serde_json::Error> for CatalogError {
    fn from(error: serde_json::Error) -> Self {
        Self(error.to_string())
    }
}

impl From<fqdb_store::StoreError> for CatalogError {
    fn from(error: fqdb_store::StoreError) -> Self {
        Self(error.client_message())
    }
}

pub type Result<T> = std::result::Result<T, CatalogError>;

pub fn fail<T>(message: impl Into<String>) -> Result<T> {
    Err(CatalogError::new(message))
}
