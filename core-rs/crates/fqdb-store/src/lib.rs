//! Data-root selection, process locks, layout identity, and SQLite v2 initialization.

mod atomic;
mod error;
mod evidence;
mod lock;
mod mount;
mod root;
mod settings;
mod sqlite;
mod worker;

pub use atomic::{create_dir_all_durable, sync_parent, write_atomic};
pub use error::StoreError;
pub use lock::RootFileLock;
pub use root::handle as handle_management;
pub use settings::{read_at as read_settings, write_at as write_settings};
pub use sqlite::{initialize as initialize_sqlite, SCHEMA_VERSION};
pub use worker::WorkerRoot;

pub const LAYOUT_SCHEMA_VERSION: i32 = 3;
pub const LAYOUT_MODE: &str = "canonical";
