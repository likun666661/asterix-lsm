use std::path::PathBuf;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("invalid engine configuration: {0}")]
    InvalidConfig(&'static str),
    #[error("database is already open: {0}")]
    Locked(PathBuf),
    #[error("corrupt storage: {0}")]
    Corruption(String),
    #[error("record exceeds the {0}-byte format limit")]
    RecordTooLarge(usize),
    #[error("identifier or sequence number exhausted")]
    Exhausted,
    #[error("database writer is unavailable after a storage error: {0}")]
    Background(String),
    #[error("database is closing")]
    Closed,
}

pub type Result<T> = std::result::Result<T, Error>;

pub(crate) fn corrupt(message: impl Into<String>) -> Error {
    Error::Corruption(message.into())
}
