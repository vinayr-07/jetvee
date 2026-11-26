use thiserror::Error;

#[derive(Error, Debug, uniffi::Error)]
pub enum DownloadEngineError {
    #[error("Invalid URL: {0}")]
    InvalidUrl(String),

    #[error("Network connection error: {0}")]
    NetworkError(String),

    #[error("TLS negotiation error: {0}")]
    TlsError(String),

    #[error("HTTP protocol error: status {status}, details: {details}")]
    HttpError { status: u16, details: String },

    #[error("Server does not support HTTP Range requests")]
    RangeNotSupported,

    #[error("Remote file modified during download: ETag or size changed")]
    FileMutationDetected,

    #[error("I/O error: {0}")]
    IoError(String),

    #[error("File descriptor is invalid or not open for writing")]
    InvalidFileDescriptor,

    #[error("Native buffer pool exhausted: maximum memory limit reached")]
    BufferPoolExhausted,

    #[error("Download not found with ID: {0}")]
    DownloadNotFound(String),

    #[error("Invalid engine state transition: {0}")]
    InvalidState(String),

    #[error("Operation cancelled")]
    Cancelled,
}
