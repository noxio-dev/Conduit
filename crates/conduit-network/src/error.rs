use thiserror::Error;

#[derive(Debug, Error)]
pub enum NetworkError {
    #[error("Network I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Message exceeds maximum frame size")]
    FrameTooLarge,

    #[error("Connection closed")]
    ConnectionClosed,
}
