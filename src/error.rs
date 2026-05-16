#[derive(Debug, thiserror::Error)]
pub enum PulseError {
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Mutex was poisoned")]
    Poisoned,

    #[error("Failed to decode frame")]
    DecodingError,

    #[error("Frame size exceeded maximum allowed")]
    FrameTooLarge,
}
