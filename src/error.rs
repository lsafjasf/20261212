use std::fmt;
use std::io;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    InvalidConfig(String),
    CorruptFile(String),
    PayloadTooLarge { size: usize, max: usize },
    GenerationExhausted,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(err) => write!(f, "I/O error: {err}"),
            Self::InvalidConfig(msg) => write!(f, "invalid configuration: {msg}"),
            Self::CorruptFile(msg) => write!(f, "corrupt store: {msg}"),
            Self::PayloadTooLarge { size, max } => {
                write!(f, "payload is {size} bytes, maximum is {max} bytes")
            }
            Self::GenerationExhausted => write!(f, "generation counter exhausted"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}
