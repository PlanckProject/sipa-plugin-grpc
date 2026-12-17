use std::fmt;

/// Errors returned by [`super::GrpcClient`].
#[derive(Debug)]
pub enum GrpcClientError {
    InvalidEndpoint(String),
    InvalidPath(String),
    InvalidMetadataKey { key: String, source: String },
    InvalidMetadataValue { key: String, source: String },
    InvalidPayload(String),
    Transport(tonic::transport::Error),
    Status(Box<tonic::Status>),
}

impl fmt::Display for GrpcClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidEndpoint(msg) => write!(f, "invalid gRPC endpoint: {msg}"),
            Self::InvalidPath(msg) => write!(f, "invalid gRPC path: {msg}"),
            Self::InvalidMetadataKey { key, source } => {
                write!(f, "invalid gRPC metadata key '{key}': {source}")
            }
            Self::InvalidMetadataValue { key, source } => {
                write!(f, "invalid gRPC metadata value for '{key}': {source}")
            }
            Self::InvalidPayload(msg) => write!(f, "invalid gRPC payload: {msg}"),
            Self::Transport(err) => {
                write!(f, "gRPC transport error: {err}")?;
                let mut source = std::error::Error::source(err);
                while let Some(cause) = source {
                    write!(f, ": {cause}")?;
                    source = cause.source();
                }
                Ok(())
            }
            Self::Status(status) => write!(f, "gRPC status {:?}: {}", status.code(), status.message()),
        }
    }
}

impl std::error::Error for GrpcClientError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Transport(err) => Some(err),
            Self::Status(status) => Some(status),
            _ => None,
        }
    }
}

impl From<tonic::transport::Error> for GrpcClientError {
    fn from(err: tonic::transport::Error) -> Self {
        Self::Transport(err)
    }
}

impl From<tonic::Status> for GrpcClientError {
    fn from(status: tonic::Status) -> Self {
        Self::Status(Box::new(status))
    }
}
