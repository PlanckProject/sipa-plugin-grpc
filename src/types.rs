use base64::Engine as _;
use serde::{Deserialize, Serialize};

use crate::error::GrpcClientError;

/// Authentication strategy for outgoing gRPC calls (applied as gRPC metadata).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum GrpcAuth {
    #[default]
    None,
    Basic {
        username: String,
        password: Option<String>,
    },
    UserPassword {
        username: String,
        password: String,
    },
    Bearer {
        token: String,
    },
    ApiKey {
        key: String,
        value: String,
    },
    CustomMetadata {
        key: String,
        value: String,
    },
}

/// Request payload for a dynamic gRPC call.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum GrpcPayload {
    #[default]
    Empty,
    /// Raw protobuf wire bytes.
    Bytes(Vec<u8>),
    /// Base64-encoded protobuf wire bytes.
    Base64(String),
    /// UTF-8 bytes (useful for custom codecs or testing).
    Utf8(String),
}

impl GrpcPayload {
    pub fn to_bytes(&self) -> Result<Vec<u8>, GrpcClientError> {
        match self {
            Self::Empty => Ok(Vec::new()),
            Self::Bytes(b) => Ok(b.clone()),
            Self::Base64(s) => base64::engine::general_purpose::STANDARD
                .decode(s.trim())
                .map_err(|err| GrpcClientError::InvalidPayload(format!("invalid base64: {err}"))),
            Self::Utf8(s) => Ok(s.as_bytes().to_vec()),
        }
    }
}
