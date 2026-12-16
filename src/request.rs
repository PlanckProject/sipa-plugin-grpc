use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::types::{GrpcAuth, GrpcPayload};

/// Full specification of a dynamic gRPC call.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GrpcRequest {
    /// Server endpoint URL, e.g. `http://127.0.0.1:50051` or `https://grpc.example.com`.
    pub endpoint: String,
    /// Full gRPC method path, e.g. `/helloworld.Greeter/SayHello`.
    pub path: String,
    pub auth: GrpcAuth,
    pub metadata: Vec<(String, String)>,
    pub payload: GrpcPayload,
    pub timeout: Option<Duration>,
    pub connect_timeout: Option<Duration>,
}

impl GrpcRequest {
    pub fn new(endpoint: impl Into<String>, path: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            path: path.into(),
            auth: GrpcAuth::None,
            metadata: Vec::new(),
            payload: GrpcPayload::Empty,
            timeout: Some(Duration::from_secs(30)),
            connect_timeout: Some(Duration::from_secs(10)),
        }
    }

    pub fn from_service_method(
        endpoint: impl Into<String>,
        service: &str,
        method: &str,
    ) -> Self {
        let clean_service = service.trim_matches('/');
        let clean_method = method.trim_matches('/');
        Self::new(endpoint, format!("/{clean_service}/{clean_method}"))
    }

    pub fn with_auth(mut self, auth: GrpcAuth) -> Self {
        self.auth = auth;
        self
    }

    pub fn with_metadata(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.metadata.push((key.into(), value.into()));
        self
    }

    pub fn with_payload(mut self, payload: GrpcPayload) -> Self {
        self.payload = payload;
        self
    }

    pub fn with_bytes(mut self, bytes: Vec<u8>) -> Self {
        self.payload = GrpcPayload::Bytes(bytes);
        self
    }

    pub fn with_base64(mut self, encoded: impl Into<String>) -> Self {
        self.payload = GrpcPayload::Base64(encoded.into());
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    pub fn with_connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = Some(timeout);
        self
    }
}
