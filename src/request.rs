use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::types::{GrpcAuth, GrpcPayload};

/// Full specification of a dynamic gRPC call.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GrpcRequest {
    /// Server endpoint URL or host:port, e.g. `http://127.0.0.1:50051` or `grpc.postman-echo.com:443`.
    pub endpoint: String,
    /// Full gRPC method path, e.g. `/helloworld.Greeter/SayHello`.
    pub path: String,
    /// Whether to connect using TLS (`https://`).
    #[serde(default)]
    pub tls_enabled: bool,
    pub auth: GrpcAuth,
    pub metadata: Vec<(String, String)>,
    pub payload: GrpcPayload,
    pub timeout: Option<Duration>,
    pub connect_timeout: Option<Duration>,
}

impl GrpcRequest {
    pub fn new(endpoint: impl Into<String>, path: impl Into<String>) -> Self {
        let endpoint = endpoint.into();
        let tls_enabled = infer_tls_from_endpoint(&endpoint);
        Self {
            endpoint,
            path: path.into(),
            tls_enabled,
            auth: GrpcAuth::None,
            metadata: Vec::new(),
            payload: GrpcPayload::Empty,
            timeout: Some(Duration::from_secs(30)),
            connect_timeout: Some(Duration::from_secs(10)),
        }
    }

    pub fn with_tls(mut self, enabled: bool) -> Self {
        self.tls_enabled = enabled;
        self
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

pub(crate) fn infer_tls_from_endpoint(endpoint: &str) -> bool {
    let trimmed = endpoint.trim();
    if let Some((scheme, _)) = trimmed.split_once("://") {
        return scheme.eq_ignore_ascii_case("https") || scheme.eq_ignore_ascii_case("grpcs");
    }
    false
}
