use std::str::FromStr;
use std::time::{Duration, Instant};

use base64::Engine as _;
use futures_util::Stream;
use http::uri::PathAndQuery;
use tonic::Code;
use tonic::metadata::{Ascii, MetadataKey, MetadataMap, MetadataValue};
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};

use crate::codec::RawBytesCodec;
use crate::error::GrpcClientError;
use crate::request::GrpcRequest;
use crate::response::GrpcResponse;
use crate::types::GrpcAuth;

/// Default client-wide configuration for [`GrpcClient`].
#[derive(Debug, Clone)]
pub struct GrpcClientConfig {
    pub default_timeout: Duration,
    pub default_connect_timeout: Duration,
}

impl Default for GrpcClientConfig {
    fn default() -> Self {
        Self {
            default_timeout: Duration::from_secs(30),
            default_connect_timeout: Duration::from_secs(10),
        }
    }
}

/// Dynamic asynchronous gRPC client built on [`tonic`].
#[derive(Debug, Clone, Default)]
pub struct GrpcClient {
    config: GrpcClientConfig,
}

impl GrpcClient {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_config(config: GrpcClientConfig) -> Self {
        Self { config }
    }

    /// Executes a unary gRPC call against any `/package.Service/Method` path.
    pub async fn unary(&self, request: &GrpcRequest) -> Result<GrpcResponse, GrpcClientError> {
        let channel = self.connect_channel(request).await?;
        let path = parse_path(&request.path)?;
        let bytes = request.payload.to_bytes()?;

        let mut tonic_req = tonic::Request::new(bytes);
        apply_metadata(tonic_req.metadata_mut(), &request.metadata, &request.auth)?;
        if let Some(timeout) = request.timeout {
            tonic_req.set_timeout(timeout);
        }

        let mut grpc = tonic::client::Grpc::new(channel);
        grpc.ready()
            .await
            .map_err(|err| GrpcClientError::InvalidEndpoint(err.to_string()))?;

        let started = Instant::now();
        let response = grpc.unary(tonic_req, path, RawBytesCodec).await?;
        let elapsed = started.elapsed();

        let metadata = extract_metadata(response.metadata());
        let payload = response.into_inner();
        let size_bytes = payload.len();

        Ok(GrpcResponse {
            code: Code::Ok,
            metadata,
            payload,
            size_bytes,
            elapsed,
        })
    }

    /// Opens a bidirectional gRPC stream against any `/package.Service/Method` path.
    pub async fn streaming<S>(
        &self,
        request: &GrpcRequest,
        outbound: S,
    ) -> Result<tonic::Response<tonic::Streaming<Vec<u8>>>, GrpcClientError>
    where
        S: Stream<Item = Vec<u8>> + Send + 'static,
    {
        let channel = self.connect_channel(request).await?;
        let path = parse_path(&request.path)?;

        let mut tonic_req = tonic::Request::new(outbound);
        apply_metadata(tonic_req.metadata_mut(), &request.metadata, &request.auth)?;
        if let Some(timeout) = request.timeout {
            tonic_req.set_timeout(timeout);
        }

        let mut grpc = tonic::client::Grpc::new(channel);
        grpc.ready()
            .await
            .map_err(|err| GrpcClientError::InvalidEndpoint(err.to_string()))?;

        let response = grpc.streaming(tonic_req, path, RawBytesCodec).await?;
        Ok(response)
    }

    async fn connect_channel(&self, request: &GrpcRequest) -> Result<Channel, GrpcClientError> {
        let normalized_endpoint = normalize_endpoint(&request.endpoint, request.tls_enabled)?;
        let mut endpoint = Endpoint::from_shared(normalized_endpoint.clone())
            .map_err(|err| {
                GrpcClientError::InvalidEndpoint(format!("{normalized_endpoint}: {err}"))
            })?
            .timeout(request.timeout.unwrap_or(self.config.default_timeout))
            .connect_timeout(
                request
                    .connect_timeout
                    .unwrap_or(self.config.default_connect_timeout),
            );

        if request.tls_enabled {
            let mut tls = ClientTlsConfig::new().with_native_roots();
            if let Some(host) = endpoint.uri().host() {
                tls = tls.domain_name(host.to_string());
            }
            endpoint = endpoint.tls_config(tls)?;
        }

        let channel = endpoint.connect().await?;
        Ok(channel)
    }
}

pub(crate) fn normalize_endpoint(
    raw: &str,
    tls_enabled: bool,
) -> Result<String, GrpcClientError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(GrpcClientError::InvalidEndpoint(
            "endpoint cannot be empty".into(),
        ));
    }

    let scheme = if tls_enabled { "https" } else { "http" };
    if let Some((existing_scheme, rest)) = trimmed.split_once("://") {
        if existing_scheme.eq_ignore_ascii_case("http")
            || existing_scheme.eq_ignore_ascii_case("https")
            || existing_scheme.eq_ignore_ascii_case("grpc")
            || existing_scheme.eq_ignore_ascii_case("grpcs")
        {
            return Ok(format!("{scheme}://{rest}"));
        }
        return Err(GrpcClientError::InvalidEndpoint(format!(
            "unsupported scheme '{existing_scheme}' in endpoint '{trimmed}'"
        )));
    }

    Ok(format!("{scheme}://{trimmed}"))
}

fn parse_path(path: &str) -> Result<PathAndQuery, GrpcClientError> {
    let normalized = if path.starts_with('/') {
        path.to_string()
    } else {
        format!("/{path}")
    };
    PathAndQuery::from_str(&normalized)
        .map_err(|err| GrpcClientError::InvalidPath(format!("{normalized}: {err}")))
}

fn apply_metadata(
    map: &mut MetadataMap,
    entries: &[(String, String)],
    auth: &GrpcAuth,
) -> Result<(), GrpcClientError> {
    match auth {
        GrpcAuth::None => {}
        GrpcAuth::Basic { username, password } => {
            let creds = match password {
                Some(p) => format!("{username}:{p}"),
                None => format!("{username}:"),
            };
            let encoded = base64::engine::general_purpose::STANDARD.encode(creds);
            insert_ascii(map, "authorization", &format!("Basic {encoded}"))?;
        }
        GrpcAuth::UserPassword { username, password } => {
            let encoded =
                base64::engine::general_purpose::STANDARD.encode(format!("{username}:{password}"));
            insert_ascii(map, "authorization", &format!("Basic {encoded}"))?;
        }
        GrpcAuth::Bearer { token } => {
            insert_ascii(map, "authorization", &format!("Bearer {token}"))?;
        }
        GrpcAuth::ApiKey { key, value } | GrpcAuth::CustomMetadata { key, value } => {
            insert_ascii(map, key, value)?;
        }
    }

    for (key, value) in entries {
        insert_ascii(map, key, value)?;
    }

    Ok(())
}

fn insert_ascii(map: &mut MetadataMap, key: &str, value: &str) -> Result<(), GrpcClientError> {
    let meta_key = MetadataKey::<Ascii>::from_str(&key.to_ascii_lowercase()).map_err(|err| {
        GrpcClientError::InvalidMetadataKey {
            key: key.to_string(),
            source: err.to_string(),
        }
    })?;
    let meta_val = MetadataValue::try_from(value).map_err(|err| {
        GrpcClientError::InvalidMetadataValue {
            key: key.to_string(),
            source: err.to_string(),
        }
    })?;
    map.insert(meta_key, meta_val);
    Ok(())
}

pub(crate) fn extract_metadata(map: &MetadataMap) -> Vec<(String, String)> {
    map.iter()
        .filter_map(|entry| match entry {
            tonic::metadata::KeyAndValueRef::Ascii(k, v) => {
                v.to_str().ok().map(|s| (k.as_str().to_string(), s.to_string()))
            }
            tonic::metadata::KeyAndValueRef::Binary(k, v) => Some((
                k.as_str().to_string(),
                String::from_utf8_lossy(v.as_encoded_bytes()).into_owned(),
            )),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::GrpcPayload;

    #[test]
    fn response_binary_metadata_is_encoded_once() {
        let mut map = MetadataMap::new();
        map.insert_bin("token-bin", MetadataValue::from_bytes(b"abc"));
        assert_eq!(extract_metadata(&map), vec![("token-bin".into(), "YWJj".into())]);
    }

    #[test]
    fn test_normalize_endpoint_respects_tls_setting() {
        assert_eq!(
            normalize_endpoint("grpc.postman-echo.com:443", true).unwrap(),
            "https://grpc.postman-echo.com:443"
        );
        assert_eq!(
            normalize_endpoint("grpc.postman-echo.com:443", false).unwrap(),
            "http://grpc.postman-echo.com:443"
        );
        assert_eq!(
            normalize_endpoint("http://grpc.postman-echo.com:443", true).unwrap(),
            "https://grpc.postman-echo.com:443"
        );
        assert_eq!(
            normalize_endpoint("https://127.0.0.1:50051", false).unwrap(),
            "http://127.0.0.1:50051"
        );
    }

    #[test]
    fn test_service_method_path_formatting() {
        let req = GrpcRequest::from_service_method(
            "http://127.0.0.1:50051",
            "helloworld.Greeter",
            "SayHello",
        );
        assert_eq!(req.path, "/helloworld.Greeter/SayHello");
        assert!(parse_path(&req.path).is_ok());
    }

    #[test]
    fn test_payload_decoding_and_metadata_auth() {
        let b64 = GrpcPayload::Base64("aGVsbG8=".into());
        assert_eq!(b64.to_bytes().unwrap(), b"hello");

        let mut map = MetadataMap::new();
        apply_metadata(
            &mut map,
            &[("x-trace-id".into(), "abc-123".into())],
            &GrpcAuth::Bearer {
                token: "tok".into(),
            },
        )
        .unwrap();
        assert_eq!(map.get("authorization").unwrap(), "Bearer tok");
        assert_eq!(map.get("x-trace-id").unwrap(), "abc-123");
    }
}
