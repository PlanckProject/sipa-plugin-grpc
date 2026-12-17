use std::collections::BTreeMap;
use std::time::Duration;

use futures_util::StreamExt;
use sipa_plugin_sdk::{
    ClientPlugin, CodeFormat, FieldSpec, FieldType, FieldValue, FormSchema, KERNEL_API_VERSION,
    OperationKind, OperationSpec, Payload, PluginCapability, PluginCategory, PluginError,
    PluginManifest, PluginRequest, PluginResponse, PluginStream, PluginUiDefinition, SelectOption,
    StreamCommand, StreamEvent, ValueMap, async_trait,
};
use tokio::sync::mpsc;

use crate::client::GrpcClient;
use crate::request::GrpcRequest;
use crate::types::{GrpcAuth, GrpcPayload};

/// Built-in / standalone Sipa plugin for dynamic gRPC (unary & bidirectional streaming) calls.
#[derive(Debug, Clone, Default)]
pub struct GrpcPlugin {
    client: GrpcClient,
}

impl GrpcPlugin {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn client(&self) -> &GrpcClient {
        &self.client
    }
}

#[async_trait]
impl ClientPlugin for GrpcPlugin {
    fn ui_definition(&self) -> PluginUiDefinition {
        crate::ui::ui_definition()
    }

    async fn update_editor(
        &self,
        update: sipa_plugin_sdk::ui::EditorUpdate,
    ) -> Result<sipa_plugin_sdk::ui::EditorState, PluginError> {
        crate::ui::update_editor(update)
    }

    fn manifest(&self) -> PluginManifest {
        PluginManifest {
            id: "sipa.grpc".into(),
            name: "gRPC Client".into(),
            version: env!("CARGO_PKG_VERSION").into(),
            description: "Dynamic gRPC / Protobuf client supporting unary and bidirectional streaming via Tonic".into(),
            category: PluginCategory::Rpc,
            accent_color: "#8b5cf6".into(),
            capabilities: vec![
                PluginCapability::RequestResponse,
                PluginCapability::Streaming,
                PluginCapability::BidirectionalStream,
            ],
            kernel_api_version: KERNEL_API_VERSION,
            operations: vec![
                OperationSpec {
                    id: "unary".into(),
                    label: "Unary Call".into(),
                    description: "Invoke a unary gRPC method (/package.Service/Method)".into(),
                    kind: OperationKind::RequestResponse,
                    input_schema: call_operation_schema(),
                },
                OperationSpec {
                    id: "stream".into(),
                    label: "Bidirectional Stream".into(),
                    description: "Open a bidirectional gRPC stream".into(),
                    kind: OperationKind::Stream,
                    input_schema: call_operation_schema(),
                },
            ],
        }
    }

    fn connection_schema(&self) -> FormSchema {
        FormSchema::new(vec![
            FieldSpec::new("endpoint", "gRPC Endpoint", FieldType::Text)
                .required()
                .with_placeholder("grpc.postman-echo.com:443"),
            FieldSpec::new("tls_enabled", "TLS", FieldType::Boolean)
                .with_default(FieldValue::Boolean(false)),
            FieldSpec::new(
                "auth_type",
                "Auth Type",
                FieldType::Select {
                    options: vec![
                        SelectOption::new("none", "None"),
                        SelectOption::new("basic", "Basic"),
                        SelectOption::new("bearer", "Bearer"),
                        SelectOption::new("api_key", "API Key"),
                    ],
                },
            )
            .with_default(FieldValue::Text("none".into())),
            FieldSpec::new("auth_username", "Username / Key", FieldType::Text),
            FieldSpec::new("auth_secret", "Password / Token / Value", FieldType::Secret),
            FieldSpec::new("timeout_ms", "Timeout (ms)", FieldType::Number)
                .with_default(FieldValue::Number(30_000.0)),
        ])
    }

    async fn execute(&self, request: PluginRequest) -> Result<PluginResponse, PluginError> {
        if request.operation_id != "unary" {
            return Err(PluginError::UnsupportedOperation(request.operation_id));
        }

        let grpc_req = build_grpc_request(&request.connection, &request.params)?;
        let resp = self
            .client
            .unary(&grpc_req)
            .await
            .map_err(|err| PluginError::ExecutionFailed(err.to_string()))?;

        let ok = resp.is_ok();
        let status = format!("{:?}", resp.code);
        let elapsed_ms = resp.elapsed.as_millis() as u64;
        let size_bytes = resp.size_bytes;

        let mut metadata = rpc_metadata(grpc_req, resp.metadata);
        metadata.insert("code".into(), status.clone());
        metadata.insert("sipa.presentation.content-type".into(), "application/protobuf".into());

        let payload = if resp.payload.is_empty() {
            Payload::Empty
        } else {
            Payload::Binary(resp.payload)
        };

        Ok(PluginResponse {
            status,
            ok,
            metadata,
            payload,
            elapsed_ms,
            size_bytes,
        })
    }

    async fn open_stream(&self, request: PluginRequest) -> Result<PluginStream, PluginError> {
        if request.operation_id != "stream" {
            return Err(PluginError::UnsupportedOperation(request.operation_id));
        }

        let grpc_req = build_grpc_request(&request.connection, &request.params)?;
        let (outbound_tx, outbound_rx) = mpsc::channel::<Vec<u8>>(64);
        let outbound_stream = async_stream_from_rx(outbound_rx);

        let response = self
            .client
            .streaming(&grpc_req, outbound_stream)
            .await
            .map_err(|err| PluginError::ConnectionFailed(err.to_string()))?;

        let meta = rpc_metadata(grpc_req, crate::client::extract_metadata(response.metadata()));
        let mut inbound = response.into_inner();
        let (cmd_tx, mut cmd_rx) = mpsc::channel::<StreamCommand>(64);
        let (event_tx, event_rx) = mpsc::channel::<StreamEvent>(64);

        let _ = event_tx.send(StreamEvent::Connected { metadata: meta }).await;

        let event_tx_read = event_tx.clone();
        tokio::spawn(async move {
            while let Some(item) = inbound.next().await {
                match item {
                    Ok(bytes) => {
                        if event_tx_read
                            .send(StreamEvent::Message {
                                metadata: [("sipa.presentation.content-type".into(), "application/protobuf".into())].into(),
                                payload: Payload::Binary(bytes),
                            })
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Err(status) => {
                        let _ = event_tx_read
                            .send(StreamEvent::Error {
                                message: format!("{:?}: {}", status.code(), status.message()),
                            })
                            .await;
                        break;
                    }
                }
            }
            let _ = event_tx_read
                .send(StreamEvent::Closed { reason: None })
                .await;
        });

        tokio::spawn(async move {
            while let Some(cmd) = cmd_rx.recv().await {
                match cmd {
                    StreamCommand::Send { payload, .. } => {
                        let bytes = match payload {
                            Payload::Empty => Vec::new(),
                            Payload::Binary(b) => b,
                            Payload::Text(t) => t.into_bytes(),
                            Payload::Json(v) => v.to_string().into_bytes(),
                        };
                        if outbound_tx.send(bytes).await.is_err() {
                            break;
                        }
                    }
                    StreamCommand::Ping => {}
                    StreamCommand::Close { .. } => break,
                }
            }
        });

        Ok(PluginStream::new(cmd_tx, event_rx))
    }
}

fn rpc_metadata(request: GrpcRequest, fields: Vec<(String, String)>) -> BTreeMap<String, String> {
    let mut meta = BTreeMap::from([
        ("endpoint".into(), request.endpoint),
        ("path".into(), request.path),
    ]);
    for (key, value) in fields {
        sipa_plugin_sdk::message::append_metadata(&mut meta, format!("metadata.{key}"), &value);
    }
    meta
}

fn async_stream_from_rx(
    rx: mpsc::Receiver<Vec<u8>>,
) -> impl futures_util::Stream<Item = Vec<u8>> + Send + 'static {
    futures_util::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    })
}

fn call_operation_schema() -> FormSchema {
    FormSchema::new(vec![
        FieldSpec::new("path", "Method Path", FieldType::Text)
            .required()
            .with_placeholder("/package.Service/Method"),
        FieldSpec::new("metadata", "Metadata Headers", FieldType::KeyValueList),
        FieldSpec::new(
            "payload_encoding",
            "Payload Encoding",
            FieldType::Select {
                options: vec![
                    SelectOption::new("base64", "Base64 Protobuf Bytes"),
                    SelectOption::new("utf8", "UTF-8"),
                ],
            },
        )
        .with_default(FieldValue::Text("base64".into())),
        FieldSpec::new(
            "payload",
            "Payload",
            FieldType::CodeEditor {
                format: CodeFormat::PlainText,
            },
        ),
    ])
}

fn build_grpc_request(conn: &ValueMap, params: &ValueMap) -> Result<GrpcRequest, PluginError> {
    let endpoint = params
        .get("endpoint")
        .and_then(FieldValue::as_str)
        .or_else(|| conn.get("endpoint").and_then(FieldValue::as_str))
        .ok_or_else(|| PluginError::InvalidInput("missing 'endpoint'".into()))?;

    let path = params
        .get("path")
        .and_then(FieldValue::as_str)
        .ok_or_else(|| PluginError::InvalidInput("missing 'path'".into()))?;

    let mut req = GrpcRequest::new(endpoint, path);
    if let Some(tls_enabled) = conn.get("tls_enabled").and_then(FieldValue::as_bool) {
        req = req.with_tls(tls_enabled);
    }

    if let Some(auth_type) = conn.get("auth_type").and_then(FieldValue::as_str) {
        let user = conn
            .get("auth_username")
            .and_then(FieldValue::as_str)
            .unwrap_or_default()
            .to_string();
        let secret = conn
            .get("auth_secret")
            .and_then(FieldValue::as_str)
            .unwrap_or_default()
            .to_string();
        let auth = match auth_type.to_ascii_lowercase().as_str() {
            "none" | "" => GrpcAuth::None,
            "basic" => GrpcAuth::UserPassword {
                username: user,
                password: secret,
            },
            "bearer" => GrpcAuth::Bearer { token: secret },
            "api_key" => GrpcAuth::ApiKey {
                key: user,
                value: secret,
            },
            other => {
                return Err(PluginError::InvalidInput(format!(
                    "unsupported auth_type '{other}'"
                )));
            }
        };
        req = req.with_auth(auth);
    }

    if let Some(meta) = params.get("metadata").and_then(FieldValue::as_key_values) {
        for (k, v) in meta {
            if !k.trim().is_empty() {
                req = req.with_metadata(k.clone(), v.clone());
            }
        }
    }

    let encoding = params
        .get("payload_encoding")
        .and_then(FieldValue::as_str)
        .unwrap_or("base64");

    if let Some(payload_val) = params.get("payload") {
        match payload_val {
            FieldValue::Null => {}
            FieldValue::Bytes(b) => req = req.with_payload(GrpcPayload::Bytes(b.clone())),
            FieldValue::Text(s) if !s.is_empty() => {
                if encoding.eq_ignore_ascii_case("utf8") {
                    req = req.with_payload(GrpcPayload::Utf8(s.clone()));
                } else {
                    req = req.with_payload(GrpcPayload::Base64(s.clone()));
                }
            }
            _ => {}
        }
    }

    if let Some(ms) = conn.get("timeout_ms").and_then(FieldValue::as_u64) {
        req = req.with_timeout(Duration::from_millis(ms));
    }

    Ok(req)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_metadata_rows_are_ignored() {
        let connection = ValueMap::from([(
            "endpoint".into(),
            FieldValue::Text("http://localhost:50051".into()),
        )]);
        let params = ValueMap::from([
            (
                "path".into(),
                FieldValue::Text("/example.Service/Call".into()),
            ),
            (
                "metadata".into(),
                FieldValue::KeyValues(vec![
                    (" ".into(), "ignored".into()),
                    ("x-test".into(), "value".into()),
                ]),
            ),
        ]);
        assert_eq!(
            build_grpc_request(&connection, &params).unwrap().metadata,
            vec![("x-test".into(), "value".into())]
        );
    }
}
