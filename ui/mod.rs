use base64::{Engine, engine::general_purpose::STANDARD};
use sipa_plugin_sdk::{FieldValue, OperationKind, PluginRequest, PluginUiDefinition, ValueMap};

use serde_json::json;
use sipa_plugin_sdk::ui::{EditorState, EditorUpdate, InteractiveEditor, editor_rows};

/// Returns the Slint UI package owned by the gRPC plugin.
pub fn ui_definition() -> PluginUiDefinition {
    PluginUiDefinition::slint("sipa.grpc", "GrpcPluginView", include_str!("grpc_view.slint"))
        .with_interactive_editor(InteractiveEditor {
            assets: [
            ("icons/plus.svg".into(), include_str!("icons/plus.svg").into()),
            ("icons/save.svg".into(), include_str!("icons/save.svg").into()),
            ("icons/send.svg".into(), include_str!("icons/send.svg").into()),
            ("icons/trash.svg".into(), include_str!("icons/trash.svg").into()),
            ].into(),
            display_order: 2,
            details_label: "Metadata".into(),
            count_details: false,
            dump_note: "Plugin metadata · Received payload bytes in order".into(),
        })
}

pub(crate) fn update_editor(update: EditorUpdate) -> Result<EditorState, sipa_plugin_sdk::PluginError> {
    let mut state = update.resolve(GrpcTabState::from_plugin_request)?;
    if let Some(event) = update.event {
        match event.name.as_str() {
            "endpoint-changed" => state.set_endpoint(event.text(0)),
            "method-path-changed" => state.method_path = event.text(0),
            "payload-encoding-changed" => state.payload_encoding = event.text(0),
            "payload-changed" => state.payload = event.text(0),
            "auth-type-changed" => state.auth_type = event.text(0),
            "auth-username-changed" => state.auth_username = event.text(0),
            "auth-secret-changed" => state.auth_secret = event.text(0),
            "tls-mode-changed" => state.set_tls_enabled(event.text(0).eq_ignore_ascii_case("enabled")),
            "timeout-ms-changed" => state.timeout_ms = event.text(0),
            "operation-changed" => state.set_operation_index(event.index()),
            "add-metadata" => { state.add_metadata(&event.text(0)); }
            "update-metadata-key" | "update-metadata-value" | "remove-metadata" => event.edit_pairs(&mut state.metadata),
            _ => {}
        }
    }
    let properties = json!({
        "endpoint": state.endpoint,
        "method-path": state.method_path,
        "payload-encoding": state.payload_encoding,
        "payload": state.payload,
        "auth-type": state.auth_type,
        "auth-username": state.auth_username,
        "auth-secret": state.auth_secret,
        "tls-mode": if state.tls_enabled { "Enabled" } else { "Disabled" },
        "timeout-ms": state.timeout_ms,
        "operation-index": state.operation_index(),
        "metadata": editor_rows(&state.metadata),
        "has-authorization-metadata": state.has_authorization_metadata(),
        "has-user-agent-metadata": state.has_user_agent_metadata(),
    });
    EditorState::new(state.to_plugin_request(), state, properties)
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct GrpcTabState {
    pub operation_id: String,
    pub endpoint: String,
    #[serde(default)]
    pub tls_enabled: bool,
    pub method_path: String,
    pub metadata: Vec<(String, String)>,
    pub payload_encoding: String,
    pub payload: String,
    pub auth_type: String,
    pub auth_username: String,
    pub auth_secret: String,
    pub timeout_ms: String,
}

impl Default for GrpcTabState {
    fn default() -> Self {
        Self {
            operation_id: "unary".into(),
            endpoint: String::new(),
            tls_enabled: false,
            method_path: String::new(),
            metadata: Vec::new(),
            payload_encoding: "Base64 Protobuf Bytes".into(),
            payload: String::new(),
            auth_type: "None".into(),
            auth_username: String::new(),
            auth_secret: String::new(),
            timeout_ms: "30000".into(),
        }
    }
}

impl GrpcTabState {
    pub fn from_plugin_request(request: &PluginRequest) -> Self {
        let text = |map: &ValueMap, key: &str| {
            map.get(key)
                .and_then(FieldValue::as_str)
                .unwrap_or_default()
                .to_string()
        };
        let pairs = |map: &ValueMap, key: &str| {
            map.get(key)
                .and_then(FieldValue::as_key_values)
                .map(ToOwned::to_owned)
                .unwrap_or_default()
        };

        let operation_id = if request.operation_id == "stream" {
            "stream".into()
        } else {
            "unary".into()
        };
        let endpoint = {
            let from_params = text(&request.params, "endpoint");
            if from_params.is_empty() {
                text(&request.connection, "endpoint")
            } else {
                from_params
            }
        };
        let encoding = text(&request.params, "payload_encoding");
        let (payload_encoding, payload) = match request.params.get("payload") {
            Some(FieldValue::Bytes(bytes)) => ("Base64 Protobuf Bytes", STANDARD.encode(bytes)),
            _ if encoding.eq_ignore_ascii_case("utf8") => {
                ("UTF-8", text(&request.params, "payload"))
            }
            _ => ("Base64 Protobuf Bytes", text(&request.params, "payload")),
        };
        let auth_type = match text(&request.connection, "auth_type")
            .to_ascii_lowercase()
            .as_str()
        {
            "basic" => "Basic",
            "bearer" => "Bearer",
            "api_key" | "api key" => "API Key",
            _ => "None",
        }
        .into();

        let tls_enabled = request
            .connection
            .get("tls_enabled")
            .and_then(FieldValue::as_bool)
            .unwrap_or_else(|| crate::request::infer_tls_from_endpoint(&endpoint));

        Self {
            operation_id,
            endpoint,
            tls_enabled,
            method_path: text(&request.params, "path"),
            metadata: pairs(&request.params, "metadata"),
            payload_encoding: payload_encoding.into(),
            payload,
            auth_type,
            auth_username: text(&request.connection, "auth_username"),
            auth_secret: text(&request.connection, "auth_secret"),
            timeout_ms: request
                .connection
                .get("timeout_ms")
                .and_then(FieldValue::as_u64)
                .map(|ms| ms.to_string())
                .unwrap_or_else(|| "30000".into()),
        }
    }

    pub fn to_plugin_request(&self) -> PluginRequest {
        let mut request = PluginRequest::new(self.operation_id.clone());
        request
            .connection
            .insert("endpoint".into(), FieldValue::Text(self.endpoint.clone()));
        request
            .connection
            .insert("tls_enabled".into(), FieldValue::Boolean(self.tls_enabled));
        request.connection.insert(
            "auth_type".into(),
            FieldValue::Text(
                match self.auth_type.as_str() {
                    "Basic" => "basic",
                    "Bearer" => "bearer",
                    "API Key" => "api_key",
                    _ => "none",
                }
                .into(),
            ),
        );
        request.connection.insert(
            "auth_username".into(),
            FieldValue::Text(self.auth_username.clone()),
        );
        request.connection.insert(
            "auth_secret".into(),
            FieldValue::Text(self.auth_secret.clone()),
        );
        if let Ok(ms) = self.timeout_ms.trim().parse::<u64>() {
            request
                .connection
                .insert("timeout_ms".into(), FieldValue::Number(ms as f64));
        }

        request
            .params
            .insert("path".into(), FieldValue::Text(self.method_path.clone()));
        request.params.insert(
            "metadata".into(),
            FieldValue::KeyValues(self.metadata.clone()),
        );
        let encoding = if self.payload_encoding.eq_ignore_ascii_case("UTF-8")
            || self.payload_encoding.eq_ignore_ascii_case("utf8")
        {
            "utf8"
        } else {
            "base64"
        };
        request
            .params
            .insert("payload_encoding".into(), FieldValue::Text(encoding.into()));
        request
            .params
            .insert("payload".into(), FieldValue::Text(self.payload.clone()));
        request
    }

    pub fn operation_index(&self) -> usize {
        if self.operation_id == "stream" { 1 } else { 0 }
    }

    pub fn set_endpoint(&mut self, endpoint: String) {
        let trimmed = endpoint.trim();
        if let Some((scheme, _)) = trimmed.split_once("://") {
            if scheme.eq_ignore_ascii_case("https") || scheme.eq_ignore_ascii_case("grpcs") {
                self.tls_enabled = true;
            } else if scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("grpc") {
                self.tls_enabled = false;
            }
        }
        self.endpoint = endpoint;
    }

    pub fn set_tls_enabled(&mut self, enabled: bool) {
        self.tls_enabled = enabled;
        let trimmed = self.endpoint.trim();
        if let Some((scheme, rest)) = trimmed.split_once("://") {
            if scheme.eq_ignore_ascii_case("http")
                || scheme.eq_ignore_ascii_case("https")
                || scheme.eq_ignore_ascii_case("grpc")
                || scheme.eq_ignore_ascii_case("grpcs")
            {
                let next_scheme = if enabled { "https" } else { "http" };
                self.endpoint = format!("{next_scheme}://{rest}");
            }
        }
    }

    pub fn set_operation_index(&mut self, index: usize) {
        self.operation_id = if index == 1 {
            "stream".into()
        } else {
            "unary".into()
        };
    }

    pub fn operation_kind(&self) -> OperationKind {
        if self.operation_id == "stream" {
            OperationKind::Stream
        } else {
            OperationKind::RequestResponse
        }
    }

    /// Adds a metadata header unless it is a singleton header already present.
    pub fn add_metadata(&mut self, preset: &str) -> bool {
        let singleton = matches!(
            preset.trim().to_ascii_lowercase().as_str(),
            "authorization" | "user-agent"
        );
        if singleton
            && self
                .metadata
                .iter()
                .any(|(key, _)| key.eq_ignore_ascii_case(preset))
        {
            return false;
        }
        self.metadata.push((preset.to_string(), String::new()));
        true
    }

    pub fn has_authorization_metadata(&self) -> bool {
        self.metadata
            .iter()
            .any(|(key, _)| key.eq_ignore_ascii_case("authorization"))
    }

    pub fn has_user_agent_metadata(&self) -> bool {
        self.metadata
            .iter()
            .any(|(key, _)| key.eq_ignore_ascii_case("user-agent"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restores_binary_payload_as_base64() {
        let bytes = vec![0, 0x80, 0xff];
        let mut original = PluginRequest::new("unary");
        original
            .params
            .insert("payload".into(), FieldValue::Bytes(bytes.clone()));
        original
            .params
            .insert("payload_encoding".into(), FieldValue::Text("utf8".into()));

        let saved = GrpcTabState::from_plugin_request(&original).to_plugin_request();
        assert_eq!(saved.params["payload_encoding"].as_str(), Some("base64"));
        assert_eq!(
            STANDARD
                .decode(saved.params["payload"].as_str().unwrap())
                .unwrap(),
            bytes
        );
    }

    #[test]
    fn grpc_tab_state_round_trips_unary_and_stream_requests() {
        let mut state = GrpcTabState {
            operation_id: "unary".into(),
            endpoint: "http://127.0.0.1:50051".into(),
            tls_enabled: false,
            method_path: "/helloworld.Greeter/SayHello".into(),
            metadata: vec![("x-trace".into(), "abc".into())],
            payload_encoding: "UTF-8".into(),
            payload: "hello".into(),
            auth_type: "API Key".into(),
            auth_username: "x-api-key".into(),
            auth_secret: "secret".into(),
            timeout_ms: "15000".into(),
        };

        assert_eq!(state.operation_kind(), OperationKind::RequestResponse);
        let req = state.to_plugin_request();
        let restored = GrpcTabState::from_plugin_request(&req);
        assert_eq!(restored.endpoint, "http://127.0.0.1:50051");
        assert!(!restored.tls_enabled);

        state.set_endpoint("grpc.postman-echo.com:443".into());
        assert!(!state.tls_enabled);
        state.set_tls_enabled(true);
        assert!(state.tls_enabled);
        let tls_req = state.to_plugin_request();
        let tls_restored = GrpcTabState::from_plugin_request(&tls_req);
        assert!(tls_restored.tls_enabled);
        state.set_endpoint("https://grpc.example.com:443".into());
        assert!(state.tls_enabled);
        state.set_tls_enabled(false);
        assert!(!state.tls_enabled);
        assert_eq!(state.endpoint, "http://grpc.example.com:443");
        assert_eq!(restored.method_path, "/helloworld.Greeter/SayHello");
        assert_eq!(restored.metadata, vec![("x-trace".into(), "abc".into())]);
        assert_eq!(restored.payload_encoding, "UTF-8");
        assert_eq!(restored.payload, "hello");
        assert_eq!(restored.auth_type, "API Key");
        assert_eq!(restored.auth_username, "x-api-key");
        assert_eq!(restored.auth_secret, "secret");
        assert_eq!(restored.timeout_ms, "15000");

        state.set_operation_index(1);
        assert_eq!(state.operation_kind(), OperationKind::Stream);
        assert_eq!(state.to_plugin_request().operation_id, "stream");
    }

    #[test]
    fn singleton_metadata_presets_are_not_duplicated() {
        let mut state = GrpcTabState::default();
        assert!(state.add_metadata("authorization"));
        assert!(!state.add_metadata("Authorization"));
        assert!(state.add_metadata("cache-control"));
        assert!(state.add_metadata("cache-control"));
        assert_eq!(state.metadata.len(), 3);
    }

    #[test]
    fn ui_definition_exports_grpc_view() {
        let def = ui_definition();
        assert_eq!(def.plugin_id, "sipa.grpc");
        assert_eq!(def.component_name(), "GrpcPluginView");
        assert!(
            def.slint_source()
                .contains("export component GrpcPluginView")
        );
    }
}
