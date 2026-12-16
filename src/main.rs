use sipa_plugin_grpc::GrpcPlugin;

#[tokio::main]
async fn main() -> Result<(), sipa_plugin_sdk::PluginError> {
    sipa_plugin_sdk::serve_stdio(GrpcPlugin::new()).await
}
