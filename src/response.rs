use std::time::Duration;

use tonic::Code;

/// Response from a unary gRPC call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrpcResponse {
    pub code: Code,
    pub metadata: Vec<(String, String)>,
    pub payload: Vec<u8>,
    pub size_bytes: usize,
    pub elapsed: Duration,
}

impl GrpcResponse {
    pub fn is_ok(&self) -> bool {
        self.code == Code::Ok
    }
}
