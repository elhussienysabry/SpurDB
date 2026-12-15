// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! OTLP/gRPC `TraceService/Export`: same limits, conversion and durable ack as HTTP.
//! There is no authentication; an `authorization` metadata entry is ignored.

use crate::common::telemetry;
use crate::writer::endpoint::{admit, AppState};
use crate::writer::endpoint::{check_rate_limit, submit_spans, WriteError};
use opentelemetry_proto::tonic::collector::trace::v1::trace_service_server::{
    TraceService, TraceServiceServer,
};
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use prost::Message;
use std::time::Instant;
use tonic::transport::server::TcpIncoming;
use tonic::transport::Server;
use tonic::{Code, Request, Response, Status};

pub struct ExportHandler {
    state: AppState,
}

impl ExportHandler {
    pub fn new(state: AppState) -> Self {
        Self { state }
    }
}

#[tonic::async_trait]
impl TraceService for ExportHandler {
    async fn export(
        &self,
        request: Request<ExportTraceServiceRequest>,
    ) -> Result<Response<ExportTraceServiceResponse>, Status> {
        let started = Instant::now();
        match self.export_inner(request).await {
            Ok(()) => {
                telemetry::record_request(
                    started.elapsed().as_secs_f64(),
                    telemetry::Outcome::Accepted,
                );
                Ok(Response::new(ExportTraceServiceResponse::default()))
            }
            Err(error) => {
                telemetry::record_request(started.elapsed().as_secs_f64(), error.outcome());
                Err(status(error))
            }
        }
    }
}

impl ExportHandler {
    async fn export_inner(
        &self,
        request: Request<ExportTraceServiceRequest>,
    ) -> Result<(), WriteError> {
        check_rate_limit(&self.state)?;
        let message = request.into_inner();
        let bytes = message.encoded_len();
        let _admitted = admit(&self.state, bytes)?;
        let spans = crate::writer::decoder::convert_export(message).map_err(|e| {
            tracing::warn!(error = %e, "rejected: undecodable gRPC batch");
            WriteError::Malformed(e.to_string())
        })?;
        submit_spans(&self.state, spans, bytes).await
    }
}

/// gRPC codes, not HTTP: a temporary sink failure is UNAVAILABLE so OTLP retries it.
fn status(error: WriteError) -> Status {
    match error {
        WriteError::RateLimited {
            retry_after_secs, ..
        } => retryable(
            Code::ResourceExhausted,
            format!("rate limit exceeded; retry after {retry_after_secs}s"),
            retry_after_secs,
        ),
        WriteError::PayloadTooLarge { limit } => Status::resource_exhausted(format!(
            "message exceeds the {limit}-byte limit; lower the batch size"
        )),
        WriteError::Overloaded { in_flight } => retryable(
            Code::Unavailable,
            format!("overloaded: {in_flight} bytes already in flight; retry"),
            1,
        ),
        WriteError::Malformed(message) => Status::invalid_argument(message),
        WriteError::UnsupportedMediaType(content_type) => {
            Status::invalid_argument(format!("expected protobuf, got {content_type}"))
        }
        WriteError::BodyAborted(message) => retryable(Code::Unavailable, message, 1),
        // A durable ack failed, so a retry may succeed; never report success.
        WriteError::Internal(message) => retryable(Code::Unavailable, message, 1),
    }
}

/// `google.rpc.Status` + `RetryInfo`, which OTLP exporters read to back off.
fn retryable(code: Code, message: String, retry_after_secs: u64) -> Status {
    let retry = RetryInfo {
        retry_delay: Some(prost_types::Duration {
            seconds: retry_after_secs as i64,
            nanos: 0,
        }),
    };
    let status = RpcStatus {
        code: code as i32,
        message: message.clone(),
        details: vec![prost_types::Any {
            type_url: "type.googleapis.com/google.rpc.RetryInfo".to_string(),
            value: retry.encode_to_vec(),
        }],
    };
    Status::with_details(code, message, status.encode_to_vec().into())
}

#[derive(Clone, PartialEq, prost::Message)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
    #[prost(message, repeated, tag = "3")]
    details: Vec<prost_types::Any>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct RetryInfo {
    #[prost(message, optional, tag = "1")]
    retry_delay: Option<prost_types::Duration>,
}

/// Serves until `shutdown` resolves; the listener is already bound by the caller.
pub async fn serve<F>(
    incoming: TcpIncoming,
    state: AppState,
    shutdown: F,
) -> Result<(), tonic::transport::Error>
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    // The same byte limit as HTTP, applied to the decompressed message.
    let limit = state.max_body_bytes.unwrap_or(usize::MAX);
    let service = TraceServiceServer::new(ExportHandler::new(state))
        .accept_compressed(tonic::codec::CompressionEncoding::Gzip)
        .max_decoding_message_size(limit);
    Server::builder()
        .add_service(service)
        .serve_with_incoming_shutdown(incoming, shutdown)
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_rate_limit_carries_a_decodable_retry_hint() {
        let status = status(WriteError::RateLimited {
            retry_after_secs: 7,
            limit: 10,
        });
        assert_eq!(status.code(), Code::ResourceExhausted);
        let rpc = RpcStatus::decode(status.details()).unwrap();
        let any = rpc.details.first().expect("RetryInfo must be attached");
        assert_eq!(any.type_url, "type.googleapis.com/google.rpc.RetryInfo");
        let info = RetryInfo::decode(any.value.as_slice()).unwrap();
        assert_eq!(info.retry_delay.unwrap().seconds, 7);
    }

    #[test]
    fn standard_codes_match_the_failure_kind() {
        for (error, code) in [
            (
                WriteError::Malformed("bad id".into()),
                Code::InvalidArgument,
            ),
            (
                WriteError::PayloadTooLarge { limit: 1 },
                Code::ResourceExhausted,
            ),
            (
                WriteError::Internal("commit failed".into()),
                Code::Unavailable,
            ),
            (WriteError::Overloaded { in_flight: 9 }, Code::Unavailable),
        ] {
            assert_eq!(status(error).code(), code);
        }
    }
}
