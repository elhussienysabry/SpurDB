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
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Instant;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tonic::body::Body;
use tonic::codegen::http;
use tonic::codegen::Service;
use tonic::server::NamedService;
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
        mut request: Request<ExportTraceServiceRequest>,
    ) -> Result<(), WriteError> {
        // Tonic has already decoded the message; release the decode slot before acking.
        request
            .extensions_mut()
            .remove::<Arc<OwnedSemaphorePermit>>();
        let message = request.into_inner();
        check_rate_limit(&self.state)?;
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

/// Tonic decodes a message before the handler checks rate limits or admission,
/// so bound the memory held by concurrent decompressions and protobuf decodes.
const MAX_CONCURRENT_DECODES: usize = 16;

#[derive(Clone)]
struct DecodeGuard<S> {
    inner: S,
    permits: Arc<Semaphore>,
}

impl<S> DecodeGuard<S> {
    fn new(inner: S, limit: usize) -> Self {
        Self {
            inner,
            permits: Arc::new(Semaphore::new(limit)),
        }
    }
}

impl<S: NamedService> NamedService for DecodeGuard<S> {
    const NAME: &'static str = S::NAME;
}

impl<S> Service<http::Request<Body>> for DecodeGuard<S>
where
    S: Service<
            http::Request<Body>,
            Response = http::Response<Body>,
            Error = std::convert::Infallible,
        > + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
{
    type Response = http::Response<Body>;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: http::Request<Body>) -> Self::Future {
        let permits = self.permits.clone();
        let clone = self.inner.clone();
        let mut inner = std::mem::replace(&mut self.inner, clone);
        Box::pin(async move {
            let permit = permits
                .acquire_owned()
                .await
                .expect("decode semaphore is never closed");
            request.extensions_mut().insert(Arc::new(permit));
            let mut response = match inner.call(request).await {
                Ok(response) => response,
                Err(never) => match never {},
            };
            // Tonic reports an uncompressed message over the decoding limit as
            // OUT_OF_RANGE, which OTLP exporters retry. Both size limits are
            // permanent, so answer both as RESOURCE_EXHAUSTED without details.
            if response
                .headers()
                .get(Status::GRPC_STATUS)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<i32>().ok())
                == Some(Code::OutOfRange as i32)
            {
                response.headers_mut().insert(
                    Status::GRPC_STATUS,
                    http::HeaderValue::from_str(&(Code::ResourceExhausted as i32).to_string())
                        .expect("a gRPC code is a valid header value"),
                );
            }
            Ok(response)
        })
    }
}

/// Serves until `shutdown` resolves; the listener is already bound by the caller.
pub async fn serve<F>(
    incoming: TcpIncoming,
    state: AppState,
    shutdown: F,
) -> Result<(), tonic::transport::Error>
where
    F: Future<Output = ()> + Send + 'static,
{
    serve_with_permits(incoming, state, MAX_CONCURRENT_DECODES, shutdown).await
}

#[cfg(any(test, feature = "test-util"))]
pub async fn serve_with_decode_limit<F>(
    incoming: TcpIncoming,
    state: AppState,
    limit: usize,
    shutdown: F,
) -> Result<(), tonic::transport::Error>
where
    F: Future<Output = ()> + Send + 'static,
{
    serve_with_permits(incoming, state, limit, shutdown).await
}

async fn serve_with_permits<F>(
    incoming: TcpIncoming,
    state: AppState,
    decode_limit: usize,
    shutdown: F,
) -> Result<(), tonic::transport::Error>
where
    F: Future<Output = ()> + Send + 'static,
{
    // The same byte limit as HTTP, applied to the decompressed message.
    let body_limit = state.max_body_bytes.unwrap_or(usize::MAX);
    let service = TraceServiceServer::new(ExportHandler::new(state))
        .accept_compressed(tonic::codec::CompressionEncoding::Gzip)
        .max_decoding_message_size(body_limit);
    Server::builder()
        .add_service(DecodeGuard::new(service, decode_limit))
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

    #[derive(Clone, Default)]
    struct BlockingService {
        calls: Arc<std::sync::atomic::AtomicUsize>,
        first_entered: Arc<tokio::sync::Notify>,
        second_entered: Arc<tokio::sync::Notify>,
        release_first: Arc<tokio::sync::Notify>,
    }

    impl Service<http::Request<Body>> for BlockingService {
        type Response = http::Response<Body>;
        type Error = std::convert::Infallible;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: http::Request<Body>) -> Self::Future {
            let first = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0;
            let first_entered = self.first_entered.clone();
            let second_entered = self.second_entered.clone();
            let release_first = self.release_first.clone();
            Box::pin(async move {
                assert!(
                    request
                        .extensions()
                        .get::<Arc<OwnedSemaphorePermit>>()
                        .is_some(),
                    "the guard must attach its decode permit"
                );
                if first {
                    first_entered.notify_one();
                    release_first.notified().await;
                } else {
                    second_entered.notify_one();
                }
                drop(request);
                Ok(http::Response::new(Body::empty()))
            })
        }
    }

    #[tokio::test]
    async fn the_decode_guard_holds_a_permit_until_the_decode_finishes() {
        let probe = BlockingService::default();
        let guard = DecodeGuard::new(probe.clone(), 1);
        let mut first_service = guard.clone();
        let mut second_service = guard;
        let first = tokio::spawn(async move {
            first_service
                .call(http::Request::builder().body(Body::empty()).unwrap())
                .await
        });
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            probe.first_entered.notified(),
        )
        .await
        .expect("the first request did not start decoding");
        let second = tokio::spawn(async move {
            second_service
                .call(http::Request::builder().body(Body::empty()).unwrap())
                .await
        });
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(200),
                probe.second_entered.notified(),
            )
            .await
            .is_err(),
            "a second decode entered while the only permit was held"
        );
        probe.release_first.notify_one();
        first.await.unwrap().unwrap();
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            probe.second_entered.notified(),
        )
        .await
        .expect("the second decode did not proceed after the first released its permit");
        second.await.unwrap().unwrap();
    }

    #[derive(Clone)]
    struct OutOfRange;

    impl Service<http::Request<Body>> for OutOfRange {
        type Response = http::Response<Body>;
        type Error = std::convert::Infallible;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _request: http::Request<Body>) -> Self::Future {
            Box::pin(async { Ok(Status::out_of_range("message too large").into_http::<Body>()) })
        }
    }

    #[tokio::test]
    async fn the_decode_guard_maps_out_of_range_to_resource_exhausted_without_details() {
        let mut guard = DecodeGuard::new(OutOfRange, 1);
        let response = guard
            .call(http::Request::builder().body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(
            response
                .headers()
                .get(Status::GRPC_STATUS)
                .and_then(|value| value.to_str().ok()),
            Some((Code::ResourceExhausted as i32).to_string().as_str())
        );
        assert!(response
            .headers()
            .get(Status::GRPC_STATUS_DETAILS)
            .is_none());
    }
}
