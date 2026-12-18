// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! `POST /v1/traces`: decode, convert, submit, and ack once the flush lands.
//! There is no authentication; an `Authorization` header is ignored.

use crate::writer::decoder::{decode, DecodeError, Encoding};
use crate::writer::otlp::Span;
use crate::writer::rate_limiter::{Decision, RateLimiter};
use crate::writer::workers::Workers;
use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceResponse;
use prost::Message;
use std::sync::Arc;
use std::time::Instant;

static ABLATE: std::sync::LazyLock<crate::writer::diagnostics::ablate::Ablate> =
    std::sync::LazyLock::new(|| {
        crate::writer::diagnostics::ablate::Ablate::from_env()
            .unwrap_or(crate::writer::diagnostics::ablate::Ablate::Off)
    });

/// Panics on a bad spec: a run that injected nothing would look like proof.
pub static FAULT: std::sync::LazyLock<crate::writer::diagnostics::fault::Faults> =
    std::sync::LazyLock::new(|| {
        crate::writer::diagnostics::fault::Faults::from_env().unwrap_or_else(|e| panic!("{e}"))
    });

use crate::common::telemetry::{self, Outcome, StageTimer};

pub struct AppState {
    pub writer: Workers,
    pub max_body_bytes: Option<usize>,

    pub metrics: Option<metrics_exporter_prometheus::PrometheusHandle>,
    pub rate_limiter: Arc<RateLimiter>,
    pub admission: Option<Arc<Admission>>,
}

/// Bounds request bytes in flight. Shedding beats queueing: the client retries either way.
#[derive(Debug)]
pub struct Admission {
    in_flight: std::sync::atomic::AtomicUsize,
    max_bytes: usize,
}

pub struct AdmissionGuard {
    admission: Arc<Admission>,
    bytes: usize,
}

impl Drop for AdmissionGuard {
    fn drop(&mut self) {
        self.admission
            .in_flight
            .fetch_sub(self.bytes, std::sync::atomic::Ordering::Release);
    }
}

impl Admission {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            in_flight: std::sync::atomic::AtomicUsize::new(0),
            max_bytes,
        }
    }

    /// A single over-budget request is admitted when idle; `max_body_bytes` bounds it unless off.
    pub fn admit(self: &Arc<Self>, bytes: usize) -> Result<AdmissionGuard, usize> {
        use std::sync::atomic::Ordering;
        let mut current = self.in_flight.load(Ordering::Acquire);
        loop {
            let next = current + bytes;
            if next > self.max_bytes && current > 0 {
                return Err(current);
            }
            match self.in_flight.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Ok(AdmissionGuard {
                        admission: Arc::clone(self),
                        bytes,
                    })
                }
                Err(actual) => current = actual,
            }
        }
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn in_flight_bytes(&self) -> usize {
        self.in_flight.load(std::sync::atomic::Ordering::Acquire)
    }
}

impl Clone for AppState {
    fn clone(&self) -> Self {
        Self {
            writer: self.writer.clone(),
            max_body_bytes: self.max_body_bytes,

            metrics: self.metrics.clone(),
            rate_limiter: self.rate_limiter.clone(),
            admission: self.admission.clone(),
        }
    }
}

/// Drops a client that goes silent mid-body. Per frame, since the handler waits on a flush,
/// so a slow drip is not caught; a total request limit belongs at the ingress.
pub fn body_idle_timeout() -> tower_http::timeout::RequestBodyTimeoutLayer {
    tower_http::timeout::RequestBodyTimeoutLayer::new(std::time::Duration::from_secs(30))
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/v1/traces", post(write_traces))
        .route("/v1/metrics", post(unsupported_signal))
        .route("/v1/logs", post(unsupported_signal))
        .route("/v1development/profiles", post(unsupported_signal))
        .route("/v1/profiles", post(unsupported_signal))
        .route("/health", get(|| async { StatusCode::OK }))
        .route("/metrics", get(render_metrics))
        .route("/debug/pprof", get(pprof_flamegraph))
        .with_state(state)
        .layer(tower_http::decompression::RequestDecompressionLayer::new().gzip(true))
        // The handler caps inflated bytes itself; axum's 2 MiB cap would override it.
        .layer(axum::extract::DefaultBodyLimit::disable())
        .layer(body_idle_timeout())
        .layer(axum::middleware::from_fn(stamp_arrival))
        .layer(axum::middleware::from_fn(otlp_errors))
}

// google.rpc.Status without optional structured details.
#[derive(Clone, PartialEq, prost::Message)]
struct ErrorStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
}

async fn otlp_errors(req: axum::extract::Request, next: axum::middleware::Next) -> Response {
    let otlp =
        req.uri().path().starts_with("/v1/") || req.uri().path() == "/v1development/profiles";
    let encoding = req
        .headers()
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|ct| Encoding::from_content_type(ct).ok())
        .unwrap_or(Encoding::Protobuf);
    let response = next.run(req).await;
    if !otlp || (!response.status().is_client_error() && !response.status().is_server_error()) {
        return response;
    }
    let (mut parts, body) = response.into_parts();
    let code = match parts.status {
        StatusCode::FORBIDDEN => 7,
        StatusCode::NOT_FOUND => 5,
        StatusCode::NOT_IMPLEMENTED | StatusCode::METHOD_NOT_ALLOWED => 12,
        StatusCode::TOO_MANY_REQUESTS | StatusCode::PAYLOAD_TOO_LARGE => 8,
        StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT => 4,
        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE => 14,
        status if status.is_client_error() => 3,
        _ => 13,
    };
    let message = axum::body::to_bytes(body, 64 * 1024)
        .await
        .ok()
        .filter(|bytes| !bytes.is_empty())
        .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
        .unwrap_or_else(|| {
            parts
                .status
                .canonical_reason()
                .unwrap_or("OTLP request failed")
                .to_string()
        });
    let message = telemetry::redact(&message).into_owned();
    let (content_type, body) = match encoding {
        Encoding::Protobuf => (
            "application/x-protobuf",
            ErrorStatus { code, message }.encode_to_vec(),
        ),
        Encoding::Json => (
            "application/json",
            serde_json::json!({"code":code,"message":message})
                .to_string()
                .into_bytes(),
        ),
    };
    parts.headers.remove(axum::http::header::CONTENT_LENGTH);
    parts.headers.remove(axum::http::header::CONTENT_ENCODING);
    parts.headers.insert(
        axum::http::header::CONTENT_TYPE,
        axum::http::HeaderValue::from_static(content_type),
    );
    Response::from_parts(parts, Body::from(body))
}

async fn unsupported_signal() -> Response {
    (
        StatusCode::NOT_IMPLEMENTED,
        "only OTLP traces are supported",
    )
        .into_response()
}

#[derive(Debug)]
pub(crate) enum WriteError {
    /// Carries `Retry-After` so an exporter backs off instead of hot-retrying.
    RateLimited {
        retry_after_secs: u64,
        limit: u32,
    },
    UnsupportedMediaType(String),
    PayloadTooLarge {
        limit: usize,
    },
    Overloaded {
        in_flight: usize,
    },
    Malformed(String),
    /// The body stream failed mid-read; not the client's payload, so retryable.
    BodyAborted(String),
    Internal(String),
}

impl WriteError {
    pub(crate) fn outcome(&self) -> Outcome {
        match self {
            WriteError::RateLimited { .. } => Outcome::RateLimited,
            WriteError::UnsupportedMediaType(_) => Outcome::UnsupportedMediaType,
            WriteError::PayloadTooLarge { .. } => Outcome::TooLarge,
            WriteError::Overloaded { .. } => Outcome::Overloaded,
            WriteError::Malformed(_) => Outcome::Malformed,
            WriteError::BodyAborted(_) => Outcome::Aborted,
            WriteError::Internal(_) => Outcome::SinkError,
        }
    }
}

impl IntoResponse for WriteError {
    fn into_response(self) -> Response {
        if let WriteError::RateLimited {
            retry_after_secs,
            limit,
        } = self
        {
            return (
                StatusCode::TOO_MANY_REQUESTS,
                [
                    ("retry-after", retry_after_secs.to_string()),
                    ("x-ratelimit-limit", limit.to_string()),
                    ("x-ratelimit-remaining", "0".to_string()),
                    ("x-ratelimit-reset", retry_after_secs.to_string()),
                ],
                format!("rate limit exceeded; retry after {retry_after_secs}s"),
            )
                .into_response();
        }

        let (status, message) = match self {
            WriteError::UnsupportedMediaType(ct) => (
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                format!("expected application/json or application/x-protobuf, got {ct}"),
            ),
            WriteError::PayloadTooLarge { limit } => (
                StatusCode::PAYLOAD_TOO_LARGE,
                format!("body exceeds the {limit}-byte limit"),
            ),
            WriteError::Overloaded { in_flight } => (
                StatusCode::SERVICE_UNAVAILABLE,
                format!("overloaded: {in_flight} bytes already in flight; retry"),
            ),
            WriteError::Malformed(m) => (StatusCode::BAD_REQUEST, m),
            WriteError::BodyAborted(m) => (StatusCode::SERVICE_UNAVAILABLE, m),
            // 503, not 500: OTLP exporters retry a 5xx.
            WriteError::Internal(m) => (StatusCode::SERVICE_UNAVAILABLE, m),
            WriteError::RateLimited { .. } => unreachable!("handled above"),
        };
        (status, message).into_response()
    }
}

impl From<DecodeError> for WriteError {
    fn from(e: DecodeError) -> Self {
        match e {
            DecodeError::UnsupportedContentType(ct) => WriteError::UnsupportedMediaType(ct),
            other => WriteError::Malformed(other.to_string()),
        }
    }
}

async fn read_capped(body: Body, limit: usize) -> Result<Bytes, WriteError> {
    use futures::StreamExt;
    let mut stream = body.into_data_stream();
    let mut buf = bytes::BytesMut::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| {
            if is_corrupt_encoding(&e) {
                WriteError::Malformed(format!("decompressing body: {e}"))
            } else {
                WriteError::BodyAborted(format!("reading body: {e}"))
            }
        })?;
        let received = buf.len() + chunk.len();
        if received > limit {
            tracing::warn!(limit, received, "rejected: body too large");
            return Err(WriteError::PayloadTooLarge { limit });
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf.freeze())
}

/// Bad gzip surfaces as these; anything else is the transport, which a retry may fix.
fn is_corrupt_encoding(e: &axum::Error) -> bool {
    use std::io::ErrorKind::{InvalidData, UnexpectedEof};
    let mut next: Option<&(dyn std::error::Error + 'static)> = Some(e);
    while let Some(err) = next {
        if err.is::<flate2::DecompressError>() {
            return true;
        }
        // A hang-up mid-body is UnexpectedEof too, but from hyper, not the decoder.
        if err.is::<hyper::Error>() {
            return false;
        }
        next = match err.downcast_ref::<std::io::Error>() {
            Some(io) if matches!(io.kind(), InvalidData | UnexpectedEof) => return true,
            // io::Error::source skips its own payload; get_ref reaches it.
            Some(io) => io.get_ref().map(|r| r as _),
            None => err.source(),
        };
    }
    false
}

#[derive(Clone, Copy)]
struct Arrived(Instant);

async fn stamp_arrival(mut req: axum::extract::Request, next: axum::middleware::Next) -> Response {
    req.extensions_mut().insert(Arrived(Instant::now()));
    next.run(req).await
}

async fn write_traces(
    state: State<AppState>,
    arrived: Option<axum::Extension<Arrived>>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, WriteError> {
    let started = Instant::now();
    if let Some(axum::Extension(Arrived(t))) = arrived {
        telemetry::record_stage_wall("pre_handler", t.elapsed().as_secs_f64());
    }
    let result = handle_write_request(state, headers, body).await;
    let outcome = match &result {
        Ok(_) => Outcome::Accepted,
        Err(e) => e.outcome(),
    };
    telemetry::record_request(started.elapsed().as_secs_f64(), outcome);
    result.map(|encoding| match encoding {
        Encoding::Protobuf => (
            StatusCode::OK,
            [(axum::http::header::CONTENT_TYPE, "application/x-protobuf")],
            ExportTraceServiceResponse::default().encode_to_vec(),
        )
            .into_response(),
        Encoding::Json => axum::Json(serde_json::json!({})).into_response(),
    })
}

#[tracing::instrument(
    name = "write",
    skip_all,
    fields(
        encoding = tracing::field::Empty,
        spans = tracing::field::Empty,
        bytes = tracing::field::Empty,
        sdk = %sdk_hint(&headers),
    )
)]
async fn handle_write_request(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Body,
) -> Result<Encoding, WriteError> {
    let span = tracing::Span::current();
    check_rate_limit(&state)?;

    // Headers only, so before the body is buffered.
    let content_type = headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/x-protobuf");
    let encoding = Encoding::from_content_type(content_type)?;
    span.record("encoding", tracing::field::debug(encoding));

    // Capped as it inflates: a gzip bomb must not be buffered whole.
    let limit = state.max_body_bytes.unwrap_or(usize::MAX);
    // Refused before reading, so the client sees the 413, not a reset. Decompression
    // strips the header, so this is only ever the uncompressed size.
    let declared = headers
        .get(axum::http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok()?.parse::<usize>().ok());
    if let Some(received) = declared.filter(|&n| n > limit) {
        tracing::warn!(limit, received, "rejected: declared body too large");
        return Err(WriteError::PayloadTooLarge { limit });
    }
    let read_started = Instant::now();
    let body = read_capped(body, limit).await;
    // Failures too, or slow and aborted uploads drop out of the histogram.
    telemetry::record_stage_wall("read_body", read_started.elapsed().as_secs_f64());
    let body = body?;
    span.record("bytes", body.len());

    let _admitted = admit(&state, body.len())?;

    if ABLATE.skips(crate::writer::diagnostics::ablate::Ablate::Decode) {
        telemetry::record_accepted(0, body.len());
        return Ok(encoding);
    }

    let timer = StageTimer::start("decode");
    // Same error path as a malformed body, or the fault tests itself.
    let spans = if FAULT.hits(crate::writer::diagnostics::fault::Stage::Decode) {
        Err(crate::writer::decoder::DecodeError::Malformed(
            "injected decode fault (SPURDB_DEBUG_FAILURE_INJECTION)".into(),
        ))
    } else {
        decode(&body, encoding)
    }
    .map_err(|e| {
        let sdk = sdk_hint(&headers);
        tracing::warn!(error = %e, %sdk, "rejected: undecodable batch");
        WriteError::Malformed(format!("{e} (sdk: {sdk})"))
    })?;
    timer.finish();
    span.record("spans", spans.len());

    submit_spans(&state, spans, body.len()).await?;
    Ok(encoding)
}

/// Shared by HTTP and gRPC, so both transports shed on the same budget.
pub(crate) fn check_rate_limit(state: &AppState) -> Result<(), WriteError> {
    if let Decision::Deny {
        retry_after_secs, ..
    } = state.rate_limiter.check()
    {
        tracing::warn!(retry_after_secs, "rate limited");
        return Err(WriteError::RateLimited {
            retry_after_secs,
            limit: state.rate_limiter.config().burst as u32,
        });
    }
    Ok(())
}

/// Admission is process-wide, so gRPC cannot bypass the HTTP budget.
pub(crate) fn admit(state: &AppState, bytes: usize) -> Result<Option<AdmissionGuard>, WriteError> {
    match &state.admission {
        Some(a) => match a.admit(bytes) {
            Ok(guard) => Ok(Some(guard)),
            Err(in_flight) => {
                tracing::warn!(
                    size = bytes,
                    in_flight,
                    "rejected: too many bytes in flight"
                );
                Err(WriteError::Overloaded { in_flight })
            }
        },
        None => Ok(None),
    }
}

/// Stamps `written_at`, hands the spans to a worker and returns once that flush is durable.
pub(crate) async fn submit_spans(
    state: &AppState,
    spans: Vec<Span>,
    body_bytes: usize,
) -> Result<(), WriteError> {
    if spans.is_empty() {
        return Ok(());
    }

    // The version field for precombine; never from the client.
    let written_at_micros = now_micros();
    let timer = StageTimer::start("convert");
    if ABLATE.skips(crate::writer::diagnostics::ablate::Ablate::Convert) {
        telemetry::record_accepted(spans.len(), body_bytes);
        return Ok(());
    }

    let bytes_per_span = (body_bytes / spans.len().max(1)) as i64;
    timer.finish();

    let submit_started = Instant::now();
    let span_count = spans.len();
    let submitted = state
        .writer
        .write_spans(
            spans,
            crate::writer::workers::SpanWrite {
                written_at_micros,
                event_bytes: bytes_per_span,
                body_bytes,
            },
        )
        .await;
    telemetry::record_stage_wall("submit", submit_started.elapsed().as_secs_f64());
    submitted.map_err(|e| match e {
        crate::writer::sink::SinkError::Overloaded { buffered, limit } => {
            tracing::warn!(buffered, limit, "shed: buffer at ceiling");
            WriteError::Overloaded {
                in_flight: buffered,
            }
        }
        other => {
            tracing::error!(error = %other, spans = span_count, "sink failed");
            WriteError::Internal(telemetry::redact(&other.to_string()).into_owned())
        }
    })?;

    telemetry::record_accepted(span_count, body_bytes);
    tracing::debug!(spans = span_count, "accepted");
    Ok(())
}

async fn render_metrics(State(state): State<AppState>) -> Response {
    telemetry::record_process_cpu();
    telemetry::record_buffered_records(state.writer.buffered_records());
    match &state.metrics {
        Some(handle) => (
            StatusCode::OK,
            [(
                axum::http::header::CONTENT_TYPE,
                "text/plain; version=0.0.4",
            )],
            telemetry::render(handle),
        )
            .into_response(),
        None => (
            StatusCode::SERVICE_UNAVAILABLE,
            "metrics recorder is not installed",
        )
            .into_response(),
    }
}

fn sdk_hint(headers: &HeaderMap) -> String {
    headers
        .get(axum::http::header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("unknown")
        .to_string()
}

fn now_micros() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

#[cfg(feature = "profile")]
async fn pprof_flamegraph(
    axum::extract::Query(q): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> impl axum::response::IntoResponse {
    let secs: u64 = q
        .get("seconds")
        .and_then(|v| v.parse().ok())
        .unwrap_or(20)
        .min(120);
    let guard = match pprof::ProfilerGuardBuilder::default()
        .frequency(199)
        .blocklist(&["libc", "libgcc", "pthread", "vdso"])
        .build()
    {
        Ok(g) => g,
        Err(e) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, format!("profiler: {e}")).into_response()
        }
    };
    tokio::time::sleep(std::time::Duration::from_secs(secs)).await;
    let report = match guard.report().build() {
        Ok(r) => r,
        Err(e) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, format!("report: {e}")).into_response()
        }
    };
    // SIGPROF can silently collect nothing, and a blank SVG reads as an idle CPU.
    if report.data.is_empty() {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!(
                "profiler collected 0 frames over {secs}s -- SIGPROF sampling is not working here"
            ),
        )
            .into_response();
    }
    let frames = report.data.len();
    let mut svg = Vec::new();
    if let Err(e) = report.flamegraph(&mut svg) {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("flamegraph: {e}"),
        )
            .into_response();
    }
    (
        StatusCode::OK,
        [
            (axum::http::header::CONTENT_TYPE, "image/svg+xml"),
            (
                axum::http::header::HeaderName::from_static("x-pprof-frames"),
                axum::http::HeaderValue::from_str(&frames.to_string())
                    .unwrap()
                    .to_str()
                    .unwrap(),
            ),
        ],
        svg,
    )
        .into_response()
}

#[cfg(not(feature = "profile"))]
async fn pprof_flamegraph() -> impl axum::response::IntoResponse {
    (
        StatusCode::NOT_IMPLEMENTED,
        "built without --features profile",
    )
}

#[cfg(test)]
mod admission_tests {
    use super::Admission;
    use std::sync::Arc;

    #[test]
    fn bytes_beyond_the_budget_are_refused() {
        let a = Arc::new(Admission::new(1000));
        let g1 = a.admit(600).expect("first fits");
        assert_eq!(a.in_flight_bytes(), 600);

        assert!(a.admit(500).is_err(), "must not exceed the budget");

        drop(g1);
        assert_eq!(a.in_flight_bytes(), 0);
        assert!(a.admit(500).is_ok(), "room after release");
    }

    #[test]
    fn an_oversized_lone_request_is_admitted_to_fail_properly() {
        let a = Arc::new(Admission::new(1000));
        assert!(
            a.admit(5000).is_ok(),
            "an oversized body must reach the size check, not deadlock"
        );
    }

    #[test]
    fn a_panicking_request_still_releases_its_bytes() {
        let a = Arc::new(Admission::new(1000));
        let a2 = Arc::clone(&a);
        let _ = std::panic::catch_unwind(move || {
            let _g = a2.admit(800).expect("fits");
            panic!("request failed mid-flight");
        });
        assert_eq!(a.in_flight_bytes(), 0, "bytes must not leak on panic");
    }
}
