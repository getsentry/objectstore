//! Extension traits for `reqwest` requests and responses.
//!
//! Provides [`SendTraced`], which sends a request inside a tracing span, and
//! [`ResponseExt`], which replaces [`reqwest::Response::error_for_status`] with a
//! version that reads the response body on 4xx/5xx errors and parses the
//! structured error code and message from it (JSON for GCS JSON API, XML for GCS
//! XML API and S3).
//!
//! Also provides [`reqwest_client`], which builds the HTTP client shared by
//! HTTP-based backends.

use std::borrow::Cow;
use std::error::Error as StdError;
use std::fmt;
use std::time::Duration;

use reqwest::{Response, StatusCode, header};
use serde::Deserialize;
use tracing::Instrument;

use crate::error::{Error, ErrorKind, Result};
use crate::stream;

/// Classifies a backend HTTP error status into a semantic [`ErrorKind`].
fn status_to_kind(status: StatusCode) -> ErrorKind {
    match status {
        StatusCode::TOO_MANY_REQUESTS => ErrorKind::BackendRateLimited,
        StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT => ErrorKind::BackendTimeout,
        StatusCode::INTERNAL_SERVER_ERROR
        | StatusCode::BAD_GATEWAY
        | StatusCode::SERVICE_UNAVAILABLE => ErrorKind::BackendUnavailable,
        _ => ErrorKind::BackendFailure,
    }
}

/// Extension trait that sends a request inside a tracing span.
pub trait SendTraced {
    /// Sends the request, wrapping it in a span that covers the full request
    /// duration and records the response status code.
    async fn send_traced(self) -> reqwest::Result<reqwest::Response>;
}

impl SendTraced for reqwest::RequestBuilder {
    async fn send_traced(self) -> reqwest::Result<reqwest::Response> {
        let (client, request) = self.build_split();
        let request = request?;
        let span = tracing::debug_span!(
            "http.request",
            method = %request.method(),
            url = %request.url(),
            http.status_code = tracing::field::Empty,
        );
        let send_future = async {
            let response = client.execute(request).await;
            if let Ok(response) = &response {
                tracing::Span::current().record("http.status_code", response.status().as_u16());
            }
            response
        };
        send_future.instrument(span).await
    }
}

/// GCS JSON API error envelope (`{"error": {"message": "...", ...}}`).
#[derive(Deserialize)]
struct JsonApiError {
    error: JsonApiErrorDetail,
}

/// Inner detail of a GCS JSON API error response.
#[derive(Deserialize)]
struct JsonApiErrorDetail {
    #[serde(default)]
    message: String,
    #[serde(default)]
    errors: Vec<JsonApiErrorEntry>,
}

/// Individual error entry in the GCS JSON API `errors` array.
#[derive(Deserialize)]
struct JsonApiErrorEntry {
    #[serde(default)]
    reason: String,
}

/// GCS XML API / S3 error body (`<Error><Code>...</Code><Message>...</Message></Error>`).
#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct XmlApiError {
    #[serde(default)]
    code: String,
    #[serde(default)]
    message: String,
}

/// Extension trait for [`reqwest::Response`] that preserves error response bodies.
///
/// Use [`check_error`](Self::check_error) instead of
/// [`error_for_status`](reqwest::Response::error_for_status) to avoid losing the response body on
/// 4xx/5xx errors. The method parses the structured error body (JSON or XML) and returns a
/// semantic backend service error with the extracted error code and message.
///
/// Implemented for both [`reqwest::Response`] and `Result<Response, reqwest::Error>` so it can be
/// chained directly.
pub trait ResponseExt {
    /// Checks the HTTP status and returns the response on success.
    ///
    /// On 4xx/5xx status codes, reads the response body and parses the error code
    /// and message from it (JSON for GCS JSON API, XML for GCS XML API and S3).
    /// For other error statuses (e.g., redirects), falls back to
    /// [`reqwest::Response::error_for_status`].
    ///
    /// When called on `Result<Response, reqwest::Error>`, transport errors are semantically
    /// classified and given the same context string.
    async fn check_error(self, context: &'static str) -> Result<Response>;

    /// Drains the response body of a response we are otherwise done with.
    ///
    /// reqwest only returns a connection to its pool once the response body has been fully read, so
    /// we need to explicitly drain it. Errors are swallowed, since the caller has already obtained
    /// everything it needs from the response.
    async fn drain_body(self);
}

impl ResponseExt for Response {
    async fn check_error(self, context: &'static str) -> Result<Response> {
        let status = self.status();
        if !(status.is_client_error() || status.is_server_error()) {
            return Ok(self);
        }

        let ct = self
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");

        let detail = if ct.starts_with("application/json") {
            parse_json_error(self).await
        } else if ct.starts_with("application/xml") || ct.starts_with("text/xml") {
            parse_xml_error(self).await
        } else {
            let Err(e) = self.error_for_status_ref() else {
                return Ok(self);
            };
            self.drain_body().await;
            return Err(Error::with_context(status_to_kind(status), context, e));
        };

        Err(BackendResponseError::new(context, status, detail).into())
    }

    async fn drain_body(mut self) {
        while let Ok(Some(_)) = self.chunk().await {}
    }
}

impl ResponseExt for Result<Response, reqwest::Error> {
    async fn check_error(self, context: &'static str) -> Result<Response> {
        self.reqwest_context(context)?.check_error(context).await
    }

    async fn drain_body(self) {
        if let Ok(resp) = self {
            resp.drain_body().await;
        }
    }
}

pub trait ReqwestResultExt<T> {
    fn reqwest_context(self, context: &'static str) -> Result<T>;
}

impl<T> ReqwestResultExt<T> for Result<T, reqwest::Error> {
    fn reqwest_context(self, context: &'static str) -> Result<T> {
        self.map_err(|error| {
            if let Some(ce) = stream::unpack_client_error(&error) {
                return Error::with_context(ErrorKind::ClientStream, context, ce);
            }

            let kind = if error.is_timeout() {
                ErrorKind::BackendTimeout
            } else if error.is_connect() || error.is_request() {
                ErrorKind::BackendUnavailable
            } else if error.is_decode() {
                ErrorKind::CorruptData
            } else {
                ErrorKind::BackendFailure
            };

            Error::with_context(kind, context, error)
        })
    }
}

async fn parse_json_error(resp: Response) -> BackendDetail {
    match resp.json().await {
        Ok(JsonApiError { error }) => {
            let code = error
                .errors
                .into_iter()
                .next()
                .map(|e| e.reason)
                .unwrap_or_default();

            BackendDetail {
                code,
                message: error.message,
            }
        }
        Err(_) => BackendDetail::none(),
    }
}

async fn parse_xml_error(resp: Response) -> BackendDetail {
    if let Ok(bytes) = resp.bytes().await
        && let Ok(XmlApiError { code, message }) = quick_xml::de::from_reader(bytes.as_ref())
    {
        BackendDetail { code, message }
    } else {
        BackendDetail::none()
    }
}

/// Structured error detail parsed from a backend HTTP error response.
///
/// Formats conditionally: includes only the fields that are non-empty.
#[derive(Debug)]
struct BackendDetail {
    /// Machine-readable error code (e.g., "InvalidArgument", "NoSuchKey").
    code: String,
    /// Human-readable error message from the response body.
    message: String,
}

impl BackendDetail {
    /// Creates a new [`BackendDetail`] with empty code and message.
    fn none() -> Self {
        Self {
            code: String::new(),
            message: String::new(),
        }
    }

    fn is_empty(&self) -> bool {
        self.code.is_empty() && self.message.is_empty()
    }
}

impl fmt::Display for BackendDetail {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match (self.code.is_empty(), self.message.is_empty()) {
            (false, false) => write!(f, "{} (backend code {})", self.message, self.code),
            (true, false) => f.write_str(&self.message),
            (false, true) => write!(f, "backend code {}", self.code),
            (true, true) => Ok(()),
        }
    }
}

/// An HTTP error response received from a storage backend such as GCS or S3.
///
/// Unlike [`reqwest::Error`], which covers transport-level failures, this type captures an
/// application-level error response where the backend returned a 4xx or 5xx status together with
/// a structured response body. It retains the request context, HTTP status, and parsed backend
/// error code and message.
#[derive(Debug)]
struct BackendResponseError {
    context: Cow<'static, str>,
    status: StatusCode,
    detail: BackendDetail,
}

impl BackendResponseError {
    /// Creates a backend response error from its operation context, status, and detail.
    pub fn new(
        context: impl Into<Cow<'static, str>>,
        status: StatusCode,
        detail: BackendDetail,
    ) -> Self {
        Self {
            context: context.into(),
            status,
            detail,
        }
    }
}

impl fmt::Display for BackendResponseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({})", self.context, self.status)?;
        if !self.detail.is_empty() {
            write!(f, ". {}", self.detail)?;
        }
        Ok(())
    }
}

impl StdError for BackendResponseError {}

impl From<BackendResponseError> for Error {
    fn from(source: BackendResponseError) -> Self {
        let kind = status_to_kind(source.status);
        let context = source.context.clone();
        Self::with_context(kind, context, source)
    }
}

/// User agent string used for outgoing requests.
///
/// This intentionally has a "sentry" prefix so that it can easily be traced back to us.
pub const USER_AGENT: &str = concat!("sentry-objectstore/", env!("CARGO_PKG_VERSION"));

/// Creates a reqwest client with required defaults.
///
/// Automatic decompression is disabled because backends store pre-compressed
/// payloads and manage `Content-Encoding` themselves.
pub(crate) fn reqwest_client(tcp_user_timeout: Duration) -> reqwest::Client {
    let builder = reqwest::Client::builder()
        .user_agent(USER_AGENT)
        .hickory_dns(true)
        .http1_only()
        .no_zstd()
        .no_brotli()
        .no_gzip()
        .no_deflate();

    #[cfg(target_os = "linux")]
    let builder = builder.tcp_user_timeout(tcp_user_timeout);
    #[cfg(not(target_os = "linux"))]
    let _ = tcp_user_timeout;

    builder
        .build()
        // INVARIANT: Building fails only if the TLS backend cannot be initialized, which
        // is checked at startup when the rustls crypto provider is installed.
        .expect("failed to build backend HTTP client")
}

/// Matches reqwest's default TCP user timeout on supported platforms.
pub(crate) fn default_tcp_user_timeout() -> Duration {
    Duration::from_secs(30)
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    use reqwest::StatusCode;

    use super::{BackendDetail, BackendResponseError, status_to_kind};
    use crate::error::{Error, ErrorKind};
    use crate::storage::common::http::ReqwestResultExt;

    #[test]
    fn backend_response_preserves_status_and_structured_source() {
        let error: Error = BackendResponseError::new(
            "getting a GCS object",
            StatusCode::TOO_MANY_REQUESTS,
            BackendDetail {
                code: "rateLimitExceeded".to_owned(),
                message: "too many requests".to_owned(),
            },
        )
        .into();

        assert_eq!(error.kind(), ErrorKind::BackendRateLimited);
        assert_eq!(
            error.to_string(),
            "backend rate limited: getting a GCS object"
        );
        assert_eq!(
            error.source().unwrap().to_string(),
            "getting a GCS object (429 Too Many Requests). too many requests (backend code rateLimitExceeded)"
        );
    }

    #[test]
    fn backend_response_omits_separator_without_detail() {
        let error = BackendResponseError::new(
            "getting a GCS object",
            StatusCode::INTERNAL_SERVER_ERROR,
            BackendDetail::none(),
        );

        assert_eq!(
            error.to_string(),
            "getting a GCS object (500 Internal Server Error)"
        );
    }

    #[test]
    fn retryable_http_statuses_have_transient_semantic_kinds() {
        for status in [
            StatusCode::REQUEST_TIMEOUT,
            StatusCode::TOO_MANY_REQUESTS,
            StatusCode::INTERNAL_SERVER_ERROR,
            StatusCode::BAD_GATEWAY,
            StatusCode::SERVICE_UNAVAILABLE,
            StatusCode::GATEWAY_TIMEOUT,
        ] {
            assert!(matches!(
                status_to_kind(status),
                ErrorKind::BackendRateLimited
                    | ErrorKind::BackendTimeout
                    | ErrorKind::BackendUnavailable
            ));
        }
    }

    #[tokio::test]
    async fn response_body_timeout_is_classified_as_backend_timeout() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let address = listener.local_addr().unwrap();
        let (release_tx, release_rx) = mpsc::channel();
        let server = thread::spawn(move || {
            let (mut connection, _) = listener.accept().unwrap();
            let mut request = [0];
            connection.read_exact(&mut request).unwrap();
            connection
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\nConnection: close\r\n\r\n")
                .unwrap();

            // Keep the body open without sending its promised byte until the client times out.
            let _ = release_rx.recv_timeout(Duration::from_secs(5));
        });

        let client = reqwest::Client::builder()
            .read_timeout(Duration::from_millis(100))
            .build()
            .unwrap();
        let response = client
            .get(format!("http://{address}"))
            .send()
            .await
            .unwrap();

        let result = response.bytes().await;
        assert!(result.as_ref().unwrap_err().is_timeout());

        let error = result
            .reqwest_context("reading backend response body")
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::BackendTimeout);
        assert_eq!(
            error.to_string(),
            "backend timed out: reading backend response body"
        );

        release_tx.send(()).unwrap();
        server.join().unwrap();
    }
}
