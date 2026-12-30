use std::collections::HashMap;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use futures::stream::BoxStream;
use http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header};

pub(super) const MAX_JSON_BYTES: usize = 16 * 1024 * 1024;
const SESSION_HEADER: &str = "mcp-session-id";
const PROTOCOL_HEADER: &str = "mcp-protocol-version";
const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_REDIRECTS: usize = 10;

use super::sse::{SseError, SseFrame};

pub(crate) type HttpStream = BoxStream<'static, Result<SseFrame, SseError>>;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct HttpMetadata {
    pub(crate) session: Option<String>,
    pub(crate) protocol: Option<String>,
}

pub(crate) type HttpMetadataObserver = Arc<dyn Fn(&HttpMetadata) + Send + Sync>;

#[derive(Clone, Debug)]
pub(crate) struct BoundedHttpBody(Arc<[u8]>);

impl BoundedHttpBody {
    pub(crate) fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

pub(crate) struct BytePostRequest {
    pub(crate) uri: Arc<str>,
    pub(crate) body: Arc<[u8]>,
    pub(crate) session: Option<Arc<str>>,
    pub(crate) token: Option<String>,
    pub(crate) headers: HashMap<HeaderName, HeaderValue>,
    pub(crate) max_event_bytes: usize,
    pub(crate) requires_reply: bool,
    pub(crate) discover_unattached: bool,
    pub(crate) metadata_observer: Option<HttpMetadataObserver>,
}

pub(crate) struct ByteStreamRequest {
    pub(crate) uri: Arc<str>,
    pub(crate) session: Option<Arc<str>>,
    pub(crate) cursor: Option<String>,
    pub(crate) token: Option<String>,
    pub(crate) headers: HashMap<HeaderName, HeaderValue>,
    pub(crate) max_event_bytes: usize,
    pub(crate) metadata_observer: Option<HttpMetadataObserver>,
}

pub(crate) struct ByteDeleteRequest {
    pub(crate) uri: Arc<str>,
    pub(crate) session: Arc<str>,
    pub(crate) token: Option<String>,
    pub(crate) headers: HashMap<HeaderName, HeaderValue>,
}

pub(crate) enum BytePostResponse {
    Accepted(#[allow(dead_code)] HttpMetadata),
    Json(BoundedHttpBody, HttpMetadata),
    Sse(HttpStream, HttpMetadata),
}

pub(crate) struct StreamResponse {
    pub(crate) body: HttpStream,
    pub(crate) metadata: HttpMetadata,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum HttpBackendError {
    #[error("MCP HTTP request failed")]
    Request(#[source] reqwest::Error),
    #[error("Invalid MCP HTTP header")]
    InvalidHeader,
    #[error("MCP authentication rejected (HTTP {status})")]
    Authentication {
        status: StatusCode,
        challenge: Option<String>,
        insufficient_scope: bool,
    },
    #[error("MCP session expired")]
    SessionExpired,
    #[error("MCP HTTP response status {status}")]
    Status {
        status: StatusCode,
        discover_rejection: bool,
    },
    #[error("MCP request accepted without a response")]
    MissingReply,
    #[error("Unsupported MCP response content type")]
    UnsupportedContentType,
    #[error("MCP {kind} exceeded {limit} bytes")]
    BodyLimit { kind: &'static str, limit: usize },
}

impl HttpBackendError {
    #[cfg(test)]
    pub(crate) fn status(&self) -> Option<StatusCode> {
        match self {
            Self::Request(error) => error.status(),
            Self::Authentication { status, .. } | Self::Status { status, .. } => Some(*status),
            _ => None,
        }
    }
}

pub(crate) fn shared_tls_config() -> rustls::ClientConfig {
    static TLS_CONFIG: OnceLock<rustls::ClientConfig> = OnceLock::new();
    TLS_CONFIG
        .get_or_init(|| {
            if rustls::crypto::CryptoProvider::get_default().is_none() {
                crate::install_default_tls_provider();
            }
            let provider = rustls::crypto::CryptoProvider::get_default()
                .expect("default rustls crypto provider should be installed")
                .clone();
            let verifier = rustls_platform_verifier::Verifier::new(provider.clone())
                .expect("platform TLS verifier should initialize");
            let mut tls = rustls::ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .expect("default TLS protocol versions should be valid")
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(verifier))
                .with_no_client_auth();
            tls.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
            tls
        })
        .clone()
}

#[derive(Clone)]
pub(crate) struct HttpBackend(reqwest::Client);

impl Default for HttpBackend {
    fn default() -> Self {
        let client = reqwest::Client::builder()
            .tls_backend_preconfigured(shared_tls_config())
            .connect_timeout(DEFAULT_CONNECT_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .expect("MCP HTTP client should initialize");
        Self(client)
    }
}

fn is_same_origin(a: &reqwest::Url, b: &reqwest::Url) -> bool {
    a.scheme() == b.scheme()
        && a.host_str() == b.host_str()
        && a.port_or_known_default() == b.port_or_known_default()
}

impl HttpBackend {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    #[allow(clippy::too_many_arguments)]
    async fn send_following_redirects(
        &self,
        mut method: Method,
        uri: &str,
        mut body: Option<Arc<[u8]>>,
        session: Option<&str>,
        cursor: Option<&str>,
        token: Option<&str>,
        custom: &HashMap<HeaderName, HeaderValue>,
        request_timeout: Option<Duration>,
    ) -> Result<reqwest::Response, HttpBackendError> {
        let Ok(initial_url) = reqwest::Url::parse(uri) else {
            let mut builder =
                self.build_request(method, uri, session, cursor, token, custom.clone())?;
            if let Some(bytes) = body {
                builder = builder.body(bytes.as_ref().to_vec());
            }
            if let Some(timeout) = request_timeout {
                builder = builder.timeout(timeout);
            }
            return builder.send().await.map_err(HttpBackendError::Request);
        };

        let mut current_url = initial_url.clone();
        let mut same_origin = true;

        for hop in 0..=MAX_REDIRECTS {
            let effective_session = same_origin.then_some(session).flatten();
            let effective_token = same_origin.then_some(token).flatten();
            let effective_custom = if same_origin {
                custom.clone()
            } else {
                HashMap::new()
            };
            let mut builder = self.build_request(
                method.clone(),
                current_url.as_str(),
                effective_session,
                cursor,
                effective_token,
                effective_custom,
            )?;
            if let Some(ref bytes) = body {
                builder = builder.body(bytes.as_ref().to_vec());
            }
            if let Some(timeout) = request_timeout {
                builder = builder.timeout(timeout);
            }
            let response = builder.send().await.map_err(HttpBackendError::Request)?;
            let status = response.status();
            if !matches!(
                status,
                StatusCode::MOVED_PERMANENTLY
                    | StatusCode::FOUND
                    | StatusCode::SEE_OTHER
                    | StatusCode::TEMPORARY_REDIRECT
                    | StatusCode::PERMANENT_REDIRECT
            ) || hop == MAX_REDIRECTS
            {
                return Ok(response);
            }
            let Some(location) = response
                .headers()
                .get(header::LOCATION)
                .and_then(|v| v.to_str().ok())
            else {
                return Ok(response);
            };
            let Ok(next_url) = current_url.join(location) else {
                return Ok(response);
            };
            if !is_same_origin(&initial_url, &next_url) || !is_same_origin(&current_url, &next_url)
            {
                same_origin = false;
            }
            if (status == StatusCode::SEE_OTHER && method != Method::GET && method != Method::HEAD)
                || (matches!(status, StatusCode::MOVED_PERMANENTLY | StatusCode::FOUND)
                    && method == Method::POST)
            {
                method = Method::GET;
                body = None;
            }
            current_url = next_url;
        }
        unreachable!("redirect loop bounded by 0..=MAX_REDIRECTS")
    }

    pub(crate) async fn post_bytes(
        &self,
        request: &BytePostRequest,
    ) -> Result<BytePostResponse, HttpBackendError> {
        let session_attached = request
            .session
            .as_deref()
            .is_some_and(|session| !session.is_empty());
        let response = self
            .send_following_redirects(
                Method::POST,
                &request.uri,
                Some(Arc::clone(&request.body)),
                request.session.as_deref(),
                None,
                request.token.as_deref(),
                &request.headers,
                None,
            )
            .await?;
        classify_status(&response, session_attached, request.discover_unattached)?;
        let metadata = response_metadata(&response);
        if let Some(observer) = &request.metadata_observer {
            observer(&metadata);
        }
        if !request.requires_reply {
            return Ok(BytePostResponse::Accepted(metadata));
        }
        if matches!(
            response.status(),
            StatusCode::ACCEPTED | StatusCode::NO_CONTENT
        ) {
            return Err(HttpBackendError::MissingReply);
        }
        match response_media_type(&response).as_deref() {
            Some("application/json") => Ok(BytePostResponse::Json(
                read_bounded_body(response, MAX_JSON_BYTES, "JSON response").await?,
                metadata,
            )),
            Some("text/event-stream") => Ok(BytePostResponse::Sse(
                super::sse::bounded(response, request.max_event_bytes),
                metadata,
            )),
            _ => Err(HttpBackendError::UnsupportedContentType),
        }
    }

    pub(crate) async fn open_sse(
        &self,
        request: &ByteStreamRequest,
    ) -> Result<StreamResponse, HttpBackendError> {
        let session_attached = request
            .session
            .as_deref()
            .is_some_and(|session| !session.is_empty());
        let response = self
            .send_following_redirects(
                Method::GET,
                &request.uri,
                None,
                request.session.as_deref(),
                request.cursor.as_deref(),
                request.token.as_deref(),
                &request.headers,
                None,
            )
            .await?;
        classify_status(&response, session_attached, false)?;
        let metadata = response_metadata(&response);
        if let Some(observer) = &request.metadata_observer {
            observer(&metadata);
        }
        if response_media_type(&response).as_deref() != Some("text/event-stream") {
            return Err(HttpBackendError::UnsupportedContentType);
        }
        Ok(StreamResponse {
            body: super::sse::bounded(response, request.max_event_bytes),
            metadata,
        })
    }

    pub(crate) async fn delete_bytes(
        &self,
        request: &ByteDeleteRequest,
    ) -> Result<(), HttpBackendError> {
        self.send_following_redirects(
            Method::DELETE,
            &request.uri,
            None,
            Some(&request.session),
            None,
            request.token.as_deref(),
            &request.headers,
            Some(Duration::from_secs(1)),
        )
        .await
        .map(drop)
    }

    pub(crate) fn build_request(
        &self,
        method: Method,
        uri: &str,
        session: Option<&str>,
        cursor: Option<&str>,
        token: Option<&str>,
        custom: HashMap<HeaderName, HeaderValue>,
    ) -> Result<reqwest::RequestBuilder, HttpBackendError> {
        let mut headers = HeaderMap::with_capacity(custom.len() + 5);
        for (name, mut value) in custom {
            value.set_sensitive(true);
            headers.insert(name, value);
        }
        if method == Method::POST {
            headers.insert(
                header::ACCEPT,
                HeaderValue::from_static("application/json, text/event-stream"),
            );
            headers.insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            );
        } else if method == Method::GET {
            headers.insert(
                header::ACCEPT,
                HeaderValue::from_static("text/event-stream"),
            );
        }
        if let Some(session) = session.filter(|session| !session.is_empty()) {
            insert_owned_header(&mut headers, SESSION_HEADER, session)?;
        }
        if let Some(cursor) = cursor {
            insert_owned_header(&mut headers, "last-event-id", cursor)?;
        }
        if let Some(token) = token.filter(|token| !token.is_empty()) {
            insert_owned_header(&mut headers, "authorization", &format!("Bearer {token}"))?;
        }
        Ok(self.0.request(method, uri).headers(headers))
    }
}

fn insert_owned_header(
    headers: &mut HeaderMap,
    name: &'static str,
    value: &str,
) -> Result<(), HttpBackendError> {
    let mut value = HeaderValue::from_str(value).map_err(|_| HttpBackendError::InvalidHeader)?;
    value.set_sensitive(true);
    headers.insert(HeaderName::from_static(name), value);
    Ok(())
}

fn classify_status(
    response: &reqwest::Response,
    session_attached: bool,
    discover_unattached: bool,
) -> Result<(), HttpBackendError> {
    let status = response.status();
    if status.is_success() {
        return Ok(());
    }
    let challenge = response
        .headers()
        .get(header::WWW_AUTHENTICATE)
        .map(|value| String::from_utf8_lossy(value.as_bytes()).into_owned());
    if status == StatusCode::UNAUTHORIZED
        || (status == StatusCode::FORBIDDEN && challenge.as_deref().is_some_and(scope_challenge))
    {
        return Err(HttpBackendError::Authentication {
            status,
            insufficient_scope: challenge
                .as_deref()
                .is_some_and(observed_insufficient_scope),
            challenge,
        });
    }
    if status == StatusCode::NOT_FOUND && session_attached {
        return Err(HttpBackendError::SessionExpired);
    }
    Err(HttpBackendError::Status {
        status,
        discover_rejection: discover_unattached
            && matches!(status, StatusCode::BAD_REQUEST | StatusCode::NOT_FOUND),
    })
}

fn response_metadata(response: &reqwest::Response) -> HttpMetadata {
    HttpMetadata {
        session: response
            .headers()
            .get(SESSION_HEADER)
            .and_then(|value| value.to_str().ok())
            .filter(|value| !value.is_empty())
            .map(str::to_owned),
        protocol: response
            .headers()
            .get(PROTOCOL_HEADER)
            .and_then(|value| value.to_str().ok())
            .filter(|value| !value.is_empty())
            .map(str::to_owned),
    }
}

fn response_media_type(response: &reqwest::Response) -> Option<String> {
    response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(|value| {
            value
                .split(';')
                .next()
                .unwrap_or_default()
                .trim()
                .to_ascii_lowercase()
        })
}

async fn read_bounded_body(
    mut response: reqwest::Response,
    limit: usize,
    kind: &'static str,
) -> Result<BoundedHttpBody, HttpBackendError> {
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(HttpBackendError::Request)? {
        if chunk.len() > limit.saturating_sub(bytes.len()) {
            return Err(HttpBackendError::BodyLimit { kind, limit });
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(BoundedHttpBody(Arc::from(bytes)))
}

pub(super) fn scope_challenge(header: &str) -> bool {
    let lower = header.to_ascii_lowercase();
    lower.match_indices("error=").any(|(offset, _)| {
        let boundary =
            offset == 0 || lower[..offset].ends_with(|c: char| c.is_whitespace() || c == ',');
        let value = lower[offset + "error=".len()..]
            .strip_prefix('"')
            .unwrap_or(&lower[offset + "error=".len()..]);
        boundary && value.starts_with("insufficient_scope")
    })
}

pub(super) fn observed_insufficient_scope(header: &str) -> bool {
    let scheme = header.split_whitespace().next().unwrap_or_default();
    if !scheme.eq_ignore_ascii_case("bearer") && !scheme.eq_ignore_ascii_case("dpop") {
        return false;
    }
    let lower = header.to_ascii_lowercase();
    for (offset, _) in lower.match_indices("error=") {
        if offset != 0 && !header[..offset].ends_with(|c: char| c.is_whitespace() || c == ',') {
            continue;
        }
        let value = &header[offset + "error=".len()..];
        if let Some(quoted) = value.strip_prefix('"')
            && let Some(end) = quoted.find('"')
        {
            return &quoted[..end] == "insufficient_scope";
        }
        let end = value
            .find(|c: char| c.is_whitespace() || c == ',')
            .unwrap_or(value.len());
        if end > 0 {
            return &value[..end] == "insufficient_scope";
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use axum::body::Body;
    use axum::http::{HeaderValue, StatusCode, header};
    use axum::response::Response;

    use super::{BytePostRequest, BytePostResponse, HttpBackend, shared_tls_config};

    #[test]
    fn shared_tls_config_advertises_h2_and_http11_alpn() {
        let tls = shared_tls_config();
        assert_eq!(
            tls.alpn_protocols,
            vec![b"h2".to_vec(), b"http/1.1".to_vec()],
            "MCP HTTP transport must advertise HTTP/2 ALPN ahead of HTTP/1.1"
        );
    }

    #[tokio::test]
    async fn post_bytes_returns_flat_bounded_json_and_metadata() {
        static CRYPTO: std::sync::Once = std::sync::Once::new();
        CRYPTO.call_once(|| {
            crate::install_default_tls_provider();
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let uri: Arc<str> = Arc::from(format!("http://{}/mcp", listener.local_addr().unwrap()));
        let raw = vec![0xef, 0xbb, 0xbf, b'{', b'"', b'x', b'"', b':', 0xff, b'}'];
        let expected = raw.clone();
        let router = axum::Router::new().route(
            "/mcp",
            axum::routing::post(move || {
                let raw = raw.clone();
                async move {
                    let mut response = Response::new(Body::from(raw));
                    *response.status_mut() = StatusCode::OK;
                    response.headers_mut().insert(
                        header::CONTENT_TYPE,
                        HeaderValue::from_static("application/json"),
                    );
                    response.headers_mut().insert(
                        "mcp-session-id",
                        HeaderValue::from_static("session-from-headers"),
                    );
                    response
                }
            }),
        );
        let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let response = HttpBackend::new()
            .post_bytes(&BytePostRequest {
                uri,
                body: Arc::from(br#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#.as_slice()),
                session: None,
                token: None,
                headers: HashMap::new(),
                max_event_bytes: 1024,
                requires_reply: true,
                discover_unattached: false,
                metadata_observer: None,
            })
            .await
            .unwrap();
        let BytePostResponse::Json(body, metadata) = response else {
            panic!("expected JSON bytes");
        };
        assert_eq!(body.as_bytes(), expected);
        assert_eq!(metadata.session.as_deref(), Some("session-from-headers"));
        task.abort();
    }

    #[tokio::test]
    async fn cross_origin_redirect_strips_authorization_session_and_custom_api_key_headers() {
        static CRYPTO: std::sync::Once = std::sync::Once::new();
        CRYPTO.call_once(|| {
            crate::install_default_tls_provider();
        });

        let listener_b = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr_b = listener_b.local_addr().unwrap();
        let seen_cross_origin: Arc<std::sync::Mutex<Option<axum::http::HeaderMap>>> =
            Arc::new(std::sync::Mutex::new(None));
        let seen_cross_clone = Arc::clone(&seen_cross_origin);
        let router_b = axum::Router::new().route(
            "/target",
            axum::routing::post(move |headers: axum::http::HeaderMap| {
                let seen_cross_clone = Arc::clone(&seen_cross_clone);
                async move {
                    *seen_cross_clone.lock().unwrap() = Some(headers);
                    let mut response =
                        Response::new(Body::from(r#"{"jsonrpc":"2.0","id":1,"result":{}}"#));
                    *response.status_mut() = StatusCode::OK;
                    response.headers_mut().insert(
                        header::CONTENT_TYPE,
                        HeaderValue::from_static("application/json"),
                    );
                    response
                }
            }),
        );
        let task_b = tokio::spawn(async move { axum::serve(listener_b, router_b).await.unwrap() });

        let listener_a = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr_a = listener_a.local_addr().unwrap();
        let cross_target = format!("http://{addr_b}/target");
        let same_target = format!("http://{addr_a}/same-target");
        let seen_same_origin: Arc<std::sync::Mutex<Option<axum::http::HeaderMap>>> =
            Arc::new(std::sync::Mutex::new(None));
        let seen_same_clone = Arc::clone(&seen_same_origin);
        let router_a = axum::Router::new()
            .route(
                "/cross-redirect",
                axum::routing::post(move || {
                    let cross_target = cross_target.clone();
                    async move {
                        let mut response = Response::new(Body::empty());
                        *response.status_mut() = StatusCode::TEMPORARY_REDIRECT;
                        response.headers_mut().insert(
                            header::LOCATION,
                            HeaderValue::from_str(&cross_target).unwrap(),
                        );
                        response
                    }
                }),
            )
            .route(
                "/same-redirect",
                axum::routing::post(move || {
                    let same_target = same_target.clone();
                    async move {
                        let mut response = Response::new(Body::empty());
                        *response.status_mut() = StatusCode::TEMPORARY_REDIRECT;
                        response.headers_mut().insert(
                            header::LOCATION,
                            HeaderValue::from_str(&same_target).unwrap(),
                        );
                        response
                    }
                }),
            )
            .route(
                "/same-target",
                axum::routing::post(move |headers: axum::http::HeaderMap| {
                    let seen_same_clone = Arc::clone(&seen_same_clone);
                    async move {
                        *seen_same_clone.lock().unwrap() = Some(headers);
                        let mut response =
                            Response::new(Body::from(r#"{"jsonrpc":"2.0","id":1,"result":{}}"#));
                        *response.status_mut() = StatusCode::OK;
                        response.headers_mut().insert(
                            header::CONTENT_TYPE,
                            HeaderValue::from_static("application/json"),
                        );
                        response
                    }
                }),
            );
        let task_a = tokio::spawn(async move { axum::serve(listener_a, router_a).await.unwrap() });

        let mut custom_headers = HashMap::new();
        custom_headers.insert(
            http::HeaderName::from_static("x-api-key"),
            HeaderValue::from_static("secret-api-key"),
        );
        custom_headers.insert(
            http::HeaderName::from_static("x-custom-cred"),
            HeaderValue::from_static("secret-custom"),
        );

        let backend = HttpBackend::new();
        backend
            .post_bytes(&BytePostRequest {
                uri: Arc::from(format!("http://{addr_a}/cross-redirect")),
                body: Arc::from(br#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#.as_slice()),
                session: Some(Arc::from("sess-secret")),
                token: Some("secret-bearer".to_owned()),
                headers: custom_headers.clone(),
                max_event_bytes: 1024,
                requires_reply: true,
                discover_unattached: false,
                metadata_observer: None,
            })
            .await
            .unwrap();

        let cross_headers = seen_cross_origin
            .lock()
            .unwrap()
            .take()
            .expect("cross-origin target must receive redirected request");
        assert!(
            cross_headers.get(header::AUTHORIZATION).is_none(),
            "cross-origin redirect leaked Authorization header: {cross_headers:?}"
        );
        assert!(
            cross_headers.get("x-api-key").is_none(),
            "cross-origin redirect leaked X-Api-Key header: {cross_headers:?}"
        );
        assert!(
            cross_headers.get("x-custom-cred").is_none(),
            "cross-origin redirect leaked custom credential header: {cross_headers:?}"
        );
        assert!(
            cross_headers.get("mcp-session-id").is_none(),
            "cross-origin redirect leaked mcp-session-id header: {cross_headers:?}"
        );

        backend
            .post_bytes(&BytePostRequest {
                uri: Arc::from(format!("http://{addr_a}/same-redirect")),
                body: Arc::from(br#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#.as_slice()),
                session: Some(Arc::from("sess-secret")),
                token: Some("secret-bearer".to_owned()),
                headers: custom_headers,
                max_event_bytes: 1024,
                requires_reply: true,
                discover_unattached: false,
                metadata_observer: None,
            })
            .await
            .unwrap();

        let same_headers = seen_same_origin
            .lock()
            .unwrap()
            .take()
            .expect("same-origin target must receive redirected request");
        assert_eq!(
            same_headers
                .get(header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok()),
            Some("Bearer secret-bearer")
        );
        assert_eq!(
            same_headers.get("x-api-key").and_then(|v| v.to_str().ok()),
            Some("secret-api-key")
        );

        task_a.abort();
        task_b.abort();
    }
}
