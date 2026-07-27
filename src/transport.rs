use std::error::Error;
use std::fmt;
use std::future::Future;
use std::hash::{Hash, Hasher};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine;
use http_body_util::Full;
use hyper::body::{Bytes, Incoming};
use hyper::header::{HeaderValue, PROXY_AUTHORIZATION};
use hyper::rt::{Read, ReadBufCursor, Write};
use hyper::{Request, Response, Uri};
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::client::legacy::connect::proxy::Tunnel;
use hyper_util::client::legacy::connect::{Connected, Connection, HttpConnector};
use hyper_util::client::legacy::{Client, Error as ClientError};
use hyper_util::rt::{TokioExecutor, TokioIo};
use rustls::ClientConfig;
use tower_service::Service;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use url::{Host, Url};

pub(crate) type RequestBody = Full<Bytes>;
pub(crate) type TransportResponse = Response<Incoming>;

type DirectConnector = HttpsConnector<HttpConnector>;
type DirectClient = Client<DirectConnector, RequestBody>;
type ProxyEndpointConnector = HttpsConnector<HttpConnector>;
type ForwardConnector = FixedProxyConnector<ProxyEndpointConnector>;
type ForwardClient = Client<ForwardConnector, RequestBody>;
type TunnelConnector = HttpsConnector<Tunnel<ProxyEndpointConnector>>;
type TunnelClient = Client<TunnelConnector, RequestBody>;

#[derive(Debug)]
pub(crate) enum TransportError {
    InvalidProxy(&'static str),
    InvalidProxyEndpoint(String),
    InvalidProxyRoute(&'static str),
    ProxyConnect(String),
    ProxyConnectRequestTooLarge,
    ProxyConnectResponseTooLarge,
    InvalidProxyResponse(&'static str),
    ProxyAuthenticationRequired,
    ProxyConnectRejected(u16),
    UnsupportedTargetScheme,
    Request(ClientError),
}

impl fmt::Display for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidProxy(reason) => write!(f, "invalid proxy URL: {reason}"),
            Self::InvalidProxyEndpoint(reason) => {
                write!(f, "invalid proxy endpoint: {reason}")
            }
            Self::InvalidProxyRoute(reason) => write!(f, "invalid proxy route: {reason}"),
            Self::ProxyConnect(reason) => write!(f, "proxy connection failed: {reason}"),
            Self::ProxyConnectRequestTooLarge => {
                f.write_str("proxy CONNECT request exceeds the safety bound")
            }
            Self::ProxyConnectResponseTooLarge => {
                f.write_str("proxy CONNECT response headers exceed the safety bound")
            }
            Self::InvalidProxyResponse(reason) => {
                write!(f, "invalid proxy CONNECT response: {reason}")
            }
            Self::ProxyAuthenticationRequired => {
                f.write_str("proxy authentication required (HTTP 407)")
            }
            Self::ProxyConnectRejected(status) => {
                write!(f, "proxy CONNECT rejected with HTTP status {status}")
            }
            Self::UnsupportedTargetScheme => {
                f.write_str("transport only supports absolute http and https URLs")
            }
            Self::Request(error) => write!(f, "HTTP transport failed: {error}"),
        }
    }
}

impl Error for TransportError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Request(error) => Some(error),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum ProxyScheme {
    Http,
    Https,
}

/// Complete fixed-proxy identity, including authentication, for safe client caches.
/// Debug output intentionally exposes only whether credentials are present.
#[derive(Clone, Eq, PartialEq)]
pub(crate) struct ProxyIdentity {
    scheme: ProxyScheme,
    endpoint: Uri,
    basic_auth: Option<Arc<str>>,
}

impl Hash for ProxyIdentity {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.scheme.hash(state);
        self.endpoint.hash(state);
        self.basic_auth.hash(state);
    }
}

impl fmt::Debug for ProxyIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProxyIdentity")
            .field("endpoint", &self.endpoint)
            .field("authenticated", &self.basic_auth.is_some())
            .finish()
    }
}


#[derive(Clone)]
pub(crate) struct ProxyConfig {
    identity: ProxyIdentity,
}

impl fmt::Debug for ProxyConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.identity.fmt(f)
    }
}

impl ProxyConfig {
    pub(crate) fn parse(value: &str) -> Result<Self, TransportError> {
        if !value.starts_with("http://") && !value.starts_with("https://") {
            return Err(TransportError::InvalidProxy(
                "expected an explicit http:// or https:// URL",
            ));
        }
        let parsed = Url::parse(value)
            .map_err(|_| TransportError::InvalidProxy("expected an absolute URL"))?;
        let scheme = match parsed.scheme() {
            "http" => ProxyScheme::Http,
            "https" => ProxyScheme::Https,
            _ => return Err(TransportError::InvalidProxy("scheme must be http or https")),
        };
        if parsed.host().is_none() {
            return Err(TransportError::InvalidProxy("host is required"));
        }
        if parsed.path() != "/" || parsed.query().is_some() || parsed.fragment().is_some() {
            return Err(TransportError::InvalidProxy(
                "path, query, and fragment are not allowed",
            ));
        }

        let has_userinfo = !parsed.username().is_empty() || parsed.password().is_some();
        if has_userinfo && scheme != ProxyScheme::Https {
            return Err(TransportError::InvalidProxy(
                "credentials are only allowed on HTTPS proxies",
            ));
        }

        let basic_auth = if has_userinfo {
            let username = percent_decode(parsed.username())?;
            if username.contains(&b':') {
                return Err(TransportError::InvalidProxy(
                    "Basic proxy username must not contain ':'",
                ));
            }
            let password = percent_decode(parsed.password().unwrap_or(""))?;
            let mut credentials = Vec::with_capacity(username.len() + password.len() + 1);
            credentials.extend_from_slice(&username);
            credentials.push(b':');
            credentials.extend_from_slice(&password);
            let encoded = BASE64_STANDARD.encode(credentials);
            Some(Arc::<str>::from(format!("Basic {encoded}")))
        } else {
            None
        };

        let port = parsed
            .port_or_known_default()
            .ok_or(TransportError::InvalidProxy("port is required"))?;
        if port == 0 {
            return Err(TransportError::InvalidProxy("port must not be zero"));
        }
        let authority = match parsed.host().expect("host checked above") {
            Host::Domain(host) => format!("{host}:{port}"),
            Host::Ipv4(host) => format!("{host}:{port}"),
            Host::Ipv6(host) => format!("[{host}]:{port}"),
        };
        let endpoint = format!("{}://{authority}/", parsed.scheme())
            .parse::<Uri>()
            .map_err(|error| TransportError::InvalidProxyEndpoint(error.to_string()))?;

        Ok(Self {
            identity: ProxyIdentity {
                scheme,
                endpoint,
                basic_auth,
            },
        })
    }

    pub(crate) fn identity(&self) -> &ProxyIdentity {
        &self.identity
    }

    fn authorization(&self) -> Option<HeaderValue> {
        self.identity.basic_auth.as_deref().map(|value| {
            // The value is generated from base64, so HeaderValue parsing cannot fail.
            let mut header = HeaderValue::from_str(value)
                .expect("base64 proxy authorization is always a valid header value");
            header.set_sensitive(true);
            header
        })
    }
}

const MAX_CONNECT_REQUEST_BYTES: usize = 16 * 1024;
const MAX_CONNECT_RESPONSE_BYTES: usize = 16 * 1024;

#[derive(Debug)]
struct NoProxyClientAuth;

impl rustls::client::ResolvesClientCert for NoProxyClientAuth {
    fn resolve(
        &self,
        _root_hint_subjects: &[&[u8]],
        _sigschemes: &[rustls::SignatureScheme],
    ) -> Option<Arc<rustls::sign::CertifiedKey>> {
        None
    }

    fn has_certs(&self) -> bool {
        false
    }
}

fn proxy_tls_config(config: &ClientConfig) -> ClientConfig {
    let mut proxy_config = config.clone();
    // Origin mTLS identity is never an identity for the proxy. Preserve the
    // verified server-certificate policy while preventing credential disclosure.
    proxy_config.client_auth_cert_resolver = Arc::new(NoProxyClientAuth);
    proxy_config
}

/// Builds the mandatory fixed-proxy tunnel used by WebSocket connections.
///
/// The returned hook never connects to the target itself. It connects only to the
/// captured, sanitized proxy endpoint, completes CONNECT there, and returns the raw
/// tunnel so the WebSocket layer can apply its own ws/wss handling.
pub(crate) fn websocket_proxy_connect_hook(
    tls_config: Arc<ClientConfig>,
    proxy: ProxyConfig,
) -> crate::websocket::ProxyConnectHook {
    let connector = https_or_http_connector(
        proxy_tls_config(&tls_config),
        false,
        make_http_connector(),
    );
    let proxy_identity = proxy.identity.clone();
    let proxy_endpoint = proxy_identity.endpoint.clone();
    let authorization = proxy.authorization();

    Arc::new(move |route| {
        let connector = connector.clone();
        let proxy_identity = proxy_identity.clone();
        let proxy_endpoint = proxy_endpoint.clone();
        let authorization = authorization.clone();
        Box::pin(async move {
            let routed_proxy = ProxyConfig::parse(route.proxy_url.as_str())
                .map_err(|_| "WebSocket proxy route is not a valid sanitized proxy".to_owned())?;
            if routed_proxy.identity != proxy_identity {
                return Err("WebSocket proxy route does not match the configured proxy".to_owned());
            }

            open_websocket_proxy_tunnel(connector, proxy_endpoint, authorization, route)
                .await
                .map_err(|error| error.to_string())
        })
    })
}

async fn open_websocket_proxy_tunnel(
    mut connector: ProxyEndpointConnector,
    proxy_endpoint: Uri,
    authorization: Option<HeaderValue>,
    route: crate::websocket::ProxyRoute,
) -> Result<crate::websocket::BoxedWebSocketIo, TransportError> {
    let authority = websocket_target_authority(&route)?;
    let request = connect_request(&authority, authorization.as_ref())?;

    std::future::poll_fn(|context| connector.poll_ready(context))
        .await
        .map_err(|error| TransportError::ProxyConnect(error.to_string()))?;
    let stream = connector
        .call(proxy_endpoint)
        .await
        .map_err(|error| TransportError::ProxyConnect(error.to_string()))?;
    let mut stream = TokioIo::new(stream);
    stream
        .write_all(&request)
        .await
        .map_err(|error| TransportError::ProxyConnect(error.to_string()))?;
    stream
        .flush()
        .await
        .map_err(|error| TransportError::ProxyConnect(error.to_string()))?;

    let mut response = Vec::with_capacity(1024);
    let header_end = loop {
        if response.len() == MAX_CONNECT_RESPONSE_BYTES {
            return Err(TransportError::ProxyConnectResponseTooLarge);
        }
        let mut chunk = [0_u8; 1024];
        let remaining = MAX_CONNECT_RESPONSE_BYTES - response.len();
        let chunk_length = remaining.min(chunk.len());
        let count = stream
            .read(&mut chunk[..chunk_length])
            .await
            .map_err(|error| TransportError::ProxyConnect(error.to_string()))?;
        if count == 0 {
            return Err(TransportError::InvalidProxyResponse(
                "connection closed before the response headers completed",
            ));
        }
        response.extend_from_slice(&chunk[..count]);
        if let Some(end) = response
            .windows(4)
            .position(|window| window == b"\r\n\r\n")
            .map(|position| position + 4)
        {
            break end;
        }
    };

    let status = parse_connect_response(&response[..header_end])?;
    match status {
        200 => {}
        407 => return Err(TransportError::ProxyAuthenticationRequired),
        status => return Err(TransportError::ProxyConnectRejected(status)),
    }

    let prefix = response.split_off(header_end);
    Ok(Box::new(PrefixedTunnel {
        prefix,
        prefix_offset: 0,
        inner: stream,
    }))
}

fn websocket_target_authority(
    route: &crate::websocket::ProxyRoute,
) -> Result<String, TransportError> {
    let expected_scheme = if route.target_uses_tls { "wss" } else { "ws" };
    if route.target_url.scheme() != expected_scheme {
        return Err(TransportError::InvalidProxyRoute(
            "target TLS flag does not match the target URL",
        ));
    }
    if route.target_url.port_or_known_default() != Some(route.target_port) {
        return Err(TransportError::InvalidProxyRoute(
            "target port does not match the target URL",
        ));
    }
    if route.target_url.host_str() != Some(route.target_host.as_str()) {
        return Err(TransportError::InvalidProxyRoute(
            "target host does not match the target URL",
        ));
    }

    let host = match route.target_url.host() {
        Some(Host::Domain(host)) => host.to_owned(),
        Some(Host::Ipv4(host)) => host.to_string(),
        Some(Host::Ipv6(host)) => format!("[{host}]"),
        None => return Err(TransportError::InvalidProxyRoute("target host is required")),
    };
    Ok(format!("{host}:{}", route.target_port))
}

fn connect_request(
    authority: &str,
    authorization: Option<&HeaderValue>,
) -> Result<Vec<u8>, TransportError> {
    let authorization_length = authorization
        .map(|header| b"Proxy-Authorization: \r\n".len() + header.as_bytes().len())
        .unwrap_or(0);
    let length = b"CONNECT  HTTP/1.1\r\nHost: \r\n\r\n"
        .len()
        .checked_add(authority.len().saturating_mul(2))
        .and_then(|length| length.checked_add(authorization_length))
        .ok_or(TransportError::ProxyConnectRequestTooLarge)?;
    if length > MAX_CONNECT_REQUEST_BYTES {
        return Err(TransportError::ProxyConnectRequestTooLarge);
    }

    let mut request = Vec::with_capacity(length);
    request.extend_from_slice(b"CONNECT ");
    request.extend_from_slice(authority.as_bytes());
    request.extend_from_slice(b" HTTP/1.1\r\nHost: ");
    request.extend_from_slice(authority.as_bytes());
    request.extend_from_slice(b"\r\n");
    if let Some(header) = authorization {
        request.extend_from_slice(b"Proxy-Authorization: ");
        request.extend_from_slice(header.as_bytes());
        request.extend_from_slice(b"\r\n");
    }
    request.extend_from_slice(b"\r\n");
    Ok(request)
}

fn parse_connect_response(response: &[u8]) -> Result<u16, TransportError> {
    let status_end = response
        .windows(2)
        .position(|window| window == b"\r\n")
        .ok_or(TransportError::InvalidProxyResponse(
            "missing HTTP status line",
        ))?;
    let status_line = std::str::from_utf8(&response[..status_end])
        .map_err(|_| TransportError::InvalidProxyResponse("status line is not ASCII"))?;
    let mut parts = status_line.split_whitespace();
    let version = parts.next();
    let status = parts.next();
    if !matches!(version, Some("HTTP/1.0" | "HTTP/1.1")) {
        return Err(TransportError::InvalidProxyResponse(
            "unsupported HTTP version",
        ));
    }
    let status = status
        .filter(|value| value.len() == 3 && value.bytes().all(|byte| byte.is_ascii_digit()))
        .ok_or(TransportError::InvalidProxyResponse(
            "missing or malformed HTTP status",
        ))?
        .parse::<u16>()
        .map_err(|_| TransportError::InvalidProxyResponse("malformed HTTP status"))?;
    if !(100..=999).contains(&status) {
        return Err(TransportError::InvalidProxyResponse(
            "HTTP status is outside the valid range",
        ));
    }
    Ok(status)
}

struct PrefixedTunnel<S> {
    prefix: Vec<u8>,
    prefix_offset: usize,
    inner: S,
}

impl<S: AsyncRead + Unpin> AsyncRead for PrefixedTunnel<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if self.prefix_offset < self.prefix.len() {
            let count = buffer
                .remaining()
                .min(self.prefix.len() - self.prefix_offset);
            let end = self.prefix_offset + count;
            buffer.put_slice(&self.prefix[self.prefix_offset..end]);
            self.prefix_offset = end;
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut self.inner).poll_read(context, buffer)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for PrefixedTunnel<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(context, buffer)
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(context)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(context)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffers: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write_vectored(context, buffers)
    }
}

fn percent_decode(value: &str) -> Result<Vec<u8>, TransportError> {
    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] != b'%' {
            decoded.push(bytes[index]);
            index += 1;
            continue;
        }
        if index + 2 >= bytes.len() {
            return Err(TransportError::InvalidProxy(
                "userinfo contains invalid percent encoding",
            ));
        }
        let high = hex_value(bytes[index + 1]);
        let low = hex_value(bytes[index + 2]);
        match (high, low) {
            (Some(high), Some(low)) => decoded.push((high << 4) | low),
            _ => {
                return Err(TransportError::InvalidProxy(
                    "userinfo contains invalid percent encoding",
                ))
            }
        }
        index += 3;
    }
    Ok(decoded)
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

#[derive(Clone)]
pub(crate) struct TransportClient {
    kind: TransportKind,
}

#[derive(Clone)]
enum TransportKind {
    Direct(DirectClient),
    Proxy {
        forward: ForwardClient,
        tunnel: TunnelClient,
        authorization: Option<HeaderValue>,
    },
}

impl TransportClient {
    pub(crate) fn build(
        tls_config: &ClientConfig,
        http2: bool,
        proxy: Option<ProxyConfig>,
        max_idle_per_host: Option<usize>,
    ) -> Result<Self, TransportError> {
        let kind = match proxy {
            None => {
                let connector = https_or_http_connector(
                    tls_config.clone(),
                    http2,
                    make_http_connector(),
                );
                let mut builder = Client::builder(TokioExecutor::new());
                if let Some(max_idle) = max_idle_per_host {
                    builder.pool_max_idle_per_host(max_idle);
                }
                TransportKind::Direct(builder.build(connector))
            }
            Some(proxy) => {
                let forwarding_proxy_tls = https_or_http_connector(
                    proxy_tls_config(tls_config),
                    false,
                    make_http_connector(),
                );
                let forward_connector = FixedProxyConnector {
                    inner: forwarding_proxy_tls,
                    proxy_endpoint: proxy.identity.endpoint.clone(),
                };
                let mut forward_builder = Client::builder(TokioExecutor::new());
                if let Some(max_idle) = max_idle_per_host {
                    forward_builder.pool_max_idle_per_host(max_idle);
                }
                let forward = forward_builder.build(forward_connector);

                let tunneling_proxy_tls = https_or_http_connector(
                    proxy_tls_config(tls_config),
                    false,
                    make_http_connector(),
                );
                let mut tunnel = Tunnel::new(proxy.identity.endpoint.clone(), tunneling_proxy_tls);
                let authorization = proxy.authorization();
                if let Some(header) = authorization.clone() {
                    tunnel = tunnel.with_auth(header);
                }
                let tunnel_connector =
                    https_only_connector(tls_config.clone(), http2, tunnel);
                let mut tunnel_builder = Client::builder(TokioExecutor::new());
                if let Some(max_idle) = max_idle_per_host {
                    tunnel_builder.pool_max_idle_per_host(max_idle);
                }
                let tunnel = tunnel_builder.build(tunnel_connector);

                TransportKind::Proxy {
                    forward,
                    tunnel,
                    authorization,
                }
            }
        };

        Ok(Self { kind })
    }

    pub(crate) async fn request(
        &self,
        mut request: Request<RequestBody>,
    ) -> Result<TransportResponse, TransportError> {
        // A caller-supplied proxy header must never survive onto a direct or tunneled
        // origin connection. Fixed-proxy credentials are inserted only on forwarding.
        request.headers_mut().remove(PROXY_AUTHORIZATION);
        match (&self.kind, request.uri().scheme_str()) {
            (TransportKind::Direct(client), Some("http" | "https")) => {
                client.request(request).await.map_err(TransportError::Request)
            }
            (
                TransportKind::Proxy {
                    forward,
                    authorization,
                    ..
                },
                Some("http"),
            ) => {
                if let Some(header) = authorization {
                    request
                        .headers_mut()
                        .insert(PROXY_AUTHORIZATION, header.clone());
                }
                forward.request(request).await.map_err(TransportError::Request)
            }
            (TransportKind::Proxy { tunnel, .. }, Some("https")) => {
                tunnel.request(request).await.map_err(TransportError::Request)
            }
            _ => Err(TransportError::UnsupportedTargetScheme),
        }
    }
}

fn make_http_connector() -> HttpConnector {
    let mut connector = HttpConnector::new();
    connector.enforce_http(false);
    connector.set_nodelay(true);
    connector
}

fn tls_builder(config: ClientConfig) -> HttpsConnectorBuilder<hyper_rustls::builderstates::WantsSchemes> {
    let mut config = config;
    // TLSConfig is transport-independent; ALPN is selected here per client.
    config.alpn_protocols.clear();
    HttpsConnectorBuilder::new().with_tls_config(config)
}

fn https_or_http_connector<C>(
    config: ClientConfig,
    http2: bool,
    inner: C,
) -> HttpsConnector<C> {
    if http2 {
        tls_builder(config)
            .https_or_http()
            .enable_http1()
            .enable_http2()
            .wrap_connector(inner)
    } else {
        tls_builder(config)
            .https_or_http()
            .enable_http1()
            .wrap_connector(inner)
    }
}

fn https_only_connector<C>(
    config: ClientConfig,
    http2: bool,
    inner: C,
) -> HttpsConnector<C> {
    if http2 {
        tls_builder(config)
            .https_only()
            .enable_http1()
            .enable_http2()
            .wrap_connector(inner)
    } else {
        tls_builder(config)
            .https_only()
            .enable_http1()
            .wrap_connector(inner)
    }
}

#[derive(Clone)]
struct FixedProxyConnector<C> {
    inner: C,
    proxy_endpoint: Uri,
}

impl<C> Service<Uri> for FixedProxyConnector<C>
where
    C: Service<Uri> + Send + 'static,
    C::Future: Send + 'static,
    C::Response: Connection + Read + Write + Unpin + Send + 'static,
    C::Error: Send + 'static,
{
    type Response = FixedProxyConnection<C::Response>;
    type Error = C::Error;
    type Future = Pin<
        Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send + 'static>,
    >;

    fn poll_ready(&mut self, context: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(context)
    }

    fn call(&mut self, _destination: Uri) -> Self::Future {
        let connecting = self.inner.call(self.proxy_endpoint.clone());
        Box::pin(async move {
            connecting
                .await
                .map(|inner| FixedProxyConnection { inner })
        })
    }
}

struct FixedProxyConnection<T> {
    inner: T,
}

impl<T: Connection> Connection for FixedProxyConnection<T> {
    fn connected(&self) -> Connected {
        // This metadata makes Hyper serialize HTTP/1 request targets in absolute-form.
        self.inner.connected().proxy(true)
    }
}

impl<T: Read + Unpin> Read for FixedProxyConnection<T> {
    fn poll_read(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: ReadBufCursor<'_>,
    ) -> Poll<Result<(), std::io::Error>> {
        Pin::new(&mut self.get_mut().inner).poll_read(context, buffer)
    }
}

impl<T: Write + Unpin> Write for FixedProxyConnection<T> {
    fn poll_write(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<Result<usize, std::io::Error>> {
        Pin::new(&mut self.get_mut().inner).poll_write(context, buffer)
    }

    fn poll_flush(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Result<(), std::io::Error>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(context)
    }

    fn poll_shutdown(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Result<(), std::io::Error>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(context)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffers: &[std::io::IoSlice<'_>],
    ) -> Poll<Result<usize, std::io::Error>> {
        Pin::new(&mut self.get_mut().inner).poll_write_vectored(context, buffers)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustls::RootCertStore;
    use tokio::net::{TcpListener, TcpStream};

    fn test_tls_config() -> ClientConfig {
        ClientConfig::builder()
            .with_root_certificates(RootCertStore::empty())
            .with_no_client_auth()
    }

    async fn read_request_head(stream: &TcpStream) -> Vec<u8> {
        let mut received = Vec::new();
        let mut buffer = [0_u8; 1024];
        while received.len() < 8192 {
            stream.readable().await.unwrap();
            match stream.try_read(&mut buffer) {
                Ok(0) => break,
                Ok(count) => {
                    received.extend_from_slice(&buffer[..count]);
                    if received.windows(4).any(|window| window == b"\r\n\r\n") {
                        return received;
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
                Err(error) => panic!("proxy fixture read failed: {error}"),
            }
        }
        panic!("proxy request headers exceeded fixture bound or ended early")
    }

    async fn write_all(stream: &TcpStream, bytes: &[u8]) {
        let mut written = 0;
        while written < bytes.len() {
            stream.writable().await.unwrap();
            match stream.try_write(&bytes[written..]) {
                Ok(0) => panic!("proxy fixture socket closed while writing"),
                Ok(count) => written += count,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
                Err(error) => panic!("proxy fixture write failed: {error}"),
            }
        }
    }

    #[test]
    fn proxy_url_is_canonical_and_credentials_affect_identity() {
        let first = ProxyConfig::parse("https://user:p%40ss@EXAMPLE.com").unwrap();
        let same = ProxyConfig::parse("https://user:p%40ss@example.com:443/").unwrap();
        let different = ProxyConfig::parse("https://user:other@example.com/").unwrap();

        assert_eq!(first.identity(), same.identity());
        assert_ne!(first.identity(), different.identity());
        assert_eq!(
            first.identity().endpoint.to_string(),
            "https://example.com:443/"
        );
        assert!(!format!("{:?}", first.identity()).contains("p@ss"));
    }

    #[test]
    fn rejects_unsafe_proxy_urls() {
        for value in [
            "ftp://proxy.example/",
            "http://user:secret@proxy.example/",
            "https://proxy.example/path",
            "https://proxy.example/?query",
            "proxy.example:8080",
            "http:proxy.example",
            "https://proxy.example:0/",
            "https://u%3Aadmin:password@proxy.example/",
        ] {
            assert!(ProxyConfig::parse(value).is_err(), "accepted {value}");
        }
    }

    #[tokio::test]
    async fn anonymous_http_proxy_uses_absolute_form() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let fixture = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let head = read_request_head(&stream).await;
            write_all(
                &stream,
                b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .await;
            String::from_utf8(head).unwrap()
        });

        let proxy = ProxyConfig::parse(&format!("http://{address}/")).unwrap();
        let client =
            TransportClient::build(&test_tls_config(), true, Some(proxy), None).unwrap();
        let request = Request::builder()
            .uri("http://origin.invalid/path?key=value")
            .body(Full::new(Bytes::new()))
            .unwrap();
        let response = client.request(request).await.unwrap();
        assert_eq!(response.status(), hyper::StatusCode::NO_CONTENT);

        let head = fixture.await.unwrap();
        assert!(head.starts_with(
            "GET http://origin.invalid/path?key=value HTTP/1.1\r\n"
        ));
        assert!(!head.to_ascii_lowercase().contains("proxy-authorization:"));
    }

    #[tokio::test]
    async fn https_target_uses_connect_without_direct_fallback() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let fixture = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let head = read_request_head(&stream).await;
            write_all(
                &stream,
                b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .await;
            String::from_utf8(head).unwrap()
        });

        let proxy = ProxyConfig::parse(&format!("http://{address}/")).unwrap();
        let client =
            TransportClient::build(&test_tls_config(), false, Some(proxy), None).unwrap();
        let request = Request::builder()
            .uri("https://origin.invalid/private")
            .body(Full::new(Bytes::new()))
            .unwrap();
        assert!(client.request(request).await.is_err());

        let head = fixture.await.unwrap();
        assert!(head.starts_with("CONNECT origin.invalid:443 HTTP/1.1\r\n"));
        assert!(!head.to_ascii_lowercase().contains("proxy-authorization:"));
    }

    #[test]
    fn connect_auth_is_sensitive_decoded_and_bounded() {
        let proxy = ProxyConfig::parse("https://user:p%40ss@proxy.example/").unwrap();
        let authorization = proxy.authorization().unwrap();
        assert!(authorization.is_sensitive());
        assert_eq!(authorization.as_bytes(), b"Basic dXNlcjpwQHNz");

        let request = connect_request("origin.example:443", Some(&authorization)).unwrap();
        assert_eq!(
            request,
            b"CONNECT origin.example:443 HTTP/1.1\r\n\
Host: origin.example:443\r\n\
Proxy-Authorization: Basic dXNlcjpwQHNz\r\n\r\n"
        );
        assert!(matches!(
            connect_request(&"x".repeat(MAX_CONNECT_REQUEST_BYTES), None),
            Err(TransportError::ProxyConnectRequestTooLarge)
        ));
    }

    #[tokio::test]
    async fn websocket_hook_opens_anonymous_connect_tunnel() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let fixture = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let head = read_request_head(&stream).await;
            write_all(
                &stream,
                b"HTTP/1.1 200 Connection Established\r\n\r\norigin bytes",
            )
            .await;
            String::from_utf8(head).unwrap()
        });

        let proxy_url = format!("http://{address}/");
        let proxy = ProxyConfig::parse(&proxy_url).unwrap();
        let hook = websocket_proxy_connect_hook(Arc::new(test_tls_config()), proxy);
        let mut tunnel = hook(crate::websocket::ProxyRoute {
            proxy_url: Url::parse(&proxy_url).unwrap(),
            target_url: Url::parse("ws://origin.invalid/chat").unwrap(),
            target_host: "origin.invalid".to_owned(),
            target_port: 80,
            target_uses_tls: false,
        })
        .await
        .unwrap();
        let mut payload = Vec::new();
        tunnel.read_to_end(&mut payload).await.unwrap();
        assert_eq!(payload, b"origin bytes");

        let head = fixture.await.unwrap();
        assert!(head.starts_with(
            "CONNECT origin.invalid:80 HTTP/1.1\r\nHost: origin.invalid:80\r\n"
        ));
        assert!(!head.to_ascii_lowercase().contains("proxy-authorization:"));
    }

    #[tokio::test]
    async fn websocket_hook_reports_407_without_direct_fallback() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let fixture = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let head = read_request_head(&stream).await;
            write_all(
                &stream,
                b"HTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: 0\r\n\r\n",
            )
            .await;
            String::from_utf8(head).unwrap()
        });

        let proxy_url = format!("http://{address}/");
        let proxy = ProxyConfig::parse(&proxy_url).unwrap();
        let hook = websocket_proxy_connect_hook(Arc::new(test_tls_config()), proxy);
        let error = match hook(crate::websocket::ProxyRoute {
            proxy_url: Url::parse(&proxy_url).unwrap(),
            target_url: Url::parse("wss://origin.invalid/private").unwrap(),
            target_host: "origin.invalid".to_owned(),
            target_port: 443,
            target_uses_tls: true,
        })
        .await
        {
            Ok(_) => panic!("407 response unexpectedly produced a tunnel"),
            Err(error) => error,
        };
        assert_eq!(error, "proxy authentication required (HTTP 407)");

        let head = fixture.await.unwrap();
        assert!(head.starts_with(
            "CONNECT origin.invalid:443 HTTP/1.1\r\nHost: origin.invalid:443\r\n"
        ));
    }
}
