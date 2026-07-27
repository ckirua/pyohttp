use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures::stream::{SplitSink, SplitStream};
use futures::{SinkExt, StreamExt};
use pyo3::exceptions::{
    PyOSError, PyRuntimeError, PyStopAsyncIteration, PyTimeoutError, PyValueError,
};
use pyo3::prelude::*;
use pyo3::types::{PyAny, PyBytes, PyTuple};
use rustls::ClientConfig;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::sync::{Mutex, Notify};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::header::{
    CONNECTION, COOKIE, HOST, PROXY_AUTHORIZATION, SEC_WEBSOCKET_ACCEPT,
    SEC_WEBSOCKET_EXTENSIONS, SEC_WEBSOCKET_KEY, SEC_WEBSOCKET_PROTOCOL,
    SEC_WEBSOCKET_VERSION, UPGRADE,
};
use tokio_tungstenite::tungstenite::http::{HeaderName, HeaderValue, Request, Response};
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, Message};
use tokio_tungstenite::{client_async_tls_with_config, Connector, MaybeTlsStream, WebSocketStream};
use url::Url;

/// A transport returned by a proxy hook. It must be a transparent byte tunnel to the
/// target host and port in `ProxyRoute`; proxy authentication must be consumed while
/// creating the tunnel and must never be written to the returned origin stream.
pub(crate) trait WebSocketIo: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T> WebSocketIo for T where T: AsyncRead + AsyncWrite + Unpin + Send {}

pub(crate) type BoxedWebSocketIo = Box<dyn WebSocketIo>;
pub(crate) type ProxyConnectFuture = Pin<
    Box<dyn Future<Output = Result<BoxedWebSocketIo, String>> + Send + 'static>,
>;
pub(crate) type ProxyConnectHook =
    Arc<dyn Fn(ProxyRoute) -> ProxyConnectFuture + Send + Sync + 'static>;

#[derive(Clone, Debug)]
pub(crate) struct ProxyRoute {
    pub(crate) proxy_url: Url,
    pub(crate) target_url: Url,
    pub(crate) target_host: String,
    pub(crate) target_port: u16,
    pub(crate) target_uses_tls: bool,
}

#[derive(Clone)]
pub(crate) struct WebSocketProxy {
    url: Url,
    connect: ProxyConnectHook,
}

impl WebSocketProxy {
    pub(crate) fn new(url: String, connect: ProxyConnectHook) -> Result<Self, WebSocketError> {
        let url = Url::parse(&url)
            .map_err(|error| WebSocketError::InvalidConfig(format!("invalid proxy URL: {error}")))?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err(WebSocketError::InvalidConfig(
                "WebSocket proxy URL scheme must be http or https".to_owned(),
            ));
        }
        if url.host_str().is_none() {
            return Err(WebSocketError::InvalidConfig(
                "WebSocket proxy URL must include a host".to_owned(),
            ));
        }
        if url.fragment().is_some() || url.query().is_some() || !matches!(url.path(), "" | "/") {
            return Err(WebSocketError::InvalidConfig(
                "WebSocket proxy URL must not include a path, query, or fragment".to_owned(),
            ));
        }
        let has_credentials = !url.username().is_empty() || url.password().is_some();
        if has_credentials && url.scheme() != "https" {
            return Err(WebSocketError::InvalidConfig(
                "proxy credentials are accepted only for HTTPS proxy URLs".to_owned(),
            ));
        }
        Ok(Self { url, connect })
    }
}

pub(crate) struct WebSocketConnectConfig {
    url: Url,
    headers: Vec<(HeaderName, HeaderValue)>,
    subprotocols: Vec<String>,
    timeout: Option<Duration>,
    tls: Option<Arc<ClientConfig>>,
    proxy: Option<WebSocketProxy>,
    cookie: Option<HeaderValue>,
}

impl WebSocketConnectConfig {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        url: String,
        headers: Vec<(String, String)>,
        subprotocols: Vec<String>,
        timeout: Option<Duration>,
        tls: Option<Arc<ClientConfig>>,
        proxy: Option<WebSocketProxy>,
        cookie: Option<String>,
    ) -> Result<Self, WebSocketError> {
        let url = Url::parse(&url)
            .map_err(|error| WebSocketError::InvalidConfig(format!("invalid WebSocket URL: {error}")))?;
        if !matches!(url.scheme(), "ws" | "wss") {
            return Err(WebSocketError::InvalidConfig(
                "WebSocket URL scheme must be ws or wss".to_owned(),
            ));
        }
        if url.host_str().is_none() {
            return Err(WebSocketError::InvalidConfig(
                "WebSocket URL must include a host".to_owned(),
            ));
        }
        if url.fragment().is_some() {
            return Err(WebSocketError::InvalidConfig(
                "WebSocket URL must not include a fragment".to_owned(),
            ));
        }
        if !url.username().is_empty() || url.password().is_some() {
            return Err(WebSocketError::InvalidConfig(
                "WebSocket URL credentials are not supported".to_owned(),
            ));
        }
        if timeout.is_some_and(|value| value.is_zero()) {
            return Err(WebSocketError::InvalidConfig(
                "WebSocket timeout must be greater than zero".to_owned(),
            ));
        }

        let mut parsed_headers = Vec::with_capacity(headers.len());
        for (name, value) in headers {
            let name = HeaderName::from_bytes(name.as_bytes()).map_err(|error| {
                WebSocketError::InvalidConfig(format!("invalid WebSocket header name: {error}"))
            })?;
            if is_controlled_request_header(&name) {
                return Err(WebSocketError::InvalidConfig(format!(
                    "WebSocket handshake header {name} is controlled by pyohttp"
                )));
            }
            let value = HeaderValue::from_str(&value).map_err(|error| {
                WebSocketError::InvalidConfig(format!("invalid value for WebSocket header {name}: {error}"))
            })?;
            parsed_headers.push((name, value));
        }

        let mut seen_protocols = std::collections::HashSet::with_capacity(subprotocols.len());
        for protocol in &subprotocols {
            if !is_http_token(protocol) {
                return Err(WebSocketError::InvalidConfig(format!(
                    "invalid WebSocket subprotocol {protocol:?}"
                )));
            }
            if !seen_protocols.insert(protocol.clone()) {
                return Err(WebSocketError::InvalidConfig(format!(
                    "duplicate WebSocket subprotocol {protocol:?}"
                )));
            }
        }

        let cookie = cookie
            .map(|value| {
                HeaderValue::from_str(&value).map_err(|error| {
                    WebSocketError::InvalidConfig(format!("invalid outbound Cookie header: {error}"))
                })
            })
            .transpose()?;

        Ok(Self {
            url,
            headers: parsed_headers,
            subprotocols,
            timeout,
            tls,
            proxy,
            cookie,
        })
    }
}

#[derive(Debug)]
pub(crate) enum WebSocketError {
    InvalidConfig(String),
    Timeout,
    Proxy(String),
    Network(String),
    Protocol(String),
    Closed,
    ReceiveInProgress,
}

impl fmt::Display for WebSocketError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(message) => formatter.write_str(message),
            Self::Timeout => formatter.write_str("WebSocket connection timed out"),
            Self::Proxy(message) => write!(formatter, "WebSocket proxy connection failed: {message}"),
            Self::Network(message) => write!(formatter, "WebSocket I/O failed: {message}"),
            Self::Protocol(message) => write!(formatter, "WebSocket protocol error: {message}"),
            Self::Closed => formatter.write_str("WebSocket is closed"),
            Self::ReceiveInProgress => {
                formatter.write_str("another WebSocket receive operation is already active")
            }
        }
    }
}

impl std::error::Error for WebSocketError {}

pub(crate) fn websocket_error_to_py(error: WebSocketError) -> PyErr {
    match error {
        WebSocketError::InvalidConfig(message) => PyValueError::new_err(message),
        WebSocketError::Timeout => PyTimeoutError::new_err("WebSocket connection timed out"),
        WebSocketError::Proxy(message) => {
            PyOSError::new_err(format!("WebSocket proxy connection failed: {message}"))
        }
        WebSocketError::Network(message) => {
            PyOSError::new_err(format!("WebSocket I/O failed: {message}"))
        }
        WebSocketError::Protocol(message) => {
            PyRuntimeError::new_err(format!("WebSocket protocol error: {message}"))
        }
        WebSocketError::Closed => PyRuntimeError::new_err("WebSocket is closed"),
        WebSocketError::ReceiveInProgress => {
            PyRuntimeError::new_err("another WebSocket receive operation is already active")
        }
    }
}

type ConnectedIo = MaybeTlsStream<BoxedWebSocketIo>;
type ConnectedWebSocket = WebSocketStream<ConnectedIo>;
type WebSocketSender = SplitSink<ConnectedWebSocket, Message>;
type WebSocketReceiver = SplitStream<ConnectedWebSocket>;

struct WebSocketCloseState {
    closed: AtomicBool,
    peer_close_received: AtomicBool,
    close_frame_queued: AtomicBool,
    finished: AtomicBool,
    notify: Notify,
}

impl WebSocketCloseState {
    fn new() -> Self {
        Self {
            closed: AtomicBool::new(false),
            peer_close_received: AtomicBool::new(false),
            close_frame_queued: AtomicBool::new(false),
            finished: AtomicBool::new(false),
            notify: Notify::new(),
        }
    }

    fn begin_close(&self) {
        if !self.closed.swap(true, Ordering::AcqRel) {
            // At most one receive can be active. notify_one also stores a permit
            // if close wins the race before `notified()` is first polled.
            self.notify.notify_one();
        }
    }

    fn finish(&self) {
        self.closed.store(true, Ordering::Release);
        self.finished.store(true, Ordering::Release);
        self.notify.notify_one();
    }
}

#[pyclass]
pub(crate) struct WebSocket {
    url: String,
    subprotocol: Option<String>,
    response_headers: HashMap<String, String>,
    raw_response_headers: Vec<(Vec<u8>, Vec<u8>)>,
    sender: Arc<Mutex<WebSocketSender>>,
    receiver: Arc<Mutex<WebSocketReceiver>>,
    close_state: Arc<WebSocketCloseState>,
}

/// Connects only after `WebSocketConnectConfig` has validated all Python-owned input.
/// A supplied proxy hook is mandatory routing: failure never falls back to a direct socket.
pub(crate) async fn connect_websocket(
    config: WebSocketConnectConfig,
) -> Result<WebSocket, WebSocketError> {
    let timeout = config.timeout;
    let operation = connect_websocket_inner(config);
    match timeout {
        Some(duration) => tokio::time::timeout(duration, operation)
            .await
            .map_err(|_| WebSocketError::Timeout)?,
        None => operation.await,
    }
}

async fn connect_websocket_inner(
    config: WebSocketConnectConfig,
) -> Result<WebSocket, WebSocketError> {
    let request = build_handshake_request(&config)?;
    let target_host = config
        .url
        .host_str()
        .expect("validated WebSocket URL has a host")
        .to_owned();
    let target_port = config
        .url
        .port_or_known_default()
        .expect("ws and wss URLs have known default ports");

    let stream: BoxedWebSocketIo = if let Some(proxy) = config.proxy {
        let route = ProxyRoute {
            proxy_url: proxy.url,
            target_url: config.url.clone(),
            target_host,
            target_port,
            target_uses_tls: config.url.scheme() == "wss",
        };
        (proxy.connect)(route)
            .await
            .map_err(WebSocketError::Proxy)?
    } else {
        let stream = TcpStream::connect((target_host.as_str(), target_port))
            .await
            .map_err(|error| WebSocketError::Network(error.to_string()))?;
        stream
            .set_nodelay(true)
            .map_err(|error| WebSocketError::Network(error.to_string()))?;
        Box::new(stream)
    };

    // TLSConfig produces verified configurations. Pin ALPN to HTTP/1.1 because the
    // tungstenite handshake is HTTP/1.1, even if the same config is used by an h2 client.
    let connector = config.tls.map(|tls| {
        let mut websocket_tls = (*tls).clone();
        websocket_tls.alpn_protocols = vec![b"http/1.1".to_vec()];
        Connector::Rustls(Arc::new(websocket_tls))
    });
    let (mut socket, response) = client_async_tls_with_config(request, stream, None, connector)
        .await
        .map_err(|error| WebSocketError::Network(error.to_string()))?;

    let subprotocol = match selected_subprotocol(&response, &config.subprotocols) {
        Ok(value) => value,
        Err(error) => {
            let _ = socket.close(None).await;
            return Err(error);
        }
    };
    let raw_response_headers = raw_headers(&response);
    let response_headers = folded_headers(&raw_response_headers);
    let (sender, receiver) = socket.split();

    Ok(WebSocket {
        url: config.url.into(),
        subprotocol,
        response_headers,
        raw_response_headers,
        sender: Arc::new(Mutex::new(sender)),
        receiver: Arc::new(Mutex::new(receiver)),
        close_state: Arc::new(WebSocketCloseState::new()),
    })
}

fn build_handshake_request(
    config: &WebSocketConnectConfig,
) -> Result<Request<()>, WebSocketError> {
    let mut request = config
        .url
        .as_str()
        .into_client_request()
        .map_err(|error| WebSocketError::InvalidConfig(error.to_string()))?;
    for (name, value) in &config.headers {
        request.headers_mut().append(name.clone(), value.clone());
    }
    if !config.subprotocols.is_empty() {
        let value = HeaderValue::from_str(&config.subprotocols.join(", "))
            .expect("validated WebSocket subprotocols form a valid header value");
        request.headers_mut().insert(SEC_WEBSOCKET_PROTOCOL, value);
    }
    if let Some(cookie) = &config.cookie {
        request.headers_mut().insert(COOKIE, cookie.clone());
    }
    Ok(request)
}

fn is_controlled_request_header(name: &HeaderName) -> bool {
    name == HOST
        || name == CONNECTION
        || name == UPGRADE
        || name == SEC_WEBSOCKET_KEY
        || name == SEC_WEBSOCKET_VERSION
        || name == SEC_WEBSOCKET_ACCEPT
        || name == SEC_WEBSOCKET_EXTENSIONS
        || name == SEC_WEBSOCKET_PROTOCOL
        || name == COOKIE
        || name == PROXY_AUTHORIZATION
}

fn is_http_token(value: &str) -> bool {
    !value.is_empty()
        && value.bytes().all(|byte| {
            byte.is_ascii_alphanumeric()
                || matches!(
                    byte,
                    b'!' | b'#'
                        | b'$'
                        | b'%'
                        | b'&'
                        | b'\''
                        | b'*'
                        | b'+'
                        | b'-'
                        | b'.'
                        | b'^'
                        | b'_'
                        | b'`'
                        | b'|'
                        | b'~'
                )
        })
}

fn selected_subprotocol(
    response: &Response<Option<Vec<u8>>>,
    offered: &[String],
) -> Result<Option<String>, WebSocketError> {
    let mut values = response.headers().get_all(SEC_WEBSOCKET_PROTOCOL).iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(WebSocketError::Protocol(
            "server returned multiple Sec-WebSocket-Protocol headers".to_owned(),
        ));
    }
    let value = value.to_str().map_err(|_| {
        WebSocketError::Protocol("server returned a non-ASCII WebSocket subprotocol".to_owned())
    })?;
    if !is_http_token(value) {
        return Err(WebSocketError::Protocol(
            "server returned an invalid WebSocket subprotocol".to_owned(),
        ));
    }
    if !offered.iter().any(|candidate| candidate == value) {
        return Err(WebSocketError::Protocol(format!(
            "server selected unoffered WebSocket subprotocol {value:?}"
        )));
    }
    Ok(Some(value.to_owned()))
}

fn raw_headers(response: &Response<Option<Vec<u8>>>) -> Vec<(Vec<u8>, Vec<u8>)> {
    response
        .headers()
        .iter()
        .map(|(name, value)| (name.as_str().as_bytes().to_vec(), value.as_bytes().to_vec()))
        .collect()
}

fn folded_headers(raw: &[(Vec<u8>, Vec<u8>)]) -> HashMap<String, String> {
    let mut folded = HashMap::new();
    for (name, value) in raw {
        let name = String::from_utf8_lossy(name).to_ascii_lowercase();
        let value = String::from_utf8_lossy(value);
        folded
            .entry(name)
            .and_modify(|current: &mut String| {
                current.push_str(", ");
                current.push_str(&value);
            })
            .or_insert_with(|| value.into_owned());
    }
    folded
}

enum ReceivedMessage {
    Text(String),
    Binary(Vec<u8>),
    Closed,
}

async fn receive_message(
    receiver: Arc<Mutex<WebSocketReceiver>>,
    sender: Arc<Mutex<WebSocketSender>>,
    close_state: Arc<WebSocketCloseState>,
) -> Result<ReceivedMessage, WebSocketError> {
    if close_state.closed.load(Ordering::Acquire) {
        return Ok(ReceivedMessage::Closed);
    }
    let mut receiver = receiver
        .try_lock_owned()
        .map_err(|_| WebSocketError::ReceiveInProgress)?;
    loop {
        let next = tokio::select! {
            message = receiver.next() => message,
            _ = close_state.notify.notified() => return Ok(ReceivedMessage::Closed),
        };
        match next {
            Some(Ok(Message::Text(value))) => {
                return Ok(ReceivedMessage::Text(value.to_string()));
            }
            Some(Ok(Message::Binary(value))) => {
                return Ok(ReceivedMessage::Binary(value.to_vec()));
            }
            Some(Ok(Message::Close(_))) => {
                close_state.peer_close_received.store(true, Ordering::Release);
                close_state.begin_close();
                // tungstenite queues the mandatory close reply while reading the
                // peer frame. The detached driver survives cancellation of recv.
                drive_close(Arc::clone(&sender), Arc::clone(&close_state), None).await?;
                return Ok(ReceivedMessage::Closed);
            }
            None => {
                close_state.finish();
                return Ok(ReceivedMessage::Closed);
            }
            Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_))) => {}
            Some(Err(error)) => {
                close_state.finish();
                return Err(WebSocketError::Network(error.to_string()));
            }
        }
    }
}

async fn send_message(
    sender: Arc<Mutex<WebSocketSender>>,
    close_state: Arc<WebSocketCloseState>,
    message: Message,
) -> Result<(), WebSocketError> {
    if close_state.closed.load(Ordering::Acquire) {
        return Err(WebSocketError::Closed);
    }
    let mut sender = sender.lock().await;
    if close_state.closed.load(Ordering::Acquire) {
        return Err(WebSocketError::Closed);
    }
    sender.send(message).await.map_err(|error| {
        close_state.finish();
        WebSocketError::Network(error.to_string())
    })
}

async fn close_socket(
    sender: Arc<Mutex<WebSocketSender>>,
    close_state: Arc<WebSocketCloseState>,
    frame: Option<CloseFrame>,
) -> Result<(), WebSocketError> {
    if close_state.finished.load(Ordering::Acquire) {
        return Ok(());
    }
    close_state.begin_close();
    let mut sender = sender.lock().await;
    if close_state.finished.load(Ordering::Acquire) {
        return Ok(());
    }
    if !close_state.peer_close_received.load(Ordering::Acquire)
        && !close_state.close_frame_queued.load(Ordering::Acquire)
    {
        // `feed` queues a frame atomically after sink readiness. Cancellation
        // before readiness queues nothing; after readiness this flag is stored
        // in the same poll, so a later aclose can safely resume with poll_close.
        sender.feed(Message::Close(frame)).await.map_err(|error| {
            close_state.finish();
            WebSocketError::Network(error.to_string())
        })?;
        close_state.close_frame_queued.store(true, Ordering::Release);
    }
    sender.close().await.map_err(|error| {
        close_state.finish();
        WebSocketError::Network(error.to_string())
    })?;
    close_state.finish();
    Ok(())
}

async fn drive_close(
    sender: Arc<Mutex<WebSocketSender>>,
    close_state: Arc<WebSocketCloseState>,
    frame: Option<CloseFrame>,
) -> Result<(), WebSocketError> {
    tokio::spawn(close_socket(sender, close_state, frame))
        .await
        .map_err(|error| {
            WebSocketError::Network(format!("WebSocket close task failed: {error}"))
        })?
}

fn close_frame(code: Option<u16>, reason: Option<String>) -> PyResult<Option<CloseFrame>> {
    let reason = reason.unwrap_or_default();
    if code.is_none() && reason.is_empty() {
        return Ok(None);
    }
    let code = code.unwrap_or(1000);
    if !matches!(
        code,
        1000 | 1001 | 1002 | 1003 | 1007 | 1008 | 1009 | 1010 | 1011 | 1012 | 1013 | 1014
            | 3000..=4999
    ) {
        return Err(PyValueError::new_err(format!(
            "invalid WebSocket close code {code}"
        )));
    }
    if reason.len() > 123 {
        return Err(PyValueError::new_err(
            "WebSocket close reason must be at most 123 UTF-8 bytes",
        ));
    }
    Ok(Some(CloseFrame {
        code: CloseCode::from(code),
        reason: reason.into(),
    }))
}

fn received_to_python(py: Python<'_>, message: ReceivedMessage) -> PyResult<Py<PyAny>> {
    match message {
        ReceivedMessage::Text(value) => Ok(value.into_pyobject(py)?.unbind().into_any()),
        ReceivedMessage::Binary(value) => Ok(PyBytes::new(py, &value).unbind().into_any()),
        ReceivedMessage::Closed => Ok(py.None()),
    }
}
impl WebSocket {
    /// Integration uses the lossless handshake headers to ingest Set-Cookie
    /// before the socket is exposed to Python.
    pub(crate) fn raw_header_items(&self) -> &[(Vec<u8>, Vec<u8>)] {
        &self.raw_response_headers
    }
}


#[pymethods]
impl WebSocket {
    #[getter]
    fn url(&self) -> &str {
        &self.url
    }

    #[getter]
    fn subprotocol(&self) -> Option<&str> {
        self.subprotocol.as_deref()
    }

    #[getter]
    fn response_headers(&self) -> HashMap<String, String> {
        self.response_headers.clone()
    }

    #[getter]
    fn raw_response_headers(&self, py: Python<'_>) -> PyResult<Py<PyTuple>> {
        let mut values = Vec::with_capacity(self.raw_response_headers.len());
        for (name, value) in &self.raw_response_headers {
            values.push(
                PyTuple::new(py, [PyBytes::new(py, name), PyBytes::new(py, value)])?.unbind(),
            );
        }
        Ok(PyTuple::new(py, values)?.unbind())
    }

    #[getter]
    fn closed(&self) -> bool {
        self.close_state.closed.load(Ordering::Acquire)
    }

    fn recv<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let receiver = Arc::clone(&self.receiver);
        let sender = Arc::clone(&self.sender);
        let close_state = Arc::clone(&self.close_state);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let message = receive_message(receiver, sender, close_state)
                .await
                .map_err(websocket_error_to_py)?;
            Python::attach(|py| received_to_python(py, message))
        })
    }

    fn send_text<'py>(&self, py: Python<'py>, text: String) -> PyResult<Bound<'py, PyAny>> {
        let sender = Arc::clone(&self.sender);
        let close_state = Arc::clone(&self.close_state);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            send_message(sender, close_state, Message::Text(text.into()))
                .await
                .map_err(websocket_error_to_py)?;
            Python::attach(|py| Ok(py.None()))
        })
    }

    fn send_bytes<'py>(
        &self,
        py: Python<'py>,
        data: &Bound<'_, PyBytes>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let data = data.as_bytes().to_vec();
        let sender = Arc::clone(&self.sender);
        let close_state = Arc::clone(&self.close_state);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            send_message(sender, close_state, Message::Binary(data.into()))
                .await
                .map_err(websocket_error_to_py)?;
            Python::attach(|py| Ok(py.None()))
        })
    }

    #[pyo3(signature = (payload=None))]
    fn ping<'py>(
        &self,
        py: Python<'py>,
        payload: Option<&Bound<'_, PyBytes>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let payload = payload.map_or_else(Vec::new, |value| value.as_bytes().to_vec());
        if payload.len() > 125 {
            return Err(PyValueError::new_err(
                "WebSocket ping payload must be at most 125 bytes",
            ));
        }
        let sender = Arc::clone(&self.sender);
        let close_state = Arc::clone(&self.close_state);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            send_message(sender, close_state, Message::Ping(payload.into()))
                .await
                .map_err(websocket_error_to_py)?;
            Python::attach(|py| Ok(py.None()))
        })
    }

    #[pyo3(signature = (code=None, reason=None))]
    fn close<'py>(
        &self,
        py: Python<'py>,
        code: Option<u16>,
        reason: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let frame = close_frame(code, reason)?;
        let sender = Arc::clone(&self.sender);
        let close_state = Arc::clone(&self.close_state);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            drive_close(sender, close_state, frame)
                .await
                .map_err(websocket_error_to_py)?;
            Python::attach(|py| Ok(py.None()))
        })
    }

    #[pyo3(signature = (code=None, reason=None))]
    fn aclose<'py>(
        &self,
        py: Python<'py>,
        code: Option<u16>,
        reason: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.close(py, code, reason)
    }

    fn __aiter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn __anext__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let receiver = Arc::clone(&self.receiver);
        let sender = Arc::clone(&self.sender);
        let close_state = Arc::clone(&self.close_state);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            match receive_message(receiver, sender, close_state).await {
                Ok(ReceivedMessage::Closed) => {
                    Err(PyStopAsyncIteration::new_err("WebSocket is closed"))
                }
                Ok(message) => Python::attach(|py| received_to_python(py, message)),
                Err(error) => Err(websocket_error_to_py(error)),
            }
        })
    }

    fn __aenter__<'py>(
        slf: Py<Self>,
        py: Python<'py>,
    ) -> PyResult<Bound<'py, PyAny>> {
        pyo3_async_runtimes::tokio::future_into_py(py, async move { Ok(slf) })
    }

    fn __aexit__<'py>(
        &self,
        py: Python<'py>,
        _ty: Option<Py<PyAny>>,
        _value: Option<Py<PyAny>>,
        _traceback: Option<Py<PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.aclose(py, None, None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use tokio::net::TcpListener;
    use tokio_tungstenite::{accept_hdr_async, tungstenite};

    fn config(
        url: String,
        headers: Vec<(String, String)>,
        subprotocols: Vec<String>,
        proxy: Option<WebSocketProxy>,
    ) -> Result<WebSocketConnectConfig, WebSocketError> {
        WebSocketConnectConfig::new(
            url,
            headers,
            subprotocols,
            Some(Duration::from_secs(5)),
            None,
            proxy,
            None,
        )
    }

    #[test]
    fn rejects_controlled_handshake_headers() {
        for name in [
            "Host",
            "Proxy-Authorization",
            "Connection",
            "Upgrade",
            "Sec-WebSocket-Key",
            "Sec-WebSocket-Version",
            "Sec-WebSocket-Accept",
            "Sec-WebSocket-Extensions",
            "Sec-WebSocket-Protocol",
            "Cookie",
        ] {
            let error = config(
                "ws://localhost/".to_owned(),
                vec![(name.to_owned(), "override".to_owned())],
                Vec::new(),
                None,
            )
            .err()
            .expect("controlled header must be rejected");
            assert!(matches!(error, WebSocketError::InvalidConfig(_)));
        }
    }

    #[tokio::test]
    async fn connects_exchanges_messages_and_preserves_response_headers() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = accept_hdr_async(
                stream,
                |request: &tungstenite::handshake::server::Request,
                 mut response: tungstenite::handshake::server::Response| {
                    assert_eq!(request.headers()["x-order"], "first");
                    assert_eq!(
                        request
                            .headers()
                            .get_all("x-order")
                            .iter()
                            .nth(1)
                            .unwrap(),
                        "second"
                    );
                    assert_eq!(request.headers()[SEC_WEBSOCKET_PROTOCOL], "chat");
                    response
                        .headers_mut()
                        .insert(SEC_WEBSOCKET_PROTOCOL, HeaderValue::from_static("chat"));
                    response
                        .headers_mut()
                        .append("x-duplicate", HeaderValue::from_static("one"));
                    response
                        .headers_mut()
                        .append("x-duplicate", HeaderValue::from_static("two"));
                    Ok(response)
                },
            )
            .await
            .unwrap();
            let message = socket.next().await.unwrap().unwrap();
            assert_eq!(message, Message::Text("hello".into()));
            socket.send(message).await.unwrap();
            let message = socket.next().await.unwrap().unwrap();
            assert!(matches!(message, Message::Close(_)));
        });

        let socket = connect_websocket(
            config(
                format!("ws://{address}/echo"),
                vec![
                    ("x-order".to_owned(), "first".to_owned()),
                    ("x-order".to_owned(), "second".to_owned()),
                ],
                vec!["chat".to_owned()],
                None,
            )
            .unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(socket.subprotocol.as_deref(), Some("chat"));
        assert_eq!(socket.response_headers["x-duplicate"], "one, two");
        assert_eq!(
            socket
                .raw_response_headers
                .iter()
                .filter(|(name, _)| name == b"x-duplicate")
                .count(),
            2
        );

        let receiver_guard = Arc::clone(&socket.receiver).try_lock_owned().unwrap();
        let error = receive_message(
            Arc::clone(&socket.receiver),
            Arc::clone(&socket.sender),
            Arc::clone(&socket.close_state),
        )
        .await
        .err()
        .expect("a second active receive must be rejected");
        assert!(matches!(error, WebSocketError::ReceiveInProgress));
        drop(receiver_guard);

        send_message(
            Arc::clone(&socket.sender),
            Arc::clone(&socket.close_state),
            Message::Text("hello".into()),
        )
        .await
        .unwrap();
        match receive_message(
            Arc::clone(&socket.receiver),
            Arc::clone(&socket.sender),
            Arc::clone(&socket.close_state),
        )
        .await
        .unwrap()
        {
            ReceivedMessage::Text(value) => assert_eq!(value, "hello"),
            _ => panic!("expected echoed text message"),
        }
        let sender_guard = socket.sender.lock().await;
        let interrupted_close = tokio::spawn(close_socket(
            Arc::clone(&socket.sender),
            Arc::clone(&socket.close_state),
            None,
        ));
        tokio::task::yield_now().await;
        assert!(socket.close_state.closed.load(Ordering::Acquire));
        interrupted_close.abort();
        let _ = interrupted_close.await;
        drop(sender_guard);
        close_socket(
            Arc::clone(&socket.sender),
            Arc::clone(&socket.close_state),
            None,
        )
        .await
        .unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn peer_close_is_replied_to_and_flushed() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            socket.send(Message::Close(None)).await.unwrap();
            let reply = tokio::time::timeout(Duration::from_secs(2), socket.next())
                .await
                .expect("client must flush the close reply")
                .expect("client must send a close reply")
                .unwrap();
            assert!(matches!(reply, Message::Close(_)));
        });

        let socket = connect_websocket(
            config(
                format!("ws://{address}/"),
                Vec::new(),
                Vec::new(),
                None,
            )
            .unwrap(),
        )
        .await
        .unwrap();
        assert!(matches!(
            receive_message(
                Arc::clone(&socket.receiver),
                Arc::clone(&socket.sender),
                Arc::clone(&socket.close_state),
            )
            .await
            .unwrap(),
            ReceivedMessage::Closed
        ));
        assert!(socket.close_state.finished.load(Ordering::Acquire));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn wss_never_downgrades_to_a_plaintext_handshake() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut first_byte = [0_u8; 1];
            loop {
                stream.readable().await.unwrap();
                match stream.try_read(&mut first_byte) {
                    Ok(1) => break,
                    Ok(_) => continue,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => continue,
                    Err(error) => panic!("could not read client handshake: {error}"),
                }
            }
            assert_eq!(
                first_byte[0], 22,
                "wss must begin with a TLS handshake, never an HTTP GET"
            );
        });

        let error = connect_websocket(
            config(
                format!("wss://{address}/"),
                Vec::new(),
                Vec::new(),
                None,
            )
            .unwrap(),
        )
        .await
        .err()
        .expect("the intentionally incomplete TLS peer must fail");
        assert!(matches!(error, WebSocketError::Network(_)));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn a_requested_proxy_never_falls_back_to_direct_routing() {
        let calls = Arc::new(AtomicUsize::new(0));
        let hook_calls = Arc::clone(&calls);
        let hook: ProxyConnectHook = Arc::new(move |route| {
            assert_eq!(route.proxy_url.as_str(), "http://127.0.0.1:8080/");
            assert_eq!(route.target_host, "127.0.0.1");
            assert_eq!(route.target_port, 9);
            assert!(!route.target_uses_tls);
            hook_calls.fetch_add(1, Ordering::Relaxed);
            Box::pin(async {
                Err::<BoxedWebSocketIo, String>("proxy route unavailable".to_owned())
            })
        });
        let proxy =
            WebSocketProxy::new("http://127.0.0.1:8080".to_owned(), hook).unwrap();
        let error = connect_websocket(
            config(
                "ws://127.0.0.1:9/".to_owned(),
                Vec::new(),
                Vec::new(),
                Some(proxy),
            )
            .unwrap(),
        )
        .await
        .err()
        .expect("proxy failure must be returned");
        assert!(matches!(error, WebSocketError::Proxy(_)));
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }
}
