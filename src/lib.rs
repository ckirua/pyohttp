mod cookies;
mod multipart;
mod tls;
mod transport;
mod websocket;

use std::any::Any;
use std::collections::HashMap;
#[cfg(feature = "diagnostics")]
use std::collections::VecDeque;
use std::fmt;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::{
    Arc, Mutex as StdMutex, RwLock as StdRwLock,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use std::time::Duration;
#[cfg(feature = "diagnostics")]
use std::time::Instant;

use cookies::{CookieJar, cookie_header_for_url, ingest_set_cookie_headers};
use futures::{FutureExt, StreamExt, stream::FuturesUnordered};
use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::header::{
    AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE, COOKIE, HOST, HeaderName, HeaderValue, LOCATION,
    SET_COOKIE,
};
use hyper::{HeaderMap, Method, Request as HttpRequest, StatusCode, Uri, Version};
use multipart::Multipart;
use pyo3::exceptions::{
    PyOSError, PyRuntimeError, PyStopAsyncIteration, PyTimeoutError, PyValueError,
};
use pyo3::prelude::*;
use pyo3::types::{PyAny, PyBytes, PyDict, PyList, PyModule, PyTuple};
use rustls::ClientConfig;
use tls::TLSConfig;
use tokio::sync::{Mutex, Notify};
use transport::{ProxyConfig, ProxyIdentity, TransportClient};
use websocket::{WebSocket, WebSocketConnectConfig, WebSocketProxy, connect_websocket, websocket_error_to_py};

#[derive(Debug)]
enum FetchError {
    Cancelled,
    Closed,
    InvalidUrl(String),
    Network(String),
    Body(String),
    Timeout,
    Redirects,
}

impl fmt::Display for FetchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Cancelled => f.write_str("request cancelled"),
            Self::Closed => f.write_str("client is closed"),
            Self::InvalidUrl(value) | Self::Network(value) | Self::Body(value) => f.write_str(value),
            Self::Timeout => f.write_str("request timed out"),
            Self::Redirects => f.write_str("maximum redirect limit (10) exceeded"),
        }
    }
}

fn map_error_with_message(error: FetchError, message: String) -> PyErr {
    match error {
        FetchError::InvalidUrl(_) => PyValueError::new_err(message),
        FetchError::Network(_) => PyOSError::new_err(message),
        FetchError::Body(_) => PyRuntimeError::new_err(message),
        FetchError::Timeout => PyTimeoutError::new_err(message),
        FetchError::Cancelled | FetchError::Redirects | FetchError::Closed => {
            PyRuntimeError::new_err(message)
        }
    }
}

fn map_error(error: FetchError) -> PyErr {
    let message = error.to_string();
    map_error_with_message(error, message)
}

fn map_get_many_error(index: usize, error: FetchError) -> PyErr {
    let message = format!("get_many input index {index}: {error}");
    map_error_with_message(error, message)
}

fn parse_url(url: &str) -> Result<Uri, FetchError> {
    let uri: Uri = url
        .parse()
        .map_err(|error| FetchError::InvalidUrl(format!("invalid URL {url:?}: {error}")))?;
    match uri.scheme_str() {
        Some("http") | Some("https") => {}
        Some(scheme) => {
            return Err(FetchError::InvalidUrl(format!(
                "unsupported URL scheme {scheme:?}"
            )));
        }
        None => {
            return Err(FetchError::InvalidUrl(
                "URL must be absolute and include http:// or https://".into(),
            ));
        }
    }
    if uri.authority().is_none() {
        return Err(FetchError::InvalidUrl("URL must include a host".into()));
    }
    Ok(uri)
}

fn default_tls_config() -> Result<ClientConfig, FetchError> {
    tls::default_client_config()
        .map_err(|error| FetchError::Network(format!("failed to configure TLS: {error}")))
}

fn selected_tls_config(py: Python<'_>, tls: Option<&Py<TLSConfig>>) -> Result<ClientConfig, FetchError> {
    match tls {
        Some(config) => Ok(config.borrow(py).client_config()),
        None => default_tls_config(),
    }
}

const PROXY_TRANSPORT_CACHE_CAPACITY: usize = 16;

struct ProxyTransportCacheEntry {
    client: TransportClient,
    last_used: AtomicU64,
}

struct ProxyTransportCache {
    transports: HashMap<ProxyIdentity, ProxyTransportCacheEntry>,
}

impl ProxyTransportCache {
    fn new() -> Self {
        Self {
            transports: HashMap::with_capacity(PROXY_TRANSPORT_CACHE_CAPACITY),
        }
    }

    fn get(&self, identity: &ProxyIdentity, access_stamp: u64) -> Option<TransportClient> {
        let entry = self.transports.get(identity)?;
        entry.last_used.fetch_max(access_stamp, Ordering::Relaxed);
        Some(entry.client.clone())
    }

    fn insert(
        &mut self,
        identity: ProxyIdentity,
        client: TransportClient,
        access_stamp: u64,
    ) -> TransportClient {
        if self.transports.len() == PROXY_TRANSPORT_CACHE_CAPACITY {
            let oldest = self
                .transports
                .iter()
                .min_by_key(|(_, entry)| entry.last_used.load(Ordering::Relaxed))
                .map(|(identity, _)| identity.clone())
                .expect("full proxy transport cache must have an oldest entry");
            self.transports.remove(&oldest);
        }
        self.transports.insert(
            identity,
            ProxyTransportCacheEntry {
                client: client.clone(),
                last_used: AtomicU64::new(access_stamp),
            },
        );
        client
    }

    fn renormalize_access_stamps(&mut self) -> u64 {
        let mut entries = self.transports.values_mut().collect::<Vec<_>>();
        entries.sort_unstable_by_key(|entry| entry.last_used.load(Ordering::Relaxed));
        for (index, entry) in entries.into_iter().enumerate() {
            entry.last_used.store(index as u64 + 1, Ordering::Relaxed);
        }
        self.transports.len() as u64
    }
}

struct RuntimeConfig {
    tls: Arc<ClientConfig>,
    http2: bool,
    max_idle_per_host: Option<usize>,
    direct: TransportClient,
    proxies: StdRwLock<ProxyTransportCache>,
    proxy_access_clock: AtomicU64,
}

impl RuntimeConfig {
    fn new(tls: ClientConfig, http2: bool, max_idle_per_host: Option<usize>) -> Result<Self, FetchError> {
        let tls = Arc::new(tls);
        let direct = TransportClient::build(&tls, http2, None, max_idle_per_host)
            .map_err(|error| FetchError::Network(error.to_string()))?;
        Ok(Self {
            tls,
            http2,
            max_idle_per_host,
            direct,
            proxies: StdRwLock::new(ProxyTransportCache::new()),
            proxy_access_clock: AtomicU64::new(0),
        })
    }

    fn next_proxy_access_stamp(&self) -> Option<u64> {
        self.proxy_access_clock
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |stamp| {
                stamp.checked_add(1)
            })
            .ok()
            .map(|stamp| stamp + 1)
    }

    fn next_proxy_access_stamp_under_write_lock(
        &self,
        proxies: &mut ProxyTransportCache,
    ) -> u64 {
        if self.proxy_access_clock.load(Ordering::Relaxed) == u64::MAX {
            let latest_stamp = proxies.renormalize_access_stamps();
            self.proxy_access_clock
                .store(latest_stamp, Ordering::Relaxed);
        }
        self.next_proxy_access_stamp()
            .expect("proxy access clock was renormalized before increment")
    }

    fn proxy_transport(&self, proxy: &ProxyConfig) -> Result<TransportClient, FetchError> {
        let identity = proxy.identity();
        let overflowed_hit = {
            let proxies = self
                .proxies
                .read()
                .expect("proxy transport cache lock poisoned");
            if let Some(entry) = proxies.transports.get(identity) {
                if let Some(access_stamp) = self.next_proxy_access_stamp() {
                    entry
                        .last_used
                        .fetch_max(access_stamp, Ordering::Relaxed);
                    return Ok(entry.client.clone());
                }
                true
            } else {
                false
            }
        };

        if overflowed_hit {
            let mut proxies = self
                .proxies
                .write()
                .expect("proxy transport cache lock poisoned");
            let access_stamp = self.next_proxy_access_stamp_under_write_lock(&mut proxies);
            if let Some(client) = proxies.get(identity, access_stamp) {
                return Ok(client);
            }
        }

        let client = TransportClient::build(
            &self.tls,
            self.http2,
            Some(proxy.clone()),
            self.max_idle_per_host,
        )
        .map_err(|error| FetchError::Network(error.to_string()))?;
        let mut proxies = self
            .proxies
            .write()
            .expect("proxy transport cache lock poisoned");
        let access_stamp = self.next_proxy_access_stamp_under_write_lock(&mut proxies);
        if let Some(cached) = proxies.get(identity, access_stamp) {
            return Ok(cached);
        }
        Ok(proxies.insert(identity.clone(), client, access_stamp))
    }
}

struct PreparedRequestTemplate {
    method: Method,
    url: Uri,
    headers: Vec<(HeaderName, HeaderValue)>,
    timeout: Option<Duration>,
    follow_redirects: bool,
    proxy: Option<ProxyConfig>,
}

#[derive(Clone)]
struct ParsedRequest {
    template: Arc<PreparedRequestTemplate>,
    method: Method,
    url: Uri,
    headers: Vec<(HeaderName, HeaderValue)>,
    body: Bytes,
}

fn parse_header_input(headers: Option<&Bound<'_, PyAny>>) -> PyResult<Vec<(String, String)>> {
    let Some(headers) = headers else {
        return Ok(Vec::new());
    };
    if let Ok(items) = headers.call_method0("items") {
        return items.extract::<Vec<(String, String)>>().map_err(|_| {
            PyValueError::new_err("headers mapping must contain str names and str values")
        });
    }
    headers.extract::<Vec<(String, String)>>().map_err(|_| {
        PyValueError::new_err("headers must be a mapping or a sequence of (str, str) pairs")
    })
}

fn folded_string_headers(headers: &[(String, String)]) -> HashMap<String, String> {
    let mut result = HashMap::new();
    for (name, value) in headers {
        result
            .entry(name.to_ascii_lowercase())
            .and_modify(|old: &mut String| {
                old.push_str(", ");
                old.push_str(value);
            })
            .or_insert_with(|| value.clone());
    }
    result
}

fn parse_hyper_headers(headers: &[(String, String)]) -> PyResult<Vec<(HeaderName, HeaderValue)>> {
    headers
        .iter()
        .map(|(name, value)| {
            let name = HeaderName::from_bytes(name.as_bytes()).map_err(|error| {
                PyValueError::new_err(format!("invalid header name {name:?}: {error}"))
            })?;
            let value = HeaderValue::from_str(value).map_err(|error| {
                PyValueError::new_err(format!("invalid header value for {name:?}: {error}"))
            })?;
            Ok((name, value))
        })
        .collect()
}

fn py_value_bytes(_py: Python<'_>, value: &Bound<'_, PyAny>, label: &str) -> PyResult<Bytes> {
    if let Ok(value) = value.extract::<Vec<u8>>() {
        return Ok(Bytes::from(value));
    }
    if let Ok(value) = value.extract::<String>() {
        return Ok(Bytes::from(value.into_bytes()));
    }
    Err(PyValueError::new_err(format!("{label} must be bytes or str")))
}

fn parse_request(py: Python<'_>, req: &Request) -> PyResult<ParsedRequest> {
    let body = match (&req.content, &req.json, &req.multipart) {
        (Some(_), Some(_), _) => {
            return Err(PyValueError::new_err(
                "content and json are mutually exclusive",
            ));
        }
        (Some(_), _, Some(_)) | (_, Some(_), Some(_)) => {
            return Err(PyValueError::new_err(
                "multipart is mutually exclusive with content and json",
            ));
        }
        (Some(value), None, None) => py_value_bytes(py, value.bind(py), "content")?,
        (None, Some(value), None) => {
            let json = py
                .import("json")?
                .call_method1("dumps", (value.bind(py),))?
                .extract::<String>()?;
            Bytes::from(json.into_bytes())
        }
        (None, None, Some(value)) => Bytes::from(value.borrow(py).encoded_body()),
        (None, None, None) => Bytes::new(),
    };
    let template = Arc::clone(&req.prepared);
    Ok(ParsedRequest {
        method: template.method.clone(),
        url: template.url.clone(),
        headers: template.headers.clone(),
        body,
        template,
    })
}

fn make_http_request(parsed: &ParsedRequest, cookie: Option<String>) -> Result<HttpRequest<Full<Bytes>>, FetchError> {
    let mut builder = HttpRequest::builder()
        .method(parsed.method.clone())
        .uri(parsed.url.clone());
    for (name, value) in &parsed.headers {
        builder = builder.header(name, value);
    }
    if !parsed.headers.iter().any(|(name, _)| name == COOKIE) {
        if let Some(cookie) = cookie {
            let value = HeaderValue::from_str(&cookie)
                .map_err(|error| FetchError::InvalidUrl(format!("invalid Cookie header: {error}")))?;
            builder = builder.header(COOKIE, value);
        }
    }
    builder
        .body(Full::new(parsed.body.clone()))
        .map_err(|error| FetchError::InvalidUrl(format!("failed to construct request: {error}")))
}

fn raw_set_cookie_headers(headers: &HeaderMap) -> Vec<(Vec<u8>, Vec<u8>)> {
    headers
        .get_all(SET_COOKIE)
        .iter()
        .map(|value| (b"set-cookie".to_vec(), value.as_bytes().to_vec()))
        .collect()
}

fn folded_response_headers(headers: &HeaderMap) -> HashMap<String, String> {
    let mut result: HashMap<String, String> = HashMap::new();
    for (name, value) in headers {
        let name = name.as_str();
        let value = value.to_str().unwrap_or("");
        if let Some(old) = result.get_mut(name) {
            old.push_str(", ");
            old.push_str(value);
        } else {
            result.insert(name.to_owned(), value.to_owned());
        }
    }
    result
}

fn http_version(version: Version) -> String {
    match version {
        Version::HTTP_09 => "HTTP/0.9",
        Version::HTTP_10 => "HTTP/1.0",
        Version::HTTP_11 => "HTTP/1.1",
        Version::HTTP_2 => "HTTP/2",
        Version::HTTP_3 => "HTTP/3",
        _ => "HTTP/unknown",
    }
    .to_owned()
}

async fn fetch_once(
    runtime: &RuntimeConfig,
    parsed: &ParsedRequest,
    cookie_jar: Option<&CookieJar>,
) -> Result<hyper::Response<Incoming>, FetchError> {
    let cookie = match cookie_jar {
        Some(jar) if !parsed.headers.iter().any(|(name, _)| name == COOKIE) => {
            cookie_header_for_url(jar, &parsed.url.to_string())
                .map_err(|error| FetchError::InvalidUrl(error.to_string()))?
        }
        _ => None,
    };
    let request = make_http_request(parsed, cookie)?;
    let result = match parsed.template.proxy.as_ref() {
        Some(proxy) => {
            let client = runtime.proxy_transport(proxy)?;
            client.request(request).await
        }
        None => runtime.direct.request(request).await,
    };
    result.map_err(|error| FetchError::Network(error.to_string()))
}

fn redirected_uri(base: &Uri, location: &str) -> Result<Uri, FetchError> {
    if let Ok(uri) = location.parse::<Uri>() {
        if uri.scheme().is_some() {
            return parse_url(location).map(|_| uri);
        }
    }
    let base = url::Url::parse(&base.to_string())
        .map_err(|error| FetchError::InvalidUrl(error.to_string()))?;
    let joined = base
        .join(location)
        .map_err(|error| FetchError::InvalidUrl(format!("invalid redirect location: {error}")))?;
    let uri = joined
        .as_str()
        .parse::<Uri>()
        .map_err(|error| FetchError::InvalidUrl(format!("invalid redirect URL: {error}")))?;
    parse_url(&uri.to_string()).map(|_| uri)
}

async fn fetch_final_response(
    runtime: &RuntimeConfig,
    original: ParsedRequest,
    cookie_jar: Option<&CookieJar>,
) -> Result<(hyper::Response<Incoming>, Uri), FetchError> {
    let mut parsed = original;
    for redirect in 0..=10 {
        let response = fetch_once(runtime, &parsed, cookie_jar).await?;
        let status = response.status();
        if let Some(jar) = cookie_jar {
            let raw_headers = raw_set_cookie_headers(response.headers());
            ingest_set_cookie_headers(jar, &parsed.url.to_string(), &raw_headers)
                .map_err(|error| FetchError::InvalidUrl(error.to_string()))?;
        }
        if parsed.template.follow_redirects && status.is_redirection() {
            if redirect == 10 {
                return Err(FetchError::Redirects);
            }
            if let Some(location) = response.headers().get(LOCATION).and_then(|value| value.to_str().ok()) {
                let next = redirected_uri(&parsed.url, location)?;
                if parsed.url.authority() != next.authority() {
                    parsed.headers.retain(|(name, _)| {
                        name != AUTHORIZATION && name != COOKIE && name != HOST
                    });
                }
                let rewrite_to_get = matches!(
                    status,
                    StatusCode::MOVED_PERMANENTLY | StatusCode::FOUND
                ) && parsed.method == Method::POST
                    || status == StatusCode::SEE_OTHER && parsed.method != Method::HEAD;
                if rewrite_to_get {
                    parsed.method = Method::GET;
                    parsed.body = Bytes::new();
                    parsed.headers.retain(|(name, _)| {
                        name != CONTENT_LENGTH && name != CONTENT_TYPE
                    });
                }
                let _ = response.into_body().collect().await;
                parsed.url = next;
                continue;
            }
        }
        return Ok((response, parsed.url));
    }
    Err(FetchError::Redirects)
}

async fn run_with_timeout<T>(
    timeout: Option<Duration>,
    work: impl Future<Output = Result<T, FetchError>>,
) -> Result<T, FetchError> {
    match timeout {
        Some(duration) => tokio::time::timeout(duration, work)
            .await
            .map_err(|_| FetchError::Timeout)?,
        None => work.await,
    }
}

async fn fetch_final_with_timeout(
    runtime: &RuntimeConfig,
    parsed: ParsedRequest,
    cookie_jar: Option<&CookieJar>,
) -> Result<(hyper::Response<Incoming>, Uri), FetchError> {
    let timeout = parsed.template.timeout;
    let work = fetch_final_response(runtime, parsed, cookie_jar);
    run_with_timeout(timeout, work).await
}

struct RawResponse {
    status: StatusCode,
    headers: HeaderMap,
    body: Bytes,
    url: String,
    http_version: String,
}

async fn fetch_complete(
    runtime: &RuntimeConfig,
    parsed: ParsedRequest,
    cookie_jar: Option<&CookieJar>,
) -> Result<RawResponse, FetchError> {
    let timeout = parsed.template.timeout;
    let work = async {
        let (response, url) = fetch_final_response(runtime, parsed, cookie_jar).await?;
        let (parts, body) = response.into_parts();
        let body = body
            .collect()
            .await
            .map_err(|error| FetchError::Body(format!("failed to read complete HTTP body: {error}")))?
            .to_bytes();
        Ok(RawResponse {
            status: parts.status,
            headers: parts.headers,
            body,
            url: url.to_string(),
            http_version: http_version(parts.version),
        })
    };
    run_with_timeout(timeout, work).await
}

async fn fetch_legacy_complete(
    runtime: &RuntimeConfig,
    parsed: ParsedRequest,
) -> Result<(StatusCode, Bytes), FetchError> {
    let timeout = parsed.template.timeout;
    let work = async {
        let (response, _) = fetch_final_response(runtime, parsed, None).await?;
        let status = response.status();
        let body = response
            .into_body()
            .collect()
            .await
            .map_err(|error| FetchError::Body(format!("failed to read complete HTTP body: {error}")))?
            .to_bytes();
        Ok((status, body))
    };
    run_with_timeout(timeout, work).await
}
async fn fetch_legacy_lean(
    runtime: &RuntimeConfig,
    parsed: ParsedRequest,
) -> Result<(StatusCode, Bytes), FetchError> {
    let timeout = parsed.template.timeout;
    let work = async {
        let (status, body) = if parsed.template.follow_redirects {
            let (response, _) = fetch_final_response(runtime, parsed, None).await?;
            let status = response.status();
            let body = response
                .into_body()
                .collect()
                .await
                .map_err(|error| FetchError::Body(format!("failed to read complete HTTP body: {error}")))?
                .to_bytes();
            (status, body)
        } else {
            let request = HttpRequest::builder()
                .method(Method::GET)
                .uri(parsed.url.clone())
                .body(Full::new(Bytes::new()))
                .map_err(|error| FetchError::InvalidUrl(format!("failed to construct request: {error}")))?;
            let response = runtime
                .direct
                .request(request)
                .await
                .map_err(|error| FetchError::Network(error.to_string()))?;
            let status = response.status();
            let body = response
                .into_body()
                .collect()
                .await
                .map_err(|error| FetchError::Body(format!("failed to read complete HTTP body: {error}")))?
                .to_bytes();
            (status, body)
        };
        Ok((status, body))
    };
    run_with_timeout(timeout, work).await
}


fn fetch_indexed_legacy<'a>(
    runtime: &'a RuntimeConfig,
    index: usize,
    request: ParsedRequest,
) -> impl Future<Output = (usize, Result<(StatusCode, Bytes), FetchError>)> + 'a {
    fetch_legacy_lean(runtime, request).map(move |result| (index, result))
}


fn string_pairs_tuple(py: Python<'_>, pairs: &[(String, String)]) -> PyResult<Py<PyTuple>> {
    let values = pairs
        .iter()
        .map(|(name, value)| (name.as_str(), value.as_str()))
        .collect::<Vec<_>>();
    Ok(PyTuple::new(py, values)?.unbind())
}

fn raw_headers_tuple(py: Python<'_>, headers: &HeaderMap) -> PyResult<Py<PyTuple>> {
    let mut values = Vec::with_capacity(headers.len());
    for (name, value) in headers {
        values.push(
            PyTuple::new(
                py,
                [
                    PyBytes::new(py, name.as_str().as_bytes()),
                    PyBytes::new(py, value.as_bytes()),
                ],
            )?
            .unbind(),
        );
    }
    Ok(PyTuple::new(py, values)?.unbind())
}

#[pyclass]
struct Request {
    method: String,
    url: String,
    header_items: Vec<(String, String)>,
    params: HashMap<String, String>,
    content: Option<Py<PyAny>>,
    json: Option<Py<PyAny>>,
    timeout: Option<f64>,
    follow_redirects: bool,
    proxy: Option<String>,
    multipart: Option<Py<Multipart>>,
    prepared: Arc<PreparedRequestTemplate>,
}

#[pymethods]
impl Request {
    #[new]
    #[pyo3(signature=(method, url, headers=None, params=None, content=None, json=None, timeout=None, follow_redirects=true, proxy=None, multipart=None))]
    fn new(
        py: Python<'_>,
        method: String,
        url: String,
        headers: Option<&Bound<'_, PyAny>>,
        params: Option<HashMap<String, String>>,
        content: Option<Py<PyAny>>,
        json: Option<Py<PyAny>>,
        timeout: Option<f64>,
        follow_redirects: bool,
        proxy: Option<String>,
        multipart: Option<Py<Multipart>>,
    ) -> PyResult<Self> {
        let method = method.to_ascii_uppercase();
        let prepared_method = Method::from_bytes(method.as_bytes())
            .map_err(|error| PyValueError::new_err(format!("invalid HTTP method: {error}")))?;
        let mut prepared_url = parse_url(&url).map_err(map_error)?;
        if content.is_some() && json.is_some() {
            return Err(PyValueError::new_err(
                "content and json are mutually exclusive",
            ));
        }
        if multipart.is_some() && (content.is_some() || json.is_some()) {
            return Err(PyValueError::new_err(
                "multipart is mutually exclusive with content and json",
            ));
        }
        let prepared_timeout = timeout
            .map(|value| {
                if !value.is_finite() || value <= 0.0 {
                    Err(PyValueError::new_err(
                        "timeout must be a finite positive number",
                    ))
                } else {
                    Ok(Duration::from_secs_f64(value))
                }
            })
            .transpose()?;
        let prepared_proxy = proxy
            .as_deref()
            .map(ProxyConfig::parse)
            .transpose()
            .map_err(|error| PyValueError::new_err(error.to_string()))?;
        let header_items = parse_header_input(headers)?;
        let mut prepared_headers = parse_hyper_headers(&header_items)?;
        if json.is_some() && !prepared_headers.iter().any(|(name, _)| name == CONTENT_TYPE) {
            prepared_headers.push((CONTENT_TYPE, HeaderValue::from_static("application/json")));
        }
        if let Some(multipart) = &multipart {
            if !prepared_headers.iter().any(|(name, _)| name == CONTENT_TYPE) {
                let value = HeaderValue::from_str(multipart.borrow(py).content_type_header())
                    .map_err(|error| {
                        PyValueError::new_err(format!("invalid multipart content type: {error}"))
                    })?;
                prepared_headers.push((CONTENT_TYPE, value));
            }
        }
        let params = params.unwrap_or_default();
        if !params.is_empty() {
            let mut parts = url::Url::parse(&prepared_url.to_string())
                .map_err(|error| PyValueError::new_err(format!("invalid URL: {error}")))?;
            {
                let mut pairs = parts.query_pairs_mut();
                for (key, value) in &params {
                    pairs.append_pair(key, value);
                }
            }
            prepared_url = parts
                .as_str()
                .parse()
                .map_err(|error| PyValueError::new_err(format!("invalid URL: {error}")))?;
        }
        let prepared = Arc::new(PreparedRequestTemplate {
            method: prepared_method,
            url: prepared_url,
            headers: prepared_headers,
            timeout: prepared_timeout,
            follow_redirects,
            proxy: prepared_proxy,
        });
        Ok(Self {
            method,
            url,
            header_items,
            params,
            content,
            json,
            timeout,
            follow_redirects,
            proxy,
            multipart,
            prepared,
        })
    }

    #[getter]
    fn method(&self) -> String { self.method.clone() }
    #[getter]
    fn url(&self) -> String { self.url.clone() }
    #[getter]
    fn headers(&self) -> HashMap<String, String> { folded_string_headers(&self.header_items) }
    #[getter]
    fn header_items(&self, py: Python<'_>) -> PyResult<Py<PyTuple>> { string_pairs_tuple(py, &self.header_items) }
    #[getter]
    fn params(&self) -> HashMap<String, String> { self.params.clone() }
    #[getter]
    fn content(&self, py: Python<'_>) -> Option<Py<PyAny>> { self.content.as_ref().map(|value| value.clone_ref(py)) }
    #[getter]
    fn json(&self, py: Python<'_>) -> Option<Py<PyAny>> { self.json.as_ref().map(|value| value.clone_ref(py)) }
    #[getter]
    fn timeout(&self) -> Option<f64> { self.timeout }
    #[getter]
    fn follow_redirects(&self) -> bool { self.follow_redirects }
    #[getter]
    fn proxy(&self) -> Option<String> { self.proxy.clone() }
    #[getter]
    fn multipart(&self, py: Python<'_>) -> Option<Py<Multipart>> { self.multipart.as_ref().map(|value| value.clone_ref(py)) }
}

#[pyclass]
struct Response {
    #[pyo3(get)]
    status: u16,
    headers: HeaderMap,
    #[pyo3(get)]
    content: Py<PyBytes>,
    #[pyo3(get)]
    url: String,
    #[pyo3(get)]
    http_version: String,
}

#[pymethods]
impl Response {
    #[getter]
    fn body(&self, py: Python<'_>) -> Py<PyBytes> { self.content.clone_ref(py) }
    #[getter]
    fn headers(&self) -> HashMap<String, String> { folded_response_headers(&self.headers) }
    #[getter]
    fn raw_headers(&self, py: Python<'_>) -> PyResult<Py<PyTuple>> { raw_headers_tuple(py, &self.headers) }
}

fn response_py(py: Python<'_>, raw: RawResponse) -> PyResult<Py<Response>> {
    Py::new(py, Response {
        status: raw.status.as_u16(),
        headers: raw.headers,
        content: PyBytes::new(py, &raw.body).unbind(),
        url: raw.url,
        http_version: raw.http_version,
    })
}


#[pyclass]
struct StreamResponse {
    #[pyo3(get)]
    status: u16,
    headers: HeaderMap,
    #[pyo3(get)]
    url: String,
    #[pyo3(get)]
    http_version: String,
    body: Arc<Mutex<Option<Incoming>>>,
    closed: Arc<AtomicBool>,
    close_notify: Arc<Notify>,
}

#[pymethods]
impl StreamResponse {
    #[getter]
    fn headers(&self) -> HashMap<String, String> { folded_response_headers(&self.headers) }
    #[getter]
    fn raw_headers(&self, py: Python<'_>) -> PyResult<Py<PyTuple>> { raw_headers_tuple(py, &self.headers) }
    fn __aiter__(slf: Py<Self>) -> Py<Self> { slf }
    fn __anext__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        if self.closed.load(Ordering::Acquire) {
            return pyo3_async_runtimes::tokio::future_into_py::<_, Py<PyAny>>(py, async {
                Err(PyStopAsyncIteration::new_err("stream is closed"))
            });
        }
        let body = Arc::clone(&self.body);
        let closed = Arc::clone(&self.closed);
        let close_notify = Arc::clone(&self.close_notify);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let mut body = body.lock().await;
            if closed.load(Ordering::Acquire) {
                body.take();
                return Err(PyStopAsyncIteration::new_err("stream is closed"));
            }
            let notified = close_notify.notified_owned();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if closed.load(Ordering::Acquire) {
                body.take();
                return Err(PyStopAsyncIteration::new_err("stream is closed"));
            }

            loop {
                let Some(incoming) = body.as_mut() else {
                    closed.store(true, Ordering::Release);
                    return Err(PyStopAsyncIteration::new_err("stream exhausted"));
                };
                let frame = tokio::select! {
                    biased;
                    _ = &mut notified => {
                        body.take();
                        return Err(PyStopAsyncIteration::new_err("stream is closed"));
                    }
                    frame = incoming.frame() => frame,
                };
                match frame {
                    Some(Ok(frame)) => {
                        if let Ok(data) = frame.into_data() {
                            return Python::attach(|py| Ok(PyBytes::new(py, &data).unbind()));
                        }
                    }
                    Some(Err(error)) => {
                        body.take();
                        closed.store(true, Ordering::Release);
                        return Err(PyRuntimeError::new_err(format!(
                            "stream body failed: {error}"
                        )));
                    }
                    None => {
                        body.take();
                        closed.store(true, Ordering::Release);
                        return Err(PyStopAsyncIteration::new_err("stream exhausted"));
                    }
                }
            }
        })
    }
    fn aclose<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let body = Arc::clone(&self.body);
        let closed = Arc::clone(&self.closed);
        let close_notify = Arc::clone(&self.close_notify);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            closed.store(true, Ordering::Release);
            close_notify.notify_waiters();
            body.lock().await.take();
            Python::attach(|py| Ok(py.None()))
        })
    }
    fn __aenter__<'py>(slf: Py<Self>, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        pyo3_async_runtimes::tokio::future_into_py(py, async move { Ok(slf) })
    }
    fn __aexit__<'py>(
        &self,
        py: Python<'py>,
        _ty: Option<Py<PyAny>>,
        _value: Option<Py<PyAny>>,
        _tb: Option<Py<PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.aclose(py)
    }
}

fn start_stream<'py>(
    py: Python<'py>,
    runtime: Arc<RuntimeConfig>,
    parsed: ParsedRequest,
    cookie_jar: Option<CookieJar>,
    owner_closed: Option<Arc<AtomicBool>>,
) -> PyResult<Bound<'py, PyAny>> {
    let locals = pyo3_async_runtimes::tokio::get_current_locals(py)?;
    let closed = Arc::new(AtomicBool::new(false));
    pyo3_async_runtimes::tokio::future_into_py_with_locals(py, locals, async move {
        if owner_closed.as_ref().is_some_and(|value| value.load(Ordering::Acquire)) {
            return Err(map_error(FetchError::Closed));
        }
        let (response, url) = fetch_final_with_timeout(&runtime, parsed, cookie_jar.as_ref())
            .await
            .map_err(map_error)?;
        let (parts, body) = response.into_parts();
        let status = parts.status.as_u16();
        let version = http_version(parts.version);
        let headers = parts.headers;
        let body = Arc::new(Mutex::new(Some(body)));
        let close_notify = Arc::new(Notify::new());
        Python::attach(|py| {
            Py::new(py, StreamResponse {
                status,
                headers,
                url: url.to_string(),
                http_version: version,
                body,
                closed,
                close_notify,
            }).map(|value| value.into_any())
        })
    })
}

fn start_rich<'py>(
    py: Python<'py>,
    runtime: Arc<RuntimeConfig>,
    parsed: ParsedRequest,
    cookie_jar: Option<CookieJar>,
    closed: Option<Arc<AtomicBool>>,
) -> PyResult<Bound<'py, PyAny>> {
    let locals = pyo3_async_runtimes::tokio::get_current_locals(py)?;
    pyo3_async_runtimes::tokio::future_into_py_with_locals(py, locals, async move {
        if closed.as_ref().is_some_and(|value| value.load(Ordering::Acquire)) {
            return Err(map_error(FetchError::Closed));
        }
        let raw = fetch_complete(&runtime, parsed, cookie_jar.as_ref())
            .await
            .map_err(map_error)?;
        Python::attach(|py| response_py(py, raw))
    })
}

#[pyclass]
struct CancellationCallback {
    tx: Option<tokio::sync::oneshot::Sender<()>>,
}

#[pymethods]
impl CancellationCallback {
    fn __call__(&mut self, future: &Bound<'_, PyAny>) -> PyResult<()> {
        if future.call_method0("cancelled")?.extract::<bool>()? {
            if let Some(tx) = self.tx.take() {
                let _ = tx.send(());
            }
        }
        Ok(())
    }
}

#[pyclass]
struct CompletionCallback {
    future: Py<PyAny>,
    result: Option<Result<Py<PyAny>, Py<PyAny>>>,
}

#[pymethods]
impl CompletionCallback {
    fn __call__(&mut self) -> PyResult<()> {
        Python::attach(|py| {
            let future = self.future.bind(py);
            let done = future
                .call_method0("done")
                .and_then(|value| value.extract::<bool>())
                .unwrap_or(true);
            if done {
                self.result.take();
                return Ok(());
            }

            match self.result.take() {
                Some(Ok(value)) => {
                    let _ = future.call_method1("set_result", (value.bind(py),));
                }
                Some(Err(error)) => {
                    let _ = future.call_method1("set_exception", (error.bind(py),));
                }
                None => {}
            }
            Ok(())
        })
    }
}

fn panic_message(payload: &(dyn Any + Send)) -> &str {
    if let Some(message) = payload.downcast_ref::<&str>() {
        message
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.as_str()
    } else {
        "unknown error"
    }
}

fn completion_result(
    py: Python<'_>,
    result: Result<(StatusCode, Bytes), FetchError>,
) -> Result<Py<PyAny>, Py<PyAny>> {
    match result {
        Ok((status, body)) => {
            let status = status
                .as_u16()
                .into_pyobject(py)
                .unwrap()
                .into_any();
            let body = PyBytes::new(py, &body).into_any();
            PyTuple::new(py, [status, body])
                .map(|value| value.unbind().into_any())
                .map_err(|error| error.into_value(py).into_any())
        }
        Err(error) => Err(map_error(error).into_value(py).into_any()),
    }
}
fn completion_list_result(
    py: Python<'_>,
    result: Result<Vec<(u16, Bytes)>, (Option<usize>, FetchError)>,
) -> Result<Py<PyAny>, Py<PyAny>> {
    match result {
        Ok(output) => {
            let list = PyList::empty(py);
            for (status, body) in output {
                if let Err(error) = list.append((status, PyBytes::new(py, &body))) {
                    return Err(error.into_value(py).into_any());
                }
            }
            Ok(list.unbind().into_any())
        }
        Err((Some(index), error)) => Err(map_get_many_error(index, error).into_value(py).into_any()),
        Err((None, error)) => Err(map_error(error).into_value(py).into_any()),
    }
}


fn schedule_completion(
    py: Python<'_>,
    event_loop: &Py<PyAny>,
    future: &Py<PyAny>,
    context: &Py<PyAny>,
    result: Result<Py<PyAny>, Py<PyAny>>,
) {
    let future_bound = future.bind(py);
    if future_bound
        .call_method0("done")
        .and_then(|value| value.extract::<bool>())
        .unwrap_or(true)
    {
        return;
    }

    let callback = match Py::new(
        py,
        CompletionCallback {
            future: future.clone_ref(py),
            result: Some(result),
        },
    ) {
        Ok(callback) => callback,
        Err(_) => return,
    };
    let kwargs = PyDict::new(py);
    if kwargs.set_item("context", context.bind(py)).is_err() {
        return;
    }
    let _ = event_loop
        .bind(py)
        .call_method("call_soon_threadsafe", (callback,), Some(&kwargs));
}
fn schedule_tuple_completion(
    py: Python<'_>,
    event_loop: &Py<PyAny>,
    future: &Py<PyAny>,
    context: &Py<PyAny>,
    result: Result<Py<PyAny>, Py<PyAny>>,
) {
    let future_bound = future.bind(py);
    if future_bound
        .call_method0("done")
        .and_then(|value| value.extract::<bool>())
        .unwrap_or(true)
    {
        return;
    }

    let callback = match Py::new(
        py,
        CompletionCallback {
            future: future.clone_ref(py),
            result: Some(result),
        },
    ) {
        Ok(callback) => callback,
        Err(_) => return,
    };
    if context.bind(py).is_none() {
        let _ = event_loop
            .bind(py)
            .call_method1("call_soon_threadsafe", (callback,));
        return;
    }
    let context_run = match context.bind(py).getattr("run") {
        Ok(context_run) => context_run,
        Err(_) => return,
    };
    let _ = event_loop
        .bind(py)
        .call_method1("call_soon_threadsafe", (context_run, callback));
}

fn direct_tuple<'py>(
    py: Python<'py>,
    runtime: Arc<RuntimeConfig>,
    parsed: ParsedRequest,
    closed: Arc<AtomicBool>,
) -> PyResult<Bound<'py, PyAny>> {
    let locals = pyo3_async_runtimes::tokio::get_current_locals(py)?;
    let event_loop = locals.event_loop(py).unbind();
    let context = locals.context(py).unbind();
    let future = event_loop.bind(py).call_method0("create_future")?.unbind();
    let return_future = future.clone_ref(py);
    let (cancel_tx, cancel_rx) = tokio::sync::oneshot::channel();
    future.bind(py).call_method1(
        "add_done_callback",
        (Py::new(py, CancellationCallback { tx: Some(cancel_tx) })?,),
    )?;

    pyo3_async_runtimes::tokio::get_runtime().spawn(async move {
        let result = AssertUnwindSafe(async move {
            if closed.load(Ordering::Acquire) {
                return Err(FetchError::Closed);
            }
            tokio::select! {
                result = fetch_legacy_lean(&runtime, parsed) => result,
                _ = cancel_rx => Err(FetchError::Cancelled),
            }
        })
        .catch_unwind()
        .await;

        Python::attach(|py| {
            let result = match result {
                Ok(result) => completion_result(py, result),
                Err(payload) => Err(
                    PyRuntimeError::new_err(format!(
                        "rust future panicked: {}",
                        panic_message(&*payload),
                    ))
                    .into_value(py)
                    .into_any(),
                ),
            };
            schedule_tuple_completion(py, &event_loop, &future, &context, result);
        });
    });

    Ok(return_future.into_bound(py))
}
fn direct_list<'py>(
    py: Python<'py>,
    runtime: Arc<RuntimeConfig>,
    parsed: Vec<ParsedRequest>,
    size: usize,
    closed: Arc<AtomicBool>,
) -> PyResult<Bound<'py, PyAny>> {
    let locals = pyo3_async_runtimes::tokio::get_current_locals(py)?;
    let event_loop = locals.event_loop(py).unbind();
    let context = locals.context(py).unbind();
    let future = event_loop.bind(py).call_method0("create_future")?.unbind();
    let return_future = future.clone_ref(py);
    let (cancel_tx, cancel_rx) = tokio::sync::oneshot::channel();
    future.bind(py).call_method1(
        "add_done_callback",
        (Py::new(py, CancellationCallback { tx: Some(cancel_tx) })?,),
    )?;

    pyo3_async_runtimes::tokio::get_runtime().spawn(async move {
        let result = AssertUnwindSafe(async move {
            if closed.load(Ordering::Acquire) {
                return Err((None, FetchError::Closed));
            }

            tokio::select! {
                result = async move {
                    let result_count = parsed.len();
                    let mut pending = parsed.into_iter();
                    let mut next_index = 0usize;
                    let mut in_flight = FuturesUnordered::new();
                    let mut output = (0..result_count).map(|_| None).collect::<Vec<_>>();

                    for _ in 0..size {
                        let Some(request) = pending.next() else { break };
                        in_flight.push(fetch_indexed_legacy(
                            runtime.as_ref(),
                            next_index,
                            request,
                        ));
                        next_index += 1;
                    }

                    while let Some((index, result)) = in_flight.next().await {
                        match result {
                            Ok((status, body)) => {
                                output[index] = Some((status.as_u16(), body));
                                if let Some(request) = pending.next() {
                                    in_flight.push(fetch_indexed_legacy(
                                        runtime.as_ref(),
                                        next_index,
                                        request,
                                    ));
                                    next_index += 1;
                                }
                            }
                            Err(error) => {
                                let mut failure = (index, error);
                                // Failure policy: stop launching inputs after the first
                                // observed failure, then poll (without waiting) every
                                // result already ready. Report the lowest input index among
                                // those completed failures and drop all still-pending
                                // futures, which cancels their client work.
                                while let Some(Some((ready_index, ready_result))) =
                                    in_flight.next().now_or_never()
                                {
                                    if let Err(ready_error) = ready_result {
                                        if ready_index < failure.0 {
                                            failure = (ready_index, ready_error);
                                        }
                                    }
                                }
                                drop(in_flight);
                                return Err((Some(failure.0), failure.1));
                            }
                        }
                    }

                    Ok(output
                        .into_iter()
                        .map(|result| {
                            result.expect("every get_many input must have a completed result")
                        })
                        .collect::<Vec<_>>())
                } => result,
                _ = cancel_rx => Err((None, FetchError::Cancelled)),
            }
        })
        .catch_unwind()
        .await;

        Python::attach(|py| {
            let result = match result {
                Ok(result) => completion_list_result(py, result),
                Err(payload) => Err(
                    PyRuntimeError::new_err(format!(
                        "rust future panicked: {}",
                        panic_message(&*payload),
                    ))
                    .into_value(py)
                    .into_any(),
                ),
            };
            schedule_completion(py, &event_loop, &future, &context, result);
        });
    });

    Ok(return_future.into_bound(py))
}


fn legacy_tuple<'py>(
    py: Python<'py>,
    runtime: Arc<RuntimeConfig>,
    parsed: ParsedRequest,
    closed: Option<Arc<AtomicBool>>,
) -> PyResult<Bound<'py, PyAny>> {
    let locals = pyo3_async_runtimes::tokio::get_current_locals(py)?;
    pyo3_async_runtimes::tokio::future_into_py_with_locals(py, locals, async move {
        if closed.as_ref().is_some_and(|value| value.load(Ordering::Acquire)) {
            return Err(map_error(FetchError::Closed));
        }
        let (status, body) = fetch_legacy_complete(&runtime, parsed).await.map_err(map_error)?;
        Python::attach(|py| Ok((status.as_u16(), PyBytes::new(py, &body).unbind())))
    })
}


fn asyncio_tuple<'py>(
    py: Python<'py>,
    runtime: Arc<RuntimeConfig>,
    parsed: ParsedRequest,
    closed: Arc<AtomicBool>,
) -> PyResult<Bound<'py, PyAny>> {
    let locals = pyo3_async_runtimes::tokio::get_current_locals(py)?;
    pyo3_async_runtimes::tokio::future_into_py_with_locals(py, locals, async move {
        if closed.load(Ordering::Acquire) {
            return Err(map_error(FetchError::Closed));
        }
        let (status, body) = fetch_legacy_complete(&runtime, parsed)
            .await
            .map_err(map_error)?;
        Python::attach(|py| Ok((status.as_u16(), PyBytes::new(py, &body).unbind())))
    })
}

fn make_legacy_request(url: &str) -> PyResult<ParsedRequest> {
    let url = parse_url(url).map_err(map_error)?;
    let template = Arc::new(PreparedRequestTemplate {
        method: Method::GET,
        url: url.clone(),
        headers: Vec::new(),
        timeout: None,
        follow_redirects: false,
        proxy: None,
    });
    Ok(ParsedRequest {
        template,
        method: Method::GET,
        url,
        headers: Vec::new(),
        body: Bytes::new(),
    })
}

struct CachedLegacyRequest {
    url: String,
    parsed: ParsedRequest,
}

fn cached_legacy_request(
    cache: &StdMutex<Option<CachedLegacyRequest>>,
    url: &str,
) -> PyResult<ParsedRequest> {
    {
        let cached = cache.lock().expect("legacy GET cache lock poisoned");
        if let Some(cached) = cached.as_ref().filter(|cached| cached.url == url) {
            return Ok(cached.parsed.clone());
        }
    }

    let parsed = make_legacy_request(url)?;
    cache
        .lock()
        .expect("legacy GET cache lock poisoned")
        .replace(CachedLegacyRequest {
            url: url.to_owned(),
            parsed: parsed.clone(),
        });
    Ok(parsed)
}

#[cfg(feature = "diagnostics")]
struct DiagnosticPartial {
    python_started_ns: u64,
    tokio_started_ns: u64,
    rust_request_body_done_ns: u64,
    rust_response_built_ns: u64,
    rust_request_body_instant_ns: u64,
}

#[cfg(feature = "diagnostics")]
enum DiagnosticPending {
    Reserved,
    Partial(DiagnosticPartial),
}

#[cfg(feature = "diagnostics")]
struct DiagnosticRecord {
    sample_id: u64,
    python_started_ns: u64,
    tokio_started_ns: u64,
    rust_request_body_done_ns: u64,
    rust_response_built_ns: u64,
    python_resumed_ns: u64,
    python_to_tokio_start_ns: u64,
    rust_request_body_ns: u64,
    rust_response_build_ns: u64,
    rust_future_ns: u64,
    tokio_to_python_resume_ns: u64,
    total_ns: u64,
    component_sum_ns: u64,
    rust_request_body_instant_ns: u64,
    instant_delta_ns: i128,
}

#[cfg(feature = "diagnostics")]
struct DiagnosticState {
    capacity: Option<usize>,
    generation: u64,
    pending: HashMap<u64, DiagnosticPending>,
    completed: VecDeque<DiagnosticRecord>,
    dropped: u64,
}

#[cfg(feature = "diagnostics")]
impl DiagnosticState {
    fn disabled() -> Self {
        Self {
            capacity: None,
            generation: 0,
            pending: HashMap::new(),
            completed: VecDeque::new(),
            dropped: 0,
        }
    }

    fn start(&mut self, capacity: usize) {
        self.capacity = Some(capacity);
        self.generation = self.generation.wrapping_add(1);
        self.pending.clear();
        self.completed.clear();
        self.dropped = 0;
    }

    fn reserve(&mut self, sample_id: u64) -> PyResult<u64> {
        let capacity = self.capacity.ok_or_else(|| {
            PyRuntimeError::new_err("diagnostics are not started; call _diagnostic_start() first")
        })?;
        if self.pending.contains_key(&sample_id)
            || self
                .completed
                .iter()
                .any(|record| record.sample_id == sample_id)
        {
            return Err(PyValueError::new_err(format!(
                "duplicate diagnostic sample id {sample_id}"
            )));
        }
        while self.pending.len() + self.completed.len() >= capacity {
            if self.completed.pop_front().is_some() {
                self.dropped = self.dropped.saturating_add(1);
            } else {
                self.dropped = self.dropped.saturating_add(1);
                return Err(PyRuntimeError::new_err(
                    "diagnostic capacity is occupied by pending samples",
                ));
            }
        }
        self.pending.insert(sample_id, DiagnosticPending::Reserved);
        Ok(self.generation)
    }
}

#[cfg(feature = "diagnostics")]
struct DiagnosticReservation {
    state: Arc<StdMutex<DiagnosticState>>,
    generation: u64,
    sample_id: u64,
    armed: bool,
}

#[cfg(feature = "diagnostics")]
impl DiagnosticReservation {
    fn insert_partial(mut self, partial: DiagnosticPartial) {
        let mut state = self.state.lock().expect("diagnostic state lock poisoned");
        if state.generation == self.generation
            && matches!(
                state.pending.get(&self.sample_id),
                Some(DiagnosticPending::Reserved)
            )
        {
            state
                .pending
                .insert(self.sample_id, DiagnosticPending::Partial(partial));
        }
        self.armed = false;
    }
}

#[cfg(feature = "diagnostics")]
impl Drop for DiagnosticReservation {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let mut state = self.state.lock().expect("diagnostic state lock poisoned");
        if state.generation == self.generation && state.pending.remove(&self.sample_id).is_some() {
            state.dropped = state.dropped.saturating_add(1);
        }
    }
}

#[cfg(feature = "diagnostics")]
fn diagnostic_clock_ns(clock: &Py<PyAny>) -> PyResult<u64> {
    Python::attach(|py| clock.call0(py)?.extract(py))
}

#[cfg(feature = "diagnostics")]
fn diagnostic_tuple<'py>(
    py: Python<'py>,
    runtime: Arc<RuntimeConfig>,
    parsed: ParsedRequest,
    closed: Arc<AtomicBool>,
    clock: Py<PyAny>,
    reservation: DiagnosticReservation,
    python_started_ns: u64,
) -> PyResult<Bound<'py, PyAny>> {
    let locals = pyo3_async_runtimes::tokio::get_current_locals(py)?;
    pyo3_async_runtimes::tokio::future_into_py_with_locals(py, locals, async move {
        let tokio_started_ns = diagnostic_clock_ns(&clock)?;
        if closed.load(Ordering::Acquire) {
            return Err(map_error(FetchError::Closed));
        }
        let request_started = Instant::now();
        let (status, body) = fetch_legacy_complete(&runtime, parsed).await.map_err(map_error)?;
        let rust_request_body_instant_ns = u64::try_from(request_started.elapsed().as_nanos())
            .unwrap_or(u64::MAX);
        let (result, rust_request_body_done_ns, rust_response_built_ns) =
            Python::attach(|py| {
                let rust_request_body_done_ns = clock.call0(py)?.extract(py)?;
                let values = [
                    status.as_u16().into_pyobject(py)?.into_any(),
                    PyBytes::new(py, &body).into_any(),
                ];
                let result = PyTuple::new(py, values)?.unbind();
                let rust_response_built_ns = clock.call0(py)?.extract(py)?;
                Ok::<_, PyErr>((result, rust_request_body_done_ns, rust_response_built_ns))
            })?;
        if tokio_started_ns < python_started_ns
            || rust_request_body_done_ns < tokio_started_ns
            || rust_response_built_ns < rust_request_body_done_ns
        {
            return Err(PyRuntimeError::new_err(
                "diagnostic clock moved backwards before future completion",
            ));
        }
        reservation.insert_partial(DiagnosticPartial {
            python_started_ns,
            tokio_started_ns,
            rust_request_body_done_ns,
            rust_response_built_ns,
            rust_request_body_instant_ns,
        });
        Ok(result)
    })
}

#[cfg(feature = "diagnostics")]
fn diagnostic_record_py(py: Python<'_>, record: DiagnosticRecord) -> PyResult<Py<PyDict>> {
    let result = PyDict::new(py);
    result.set_item("sample_id", record.sample_id)?;
    result.set_item("python_started_ns", record.python_started_ns)?;
    result.set_item("tokio_started_ns", record.tokio_started_ns)?;
    result.set_item(
        "rust_request_body_done_ns",
        record.rust_request_body_done_ns,
    )?;
    result.set_item("rust_response_built_ns", record.rust_response_built_ns)?;
    result.set_item("python_resumed_ns", record.python_resumed_ns)?;
    result.set_item(
        "python_to_tokio_start_ns",
        record.python_to_tokio_start_ns,
    )?;
    result.set_item("rust_request_body_ns", record.rust_request_body_ns)?;
    result.set_item("rust_response_build_ns", record.rust_response_build_ns)?;
    result.set_item("rust_future_ns", record.rust_future_ns)?;
    result.set_item(
        "tokio_to_python_resume_ns",
        record.tokio_to_python_resume_ns,
    )?;
    result.set_item("total_ns", record.total_ns)?;
    result.set_item("component_sum_ns", record.component_sum_ns)?;
    result.set_item(
        "rust_request_body_instant_ns",
        record.rust_request_body_instant_ns,
    )?;
    result.set_item("instant_delta_ns", record.instant_delta_ns)?;
    Ok(result.unbind())
}

fn cloned_cookie_jar(py: Python<'_>, jar: Option<&Py<CookieJar>>) -> Option<CookieJar> {
    jar.map(|value| value.borrow(py).clone())
}

fn websocket_cookie_url(url: &str) -> PyResult<String> {
    let mut parsed = url::Url::parse(url)
        .map_err(|error| PyValueError::new_err(format!("invalid WebSocket URL: {error}")))?;
    match parsed.scheme() {
        "ws" => parsed.set_scheme("http").expect("http is a valid replacement scheme"),
        "wss" => parsed.set_scheme("https").expect("https is a valid replacement scheme"),
        _ => return Ok(url.to_owned()),
    }
    Ok(parsed.into())
}

#[allow(clippy::too_many_arguments)]
fn start_websocket<'py>(
    py: Python<'py>,
    runtime: Arc<RuntimeConfig>,
    url: String,
    headers: Vec<(String, String)>,
    subprotocols: Vec<String>,
    timeout: Option<f64>,
    proxy: Option<String>,
    cookie_jar: Option<CookieJar>,
    closed: Option<Arc<AtomicBool>>,
) -> PyResult<Bound<'py, PyAny>> {
    let timeout = timeout
        .map(|value| {
            if !value.is_finite() || value <= 0.0 {
                Err(PyValueError::new_err("timeout must be a finite positive number"))
            } else {
                Ok(Duration::from_secs_f64(value))
            }
        })
        .transpose()?;
    let cookie_url = websocket_cookie_url(&url)?;
    let cookie = match cookie_jar.as_ref() {
        Some(jar) => cookie_header_for_url(jar, &cookie_url)
            .map_err(|error| PyValueError::new_err(error.to_string()))?,
        None => None,
    };
    let proxy = proxy
        .map(|value| {
            let parsed = ProxyConfig::parse(&value)
                .map_err(|error| PyValueError::new_err(error.to_string()))?;
            let hook = transport::websocket_proxy_connect_hook(Arc::clone(&runtime.tls), parsed);
            WebSocketProxy::new(value, hook).map_err(websocket_error_to_py)
        })
        .transpose()?;
    let config = WebSocketConnectConfig::new(
        url,
        headers,
        subprotocols,
        timeout,
        Some(Arc::clone(&runtime.tls)),
        proxy,
        cookie,
    )
    .map_err(websocket_error_to_py)?;
    let locals = pyo3_async_runtimes::tokio::get_current_locals(py)?;
    pyo3_async_runtimes::tokio::future_into_py_with_locals(py, locals, async move {
        if closed.as_ref().is_some_and(|value| value.load(Ordering::Acquire)) {
            return Err(map_error(FetchError::Closed));
        }
        let socket = connect_websocket(config).await.map_err(websocket_error_to_py)?;
        if let Some(jar) = cookie_jar.as_ref() {
            ingest_set_cookie_headers(jar, &cookie_url, socket.raw_header_items())
                .map_err(PyErr::from)?;
        }
        Python::attach(|py| Py::new(py, socket))
    })
}

#[pyfunction]
#[pyo3(signature=(url, *, tls=None, http2=false))]

fn get<'py>(
    py: Python<'py>,
    url: &str,
    tls: Option<Py<TLSConfig>>,
    http2: bool,
) -> PyResult<Bound<'py, PyAny>> {
    let runtime = Arc::new(
        RuntimeConfig::new(selected_tls_config(py, tls.as_ref()).map_err(map_error)?, http2, None)
            .map_err(map_error)?,
    );
    direct_tuple(py, runtime, make_legacy_request(url)?, Arc::new(AtomicBool::new(false)))
}

#[pyfunction]
#[pyo3(signature=(req, *, tls=None, http2=false, cookie_jar=None))]
fn request<'py>(
    py: Python<'py>,
    req: Py<Request>,
    tls: Option<Py<TLSConfig>>,
    http2: bool,
    cookie_jar: Option<Py<CookieJar>>,
) -> PyResult<Bound<'py, PyAny>> {
    let parsed = parse_request(py, &req.bind(py).borrow())?;
    let runtime = Arc::new(
        RuntimeConfig::new(selected_tls_config(py, tls.as_ref()).map_err(map_error)?, http2, None)
            .map_err(map_error)?,
    );
    start_rich(py, runtime, parsed, cloned_cookie_jar(py, cookie_jar.as_ref()), None)
}

#[pyfunction]
#[pyo3(signature=(url, *, tls=None, http2=false))]
fn stream<'py>(
    py: Python<'py>,
    url: &str,
    tls: Option<Py<TLSConfig>>,
    http2: bool,
) -> PyResult<Bound<'py, PyAny>> {
    let runtime = Arc::new(
        RuntimeConfig::new(selected_tls_config(py, tls.as_ref()).map_err(map_error)?, http2, None)
            .map_err(map_error)?,
    );
    start_stream(py, runtime, make_legacy_request(url)?, None, None)
}

#[pyfunction]
#[pyo3(signature=(req, *, tls=None, http2=false, cookie_jar=None))]
fn stream_request<'py>(
    py: Python<'py>,
    req: Py<Request>,
    tls: Option<Py<TLSConfig>>,
    http2: bool,
    cookie_jar: Option<Py<CookieJar>>,
) -> PyResult<Bound<'py, PyAny>> {
    let parsed = parse_request(py, &req.bind(py).borrow())?;
    let runtime = Arc::new(
        RuntimeConfig::new(selected_tls_config(py, tls.as_ref()).map_err(map_error)?, http2, None)
            .map_err(map_error)?,
    );
    start_stream(py, runtime, parsed, cloned_cookie_jar(py, cookie_jar.as_ref()), None)
}

#[pyfunction(name = "websocket")]
#[pyo3(
    signature=(url, *, headers=None, subprotocols=Vec::new(), timeout=None, tls=None, proxy=None, cookie_jar=None),
    text_signature = "(url, *, headers=None, subprotocols=(), timeout=None, tls=None, proxy=None, cookie_jar=None)"
)]
fn websocket_factory<'py>(
    py: Python<'py>,
    url: String,
    headers: Option<&Bound<'_, PyAny>>,
    subprotocols: Vec<String>,
    timeout: Option<f64>,
    tls: Option<Py<TLSConfig>>,
    proxy: Option<String>,
    cookie_jar: Option<Py<CookieJar>>,
) -> PyResult<Bound<'py, PyAny>> {
    let headers = parse_header_input(headers)?;
    let runtime = Arc::new(
        RuntimeConfig::new(selected_tls_config(py, tls.as_ref()).map_err(map_error)?, false, None)
            .map_err(map_error)?,
    );
    start_websocket(
        py,
        runtime,
        url,
        headers,
        subprotocols,
        timeout,
        proxy,
        cloned_cookie_jar(py, cookie_jar.as_ref()),
        None,
    )
}

#[pyclass]
struct AsyncHTTPClient {
    runtime: Arc<RuntimeConfig>,
    cookie_jar: Option<Py<CookieJar>>,
    closed: Arc<AtomicBool>,
    legacy_get_cache: StdMutex<Option<CachedLegacyRequest>>,
    #[cfg(feature = "diagnostics")]
    diagnostics: Arc<StdMutex<DiagnosticState>>,
}

#[pymethods]
impl AsyncHTTPClient {
    #[new]
    #[pyo3(signature=(*, tls=None, http2=false, cookie_jar=None))]
    fn new(
        py: Python<'_>,
        tls: Option<Py<TLSConfig>>,
        http2: bool,
        cookie_jar: Option<Py<CookieJar>>,
    ) -> PyResult<Self> {
        let runtime = Arc::new(
            RuntimeConfig::new(
                selected_tls_config(py, tls.as_ref()).map_err(map_error)?,
                http2,
                None,
            )
            .map_err(map_error)?,
        );
        Ok(Self {
            runtime,
            cookie_jar,
            closed: Arc::new(AtomicBool::new(false)),
            legacy_get_cache: StdMutex::new(None),
            #[cfg(feature = "diagnostics")]
            diagnostics: Arc::new(StdMutex::new(DiagnosticState::disabled())),
        })
    }
    #[getter]
    fn closed(&self) -> bool { self.closed.load(Ordering::Acquire) }
    #[getter]
    fn cookie_jar(&self, py: Python<'_>) -> Option<Py<CookieJar>> {
        self.cookie_jar.as_ref().map(|value| value.clone_ref(py))
    }
    fn get<'py>(&self, py: Python<'py>, url: &str) -> PyResult<Bound<'py, PyAny>> {
        if self.closed() { return Err(map_error(FetchError::Closed)); }
        let parsed = cached_legacy_request(&self.legacy_get_cache, url)?;
        direct_tuple(py, Arc::clone(&self.runtime), parsed, Arc::clone(&self.closed))
    }
    #[pyo3(signature=(url))]
    fn _bridge_bench_get<'py>(
        &self,
        py: Python<'py>,
        url: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        if self.closed() {
            return Err(map_error(FetchError::Closed));
        }
        let parsed = cached_legacy_request(&self.legacy_get_cache, url)?;
        legacy_tuple(
            py,
            Arc::clone(&self.runtime),
            parsed,
            Some(Arc::clone(&self.closed)),
        )
    }

    #[pyo3(signature=(url))]
    fn _bridge_bench_get_direct<'py>(
        &self,
        py: Python<'py>,
        url: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        if self.closed() {
            return Err(map_error(FetchError::Closed));
        }
        let parsed = cached_legacy_request(&self.legacy_get_cache, url)?;
        direct_tuple(
            py,
            Arc::clone(&self.runtime),
            parsed,
            Arc::clone(&self.closed),
        )
    }

    #[pyo3(signature=(url))]
    fn _bridge_bench_get_asyncio<'py>(
        &self,
        py: Python<'py>,
        url: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        if self.closed() {
            return Err(map_error(FetchError::Closed));
        }
        let parsed = cached_legacy_request(&self.legacy_get_cache, url)?;
        asyncio_tuple(
            py,
            Arc::clone(&self.runtime),
            parsed,
            Arc::clone(&self.closed),
        )
    }

    #[cfg(feature = "diagnostics")]
    #[pyo3(signature=(capacity=4096))]
    fn _diagnostic_start(&self, capacity: usize) -> PyResult<()> {
        if capacity == 0 {
            return Err(PyValueError::new_err(
                "diagnostic capacity must be greater than zero",
            ));
        }
        self.diagnostics
            .lock()
            .expect("diagnostic state lock poisoned")
            .start(capacity);
        Ok(())
    }
    #[cfg(feature = "diagnostics")]
    fn _diagnostic_get<'py>(
        &self,
        py: Python<'py>,
        url: &str,
        sample_id: u64,
        python_started_ns: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        if self.closed() {
            return Err(map_error(FetchError::Closed));
        }
        let clock = py
            .import("time")?
            .getattr("perf_counter_ns")?
            .unbind();
        let parsed = cached_legacy_request(&self.legacy_get_cache, url)?;
        let generation = self
            .diagnostics
            .lock()
            .expect("diagnostic state lock poisoned")
            .reserve(sample_id)?;
        let reservation = DiagnosticReservation {
            state: Arc::clone(&self.diagnostics),
            generation,
            sample_id,
            armed: true,
        };
        diagnostic_tuple(
            py,
            Arc::clone(&self.runtime),
            parsed,
            Arc::clone(&self.closed),
            clock,
            reservation,
            python_started_ns,
        )
    }
    #[cfg(feature = "diagnostics")]
    fn _diagnostic_mark_resumed(&self, sample_id: u64, python_resumed_ns: u64) -> bool {
        let mut state = self
            .diagnostics
            .lock()
            .expect("diagnostic state lock poisoned");
        let Some(pending) = state.pending.remove(&sample_id) else {
            return false;
        };
        let DiagnosticPending::Partial(partial) = pending else {
            state.pending.insert(sample_id, DiagnosticPending::Reserved);
            return false;
        };
        if python_resumed_ns < partial.rust_response_built_ns {
            state.dropped = state.dropped.saturating_add(1);
            return false;
        }
        let python_to_tokio_start_ns = partial.tokio_started_ns - partial.python_started_ns;
        let rust_request_body_ns =
            partial.rust_request_body_done_ns - partial.tokio_started_ns;
        let rust_response_build_ns =
            partial.rust_response_built_ns - partial.rust_request_body_done_ns;
        let rust_future_ns = partial.rust_response_built_ns - partial.tokio_started_ns;
        let tokio_to_python_resume_ns =
            python_resumed_ns - partial.rust_response_built_ns;
        let total_ns = python_resumed_ns - partial.python_started_ns;
        let component_sum_ns = python_to_tokio_start_ns
            + rust_request_body_ns
            + rust_response_build_ns
            + tokio_to_python_resume_ns;
        if component_sum_ns != total_ns
            || rust_request_body_ns + rust_response_build_ns != rust_future_ns
        {
            state.dropped = state.dropped.saturating_add(1);
            return false;
        }
        state.completed.push_back(DiagnosticRecord {
            sample_id,
            python_started_ns: partial.python_started_ns,
            tokio_started_ns: partial.tokio_started_ns,
            rust_request_body_done_ns: partial.rust_request_body_done_ns,
            rust_response_built_ns: partial.rust_response_built_ns,
            python_resumed_ns,
            python_to_tokio_start_ns,
            rust_request_body_ns,
            rust_response_build_ns,
            rust_future_ns,
            tokio_to_python_resume_ns,
            total_ns,
            component_sum_ns,
            rust_request_body_instant_ns: partial.rust_request_body_instant_ns,
            instant_delta_ns: i128::from(rust_request_body_ns)
                - i128::from(partial.rust_request_body_instant_ns),
        });
        true
    }
    #[cfg(feature = "diagnostics")]
    fn _diagnostic_drain(&self, py: Python<'_>) -> PyResult<Py<PyDict>> {
        let (capacity, pending, dropped, records) = {
            let mut state = self
                .diagnostics
                .lock()
                .expect("diagnostic state lock poisoned");
            let capacity = state.capacity.unwrap_or(0);
            let pending = state.pending.len();
            state.pending.clear();
            state.dropped = state.dropped.saturating_add(pending as u64);
            let dropped = state.dropped;
            state.dropped = 0;
            let records = state.completed.drain(..).collect::<Vec<_>>();
            (capacity, pending, dropped, records)
        };
        let records = records
            .into_iter()
            .map(|record| diagnostic_record_py(py, record))
            .collect::<PyResult<Vec<_>>>()?;
        let result = PyDict::new(py);
        result.set_item("capacity", capacity)?;
        result.set_item("records", records)?;
        result.set_item("pending", pending)?;
        result.set_item("dropped", dropped)?;
        Ok(result.unbind())
    }
    fn request<'py>(&self, py: Python<'py>, req: Py<Request>) -> PyResult<Bound<'py, PyAny>> {
        if self.closed() { return Err(map_error(FetchError::Closed)); }
        let parsed = parse_request(py, &req.bind(py).borrow())?;
        start_rich(
            py,
            Arc::clone(&self.runtime),
            parsed,
            cloned_cookie_jar(py, self.cookie_jar.as_ref()),
            Some(Arc::clone(&self.closed)),
        )
    }
    fn stream<'py>(&self, py: Python<'py>, url: &str) -> PyResult<Bound<'py, PyAny>> {
        if self.closed() { return Err(map_error(FetchError::Closed)); }
        start_stream(
            py,
            Arc::clone(&self.runtime),
            make_legacy_request(url)?,
            None,
            Some(Arc::clone(&self.closed)),
        )
    }
    fn stream_request<'py>(&self, py: Python<'py>, req: Py<Request>) -> PyResult<Bound<'py, PyAny>> {
        if self.closed() { return Err(map_error(FetchError::Closed)); }
        let parsed = parse_request(py, &req.bind(py).borrow())?;
        start_stream(
            py,
            Arc::clone(&self.runtime),
            parsed,
            cloned_cookie_jar(py, self.cookie_jar.as_ref()),
            Some(Arc::clone(&self.closed)),
        )
    }
    #[pyo3(
        signature=(url, *, headers=None, subprotocols=Vec::new(), timeout=None, proxy=None),
        text_signature = "($self, url, *, headers=None, subprotocols=(), timeout=None, proxy=None)"
    )]
    fn websocket<'py>(
        &self,
        py: Python<'py>,
        url: String,
        headers: Option<&Bound<'_, PyAny>>,
        subprotocols: Vec<String>,
        timeout: Option<f64>,
        proxy: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        if self.closed() { return Err(map_error(FetchError::Closed)); }
        start_websocket(
            py,
            Arc::clone(&self.runtime),
            url,
            parse_header_input(headers)?,
            subprotocols,
            timeout,
            proxy,
            cloned_cookie_jar(py, self.cookie_jar.as_ref()),
            Some(Arc::clone(&self.closed)),
        )
    }
    fn close(&self) { self.closed.store(true, Ordering::Release); }
}

#[pyclass]
struct AsyncHTTPPool {
    size: usize,
    runtime: Arc<RuntimeConfig>,
    cookie_jar: Option<Py<CookieJar>>,
    closed: Arc<AtomicBool>,
    legacy_get_cache: StdMutex<Option<CachedLegacyRequest>>,
}

#[pymethods]
impl AsyncHTTPPool {
    #[new]
    #[pyo3(signature=(size, *, tls=None, http2=false, cookie_jar=None))]
    fn new(
        py: Python<'_>,
        size: usize,
        tls: Option<Py<TLSConfig>>,
        http2: bool,
        cookie_jar: Option<Py<CookieJar>>,
    ) -> PyResult<Self> {
        if size == 0 {
            return Err(PyValueError::new_err("pool size must be greater than zero"));
        }
        let runtime = Arc::new(
            RuntimeConfig::new(
                selected_tls_config(py, tls.as_ref()).map_err(map_error)?,
                http2,
                Some(size),
            )
            .map_err(map_error)?,
        );
        Ok(Self {
            size,
            runtime,
            cookie_jar,
            closed: Arc::new(AtomicBool::new(false)),
            legacy_get_cache: StdMutex::new(None),
        })
    }
    #[getter]
    fn size(&self) -> usize { self.size }
    #[getter]
    fn closed(&self) -> bool { self.closed.load(Ordering::Acquire) }
    #[getter]
    fn cookie_jar(&self, py: Python<'_>) -> Option<Py<CookieJar>> {
        self.cookie_jar.as_ref().map(|value| value.clone_ref(py))
    }
    fn get<'py>(&self, py: Python<'py>, url: &str) -> PyResult<Bound<'py, PyAny>> {
        if self.closed() { return Err(map_error(FetchError::Closed)); }
        let parsed = cached_legacy_request(&self.legacy_get_cache, url)?;
        direct_tuple(py, Arc::clone(&self.runtime), parsed, Arc::clone(&self.closed))
    }
    fn request<'py>(&self, py: Python<'py>, req: Py<Request>) -> PyResult<Bound<'py, PyAny>> {
        if self.closed() { return Err(map_error(FetchError::Closed)); }
        let parsed = parse_request(py, &req.bind(py).borrow())?;
        start_rich(
            py,
            Arc::clone(&self.runtime),
            parsed,
            cloned_cookie_jar(py, self.cookie_jar.as_ref()),
            Some(Arc::clone(&self.closed)),
        )
    }
    fn stream<'py>(&self, py: Python<'py>, url: &str) -> PyResult<Bound<'py, PyAny>> {
        if self.closed() { return Err(map_error(FetchError::Closed)); }
        start_stream(
            py,
            Arc::clone(&self.runtime),
            make_legacy_request(url)?,
            None,
            Some(Arc::clone(&self.closed)),
        )
    }
    fn stream_request<'py>(&self, py: Python<'py>, req: Py<Request>) -> PyResult<Bound<'py, PyAny>> {
        if self.closed() { return Err(map_error(FetchError::Closed)); }
        let parsed = parse_request(py, &req.bind(py).borrow())?;
        start_stream(
            py,
            Arc::clone(&self.runtime),
            parsed,
            cloned_cookie_jar(py, self.cookie_jar.as_ref()),
            Some(Arc::clone(&self.closed)),
        )
    }
    #[pyo3(
        signature=(url, *, headers=None, subprotocols=Vec::new(), timeout=None, proxy=None),
        text_signature = "($self, url, *, headers=None, subprotocols=(), timeout=None, proxy=None)"
    )]
    fn websocket<'py>(
        &self,
        py: Python<'py>,
        url: String,
        headers: Option<&Bound<'_, PyAny>>,
        subprotocols: Vec<String>,
        timeout: Option<f64>,
        proxy: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        if self.closed() { return Err(map_error(FetchError::Closed)); }
        start_websocket(
            py,
            Arc::clone(&self.runtime),
            url,
            parse_header_input(headers)?,
            subprotocols,
            timeout,
            proxy,
            cloned_cookie_jar(py, self.cookie_jar.as_ref()),
            Some(Arc::clone(&self.closed)),
        )
    }
    fn get_many<'py>(&self, py: Python<'py>, urls: Vec<String>) -> PyResult<Bound<'py, PyAny>> {
        if self.closed() { return Err(map_error(FetchError::Closed)); }
        // Validate the complete input before creating or scheduling the Python awaitable.
        let parsed = urls
            .into_iter()
            .map(|url| make_legacy_request(&url))
            .collect::<PyResult<Vec<_>>>()?;
        direct_list(
            py,
            Arc::clone(&self.runtime),
            parsed,
            self.size,
            Arc::clone(&self.closed),
        )
    }
    fn request_many<'py>(&self, py: Python<'py>, requests: Vec<Py<Request>>) -> PyResult<Bound<'py, PyAny>> {
        if self.closed() { return Err(map_error(FetchError::Closed)); }
        let parsed = requests
            .iter()
            .map(|request| parse_request(py, &request.bind(py).borrow()))
            .collect::<PyResult<Vec<_>>>()?;
        let runtime = Arc::clone(&self.runtime);
        let cookie_jar = cloned_cookie_jar(py, self.cookie_jar.as_ref());
        let closed = Arc::clone(&self.closed);
        let locals = pyo3_async_runtimes::tokio::get_current_locals(py)?;
        pyo3_async_runtimes::tokio::future_into_py_with_locals(py, locals, async move {
            if closed.load(Ordering::Acquire) { return Err(map_error(FetchError::Closed)); }
            let mut output = Vec::with_capacity(parsed.len());
            for request in parsed {
                output.push(
                    fetch_complete(&runtime, request, cookie_jar.as_ref())
                        .await
                        .map_err(map_error)?,
                );
            }
            Python::attach(|py| {
                let list = PyList::empty(py);
                for raw in output {
                    list.append(response_py(py, raw)?)?;
                }
                Ok(list.unbind())
            })
        })
    }
    fn close(&self) { self.closed.store(true, Ordering::Release); }
}

#[pymodule]
#[pyo3(name = "_pyohttp")]
fn pyohttp(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_function(wrap_pyfunction!(get, module)?)?;
    module.add_function(wrap_pyfunction!(request, module)?)?;
    module.add_function(wrap_pyfunction!(stream, module)?)?;
    module.add_function(wrap_pyfunction!(stream_request, module)?)?;
    module.add_function(wrap_pyfunction!(websocket_factory, module)?)?;
    module.add_class::<Request>()?;
    module.add_class::<Response>()?;
    module.add_class::<StreamResponse>()?;
    module.add_class::<AsyncHTTPClient>()?;
    module.add_class::<AsyncHTTPPool>()?;
    module.add_class::<TLSConfig>()?;
    module.add_class::<CookieJar>()?;
    module.add_class::<WebSocket>()?;
    multipart::register(module)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn proxy(index: usize) -> ProxyConfig {
        ProxyConfig::parse(&format!("http://127.0.0.1:{}/", 10_000 + index))
            .expect("valid proxy")
    }

    fn runtime() -> RuntimeConfig {
        RuntimeConfig::new(
            default_tls_config().expect("default TLS configuration"),
            false,
            None,
        )
        .expect("runtime configuration")
    }

    #[test]
    fn proxy_transport_cache_hits_share_the_read_lock() {
        use std::sync::mpsc;
        use std::thread;

        let runtime = Arc::new(runtime());
        let proxy = proxy(0);
        runtime
            .proxy_transport(&proxy)
            .expect("prime proxy transport cache");

        let held_read = runtime
            .proxies
            .read()
            .expect("proxy transport cache lock");
        let (sender, receiver) = mpsc::channel();
        let worker_runtime = Arc::clone(&runtime);
        let worker = thread::spawn(move || {
            sender
                .send(worker_runtime.proxy_transport(&proxy).is_ok())
                .expect("send hit result");
        });

        assert!(
            receiver
                .recv_timeout(Duration::from_secs(1))
                .expect("cache hit blocked behind another reader")
        );
        drop(held_read);
        worker.join().expect("cache hit worker");
    }

    #[test]
    fn concurrent_identical_proxy_misses_collapse_to_one_entry() {
        use std::sync::Barrier;
        use std::thread;

        const WORKERS: usize = 16;
        let runtime = Arc::new(runtime());
        let barrier = Arc::new(Barrier::new(WORKERS + 1));
        let mut workers = Vec::with_capacity(WORKERS);
        for _ in 0..WORKERS {
            let worker_runtime = Arc::clone(&runtime);
            let worker_barrier = Arc::clone(&barrier);
            let proxy = proxy(0);
            workers.push(thread::spawn(move || {
                worker_barrier.wait();
                worker_runtime
                    .proxy_transport(&proxy)
                    .expect("proxy transport");
            }));
        }
        barrier.wait();
        for worker in workers {
            worker.join().expect("proxy transport worker");
        }

        let proxies = runtime
            .proxies
            .read()
            .expect("proxy transport cache lock");
        assert_eq!(proxies.transports.len(), 1);
        assert!(proxies.transports.contains_key(proxy(0).identity()));
    }

    #[test]
    fn proxy_transport_cache_separates_credentials_and_redacts_debug() {
        let runtime = runtime();
        let first = ProxyConfig::parse("https://alice:first-secret@127.0.0.1:10443")
            .expect("valid authenticated proxy");
        let second = ProxyConfig::parse("https://alice:second-secret@127.0.0.1:10443")
            .expect("valid authenticated proxy");

        runtime
            .proxy_transport(&first)
            .expect("first authenticated proxy transport");
        runtime
            .proxy_transport(&second)
            .expect("second authenticated proxy transport");

        let proxies = runtime
            .proxies
            .read()
            .expect("proxy transport cache lock");
        assert_eq!(proxies.transports.len(), 2);
        assert!(proxies.transports.contains_key(first.identity()));
        assert!(proxies.transports.contains_key(second.identity()));
        let debug = format!("{:?}", first.identity());
        assert!(!debug.contains("alice"));
        assert!(!debug.contains("first-secret"));
        assert!(debug.contains("authenticated: true"));
    }

    #[test]
    fn proxy_transport_cache_is_bounded_and_refreshes_recency() {
        let runtime = runtime();
        let proxies = (0..=PROXY_TRANSPORT_CACHE_CAPACITY)
            .map(proxy)
            .collect::<Vec<_>>();

        for proxy in &proxies[..PROXY_TRANSPORT_CACHE_CAPACITY] {
            runtime
                .proxy_transport(proxy)
                .expect("proxy transport insertion");
        }
        runtime
            .proxy_transport(&proxies[0])
            .expect("refresh cached proxy transport");
        runtime
            .proxy_transport(&proxies[PROXY_TRANSPORT_CACHE_CAPACITY])
            .expect("insert cache-overflowing proxy transport");

        let cache = runtime
            .proxies
            .read()
            .expect("proxy transport cache lock");
        assert_eq!(cache.transports.len(), PROXY_TRANSPORT_CACHE_CAPACITY);
        assert!(cache.transports.contains_key(proxies[0].identity()));
        assert!(!cache.transports.contains_key(proxies[1].identity()));
        assert!(cache
            .transports
            .contains_key(proxies[PROXY_TRANSPORT_CACHE_CAPACITY].identity()));
    }

    #[test]
    fn proxy_access_clock_overflow_preserves_recency_order() {
        let runtime = runtime();
        let proxies = (0..=PROXY_TRANSPORT_CACHE_CAPACITY)
            .map(proxy)
            .collect::<Vec<_>>();
        for proxy in &proxies[..PROXY_TRANSPORT_CACHE_CAPACITY] {
            runtime
                .proxy_transport(proxy)
                .expect("proxy transport insertion");
        }

        runtime
            .proxy_access_clock
            .store(u64::MAX, Ordering::Relaxed);
        runtime
            .proxy_transport(&proxies[0])
            .expect("overflowing cache hit");
        runtime
            .proxy_transport(&proxies[PROXY_TRANSPORT_CACHE_CAPACITY])
            .expect("post-overflow cache insertion");

        let cache = runtime
            .proxies
            .read()
            .expect("proxy transport cache lock");
        assert_eq!(cache.transports.len(), PROXY_TRANSPORT_CACHE_CAPACITY);
        assert!(cache.transports.contains_key(proxies[0].identity()));
        assert!(!cache.transports.contains_key(proxies[1].identity()));
        assert!(cache
            .transports
            .contains_key(proxies[PROXY_TRANSPORT_CACHE_CAPACITY].identity()));
        assert_eq!(
            runtime.proxy_access_clock.load(Ordering::Relaxed),
            PROXY_TRANSPORT_CACHE_CAPACITY as u64 + 2
        );
    }
}
