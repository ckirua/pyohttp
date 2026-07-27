use std::cmp::Reverse;
use std::fmt;
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

use cookie_store::{CookieError, CookieStore, RawCookie};
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyTuple;
use url::Url;

#[derive(Debug)]
pub(crate) enum CookieJarError {
    InvalidUrl(String),
    InvalidCookie(String),
    LockPoisoned,
}

impl fmt::Display for CookieJarError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidUrl(message) | Self::InvalidCookie(message) => f.write_str(message),
            Self::LockPoisoned => f.write_str("cookie jar lock is poisoned"),
        }
    }
}

impl std::error::Error for CookieJarError {}

impl From<CookieJarError> for PyErr {
    fn from(error: CookieJarError) -> Self {
        match error {
            CookieJarError::InvalidUrl(message) | CookieJarError::InvalidCookie(message) => {
                PyValueError::new_err(message)
            }
            CookieJarError::LockPoisoned => {
                PyRuntimeError::new_err("cookie jar lock is poisoned")
            }
        }
    }
}

#[pyclass(module = "pyohttp")]
#[derive(Clone, Default)]
pub(crate) struct CookieJar {
    // Clones are handles to one jar, so Python owners and async clients observe the same state.
    store: Arc<RwLock<CookieStore>>,
}

impl CookieJar {
    fn read_store(&self) -> Result<RwLockReadGuard<'_, CookieStore>, CookieJarError> {
        self.store.read().map_err(|_| CookieJarError::LockPoisoned)
    }

    fn write_store(&self) -> Result<RwLockWriteGuard<'_, CookieStore>, CookieJarError> {
        self.store
            .write()
            .map_err(|_| CookieJarError::LockPoisoned)
    }

    fn set_cookie_inner(&self, header: &str, url: &Url) -> Result<(), CookieJarError> {
        let cookie = apply_public_suffix_policy(parse_set_cookie(header)?, url)?;
        let mut store = self.write_store()?;
        match store.insert_raw(&cookie, url) {
            Ok(_) | Err(CookieError::Expired) => Ok(()),
            Err(error) => Err(CookieJarError::InvalidCookie(format!(
                "invalid Set-Cookie header for {url}: {error}"
            ))),
        }
    }

    fn cookie_pairs(&self, url: &Url) -> Result<Vec<(String, String)>, CookieJarError> {
        let store = self.read_store()?;
        let mut cookies = store.matches(url);
        // RFC 6265 recommends longer paths first. CookieStore does not retain a
        // global creation timestamp, so equal-length ties keep its backend order.
        cookies.sort_by_key(|cookie| Reverse(cookie.path.len()));
        Ok(cookies
            .into_iter()
            .map(|cookie| {
                let (name, value) = cookie.name_value();
                (name.to_owned(), value.to_owned())
            })
            .collect())
    }

    fn clear_inner(&self) -> Result<(), CookieJarError> {
        self.write_store()?.clear();
        Ok(())
    }

    fn len_inner(&self) -> Result<usize, CookieJarError> {
        Ok(self.read_store()?.iter_unexpired().count())
    }
}

#[pymethods]
impl CookieJar {
    #[new]
    fn new() -> Self {
        Self::default()
    }

    fn set_cookie(&self, header: &str, url: &str) -> PyResult<()> {
        let url = parse_http_url(url)?;
        self.set_cookie_inner(header, &url).map_err(Into::into)
    }

    fn cookie_header(&self, url: &str) -> PyResult<Option<String>> {
        cookie_header_for_url(self, url).map_err(Into::into)
    }

    fn cookies<'py>(&self, py: Python<'py>, url: &str) -> PyResult<Bound<'py, PyTuple>> {
        let url = parse_http_url(url)?;
        PyTuple::new(py, self.cookie_pairs(&url)?)
    }

    fn clear(&self) -> PyResult<()> {
        self.clear_inner().map_err(Into::into)
    }

    fn len(&self) -> PyResult<usize> {
        self.len_inner().map_err(Into::into)
    }
}

/// Ingests all valid raw Set-Cookie fields from one response.
///
/// Malformed response cookies are ignored as RFC 6265 requires; invalid caller-supplied
/// cookies are instead reported by `CookieJar.set_cookie`. Header parsing is completed before
/// taking the write lock, and no jar lock is ever held across an async boundary.
pub(crate) fn ingest_set_cookie_headers(
    jar: &CookieJar,
    response_url: &str,
    raw_headers: &[(Vec<u8>, Vec<u8>)],
) -> Result<(), CookieJarError> {
    let url = parse_http_url(response_url)?;
    let cookies: Vec<RawCookie<'static>> = raw_headers
        .iter()
        .filter(|(name, _)| name.eq_ignore_ascii_case(b"set-cookie"))
        .filter_map(|(_, value)| std::str::from_utf8(value).ok())
        .filter_map(|header| parse_set_cookie(header).ok())
        .filter_map(|cookie| apply_public_suffix_policy(cookie, &url).ok())
        .collect();

    if cookies.is_empty() {
        return Ok(());
    }

    jar.write_store()?
        .store_response_cookies(cookies.into_iter(), &url);
    Ok(())
}

/// Builds the outbound Cookie field value, without the `Cookie:` field name.
pub(crate) fn cookie_header_for_url(
    jar: &CookieJar,
    request_url: &str,
) -> Result<Option<String>, CookieJarError> {
    let url = parse_http_url(request_url)?;
    let pairs = jar.cookie_pairs(&url)?;
    if pairs.is_empty() {
        return Ok(None);
    }

    let mut header = String::new();
    for (index, (name, value)) in pairs.into_iter().enumerate() {
        if index != 0 {
            header.push_str("; ");
        }
        header.push_str(&name);
        header.push('=');
        header.push_str(&value);
    }
    Ok(Some(header))
}

fn parse_http_url(value: &str) -> Result<Url, CookieJarError> {
    let url = Url::parse(value)
        .map_err(|error| CookieJarError::InvalidUrl(format!("invalid URL {value:?}: {error}")))?;
    if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
        return Err(CookieJarError::InvalidUrl(format!(
            "invalid HTTP URL {value:?}"
        )));
    }
    Ok(url)
}


fn parse_set_cookie(header: &str) -> Result<RawCookie<'static>, CookieJarError> {
    let first = header.split(';').next().unwrap_or_default();
    let Some((name, value)) = first.split_once('=') else {
        return Err(CookieJarError::InvalidCookie(
            "invalid Set-Cookie header: expected name=value".to_owned(),
        ));
    };
    let name = name.trim();
    let value = value.trim();
    if name.is_empty()
        || !name.bytes().all(is_cookie_name_octet)
        || !is_cookie_value(value)
        || header
            .bytes()
            .any(|byte| (byte < 0x20 && byte != b'\t') || byte == 0x7f)
    {
        return Err(CookieJarError::InvalidCookie(
            "invalid Set-Cookie header".to_owned(),
        ));
    }
    RawCookie::parse(header.to_owned())
        .map(|cookie| cookie.into_owned())
        .map_err(|error| {
            CookieJarError::InvalidCookie(format!("invalid Set-Cookie header: {error}"))
        })
}

fn apply_public_suffix_policy(
    mut cookie: RawCookie<'static>,
    request_url: &Url,
) -> Result<RawCookie<'static>, CookieJarError> {
    let Some(raw_domain) = cookie.domain() else {
        return Ok(cookie);
    };
    let domain = canonical_cookie_domain(raw_domain).ok_or_else(|| {
        CookieJarError::InvalidCookie("invalid Set-Cookie Domain attribute".to_owned())
    })?;
    let is_public_suffix =
        psl::suffix_str(&domain).is_some_and(|suffix| suffix.eq_ignore_ascii_case(&domain));
    if !is_public_suffix {
        return Ok(cookie);
    }

    if request_url
        .host_str()
        .is_some_and(|host| host.eq_ignore_ascii_case(&domain))
    {
        // RFC 6265 converts a public-suffix Domain identical to the origin host
        // into a host-only cookie rather than rejecting it.
        cookie.unset_domain();
        Ok(cookie)
    } else {
        Err(CookieJarError::InvalidCookie(format!(
            "invalid Set-Cookie Domain attribute: {domain:?} is a public suffix"
        )))
    }
}

fn canonical_cookie_domain(value: &str) -> Option<String> {
    let value = value.trim().trim_start_matches('.').trim_end_matches('.');
    if value.is_empty() {
        return None;
    }
    Url::parse(&format!("http://{value}/"))
        .ok()?
        .host_str()
        .map(str::to_owned)
}

fn is_cookie_name_octet(byte: u8) -> bool {
    byte.is_ascii()
        && byte > 0x20
        && byte != 0x7f
        && byte != b'\t'
        && !b"()<>@,;:\\\"/[]?={}".contains(&byte)
}

fn is_cookie_value(value: &str) -> bool {
    let bytes = value.as_bytes();
    let bytes = if bytes.len() >= 2 && bytes.first() == Some(&b'"') && bytes.last() == Some(&b'"') {
        &bytes[1..bytes.len() - 1]
    } else {
        bytes
    };
    bytes.iter().copied().all(is_cookie_value_octet)
}

fn is_cookie_value_octet(byte: u8) -> bool {
    matches!(byte, 0x21 | 0x23..=0x2b | 0x2d..=0x3a | 0x3c..=0x5b | 0x5d..=0x7e)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clone_shares_cookie_state_and_matching_is_rfc_aware() {
        let jar = CookieJar::default();
        jar.set_cookie_inner(
            "session=abc; Path=/api; Secure; HttpOnly",
            &parse_http_url("https://example.test/api/login").unwrap(),
        )
        .unwrap();
        jar.set_cookie_inner(
            "session=root; Path=/; Secure",
            &parse_http_url("https://example.test/").unwrap(),
        )
        .unwrap();

        let clone = jar.clone();
        assert_eq!(
            cookie_header_for_url(&clone, "https://example.test/api/items").unwrap(),
            Some("session=abc; session=root".to_owned())
        );
        assert_eq!(
            cookie_header_for_url(&clone, "http://example.test/api/items").unwrap(),
            None
        );
        assert_eq!(
            cookie_header_for_url(&clone, "https://example.test/other").unwrap(),
            Some("session=root".to_owned())
        );
    }

    #[test]
    fn raw_ingestion_keeps_duplicate_fields_and_ignores_malformed_cookies() {
        let jar = CookieJar::default();
        let headers = vec![
            (b"set-cookie".to_vec(), b"first=1; Path=/".to_vec()),
            (b"Set-Cookie".to_vec(), b"not-a-cookie".to_vec()),
            (b"SET-COOKIE".to_vec(), b"second=2; Path=/".to_vec()),
        ];
        ingest_set_cookie_headers(&jar, "https://example.test/", &headers).unwrap();

        let mut cookies = jar
            .cookie_pairs(&parse_http_url("https://example.test/").unwrap())
            .unwrap();
        cookies.sort();
        assert_eq!(
            cookies,
            vec![
                ("first".to_owned(), "1".to_owned()),
                ("second".to_owned(), "2".to_owned())
            ]
        );
    }

    #[test]
    fn rejects_invalid_inputs_and_clear_updates_all_handles() {
        let jar = CookieJar::default();
        assert!(matches!(
            parse_http_url("file:///tmp/cookies"),
            Err(CookieJarError::InvalidUrl(_))
        ));
        assert!(matches!(
            jar.set_cookie_inner(
                "missing-equals",
                &parse_http_url("https://example.test/").unwrap()
            ),
            Err(CookieJarError::InvalidCookie(_))
        ));
        assert!(matches!(
            jar.set_cookie_inner(
                "wide=1; Domain=com",
                &parse_http_url("https://example.com/").unwrap()
            ),
            Err(CookieJarError::InvalidCookie(_))
        ));
        for invalid in ["bad name=value", "name=bad value", "name=bad\u{1}value"] {
            assert!(matches!(
                jar.set_cookie_inner(
                    invalid,
                    &parse_http_url("https://example.test/").unwrap()
                ),
                Err(CookieJarError::InvalidCookie(_))
            ));
        }

        jar.set_cookie_inner(
            "one=1",
            &parse_http_url("https://example.test/").unwrap(),
        )
        .unwrap();
        let clone = jar.clone();
        assert_eq!(clone.len_inner().unwrap(), 1);
        jar.clear_inner().unwrap();
        assert_eq!(clone.len_inner().unwrap(), 0);
    }
}
