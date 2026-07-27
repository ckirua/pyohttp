use std::error::Error;
use std::fmt;
use std::sync::atomic::{compiler_fence, Ordering};
use std::sync::Arc;

use pyo3::exceptions::{PyOSError, PyValueError};
use pyo3::prelude::*;
use rustls::pki_types::pem::{PemObject, SectionKind};
use rustls::pki_types::{
    CertificateDer, PrivateKeyDer, PrivatePkcs1KeyDer, PrivatePkcs8KeyDer,
    PrivateSec1KeyDer,
};
use rustls::sign::{CertifiedKey, SingleCertAndKey};
use rustls::{ClientConfig, RootCertStore};

#[derive(Debug)]
pub(crate) enum TlsConfigError {
    NativeRoots(String),
    MissingTrustRoots,
    InvalidCa(String),
    InvalidClientCertificate(String),
    InvalidClientKey(String),
    ClientCredentialMismatch(String),
    CryptoProvider(String),
}

impl fmt::Display for TlsConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NativeRoots(message) => {
                write!(f, "failed to load native TLS roots: {message}")
            }
            Self::MissingTrustRoots => f.write_str(
                "use_native_roots=False requires ca_pem with at least one valid certificate",
            ),
            Self::InvalidCa(message) => write!(f, "invalid ca_pem: {message}"),
            Self::InvalidClientCertificate(message) => {
                write!(f, "invalid client_cert_pem: {message}")
            }
            Self::InvalidClientKey(message) => {
                write!(f, "invalid client_key_pem: {message}")
            }
            Self::ClientCredentialMismatch(message) => {
                write!(f, "client certificate and private key do not match: {message}")
            }
            Self::CryptoProvider(message) => {
                write!(f, "failed to initialize the TLS crypto provider: {message}")
            }
        }
    }
}

impl Error for TlsConfigError {}

impl TlsConfigError {
    fn into_py_err(self) -> PyErr {
        match self {
            Self::NativeRoots(_) | Self::CryptoProvider(_) => PyOSError::new_err(self.to_string()),
            _ => PyValueError::new_err(self.to_string()),
        }
    }
}

// The Python bytes object remains owned by Python. This copy is wiped after rustls has
// parsed it so TLSConfig never retains or exposes the PEM representation of a private key.
struct SecretPem(Vec<u8>);

impl SecretPem {
    fn new(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }

    fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl Drop for SecretPem {
    fn drop(&mut self) {
        // Volatile stores and a compiler fence keep this best-effort wipe from being
        // optimized away. The parsed signing key remains protected by rustls/ring.
        for byte in &mut self.0 {
            unsafe { std::ptr::write_volatile(byte, 0) };
        }
        compiler_fence(Ordering::SeqCst);
    }
}

#[pyclass(frozen)]
#[derive(Clone)]
pub(crate) struct TLSConfig {
    config: Arc<ClientConfig>,
}

#[pymethods]
impl TLSConfig {
    #[new]
    #[pyo3(signature=(*, ca_pem=None, client_cert_pem=None, client_key_pem=None, use_native_roots=true))]
    fn new(
        ca_pem: Option<Vec<u8>>,
        client_cert_pem: Option<Vec<u8>>,
        client_key_pem: Option<Vec<u8>>,
        use_native_roots: bool,
    ) -> PyResult<Self> {
        let client_key_pem = client_key_pem.map(SecretPem::new);
        let config = build_client_config(
            ca_pem.as_deref(),
            client_cert_pem.as_deref(),
            client_key_pem.as_ref().map(SecretPem::as_bytes),
            use_native_roots,
        )
        .map_err(TlsConfigError::into_py_err)?;

        Ok(Self {
            config: Arc::new(config),
        })
    }
}

impl TLSConfig {
    /// Returns an owned config so a transport may set its own ALPN policy.
    pub(crate) fn client_config(&self) -> ClientConfig {
        (*self.config).clone()
    }

}

/// Builds the verified native-root configuration used when Python does not supply TLSConfig.
pub(crate) fn default_client_config() -> Result<ClientConfig, TlsConfigError> {
    build_client_config(None, None, None, true)
}

/// Builds a verified rustls configuration from owned PEM snapshots.
///
/// ALPN intentionally remains empty: HTTP and WebSocket transports apply their own
/// protocol policy to an owned clone without mutating the Python TLSConfig.
pub(crate) fn build_client_config(
    ca_pem: Option<&[u8]>,
    client_cert_pem: Option<&[u8]>,
    client_key_pem: Option<&[u8]>,
    use_native_roots: bool,
) -> Result<ClientConfig, TlsConfigError> {
    if client_cert_pem.is_some() != client_key_pem.is_some() {
        return Err(TlsConfigError::InvalidClientKey(
            "client_cert_pem and client_key_pem must be provided together".to_owned(),
        ));
    }

    let mut roots = RootCertStore::empty();
    if use_native_roots {
        add_native_roots(&mut roots)?;
    }

    if let Some(pem) = ca_pem {
        let custom_roots = parse_certificates(pem, CertificatePurpose::CertificateAuthority)?;
        for (index, certificate) in custom_roots.into_iter().enumerate() {
            roots.add(certificate).map_err(|error| {
                TlsConfigError::InvalidCa(format!(
                    "certificate {} cannot be used as a trust anchor: {error}",
                    index + 1
                ))
            })?;
        }
    }

    if roots.is_empty() {
        return Err(TlsConfigError::MissingTrustRoots);
    }

    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = ClientConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .map_err(|error| TlsConfigError::CryptoProvider(error.to_string()))?
        .with_root_certificates(roots);

    match (client_cert_pem, client_key_pem) {
        (Some(cert_pem), Some(key_pem)) => {
            let certificate_chain =
                parse_certificates(cert_pem, CertificatePurpose::ClientIdentity)?;
            let private_key = parse_private_key(key_pem)?;
            let signing_key = provider
                .key_provider
                .load_private_key(private_key)
                .map_err(|error| TlsConfigError::InvalidClientKey(error.to_string()))?;
            let certified_key = CertifiedKey::new(certificate_chain, signing_key);

            // rustls normally permits providers which cannot report a public key. The ring
            // provider can report it, so treating Unknown as an error guarantees mismatched
            // credentials are rejected while constructing TLSConfig, not during a handshake.
            certified_key
                .keys_match()
                .map_err(|error| TlsConfigError::ClientCredentialMismatch(error.to_string()))?;

            Ok(builder.with_client_cert_resolver(Arc::new(
                SingleCertAndKey::from(certified_key),
            )))
        }
        (None, None) => Ok(builder.with_no_client_auth()),
        _ => unreachable!("the client credential pair was checked above"),
    }
}

fn add_native_roots(roots: &mut RootCertStore) -> Result<(), TlsConfigError> {
    let result = rustls_native_certs::load_native_certs();
    let rustls_native_certs::CertificateResult { certs, errors, .. } = result;
    let mut valid = 0usize;
    let mut invalid = 0usize;

    for certificate in certs {
        match roots.add(certificate) {
            Ok(()) => valid += 1,
            Err(_) => invalid += 1,
        }
    }

    if valid == 0 {
        return Err(TlsConfigError::NativeRoots(format!(
            "no valid native root CA certificates found ({invalid} invalid; loader errors: {errors:?})"
        )));
    }

    Ok(())
}

#[derive(Clone, Copy)]
enum CertificatePurpose {
    CertificateAuthority,
    ClientIdentity,
}

fn parse_certificates(
    pem: &[u8],
    purpose: CertificatePurpose,
) -> Result<Vec<CertificateDer<'static>>, TlsConfigError> {
    let invalid = |message: String| match purpose {
        CertificatePurpose::CertificateAuthority => TlsConfigError::InvalidCa(message),
        CertificatePurpose::ClientIdentity => TlsConfigError::InvalidClientCertificate(message),
    };

    if pem.is_empty() {
        return Err(invalid("PEM data is empty".to_owned()));
    }

    let mut certificates = Vec::new();
    for section in <(SectionKind, Vec<u8>)>::pem_slice_iter(pem) {
        let (kind, der) = section.map_err(|error| invalid(error.to_string()))?;
        if kind != SectionKind::Certificate {
            return Err(invalid(format!(
                "unexpected {kind:?} PEM section; only CERTIFICATE sections are allowed"
            )));
        }
        certificates.push(CertificateDer::from(der));
    }

    if certificates.is_empty() {
        return Err(invalid(
            "PEM data contains no CERTIFICATE sections".to_owned(),
        ));
    }

    if matches!(purpose, CertificatePurpose::ClientIdentity) {
        for (index, certificate) in certificates.iter().enumerate() {
            rustls::server::ParsedCertificate::try_from(certificate).map_err(|error| {
                invalid(format!("certificate {} is malformed: {error}", index + 1))
            })?;
        }
    }

    Ok(certificates)
}

fn parse_private_key(pem: &[u8]) -> Result<PrivateKeyDer<'static>, TlsConfigError> {
    if pem.is_empty() {
        return Err(TlsConfigError::InvalidClientKey(
            "PEM data is empty".to_owned(),
        ));
    }

    let mut private_key = None;
    for section in <(SectionKind, Vec<u8>)>::pem_slice_iter(pem) {
        let (kind, der) = section
            .map_err(|error| TlsConfigError::InvalidClientKey(error.to_string()))?;
        let parsed = match kind {
            SectionKind::RsaPrivateKey => {
                PrivateKeyDer::Pkcs1(PrivatePkcs1KeyDer::from(der))
            }
            SectionKind::EcPrivateKey => PrivateKeyDer::Sec1(PrivateSec1KeyDer::from(der)),
            SectionKind::PrivateKey => PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(der)),
            _ => {
                return Err(TlsConfigError::InvalidClientKey(format!(
                    "unexpected {kind:?} PEM section; expected an unencrypted private key"
                )))
            }
        };

        if private_key.replace(parsed).is_some() {
            return Err(TlsConfigError::InvalidClientKey(
                "PEM data must contain exactly one private key".to_owned(),
            ));
        }
    }

    private_key.ok_or_else(|| {
        TlsConfigError::InvalidClientKey("PEM data contains no private key".to_owned())
    })
}
