//! TLS for the Postgres and Redis stores (FR-MP-09,
//! `design/34-Storage-Hardening.md`, "TLS"): [`StoreTls`], the one type a
//! store's options take, and what turns it, or a URL, into a connection.
//!
//! rustls with the `aws-lc-rs` provider, as the rest of Strata's HTTPS, and no
//! OpenSSL. No rustls, tokio-rustls or redis TLS type is in a public signature
//! (`design/52-API-Review-1.0.md`, R6): [`StoreTls`] holds a mode and file
//! paths, read when a store connects.

use std::fmt;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Once};
use std::task::{Context, Poll};

use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{
    CertificateError, ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme,
};
use sha2::{Digest, Sha256, Sha384, Sha512};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_postgres::Socket;
use tokio_postgres::tls::{ChannelBinding, MakeTlsConnect, TlsConnect, TlsStream};

use crate::retry::Failure;

/// How a TLS connection checks the server it reaches. The modes mean what
/// libpq's and Npgsql's `sslmode` values of the same names mean, so one
/// Postgres URL connects the same way from either engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum TlsMode {
    /// Encrypts, and checks nothing: any certificate is accepted. Protects
    /// against someone reading the traffic, not against someone in the
    /// middle. Postgres `sslmode=require`; Redis `rediss://…#insecure`.
    Require,
    /// Encrypts, and checks that the server's certificate chains to a
    /// trusted root, but not the name it is for. Postgres
    /// `sslmode=verify-ca`. Not available for Redis: the `redis` crate
    /// can't check a chain without the name.
    VerifyCa,
    /// Encrypts, and checks the chain and that the certificate is for the
    /// host connected to. The default. Postgres `sslmode=verify-full`;
    /// Redis `rediss://`.
    VerifyFull,
}

impl TlsMode {
    /// The mode's name, as Postgres's `sslmode` writes it.
    pub fn as_str(self) -> &'static str {
        match self {
            TlsMode::Require => "require",
            TlsMode::VerifyCa => "verify-ca",
            TlsMode::VerifyFull => "verify-full",
        }
    }
}

impl fmt::Display for TlsMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// TLS for a Postgres or Redis store's connections: what
/// `PostgresStoreOptions::with_tls`, `PostgresMemoryOptions::with_tls`,
/// `RedisStoreOptions::with_tls` and `RedisMemoryOptions::with_tls` take.
///
/// [`StoreTls::new`] is [`TlsMode::VerifyFull`] against the operating
/// system's trusted roots, with no client certificate. The files are PEM and
/// are read when a store connects, so a missing or unreadable one is that
/// call's error, not this builder's.
///
/// **A URL alone can ask for TLS too:** Postgres's `sslmode`, `sslrootcert`,
/// `sslcert` and `sslkey` query parameters, and a `rediss://` URL. When a
/// store's options have a `StoreTls`, it decides, and the URL's own TLS
/// parameters are not used: it turns TLS on for a `redis://` URL or a
/// Postgres URL without `sslmode`. A Postgres URL that says `sslmode=disable`
/// with it is an error, not a guess.
///
/// ```
/// use datalium_strata_memory::{PostgresStoreOptions, StoreTls, TlsMode};
///
/// let options = PostgresStoreOptions::new().with_tls(
///     StoreTls::new()
///         .with_ca_file("/etc/strata/db-ca.pem")
///         .with_client_certificate("/etc/strata/client.pem", "/etc/strata/client.key"),
/// );
/// let encrypted_only = StoreTls::new().with_mode(TlsMode::Require);
/// # let _ = (options, encrypted_only);
/// ```
#[derive(Clone, PartialEq, Eq)]
pub struct StoreTls {
    mode: TlsMode,
    ca_file: Option<PathBuf>,
    client_certificate: Option<(PathBuf, PathBuf)>,
}

impl Default for StoreTls {
    fn default() -> Self {
        Self {
            mode: TlsMode::VerifyFull,
            ca_file: None,
            client_certificate: None,
        }
    }
}

impl fmt::Debug for StoreTls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The paths only: never what is in the files.
        f.debug_struct("StoreTls")
            .field("mode", &self.mode)
            .field("ca_file", &self.ca_file)
            .field("client_certificate", &self.client_certificate)
            .finish()
    }
}

impl StoreTls {
    /// [`TlsMode::VerifyFull`] against the operating system's trusted roots.
    pub fn new() -> Self {
        Self::default()
    }

    /// How the server's certificate is checked ([`TlsMode::VerifyFull`] by
    /// default).
    pub fn with_mode(mut self, mode: TlsMode) -> Self {
        self.mode = mode;
        self
    }

    /// Trusts the root certificates in this PEM file **instead of** the
    /// operating system's, as libpq's `sslrootcert` and Npgsql's
    /// `Root Certificate` do: the way to reach a server whose certificate a
    /// private CA signed. It may hold several. [`TlsMode::Require`] checks
    /// nothing, so it doesn't use them.
    pub fn with_ca_file(mut self, path: impl Into<PathBuf>) -> Self {
        self.ca_file = Some(path.into());
        self
    }

    /// Presents this client certificate (a PEM chain, the client's own
    /// certificate first) and its private key (PEM: PKCS #8, PKCS #1 or
    /// SEC1, not encrypted) to a server that asks for one.
    pub fn with_client_certificate(
        mut self,
        certificate: impl Into<PathBuf>,
        key: impl Into<PathBuf>,
    ) -> Self {
        self.client_certificate = Some((certificate.into(), key.into()));
        self
    }

    pub fn mode(&self) -> TlsMode {
        self.mode
    }

    /// The PEM file of trusted roots, if the operating system's aren't used.
    pub fn ca_file(&self) -> Option<&Path> {
        self.ca_file.as_deref()
    }

    /// The client certificate's and its key's PEM files, if one is presented.
    pub fn client_certificate(&self) -> Option<(&Path, &Path)> {
        self.client_certificate
            .as_ref()
            .map(|(certificate, key)| (certificate.as_path(), key.as_path()))
    }
}

/// How a Postgres connection uses TLS once its URL and options are read: the
/// modes of `sslmode` the stores take.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PostgresTlsMode {
    Disable,
    /// TLS when the server offers it, checking nothing; plain otherwise.
    Prefer,
    Tls(TlsMode),
}

/// What a store connects with: the mode, and the files to read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResolvedTls {
    /// Whether the certificate is checked, and how.
    pub check: Option<TlsMode>,
    pub ca_file: Option<PathBuf>,
    pub client_certificate: Option<(PathBuf, PathBuf)>,
}

impl ResolvedTls {
    pub fn from_store_tls(tls: &StoreTls) -> Self {
        Self {
            check: Some(tls.mode),
            ca_file: tls.ca_file.clone(),
            client_certificate: tls.client_certificate.clone(),
        }
    }
}

/// The provider every `ClientConfig` Strata builds names: `aws-lc-rs`, as the
/// workspace's HTTPS clients use.
fn provider() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

/// Makes `aws-lc-rs` the process's default rustls provider if nothing has
/// chosen one yet. The `redis` crate builds its TLS configuration with
/// rustls's process default, which panics when both `ring` and `aws-lc-rs`
/// are compiled in and nobody has picked one. An application that installed
/// a provider of its own keeps it.
pub(crate) fn ensure_default_provider() {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        if CryptoProvider::get_default().is_none() {
            // Another thread may have installed one meanwhile: keep it.
            let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        }
    });
}

/// `path`'s contents, or the failure that names it (never its contents).
fn read(path: &Path, what: &str) -> Result<Vec<u8>, Failure> {
    std::fs::read(path).map_err(|err| {
        Failure::fatal(format!(
            "TLS: can't read the {what} '{}': {err}",
            path.display()
        ))
        .caused_by(err)
    })
}

/// The certificates in the PEM file at `path`.
fn read_certificates(path: &Path, what: &str) -> Result<Vec<CertificateDer<'static>>, Failure> {
    certificates(&read(path, what)?, path, what)
}

/// The certificates in `pem`, read from `path`.
fn certificates(
    pem: &[u8],
    path: &Path,
    what: &str,
) -> Result<Vec<CertificateDer<'static>>, Failure> {
    let certificates = CertificateDer::pem_slice_iter(pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| {
            Failure::fatal(format!(
                "TLS: the {what} '{}' isn't a PEM certificate file: {err}",
                path.display()
            ))
        })?;
    if certificates.is_empty() {
        return Err(Failure::fatal(format!(
            "TLS: the {what} '{}' holds no PEM certificate",
            path.display()
        )));
    }
    Ok(certificates)
}

/// The private key in the PEM file at `path`.
fn read_key(path: &Path) -> Result<PrivateKeyDer<'static>, Failure> {
    key(&read(path, "client key")?, path)
}

/// The private key in `pem`, read from `path`.
fn key(pem: &[u8], path: &Path) -> Result<PrivateKeyDer<'static>, Failure> {
    PrivateKeyDer::from_pem_slice(pem).map_err(|_| {
        // The parser's error is about the file's text: left out.
        Failure::fatal(format!(
            "TLS: the client key '{}' holds no unencrypted PEM private key (PKCS #8, PKCS #1 or SEC1)",
            path.display()
        ))
    })
}

/// The client certificate's and key's PEM, for the `redis` crate, which
/// parses them itself. Both are checked here first, so a bad file fails the
/// same way for Redis as for Postgres.
pub(crate) fn client_pem(
    certificate_path: &Path,
    key_path: &Path,
) -> Result<(Vec<u8>, Vec<u8>), Failure> {
    let certificate = read(certificate_path, "client certificate")?;
    certificates(&certificate, certificate_path, "client certificate")?;
    let private_key = read(key_path, "client key")?;
    key(&private_key, key_path)?;
    Ok((certificate, private_key))
}

/// The CA file's PEM, for the `redis` crate, checked as [`client_pem`]'s.
pub(crate) fn ca_pem(path: &Path) -> Result<Vec<u8>, Failure> {
    let pem = read(path, "CA file")?;
    certificates(&pem, path, "CA file")?;
    Ok(pem)
}

/// The roots a verifying connection trusts: the CA file's, or the operating
/// system's.
fn roots(ca_file: Option<&Path>) -> Result<RootCertStore, Failure> {
    let mut roots = RootCertStore::empty();
    match ca_file {
        Some(path) => {
            for certificate in read_certificates(path, "CA file")? {
                roots.add(certificate).map_err(|err| {
                    Failure::fatal(format!(
                        "TLS: a certificate in the CA file '{}' can't be a root: {err}",
                        path.display()
                    ))
                })?;
            }
        }
        None => {
            let found = rustls_native_certs::load_native_certs();
            let (added, _) = roots.add_parsable_certificates(found.certs);
            if added == 0 {
                let why = found
                    .errors
                    .first()
                    .map(|err| format!(": {err}"))
                    .unwrap_or_default();
                return Err(Failure::fatal(format!(
                    "TLS: the operating system has no trusted root certificates to verify the server with{why}; give the CA with a CA file"
                )));
            }
        }
    }
    Ok(roots)
}

/// The rustls configuration `tls` connects with.
pub(crate) fn client_config(tls: &ResolvedTls) -> Result<Arc<ClientConfig>, Failure> {
    let provider = provider();
    let verifier: Arc<dyn ServerCertVerifier> = match tls.check {
        None | Some(TlsMode::Require) => Arc::new(AnyCertificate(provider.clone())),
        Some(mode) => {
            let full = WebPkiServerVerifier::builder_with_provider(
                Arc::new(roots(tls.ca_file.as_deref())?),
                provider.clone(),
            )
            .build()
            .map_err(|err| Failure::fatal(format!("TLS: the verifier can't be built: {err}")))?;
            if mode == TlsMode::VerifyCa {
                Arc::new(AnyName(full))
            } else {
                full
            }
        }
    };
    let builder = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|err| Failure::fatal(format!("TLS: {err}")))?
        .dangerous()
        .with_custom_certificate_verifier(verifier);
    let config = match &tls.client_certificate {
        Some((certificate, key)) => builder
            .with_client_auth_cert(
                read_certificates(certificate, "client certificate")?,
                read_key(key)?,
            )
            .map_err(|err| {
                Failure::fatal(format!(
                    "TLS: the client certificate '{}' and key '{}' can't be used: {err}",
                    certificate.display(),
                    key.display()
                ))
            })?,
        None => builder.with_no_client_auth(),
    };
    Ok(Arc::new(config))
}

/// [`TlsMode::Require`]: accepts any certificate, and still checks that the
/// server holds the key of the one it sent.
#[derive(Debug)]
struct AnyCertificate(Arc<CryptoProvider>);

impl ServerCertVerifier for AnyCertificate {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

/// [`TlsMode::VerifyCa`]: the full check, with a certificate for another
/// name accepted. rustls checks the chain before the name, so a name
/// mismatch is only reported for a chain it trusts.
#[derive(Debug)]
struct AnyName(Arc<WebPkiServerVerifier>);

impl ServerCertVerifier for AnyName {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        match self
            .0
            .verify_server_cert(end_entity, intermediates, server_name, ocsp_response, now)
        {
            Err(rustls::Error::InvalidCertificate(
                CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. },
            )) => Ok(ServerCertVerified::assertion()),
            other => other,
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.supported_verify_schemes()
    }
}

/// Whether `err`, or an error beneath it, is a TLS failure: a certificate
/// that doesn't verify, a handshake the server refused. Repeating the call
/// can't help.
pub(crate) fn is_tls_failure(err: &(dyn std::error::Error + 'static)) -> bool {
    type Shared = Arc<dyn std::error::Error + Send + Sync>;
    let mut cause = Some(err);
    while let Some(current) = cause {
        if current.is::<rustls::Error>() {
            return true;
        }
        // An I/O error's `source`, and a shared error's, skip the error they
        // wrap.
        if let Some(io) = current.downcast_ref::<io::Error>()
            && io.get_ref().is_some_and(|inner| is_tls_failure(inner))
        {
            return true;
        }
        if let Some(shared) = current.downcast_ref::<Shared>()
            && is_tls_failure(&**shared)
        {
            return true;
        }
        cause = current.source();
    }
    false
}

/// The TLS parameters of a Postgres URL (or `key=value` connection string),
/// taken out of it, and the rest, which `tokio-postgres` parses: it knows
/// `sslmode` only as `disable`, `prefer` and `require`, and none of the
/// others.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct PostgresUrl {
    /// The URL without the parameters below.
    pub rest: String,
    sslmode: Option<String>,
    sslrootcert: Option<String>,
    sslcert: Option<String>,
    sslkey: Option<String>,
}

/// The parameters [`PostgresUrl`] takes out.
const POSTGRES_TLS_PARAMETERS: [&str; 4] = ["sslmode", "sslrootcert", "sslcert", "sslkey"];

impl PostgresUrl {
    /// Splits `url`'s TLS parameters off: the query parameters of a
    /// `postgres://` or `postgresql://` URL, or the `key=value` pairs of a
    /// connection string.
    pub fn split(url: &str) -> Result<Self, Failure> {
        let lower = url.get(..13).unwrap_or(url).to_ascii_lowercase();
        if lower.starts_with("postgres://") || lower.starts_with("postgresql://") {
            Self::split_url(url)
        } else {
            Self::split_pairs(url)
        }
    }

    fn take(&mut self, key: &str, value: String) -> bool {
        let slot = match key {
            "sslmode" => &mut self.sslmode,
            "sslrootcert" => &mut self.sslrootcert,
            "sslcert" => &mut self.sslcert,
            "sslkey" => &mut self.sslkey,
            _ => return false,
        };
        // The last one wins, as in libpq.
        *slot = Some(value);
        true
    }

    fn split_url(url: &str) -> Result<Self, Failure> {
        let mut split = Self::default();
        let Some((base, query)) = url.split_once('?') else {
            split.rest = url.to_string();
            return Ok(split);
        };
        let mut kept = Vec::new();
        for pair in query.split('&') {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            let key = percent_decode(key)?;
            if POSTGRES_TLS_PARAMETERS.contains(&key.as_str()) {
                split.take(&key, percent_decode(value)?);
            } else {
                kept.push(pair);
            }
        }
        split.rest = if kept.is_empty() {
            base.to_string()
        } else {
            format!("{base}?{}", kept.join("&"))
        };
        Ok(split)
    }

    /// `key = value` pairs separated by spaces, a value quoted with `'` when
    /// it holds spaces, `\` escaping the next character: `tokio-postgres`'s
    /// (and libpq's) syntax. The pairs this keeps are kept as written.
    fn split_pairs(text: &str) -> Result<Self, Failure> {
        let mut split = Self::default();
        let mut kept: Vec<&str> = Vec::new();
        let bytes = text.as_bytes();
        let mut at = 0;
        let malformed = || {
            Failure::fatal("the Postgres connection string is malformed: expected key=value pairs")
        };
        loop {
            while at < bytes.len() && bytes[at].is_ascii_whitespace() {
                at += 1;
            }
            if at == bytes.len() {
                break;
            }
            let start = at;
            while at < bytes.len() && !bytes[at].is_ascii_whitespace() && bytes[at] != b'=' {
                at += 1;
            }
            let key = &text[start..at];
            while at < bytes.len() && bytes[at].is_ascii_whitespace() {
                at += 1;
            }
            if key.is_empty() || bytes.get(at) != Some(&b'=') {
                return Err(malformed());
            }
            at += 1;
            while at < bytes.len() && bytes[at].is_ascii_whitespace() {
                at += 1;
            }
            let mut value = Vec::new();
            if bytes.get(at) == Some(&b'\'') {
                at += 1;
                loop {
                    match bytes.get(at) {
                        None => return Err(malformed()),
                        Some(b'\'') => {
                            at += 1;
                            break;
                        }
                        Some(b'\\') if at + 1 < bytes.len() => {
                            value.push(bytes[at + 1]);
                            at += 2;
                        }
                        Some(&byte) => {
                            value.push(byte);
                            at += 1;
                        }
                    }
                }
            } else {
                while at < bytes.len() && !bytes[at].is_ascii_whitespace() {
                    if bytes[at] == b'\\' && at + 1 < bytes.len() {
                        at += 1;
                    }
                    value.push(bytes[at]);
                    at += 1;
                }
                if value.is_empty() {
                    return Err(malformed());
                }
            }
            let value = String::from_utf8(value).map_err(|_| malformed())?;
            if !split.take(key, value) {
                kept.push(&text[start..at]);
            }
        }
        split.rest = kept.join(" ");
        Ok(split)
    }

    /// How a store connects, from these parameters and the store's own
    /// [`StoreTls`], which decides when it is set.
    pub fn resolve(
        &self,
        options: Option<&StoreTls>,
    ) -> Result<(PostgresTlsMode, ResolvedTls), Failure> {
        let mode = self
            .sslmode
            .as_deref()
            .map(|mode| match mode.trim().to_ascii_lowercase().as_str() {
                "disable" => Ok(PostgresTlsMode::Disable),
                "prefer" => Ok(PostgresTlsMode::Prefer),
                "require" => Ok(PostgresTlsMode::Tls(TlsMode::Require)),
                "verify-ca" => Ok(PostgresTlsMode::Tls(TlsMode::VerifyCa)),
                "verify-full" => Ok(PostgresTlsMode::Tls(TlsMode::VerifyFull)),
                _ => Err(Failure::fatal(format!(
                    "the Postgres URL's sslmode '{mode}' isn't one the stores take: use disable, prefer, require, verify-ca or verify-full"
                ))),
            })
            .transpose()?;
        if let Some(tls) = options {
            if mode == Some(PostgresTlsMode::Disable) {
                return Err(Failure::fatal(
                    "the Postgres URL says sslmode=disable, and the store's options turn TLS on (with_tls): remove one of them",
                ));
            }
            return Ok((
                PostgresTlsMode::Tls(tls.mode),
                ResolvedTls::from_store_tls(tls),
            ));
        }
        let client_certificate = match (&self.sslcert, &self.sslkey) {
            (Some(certificate), Some(key)) => {
                Some((PathBuf::from(certificate), PathBuf::from(key)))
            }
            (None, None) => None,
            _ => {
                return Err(Failure::fatal(
                    "the Postgres URL gives one of sslcert and sslkey: a client certificate needs both",
                ));
            }
        };
        let mode = mode.unwrap_or(PostgresTlsMode::Prefer);
        let check = match mode {
            PostgresTlsMode::Disable | PostgresTlsMode::Prefer => None,
            PostgresTlsMode::Tls(mode) => Some(mode),
        };
        Ok((
            mode,
            ResolvedTls {
                check,
                ca_file: self.sslrootcert.as_deref().map(PathBuf::from),
                client_certificate,
            },
        ))
    }
}

/// `text` with its `%XX` escapes decoded, as `tokio-postgres` decodes a
/// URL's parameters.
fn percent_decode(text: &str) -> Result<String, Failure> {
    let bytes = text.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        if bytes[at] == b'%' {
            let hex = text
                .get(at + 1..at + 3)
                .and_then(|hex| u8::from_str_radix(hex, 16).ok())
                .ok_or_else(|| {
                    Failure::fatal(
                        "the Postgres URL has a '%' that isn't followed by two hex digits",
                    )
                })?;
            decoded.push(hex);
            at += 3;
        } else {
            decoded.push(bytes[at]);
            at += 1;
        }
    }
    String::from_utf8(decoded)
        .map_err(|_| Failure::fatal("the Postgres URL's parameters aren't UTF-8 once decoded"))
}

/// The `tokio-postgres` connector of a Postgres store: rustls, with the
/// configuration its URL and options gave. With `sslmode=disable`
/// `tokio-postgres` never calls it.
#[derive(Clone)]
pub(crate) struct PostgresTls {
    config: Arc<ClientConfig>,
}

impl PostgresTls {
    pub fn new(tls: &ResolvedTls) -> Result<Self, Failure> {
        Ok(Self {
            config: client_config(tls)?,
        })
    }
}

impl MakeTlsConnect<Socket> for PostgresTls {
    type Stream = PostgresTlsStream;
    type TlsConnect = PostgresTlsConnect;
    type Error = io::Error;

    fn make_tls_connect(&mut self, domain: &str) -> Result<Self::TlsConnect, Self::Error> {
        // A host that is no DNS name or address (a configuration that never
        // checks the certificate can still meet one) is sent no SNI.
        let name = ServerName::try_from(domain.to_string()).unwrap_or(ServerName::IpAddress(
            std::net::Ipv4Addr::UNSPECIFIED.into(),
        ));
        Ok(PostgresTlsConnect {
            connector: tokio_rustls::TlsConnector::from(self.config.clone()),
            name,
        })
    }
}

/// One connection's handshake.
pub(crate) struct PostgresTlsConnect {
    connector: tokio_rustls::TlsConnector,
    name: ServerName<'static>,
}

impl TlsConnect<Socket> for PostgresTlsConnect {
    type Stream = PostgresTlsStream;
    type Error = io::Error;
    type Future = Pin<Box<dyn Future<Output = io::Result<PostgresTlsStream>> + Send>>;

    fn connect(self, stream: Socket) -> Self::Future {
        Box::pin(async move {
            let stream = self.connector.connect(self.name, stream).await?;
            Ok(PostgresTlsStream(Box::new(stream)))
        })
    }
}

/// A Postgres connection over TLS.
pub(crate) struct PostgresTlsStream(Box<tokio_rustls::client::TlsStream<Socket>>);

impl TlsStream for PostgresTlsStream {
    fn channel_binding(&self) -> ChannelBinding {
        let (_, session) = self.0.get_ref();
        session
            .peer_certificates()
            .and_then(|chain| chain.first())
            .and_then(|certificate| tls_server_end_point(certificate))
            .map_or_else(ChannelBinding::none, ChannelBinding::tls_server_end_point)
    }
}

impl AsyncRead for PostgresTlsStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for PostgresTlsStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut *self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.0).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut *self.0).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.0.is_write_vectored()
    }
}

/// RFC 5929's `tls-server-end-point` for SCRAM's channel binding: the
/// server certificate's hash, with the hash its signature uses (SHA-256 for
/// MD5 and SHA-1). `None` for a signature this doesn't know (RSA-PSS,
/// Ed25519): the connection then authenticates without channel binding, as
/// it did before TLS was built.
fn tls_server_end_point(certificate: &[u8]) -> Option<Vec<u8>> {
    const RSA: [u8; 8] = [0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01];
    const ECDSA: [u8; 6] = [0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04];
    enum Hash {
        Sha256,
        Sha384,
        Sha512,
    }
    // Certificate ::= SEQUENCE { tbsCertificate, signatureAlgorithm, signatureValue }
    let (0x30, certificate_body, _) = der(certificate)? else {
        return None;
    };
    let (0x30, _, after_tbs) = der(certificate_body)? else {
        return None;
    };
    let (0x30, algorithm, _) = der(after_tbs)? else {
        return None;
    };
    let (0x06, oid, _) = der(algorithm)? else {
        return None;
    };
    let hash = match oid {
        // md5WithRSAEncryption, sha1WithRSAEncryption, sha256WithRSAEncryption
        [prefix @ .., 0x04 | 0x05 | 0x0b] if prefix == RSA => Hash::Sha256,
        [prefix @ .., 0x0c] if prefix == RSA => Hash::Sha384,
        [prefix @ .., 0x0d] if prefix == RSA => Hash::Sha512,
        // ecdsa-with-SHA1
        [prefix @ .., 0x01] if prefix == ECDSA => Hash::Sha256,
        // ecdsa-with-SHA256, -SHA384, -SHA512
        [prefix @ .., 0x03, 0x02] if prefix == ECDSA => Hash::Sha256,
        [prefix @ .., 0x03, 0x03] if prefix == ECDSA => Hash::Sha384,
        [prefix @ .., 0x03, 0x04] if prefix == ECDSA => Hash::Sha512,
        _ => return None,
    };
    Some(match hash {
        Hash::Sha256 => Sha256::digest(certificate).to_vec(),
        Hash::Sha384 => Sha384::digest(certificate).to_vec(),
        Hash::Sha512 => Sha512::digest(certificate).to_vec(),
    })
}

/// The first DER element of `input`: its tag, its contents and what follows.
fn der(input: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let (&tag, rest) = input.split_first()?;
    let (&first, rest) = rest.split_first()?;
    let (length, rest) = if first < 0x80 {
        (usize::from(first), rest)
    } else {
        let count = usize::from(first & 0x7f);
        if count == 0 || count > 4 || rest.len() < count {
            return None;
        }
        let length = rest[..count]
            .iter()
            .fold(0usize, |length, &byte| (length << 8) | usize::from(byte));
        (length, &rest[count..])
    };
    if rest.len() < length {
        return None;
    }
    Some((tag, &rest[..length], &rest[length..]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_store_tls_verifies_fully_against_the_system_roots_by_default() {
        let tls = StoreTls::new();
        assert_eq!(tls.mode(), TlsMode::VerifyFull);
        assert_eq!(tls.ca_file(), None);
        assert_eq!(tls.client_certificate(), None);
        let tls = tls
            .with_mode(TlsMode::VerifyCa)
            .with_ca_file("ca.pem")
            .with_client_certificate("client.pem", "client.key");
        assert_eq!(tls.mode(), TlsMode::VerifyCa);
        assert_eq!(tls.ca_file(), Some(Path::new("ca.pem")));
        assert_eq!(
            tls.client_certificate(),
            Some((Path::new("client.pem"), Path::new("client.key")))
        );
        assert_eq!(TlsMode::VerifyCa.to_string(), "verify-ca");
    }

    #[test]
    fn a_missing_file_is_named_in_the_error() {
        let tls = ResolvedTls::from_store_tls(&StoreTls::new().with_ca_file("no/such/ca.pem"));
        let failure = client_config(&tls).unwrap_err();
        // No message on the asserts: CodeQL takes printing a TLS failure for
        // logging a secret (rust/cleartext-logging).
        assert!(failure.message.contains("no/such/ca.pem"));
        assert!(failure.message.contains("CA file"));
        assert!(!failure.transient);
    }

    #[test]
    fn require_builds_without_reading_the_system_roots() {
        let tls = ResolvedTls::from_store_tls(&StoreTls::new().with_mode(TlsMode::Require));
        assert_eq!(tls.check, Some(TlsMode::Require));
        client_config(&tls).unwrap();
    }

    #[test]
    fn der_reads_short_and_long_lengths() {
        assert_eq!(
            der(&[0x06, 0x01, 0x2a, 0xff]),
            Some((0x06, &[0x2a][..], &[0xff][..]))
        );
        let mut long = vec![0x04, 0x81, 0x80];
        long.extend([7u8; 0x80]);
        let (tag, body, rest) = der(&long).unwrap();
        assert_eq!((tag, body.len(), rest.len()), (0x04, 0x80, 0));
        assert_eq!(der(&[0x30, 0x05, 0x00]), None);
        assert_eq!(der(&[0x30, 0x85, 0, 0, 0, 0, 1]), None);
    }

    /// A certificate's skeleton: `SEQUENCE { SEQUENCE {}, SEQUENCE { oid } }`.
    fn skeleton(oid: &[u8]) -> Vec<u8> {
        let mut algorithm = vec![0x06, oid.len() as u8];
        algorithm.extend(oid);
        let mut body = vec![0x30, 0x00, 0x30, algorithm.len() as u8];
        body.extend(algorithm);
        body.extend([0x03, 0x01, 0x00]);
        let mut certificate = vec![0x30, body.len() as u8];
        certificate.extend(body);
        certificate
    }

    #[test]
    fn the_end_point_hash_follows_the_signature_algorithm() {
        let sha256_rsa = skeleton(&[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x0b]);
        assert_eq!(
            tls_server_end_point(&sha256_rsa).unwrap(),
            Sha256::digest(&sha256_rsa).to_vec()
        );
        let sha1_rsa = skeleton(&[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x05]);
        assert_eq!(tls_server_end_point(&sha1_rsa).unwrap().len(), 32);
        let sha384_ecdsa = skeleton(&[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x03, 0x03]);
        assert_eq!(
            tls_server_end_point(&sha384_ecdsa).unwrap(),
            Sha384::digest(&sha384_ecdsa).to_vec()
        );
        let sha512_rsa = skeleton(&[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x0d]);
        assert_eq!(tls_server_end_point(&sha512_rsa).unwrap().len(), 64);
        // Ed25519 and RSA-PSS: no channel binding.
        assert_eq!(tls_server_end_point(&skeleton(&[0x2b, 0x65, 0x70])), None);
        assert_eq!(
            tls_server_end_point(&skeleton(&[
                0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x0a
            ])),
            None
        );
        assert_eq!(tls_server_end_point(b"not a certificate"), None);
    }

    #[test]
    fn a_url_keeps_its_other_parameters_and_gives_up_its_tls_ones() {
        let split = PostgresUrl::split(
            "postgres://u:p@db:5432/app?application_name=a&sslmode=verify-full&sslrootcert=%2Fetc%2Fca.pem&options=-c%20x%3Dy&sslcert=c.pem&sslkey=k.pem",
        )
        .unwrap();
        assert_eq!(
            split.rest,
            "postgres://u:p@db:5432/app?application_name=a&options=-c%20x%3Dy"
        );
        let (mode, tls) = split.resolve(None).unwrap();
        assert_eq!(mode, PostgresTlsMode::Tls(TlsMode::VerifyFull));
        assert_eq!(tls.ca_file, Some(PathBuf::from("/etc/ca.pem")));
        assert_eq!(
            tls.client_certificate,
            Some((PathBuf::from("c.pem"), PathBuf::from("k.pem")))
        );
        let plain = PostgresUrl::split("postgresql://db/app?sslmode=require").unwrap();
        assert_eq!(plain.rest, "postgresql://db/app");
        assert_eq!(
            PostgresUrl::split("postgres://db/app").unwrap().rest,
            "postgres://db/app"
        );
    }

    #[test]
    fn a_connection_string_gives_up_its_tls_pairs_too() {
        let split = PostgresUrl::split(
            r"host=db user=strata sslmode = 'verify-ca' sslrootcert='/my certs/ca.pem' password='a b\'c' sslkey=k\ey",
        )
        .unwrap();
        assert_eq!(split.rest, r"host=db user=strata password='a b\'c'");
        assert_eq!(split.sslmode.as_deref(), Some("verify-ca"));
        assert_eq!(split.sslrootcert.as_deref(), Some("/my certs/ca.pem"));
        assert_eq!(split.sslkey.as_deref(), Some("key"));
        assert!(PostgresUrl::split("host=db sslmode").is_err());
        assert!(PostgresUrl::split("host='db").is_err());
    }

    #[test]
    fn no_sslmode_is_prefer_and_checks_nothing() {
        let (mode, tls) = PostgresUrl::split("postgres://db/app")
            .unwrap()
            .resolve(None)
            .unwrap();
        assert_eq!(mode, PostgresTlsMode::Prefer);
        assert_eq!(tls.check, None);
        for (sslmode, expected) in [
            ("disable", PostgresTlsMode::Disable),
            ("PREFER", PostgresTlsMode::Prefer),
            ("require", PostgresTlsMode::Tls(TlsMode::Require)),
            ("verify-ca", PostgresTlsMode::Tls(TlsMode::VerifyCa)),
        ] {
            let url = format!("postgres://db/app?sslmode={sslmode}");
            let (mode, _) = PostgresUrl::split(&url).unwrap().resolve(None).unwrap();
            assert_eq!(mode, expected, "{sslmode}");
        }
        let refused = PostgresUrl::split("postgres://db/app?sslmode=allow")
            .unwrap()
            .resolve(None)
            .unwrap_err();
        assert!(refused.message.contains("'allow'"), "{}", refused.message);
        let half = PostgresUrl::split("postgres://db/app?sslcert=c.pem")
            .unwrap()
            .resolve(None)
            .unwrap_err();
        assert!(half.message.contains("needs both"), "{}", half.message);
    }

    #[test]
    fn the_options_tls_decides_and_refuses_a_url_that_disables_it() {
        let options = StoreTls::new().with_ca_file("mine.pem");
        let (mode, tls) =
            PostgresUrl::split("postgres://db/app?sslmode=require&sslrootcert=url.pem")
                .unwrap()
                .resolve(Some(&options))
                .unwrap();
        assert_eq!(mode, PostgresTlsMode::Tls(TlsMode::VerifyFull));
        assert_eq!(tls.ca_file, Some(PathBuf::from("mine.pem")));
        let (mode, _) = PostgresUrl::split("postgres://db/app")
            .unwrap()
            .resolve(Some(&StoreTls::new().with_mode(TlsMode::Require)))
            .unwrap();
        assert_eq!(mode, PostgresTlsMode::Tls(TlsMode::Require));
        let refused = PostgresUrl::split("postgres://db/app?sslmode=disable")
            .unwrap()
            .resolve(Some(&options))
            .unwrap_err();
        assert!(
            refused.message.contains("sslmode=disable"),
            "{}",
            refused.message
        );
    }
}
