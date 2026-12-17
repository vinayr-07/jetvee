use dashmap::DashMap;
use rustls::client::danger::{ServerCertVerified, ServerCertVerifier};
use rustls::client::Resumption;
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{ClientConfig, RootCertStore};
use std::collections::HashSet;
use std::sync::Arc;

pub struct TlsManager {
    resumption: Resumption,
    default_http1_config: Arc<ClientConfig>,
    default_h2_config: Arc<ClientConfig>,
    custom_overrides: parking_lot::RwLock<HashSet<String>>,
    override_configs: DashMap<(String, bool), Arc<ClientConfig>>,
}

impl TlsManager {
    pub fn new() -> Arc<Self> {
        let mut root_store = RootCertStore::empty();
        root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        let root_arc = Arc::new(root_store);

        // Shared in-memory TLS 1.2 / 1.3 session store across ALL workers & protocols
        let resumption = Resumption::in_memory_sessions(1024);

        let default_http1_config = Arc::new(Self::make_standard_config(
            Arc::clone(&root_arc),
            resumption.clone(),
            vec![b"http/1.1".to_vec()],
        ));

        let default_h2_config = Arc::new(Self::make_standard_config(
            root_arc,
            resumption.clone(),
            vec![b"h2".to_vec(), b"http/1.1".to_vec()],
        ));

        Arc::new(Self {
            resumption,
            default_http1_config,
            default_h2_config,
            custom_overrides: parking_lot::RwLock::new(HashSet::new()),
            override_configs: DashMap::new(),
        })
    }

    fn make_standard_config(
        root_store: Arc<RootCertStore>,
        resumption: Resumption,
        alpn_protocols: Vec<Vec<u8>>,
    ) -> ClientConfig {
        let mut cfg = ClientConfig::builder()
            .with_root_certificates(root_store)
            .with_no_client_auth();
        cfg.resumption = resumption;
        cfg.alpn_protocols = alpn_protocols;
        // Safe for idempotent HTTP GET chunk downloads (0-RTT early data)
        cfg.enable_early_data = true;
        cfg
    }

    pub fn add_self_signed_override(&self, host: &str) {
        let lower = host.to_lowercase();
        let mut overrides = self.custom_overrides.write();
        overrides.insert(lower);
    }

    pub fn remove_self_signed_override(&self, host: &str) {
        let lower = host.to_lowercase();
        let mut overrides = self.custom_overrides.write();
        overrides.remove(&lower);
        self.override_configs.remove(&(lower.clone(), false));
        self.override_configs.remove(&(lower, true));
    }

    /// Returns a cached shared `Arc<ClientConfig>` so all parallel connections reuse both
    /// parsed root stores and TLS 1.3 PSK session tickets without rebuilding config per chunk.
    pub fn get_config(&self, target_host: &str, allow_h2: bool) -> Arc<ClientConfig> {
        let lower = target_host.to_lowercase();
        let is_overridden = {
            let overrides = self.custom_overrides.read();
            overrides.contains(&lower)
        };

        if !is_overridden {
            return if allow_h2 {
                Arc::clone(&self.default_h2_config)
            } else {
                Arc::clone(&self.default_http1_config)
            };
        }

        if let Some(existing) = self.override_configs.get(&(lower.clone(), allow_h2)) {
            return Arc::clone(existing.value());
        }

        let mut cfg = ClientConfig::builder()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(HostSpecificBypassVerifier {
                allowed_host: lower.clone(),
            }))
            .with_no_client_auth();
        cfg.resumption = self.resumption.clone();
        cfg.alpn_protocols = if allow_h2 {
            vec![b"h2".to_vec(), b"http/1.1".to_vec()]
        } else {
            vec![b"http/1.1".to_vec()]
        };
        cfg.enable_early_data = true;

        let arc = Arc::new(cfg);
        self.override_configs
            .insert((lower, allow_h2), Arc::clone(&arc));
        arc
    }
}

#[derive(Debug)]
struct HostSpecificBypassVerifier {
    allowed_host: String,
}

impl ServerCertVerifier for HostSpecificBypassVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        if let ServerName::DnsName(dns) = server_name {
            if dns.as_ref().eq_ignore_ascii_case(&self.allowed_host) {
                return Ok(ServerCertVerified::assertion());
            }
        }
        Err(rustls::Error::InvalidCertificate(
            rustls::CertificateError::ApplicationVerificationFailure,
        ))
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        vec![
            rustls::SignatureScheme::RSA_PKCS1_SHA256,
            rustls::SignatureScheme::ECDSA_NISTP256_SHA256,
            rustls::SignatureScheme::ED25519,
        ]
    }
}
