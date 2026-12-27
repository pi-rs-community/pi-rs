//! Zero-config durable self-signed ECDSA P-256 TLS certificate generator for
//! `pi-daemon` LAN / Tailscale Remote Gateway.
//!
//! Stores `cert.pem` and `key.pem` (`0600`) under `<agent_dir>/daemon/remote-tls/`
//! so paired iOS/macOS clients keep pinning the exact same leaf SHA-256
//! fingerprint across daemon restarts.

use std::fs;
use std::net::IpAddr;
use std::path::Path;

use base64::Engine as _;
use pi_daemon_kernel::DaemonError;
use ring::rand::{SecureRandom, SystemRandom};
use ring::signature::{ECDSA_P256_SHA256_ASN1_SIGNING, EcdsaKeyPair, KeyPair};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};

use super::RemoteTlsConfig;

/// Ensures a valid self-signed ECDSA P-256 TLS cert/key exists under
/// `<agent_dir>/daemon/remote-tls/` and returns its [`RemoteTlsConfig`].
///
/// Reuses existing valid PEM files so previously paired devices keep trusting
/// the same certificate fingerprint across restarts.
pub fn ensure_self_signed_tls(
    agent_dir: &Path,
    extra_san_entries: &[String],
) -> Result<RemoteTlsConfig, DaemonError> {
    let tls_dir = agent_dir.join("daemon").join("remote-tls");
    fs::create_dir_all(&tls_dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let _ = fs::set_permissions(&tls_dir, fs::Permissions::from_mode(0o700));
    }

    let cert_path = tls_dir.join("cert.pem");
    let key_path = tls_dir.join("key.pem");

    if cert_path.is_file() && key_path.is_file() {
        let cert_ok = CertificateDer::pem_file_iter(&cert_path)
            .ok()
            .and_then(|mut it| it.next())
            .and_then(Result::ok)
            .is_some();
        let key_ok = PrivateKeyDer::from_pem_file(&key_path).is_ok();
        if cert_ok && key_ok {
            return Ok(RemoteTlsConfig {
                cert_pem_path: cert_path,
                key_pem_path: key_path,
            });
        }
    }

    let (cert_pem, key_pem) = generate_self_signed_p256_pem(extra_san_entries)?;

    fs::write(&cert_path, &cert_pem)?;
    fs::write(&key_path, &key_pem)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let _ = fs::set_permissions(&cert_path, fs::Permissions::from_mode(0o644));
        let _ = fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600));
    }

    Ok(RemoteTlsConfig {
        cert_pem_path: cert_path,
        key_pem_path: key_path,
    })
}

/// Generates a fresh RFC 5280 X.509 v3 self-signed ECDSA P-256 certificate and
/// PKCS#8 private key in PEM format.
pub fn generate_self_signed_p256_pem(
    extra_san_entries: &[String],
) -> Result<(String, String), DaemonError> {
    let rng = SystemRandom::new();
    let pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, &rng)
        .map_err(|err| DaemonError::InvalidInput(format!("ECDSA keygen failed: {err}")))?;
    let key_pair = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, pkcs8.as_ref(), &rng)
        .map_err(|err| DaemonError::InvalidInput(format!("ECDSA key load failed: {err}")))?;

    let mut serial = [0u8; 16];
    rng.fill(&mut serial)
        .map_err(|_| DaemonError::InvalidInput("RNG failed generating cert serial".to_owned()))?;
    serial[0] &= 0x7f; // positive ASN.1 INTEGER
    serial[0] |= 0x01; // non-zero leading byte

    let (dns_sans, ip_sans) = collect_sans(extra_san_entries);
    let tbs_der =
        build_tbs_certificate(&serial, key_pair.public_key().as_ref(), &dns_sans, &ip_sans);

    let sig = key_pair
        .sign(&rng, &tbs_der)
        .map_err(|err| DaemonError::InvalidInput(format!("cert signing failed: {err}")))?;

    // Certificate ::= SEQUENCE { tbsCertificate, signatureAlgorithm, signatureValue }
    let mut cert_body = Vec::with_capacity(tbs_der.len() + sig.as_ref().len() + 32);
    cert_body.extend_from_slice(&tbs_der);
    cert_body.extend_from_slice(&der_ecdsa_sha256_alg_id());
    cert_body.extend_from_slice(&der_bit_string(sig.as_ref(), 0));
    let cert_der = der_sequence(&cert_body);

    let cert_pem = encode_pem("CERTIFICATE", &cert_der);
    let key_pem = encode_pem("PRIVATE KEY", pkcs8.as_ref());
    Ok((cert_pem, key_pem))
}

fn collect_sans(extra: &[String]) -> (Vec<String>, Vec<IpAddr>) {
    let mut dns = vec!["localhost".to_owned(), "pi-daemon.local".to_owned()];
    let mut ips: Vec<IpAddr> = vec![
        IpAddr::from([127, 0, 0, 1]),
        IpAddr::from([0, 0, 0, 0, 0, 0, 0, 1]),
    ];

    if let Ok(hostname) = std::env::var("HOSTNAME")
        .or_else(|_| std::env::var("COMPUTERNAME"))
        .or_else(|_| {
            std::process::Command::new("hostname")
                .output()
                .map_err(|_| std::env::VarError::NotPresent)
                .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_owned())
        })
    {
        let h = hostname.trim();
        if !h.is_empty() {
            push_unique(&mut dns, h.to_owned());
            if !h.ends_with(".local") && !h.contains('.') {
                push_unique(&mut dns, format!("{h}.local"));
            }
        }
    }

    for entry in extra {
        let host = extract_host_from_route_or_addr(entry);
        if host.is_empty() || host == "0.0.0.0" || host == "::" {
            continue;
        }
        if let Ok(ip) = host.parse::<IpAddr>() {
            if !ips.contains(&ip) {
                ips.push(ip);
            }
        } else {
            push_unique(&mut dns, host);
        }
    }

    (dns, ips)
}

fn extract_host_from_route_or_addr(raw: &str) -> String {
    let trimmed = raw.trim();
    let without_scheme = trimmed
        .strip_prefix("https://")
        .or_else(|| trimmed.strip_prefix("http://"))
        .unwrap_or(trimmed);
    let authority = without_scheme.split('/').next().unwrap_or("");
    if let Some(rest) = authority.strip_prefix('[') {
        return rest.split(']').next().unwrap_or("").to_owned();
    }
    if authority.matches(':').count() == 1 {
        authority.split(':').next().unwrap_or("").to_owned()
    } else {
        authority.to_owned()
    }
}

fn push_unique(list: &mut Vec<String>, item: String) {
    if !list
        .iter()
        .any(|existing| existing.eq_ignore_ascii_case(&item))
    {
        list.push(item);
    }
}

fn build_tbs_certificate(
    serial: &[u8],
    public_key_bytes: &[u8],
    dns_sans: &[String],
    ip_sans: &[IpAddr],
) -> Vec<u8> {
    let mut tbs = Vec::with_capacity(512);

    // version [0] EXPLICIT Version DEFAULT v1 -> v3 (2)
    tbs.extend_from_slice(&der_explicit(0, &der_integer(&[0x02])));
    // serialNumber CertificateSerialNumber
    tbs.extend_from_slice(&der_integer(serial));
    // signature AlgorithmIdentifier (ecdsa-with-SHA256)
    tbs.extend_from_slice(&der_ecdsa_sha256_alg_id());
    // issuer Name (CN=pi-daemon.local)
    let name = der_cn_name("pi-daemon.local");
    tbs.extend_from_slice(&name);
    // validity Validity (2025-01-01 to 2037-12-31 UTCTime)
    let mut validity = Vec::new();
    validity.extend_from_slice(&der_tlv(0x17, b"250101000000Z"));
    validity.extend_from_slice(&der_tlv(0x17, b"371231235959Z"));
    tbs.extend_from_slice(&der_sequence(&validity));
    // subject Name
    tbs.extend_from_slice(&name);
    // subjectPublicKeyInfo (id-ecPublicKey + prime256v1)
    let mut alg_params = Vec::new();
    // 1.2.840.10045.2.1 (id-ecPublicKey)
    alg_params.extend_from_slice(&der_oid(&[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01]));
    // 1.2.840.10045.3.1.7 (prime256v1 / secp256r1)
    alg_params.extend_from_slice(&der_oid(&[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07]));
    let mut spki = Vec::new();
    spki.extend_from_slice(&der_sequence(&alg_params));
    spki.extend_from_slice(&der_bit_string(public_key_bytes, 0));
    tbs.extend_from_slice(&der_sequence(&spki));

    // extensions [3] EXPLICIT Extensions
    let mut exts = Vec::new();
    // BasicConstraints (2.5.29.19), critical = true, cA = false -> empty SEQUENCE
    exts.extend_from_slice(&der_extension(
        &[0x55, 0x1d, 0x13],
        true,
        &der_sequence(&[]),
    ));
    // KeyUsage (2.5.29.15), critical = true, digitalSignature (bit 0 = 0x80, 7 unused)
    exts.extend_from_slice(&der_extension(
        &[0x55, 0x1d, 0x0f],
        true,
        &der_bit_string(&[0x80], 7),
    ));
    // ExtendedKeyUsage (2.5.29.37), id-kp-serverAuth (1.3.6.1.5.5.7.3.1)
    let eku_val = der_sequence(&der_oid(&[0x2b, 0x06, 0x01, 0x05, 0x05, 0x07, 0x03, 0x01]));
    exts.extend_from_slice(&der_extension(&[0x55, 0x1d, 0x25], false, &eku_val));
    // SubjectAltName (2.5.29.17)
    let mut san_entries = Vec::new();
    for host in dns_sans {
        // GeneralName dNSName [2] IMPLICIT IA5String
        san_entries.extend_from_slice(&der_tlv(0x82, host.as_bytes()));
    }
    for ip in ip_sans {
        // GeneralName iPAddress [7] IMPLICIT OCTET STRING
        match ip {
            IpAddr::V4(v4) => san_entries.extend_from_slice(&der_tlv(0x87, &v4.octets())),
            IpAddr::V6(v6) => san_entries.extend_from_slice(&der_tlv(0x87, &v6.octets())),
        }
    }
    exts.extend_from_slice(&der_extension(
        &[0x55, 0x1d, 0x11],
        false,
        &der_sequence(&san_entries),
    ));

    tbs.extend_from_slice(&der_explicit(3, &der_sequence(&exts)));
    der_sequence(&tbs)
}

fn der_ecdsa_sha256_alg_id() -> Vec<u8> {
    // 1.2.840.10045.4.3.2 (ecdsa-with-SHA256)
    der_sequence(&der_oid(&[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x03, 0x02]))
}

fn der_cn_name(cn: &str) -> Vec<u8> {
    // 2.5.4.3 (commonName)
    let mut atv = Vec::new();
    atv.extend_from_slice(&der_oid(&[0x55, 0x04, 0x03]));
    atv.extend_from_slice(&der_tlv(0x0c, cn.as_bytes())); // UTF8String
    let rdn = der_tlv(0x31, &der_sequence(&atv)); // SET
    der_sequence(&rdn)
}

fn der_extension(oid_bytes: &[u8], critical: bool, value_der: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&der_oid(oid_bytes));
    if critical {
        body.extend_from_slice(&der_tlv(0x01, &[0xff])); // BOOLEAN TRUE
    }
    body.extend_from_slice(&der_tlv(0x04, value_der)); // OCTET STRING
    der_sequence(&body)
}

fn der_oid(encoded_oid: &[u8]) -> Vec<u8> {
    der_tlv(0x06, encoded_oid)
}

fn der_integer(unsigned_be: &[u8]) -> Vec<u8> {
    let mut slice = unsigned_be;
    while slice.len() > 1 && slice[0] == 0 {
        slice = &slice[1..];
    }
    if slice.is_empty() {
        return der_tlv(0x02, &[0x00]);
    }
    if slice[0] & 0x80 != 0 {
        let mut padded = Vec::with_capacity(slice.len() + 1);
        padded.push(0x00);
        padded.extend_from_slice(slice);
        der_tlv(0x02, &padded)
    } else {
        der_tlv(0x02, slice)
    }
}

fn der_bit_string(bytes: &[u8], unused_bits: u8) -> Vec<u8> {
    let mut payload = Vec::with_capacity(bytes.len() + 1);
    payload.push(unused_bits);
    payload.extend_from_slice(bytes);
    der_tlv(0x03, &payload)
}

fn der_sequence(content: &[u8]) -> Vec<u8> {
    der_tlv(0x30, content)
}

fn der_explicit(tag_num: u8, inner: &[u8]) -> Vec<u8> {
    der_tlv(0xa0 | tag_num, inner)
}

fn der_tlv(tag: u8, value: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(value.len() + 5);
    out.push(tag);
    let len = value.len();
    if len < 0x80 {
        out.push(len as u8);
    } else if len <= 0xff {
        out.push(0x81);
        out.push(len as u8);
    } else if len <= 0xffff {
        out.push(0x82);
        out.push((len >> 8) as u8);
        out.push((len & 0xff) as u8);
    } else {
        out.push(0x83);
        out.push((len >> 16) as u8);
        out.push(((len >> 8) & 0xff) as u8);
        out.push((len & 0xff) as u8);
    }
    out.extend_from_slice(value);
    out
}

fn encode_pem(label: &str, der: &[u8]) -> String {
    let b64 = base64::engine::general_purpose::STANDARD.encode(der);
    let mut pem = String::new();
    pem.push_str("-----BEGIN ");
    pem.push_str(label);
    pem.push_str("-----\n");
    for chunk in b64.as_bytes().chunks(64) {
        if let Ok(line) = std::str::from_utf8(chunk) {
            pem.push_str(line);
            pem.push('\n');
        }
    }
    pem.push_str("-----END ");
    pem.push_str(label);
    pem.push_str("-----\n");
    pem
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::remote::load_tls_acceptor;

    #[test]
    fn generates_reusable_p256_cert_accepted_by_rustls() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cfg1 = ensure_self_signed_tls(
            dir.path(),
            &[
                "https://192.168.1.42:7432".to_owned(),
                "https://mybox.tailnet.ts.net:7432".to_owned(),
            ],
        )
        .expect("generate self-signed tls");
        let (_, fp1) = load_tls_acceptor(&cfg1).expect("load into rustls");
        assert!(fp1.starts_with("sha256:"));
        assert_eq!(fp1.len(), 7 + 64);

        // Second call must reuse the persisted cert with identical fingerprint.
        let cfg2 = ensure_self_signed_tls(dir.path(), &[]).expect("reuse self-signed tls");
        let (_, fp2) = load_tls_acceptor(&cfg2).expect("reload into rustls");
        assert_eq!(fp1, fp2);
    }
}
