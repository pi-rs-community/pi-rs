//! Zero-config durable self-signed ECDSA P-256 TLS certificate generator, DER SPKI
//! SHA-256 pin extractor, and SAN/expiry-aware cert refresher for `pi-daemon` Remote Gateway.
//!
//! Stores `cert.pem` and `key.pem` (`0600`) under `<agent_dir>/daemon/remote-tls/`
//! so paired iOS/macOS clients keep pinning the exact same SPKI SHA-256 fingerprint
//! across daemon restarts while automatically rotating on SAN changes or impending expiry.

use std::fmt::Write as _;
use std::fs;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use pi_daemon_store::DaemonError;
use ring::rand::{SecureRandom, SystemRandom};
use ring::signature::{ECDSA_P256_SHA256_ASN1_SIGNING, EcdsaKeyPair, KeyPair};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use sha2::{Digest, Sha256};

use super::RemoteTlsConfig;

/// Regenerate self-signed certificates when fewer than 30 days remain before `notAfter`.
const CERT_EXPIRY_REFRESH_MARGIN_MS: i64 = 30 * 24 * 60 * 60 * 1_000;

/// Parsed Subject Alternative Names and expiration timestamp extracted from an X.509 certificate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CertMetadata {
    pub dns_sans: Vec<String>,
    pub ip_sans: Vec<IpAddr>,
    pub not_after_ms: i64,
}

/// Ensures a valid self-signed ECDSA P-256 TLS cert/key exists under
/// `<agent_dir>/daemon/remote-tls/` and returns its [`RemoteTlsConfig`].
///
/// Reuses existing PEM files ONLY when both cert and key parse cleanly, `notAfter`
/// is more than 30 days in the future, and every requested DNS/IP SAN is present.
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
    let (expected_dns, expected_ips) = collect_sans(extra_san_entries);

    if cert_path.is_file() && key_path.is_file() {
        let existing_cert = CertificateDer::pem_file_iter(&cert_path)
            .ok()
            .and_then(|mut it| it.next())
            .and_then(Result::ok);
        let key_ok = PrivateKeyDer::from_pem_file(&key_path).is_ok();
        if let Some(cert_der) = existing_cert
            && key_ok
            && let Ok(meta) = parse_cert_metadata(cert_der.as_ref())
        {
            let now_ms = pi_core::time::unix_timestamp_ms();
            let not_expiring_soon =
                meta.not_after_ms > now_ms.saturating_add(CERT_EXPIRY_REFRESH_MARGIN_MS);
            let dns_covered = expected_dns.iter().all(|want| {
                meta.dns_sans
                    .iter()
                    .any(|have| have.eq_ignore_ascii_case(want))
            });
            let ips_covered = expected_ips.iter().all(|want| meta.ip_sans.contains(want));
            if not_expiring_soon && dns_covered && ips_covered {
                return Ok(RemoteTlsConfig {
                    cert_pem_path: cert_path,
                    key_pem_path: key_path,
                });
            }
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

/// Extracts the raw DER-encoded `SubjectPublicKeyInfo` TLV bytes from an X.509 certificate.
pub fn extract_spki_der(cert_der: &[u8]) -> Result<&[u8], DaemonError> {
    let tbs = parse_tbs_certificate_content(cert_der)?;
    let mut cursor = tbs;
    // Optional explicit [0] version
    if cursor.first().copied() == Some(0xa0) {
        let (_, _, rest) = read_der_tlv(cursor)?;
        cursor = rest;
    }
    // serialNumber, signature, issuer, validity, subject (5 mandatory elements)
    for _ in 0..5 {
        let (_, _, rest) = read_der_tlv(cursor)?;
        cursor = rest;
    }
    // 6th element is SubjectPublicKeyInfo (SEQUENCE) — capture full raw TLV bytes.
    let (spki_tlv, tag, _) = read_der_tlv_with_outer(cursor)?;
    if tag != 0x30 {
        return Err(DaemonError::InvalidInput(format!(
            "expected SEQUENCE for X.509 SubjectPublicKeyInfo, got tag 0x{tag:02x}"
        )));
    }
    Ok(spki_tlv)
}

/// Computes the RFC 7469 / WebCrypto / Apple SecKey-compatible SPKI SHA-256 fingerprint
/// formatted as `sha256:<64 lowercase hex chars>`.
pub fn extract_spki_sha256_fingerprint(cert_der: &[u8]) -> Result<String, DaemonError> {
    let spki_der = extract_spki_der(cert_der)?;
    let digest = Sha256::digest(spki_der);
    let mut fp = String::with_capacity(7 + 64);
    fp.push_str("sha256:");
    for byte in digest {
        let _ = write!(fp, "{byte:02x}");
    }
    Ok(fp)
}

/// Extracts `SubjectAltName` DNS/IP entries and `Validity.notAfter` (epoch ms) from an X.509 DER cert.
pub fn parse_cert_metadata(cert_der: &[u8]) -> Result<CertMetadata, DaemonError> {
    let tbs = parse_tbs_certificate_content(cert_der)?;
    let mut cursor = tbs;

    // Optional [0] version
    if cursor.first().copied() == Some(0xa0) {
        let (_, _, rest) = read_der_tlv(cursor)?;
        cursor = rest;
    }
    // serialNumber, signature, issuer
    for _ in 0..3 {
        let (_, _, rest) = read_der_tlv(cursor)?;
        cursor = rest;
    }
    // validity ::= SEQUENCE { notBefore Time, notAfter Time }
    let (v_tag, validity_body, rest) = read_der_tlv(cursor)?;
    if v_tag != 0x30 {
        return Err(DaemonError::InvalidInput(
            "invalid X.509 Validity SEQUENCE".to_owned(),
        ));
    }
    cursor = rest;
    let (_, _, after_not_before) = read_der_tlv(validity_body)?;
    let (na_tag, na_bytes, _) = read_der_tlv(after_not_before)?;
    let not_after_ms = parse_x509_time_ms(na_tag, na_bytes)?;

    // subject, subjectPublicKeyInfo
    let (_, _, rest) = read_der_tlv(cursor)?;
    let (_, _, rest) = read_der_tlv(rest)?;
    cursor = rest;

    let mut dns_sans = Vec::new();
    let mut ip_sans = Vec::new();

    // Scan remaining optional fields until [3] extensions.
    while !cursor.is_empty() {
        let (tag, body, rest) = read_der_tlv(cursor)?;
        cursor = rest;
        if tag == 0xa3 {
            let (exts_tag, mut exts_body, _) = read_der_tlv(body)?;
            if exts_tag != 0x30 {
                break;
            }
            while !exts_body.is_empty() {
                let (ext_tag, ext_content, next_exts) = read_der_tlv(exts_body)?;
                exts_body = next_exts;
                if ext_tag != 0x30 {
                    continue;
                }
                let (oid_tag, oid_bytes, mut ext_rest) = read_der_tlv(ext_content)?;
                if oid_tag != 0x06 || oid_bytes != [0x55, 0x1d, 0x11] {
                    continue;
                }
                // Optional critical BOOLEAN
                if ext_rest.first().copied() == Some(0x01) {
                    let (_, _, after_bool) = read_der_tlv(ext_rest)?;
                    ext_rest = after_bool;
                }
                // extnValue OCTET STRING wrapping GeneralNames SEQUENCE
                let (val_tag, octets, _) = read_der_tlv(ext_rest)?;
                if val_tag != 0x04 {
                    continue;
                }
                let (gn_tag, mut gn_body, _) = read_der_tlv(octets)?;
                if gn_tag != 0x30 {
                    continue;
                }
                while !gn_body.is_empty() {
                    let (item_tag, item_val, next_gn) = read_der_tlv(gn_body)?;
                    gn_body = next_gn;
                    match item_tag {
                        0x82 => {
                            if let Ok(host) = std::str::from_utf8(item_val) {
                                dns_sans.push(host.to_owned());
                            }
                        }
                        0x87 if item_val.len() == 4 => {
                            let arr: [u8; 4] = item_val.try_into().unwrap();
                            ip_sans.push(IpAddr::V4(Ipv4Addr::from(arr)));
                        }
                        0x87 if item_val.len() == 16 => {
                            let arr: [u8; 16] = item_val.try_into().unwrap();
                            ip_sans.push(IpAddr::V6(Ipv6Addr::from(arr)));
                        }
                        _ => {}
                    }
                }
            }
            break;
        }
    }

    Ok(CertMetadata {
        dns_sans,
        ip_sans,
        not_after_ms,
    })
}

fn parse_tbs_certificate_content(cert_der: &[u8]) -> Result<&[u8], DaemonError> {
    let (outer_tag, outer_body, _) = read_der_tlv(cert_der)?;
    if outer_tag != 0x30 {
        return Err(DaemonError::InvalidInput(
            "X.509 certificate must start with SEQUENCE".to_owned(),
        ));
    }
    let (tbs_tag, tbs_body, _) = read_der_tlv(outer_body)?;
    if tbs_tag != 0x30 {
        return Err(DaemonError::InvalidInput(
            "X.509 tbsCertificate must be a SEQUENCE".to_owned(),
        ));
    }
    Ok(tbs_body)
}

fn read_der_tlv(input: &[u8]) -> Result<(u8, &[u8], &[u8]), DaemonError> {
    let (outer, tag, rest) = read_der_tlv_with_outer(input)?;
    let header_len = outer.len() - (outer.len() - der_header_len(outer)?);
    let _ = header_len;
    let hdr = der_header_len(outer)?;
    Ok((tag, &outer[hdr..], rest))
}

fn der_header_len(tlv: &[u8]) -> Result<usize, DaemonError> {
    if tlv.len() < 2 {
        return Err(DaemonError::InvalidInput("truncated DER TLV".to_owned()));
    }
    let len_byte = tlv[1];
    if len_byte < 0x80 {
        Ok(2)
    } else {
        let count = usize::from(len_byte & 0x7f);
        if count == 0 || count > 4 || tlv.len() < 2 + count {
            return Err(DaemonError::InvalidInput("invalid DER length".to_owned()));
        }
        Ok(2 + count)
    }
}

fn read_der_tlv_with_outer(input: &[u8]) -> Result<(&[u8], u8, &[u8]), DaemonError> {
    if input.len() < 2 {
        return Err(DaemonError::InvalidInput("truncated DER TLV".to_owned()));
    }
    let tag = input[0];
    let len_byte = input[1];
    let (hdr_len, value_len) = if len_byte < 0x80 {
        (2usize, usize::from(len_byte))
    } else {
        let count = usize::from(len_byte & 0x7f);
        if count == 0 || count > 4 || input.len() < 2 + count {
            return Err(DaemonError::InvalidInput(
                "invalid DER multi-byte length".to_owned(),
            ));
        }
        let mut len = 0usize;
        for &b in &input[2..2 + count] {
            len = (len << 8) | usize::from(b);
        }
        (2 + count, len)
    };
    let total = hdr_len
        .checked_add(value_len)
        .ok_or_else(|| DaemonError::InvalidInput("DER length overflow".to_owned()))?;
    if total > input.len() {
        return Err(DaemonError::InvalidInput(
            "DER element exceeds buffer length".to_owned(),
        ));
    }
    Ok((&input[..total], tag, &input[total..]))
}

fn parse_x509_time_ms(tag: u8, bytes: &[u8]) -> Result<i64, DaemonError> {
    let text = std::str::from_utf8(bytes)
        .map_err(|_| DaemonError::InvalidInput("non-UTF8 X.509 time".to_owned()))?;
    let trimmed = text.strip_suffix('Z').ok_or_else(|| {
        DaemonError::InvalidInput(format!("unsupported non-UTC X.509 time `{text}`"))
    })?;
    let (year, rest) = match tag {
        0x17 if trimmed.len() == 12 => {
            let yy: i32 = trimmed[0..2]
                .parse()
                .map_err(|_| DaemonError::InvalidInput("invalid UTCTime year".to_owned()))?;
            let year = if yy >= 50 { 1900 + yy } else { 2000 + yy };
            (year, &trimmed[2..])
        }
        0x18 if trimmed.len() == 14 => {
            let yyyy: i32 = trimmed[0..4].parse().map_err(|_| {
                DaemonError::InvalidInput("invalid GeneralizedTime year".to_owned())
            })?;
            (yyyy, &trimmed[4..])
        }
        _ => {
            return Err(DaemonError::InvalidInput(format!(
                "unsupported X.509 time tag 0x{tag:02x} value `{text}`"
            )));
        }
    };
    let month: u32 = rest[0..2]
        .parse()
        .map_err(|_| DaemonError::InvalidInput("invalid X.509 month".to_owned()))?;
    let day: u32 = rest[2..4]
        .parse()
        .map_err(|_| DaemonError::InvalidInput("invalid X.509 day".to_owned()))?;
    let hour: i64 = rest[4..6]
        .parse()
        .map_err(|_| DaemonError::InvalidInput("invalid X.509 hour".to_owned()))?;
    let min: i64 = rest[6..8]
        .parse()
        .map_err(|_| DaemonError::InvalidInput("invalid X.509 minute".to_owned()))?;
    let sec: i64 = rest[8..10]
        .parse()
        .map_err(|_| DaemonError::InvalidInput("invalid X.509 second".to_owned()))?;
    let days = days_from_civil(year, month, day);
    let secs = days * 86_400 + hour * 3_600 + min * 60 + sec;
    Ok(secs * 1_000)
}

/// Howard Hinnant's civil-from-days inverse (UTC days since 1970-01-01).
fn days_from_civil(year: i32, month: u32, day: u32) -> i64 {
    let y = i64::from(year) - i64::from(month <= 2);
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let m = i64::from(month);
    let d = i64::from(day);
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Generates a fresh RFC 5280 X.509 v3 self-signed ECDSA P-256 certificate and
/// PKCS#8 private key in PEM format valid for the explicit `[not_before_epoch_secs, not_after_epoch_secs]`
/// UTC window, returning `(cert_pem, key_pem, raw_uncompressed_pubkey_65_bytes)`.
pub fn generate_self_signed_cert_with_validity(
    extra_san_entries: &[String],
    not_before_epoch_secs: u64,
    not_after_epoch_secs: u64,
) -> Result<(String, String, Vec<u8>), DaemonError> {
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
    let not_before_utc = format_utc_time(not_before_epoch_secs);
    let not_after_utc = format_utc_time(not_after_epoch_secs);
    let raw_pubkey = key_pair.public_key().as_ref().to_vec();
    let tbs_der = build_tbs_certificate(
        &serial,
        &raw_pubkey,
        &dns_sans,
        &ip_sans,
        &not_before_utc,
        &not_after_utc,
    );

    let sig = key_pair
        .sign(&rng, &tbs_der)
        .map_err(|err| DaemonError::InvalidInput(format!("cert signing failed: {err}")))?;

    let mut cert_body = Vec::with_capacity(tbs_der.len() + sig.as_ref().len() + 32);
    cert_body.extend_from_slice(&tbs_der);
    cert_body.extend_from_slice(&der_ecdsa_sha256_alg_id());
    cert_body.extend_from_slice(&der_bit_string(sig.as_ref(), 0));
    let cert_der = der_sequence(&cert_body);

    let cert_pem = encode_pem("CERTIFICATE", &cert_der);
    let key_pem = encode_pem("PRIVATE KEY", pkcs8.as_ref());
    Ok((cert_pem, key_pem, raw_pubkey))
}

/// Generates a fresh RFC 5280 X.509 v3 self-signed ECDSA P-256 certificate and
/// PKCS#8 private key in PEM format valid for 365 days relative to current UTC time.
pub fn generate_self_signed_p256_pem(
    extra_san_entries: &[String],
) -> Result<(String, String), DaemonError> {
    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(1_735_689_600);
    let not_before = now_secs.saturating_sub(3600);
    let not_after = now_secs.saturating_add(365 * 24 * 3600);
    let (cert_pem, key_pem, _) =
        generate_self_signed_cert_with_validity(extra_san_entries, not_before, not_after)?;
    Ok((cert_pem, key_pem))
}

fn format_utc_time(epoch_secs: u64) -> [u8; 13] {
    let secs_of_day = epoch_secs % 86_400;
    let mut days = (epoch_secs / 86_400) as i64;
    let hour = secs_of_day / 3600;
    let minute = (secs_of_day % 3600) / 60;
    let second = secs_of_day % 60;

    days += 719_468;
    let era = if days >= 0 { days } else { days - 146_096 } / 146_097;
    let doe = (days - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = (y + i64::from(month <= 2)) as u64;
    let yy = year % 100;

    let formatted = format!("{yy:02}{month:02}{day:02}{hour:02}{minute:02}{second:02}Z");
    let mut out = [0u8; 13];
    out.copy_from_slice(&formatted.as_bytes()[..13]);
    out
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
    not_before_utc: &[u8; 13],
    not_after_utc: &[u8; 13],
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
    // validity Validity (UTCTime)
    let mut validity = Vec::new();
    validity.extend_from_slice(&der_tlv(0x17, not_before_utc));
    validity.extend_from_slice(&der_tlv(0x17, not_after_utc));
    tbs.extend_from_slice(&der_sequence(&validity));
    // subject Name
    tbs.extend_from_slice(&name);
    // subjectPublicKeyInfo (id-ecPublicKey + prime256v1)
    let mut alg_params = Vec::new();
    alg_params.extend_from_slice(&der_oid(&[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01]));
    alg_params.extend_from_slice(&der_oid(&[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07]));
    let mut spki = Vec::new();
    spki.extend_from_slice(&der_sequence(&alg_params));
    spki.extend_from_slice(&der_bit_string(public_key_bytes, 0));
    tbs.extend_from_slice(&der_sequence(&spki));

    // extensions [3] EXPLICIT Extensions
    let mut exts = Vec::new();
    exts.extend_from_slice(&der_extension(
        &[0x55, 0x1d, 0x13],
        true,
        &der_sequence(&[]),
    ));
    exts.extend_from_slice(&der_extension(
        &[0x55, 0x1d, 0x0f],
        true,
        &der_bit_string(&[0x80], 7),
    ));
    let eku_val = der_sequence(&der_oid(&[0x2b, 0x06, 0x01, 0x05, 0x05, 0x07, 0x03, 0x01]));
    exts.extend_from_slice(&der_extension(&[0x55, 0x1d, 0x25], false, &eku_val));
    let mut san_entries = Vec::new();
    for host in dns_sans {
        san_entries.extend_from_slice(&der_tlv(0x82, host.as_bytes()));
    }
    for ip in ip_sans {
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
    der_sequence(&der_oid(&[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x03, 0x02]))
}

fn der_cn_name(cn: &str) -> Vec<u8> {
    let mut atv = Vec::new();
    atv.extend_from_slice(&der_oid(&[0x55, 0x04, 0x03]));
    atv.extend_from_slice(&der_tlv(0x0c, cn.as_bytes()));
    let rdn = der_tlv(0x31, &der_sequence(&atv));
    der_sequence(&rdn)
}

fn der_extension(oid_bytes: &[u8], critical: bool, value_der: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&der_oid(oid_bytes));
    if critical {
        body.extend_from_slice(&der_tlv(0x01, &[0xff]));
    }
    body.extend_from_slice(&der_tlv(0x04, value_der));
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
    fn generates_reusable_p256_cert_with_true_spki_pin_and_san_refresh() {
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

        // Second call with subset/same SANs reuses persisted cert with identical SPKI fingerprint.
        let cfg2 = ensure_self_signed_tls(dir.path(), &[]).expect("reuse self-signed tls");
        let (_, fp2) = load_tls_acceptor(&cfg2).expect("reload into rustls");
        assert_eq!(fp1, fp2);

        // Requesting a brand-new SAN refreshes the certificate.
        let cfg3 = ensure_self_signed_tls(dir.path(), &["https://10.99.0.1:7432".to_owned()])
            .expect("refresh self-signed tls");
        let (_, fp3) = load_tls_acceptor(&cfg3).expect("reload refreshed cert");
        assert_ne!(fp1, fp3);
    }
}
