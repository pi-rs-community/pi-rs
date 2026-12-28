use std::path::Path;

use reqwest::header::{CONTENT_TYPE, HeaderMap};
use serde_json::Value;

use super::{InboundResourceKind, MAX_JSON_ERROR_ENVELOPE_BYTES};

pub(super) fn parse_mime_header(headers: &HeaderMap) -> Option<String> {
    let raw = headers.get(CONTENT_TYPE)?.to_str().ok()?;
    let mime = raw.split(';').next()?.trim().to_ascii_lowercase();
    (!mime.is_empty()).then_some(mime)
}

pub(super) fn is_feishu_json_error_body(
    kind: InboundResourceKind,
    content_type: Option<&str>,
    has_content_disposition: bool,
    file_name_is_json: bool,
    bytes: &[u8],
) -> bool {
    if has_content_disposition || bytes.len() > MAX_JSON_ERROR_ENVELOPE_BYTES {
        return false;
    }
    if content_type != Some("application/json") {
        return false;
    }
    if kind == InboundResourceKind::File && file_name_is_json {
        return false;
    }
    let Ok(parsed) = serde_json::from_slice::<Value>(bytes) else {
        return false;
    };
    let Some(obj) = parsed.as_object() else {
        return false;
    };
    obj.get("code")
        .and_then(Value::as_i64)
        .is_some_and(|code| code != 0)
        && obj.get("msg").and_then(Value::as_str).is_some()
}

pub(super) fn resolve_mime_and_ext(
    kind: InboundResourceKind,
    header_mime: Option<&str>,
    file_name: Option<&str>,
    bytes: &[u8],
) -> (Option<String>, Option<&'static str>) {
    match kind {
        InboundResourceKind::Image => {
            if let Some((sniffed_mime, sniffed_ext)) = sniff_image_magic(bytes) {
                return (Some(sniffed_mime.to_owned()), Some(sniffed_ext));
            }
            if let Some(mime) = header_mime
                && mime.starts_with("image/")
            {
                return (Some(mime.to_owned()), ext_for_mime(mime));
            }
            if let Some((mime, ext)) = file_name.and_then(guess_image_mime_from_filename) {
                return (Some(mime.to_owned()), Some(ext));
            }
            (Some("image/png".to_owned()), Some("png"))
        }
        InboundResourceKind::File => {
            let allow_image_sniff = match header_mime {
                None | Some("application/octet-stream") => true,
                Some(mime) => mime.starts_with("image/"),
            };
            if allow_image_sniff && let Some((sniffed_mime, sniffed_ext)) = sniff_image_magic(bytes)
            {
                return (Some(sniffed_mime.to_owned()), Some(sniffed_ext));
            }
            if let Some(mime) = header_mime
                && mime != "application/octet-stream"
            {
                return (Some(mime.to_owned()), ext_for_mime(mime));
            }
            if let Some((mime, ext)) = file_name.and_then(guess_file_mime_from_filename) {
                return (Some(mime.to_owned()), Some(ext));
            }
            (
                header_mime
                    .map(str::to_owned)
                    .or_else(|| Some("application/octet-stream".to_owned())),
                None,
            )
        }
    }
}

pub(super) fn sniff_image_magic(bytes: &[u8]) -> Option<(&'static str, &'static str)> {
    if bytes.starts_with(&[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A]) {
        return Some(("image/png", "png"));
    }
    if bytes.starts_with(&[0xFF, 0xD8, 0xFF]) {
        return Some(("image/jpeg", "jpg"));
    }
    if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        return Some(("image/gif", "gif"));
    }
    if bytes.len() >= 12 && bytes.starts_with(b"RIFF") && &bytes[8..12] == b"WEBP" {
        return Some(("image/webp", "webp"));
    }
    if is_valid_bmp(bytes) {
        return Some(("image/bmp", "bmp"));
    }
    None
}

fn is_valid_bmp(bytes: &[u8]) -> bool {
    if bytes.len() < 26 || &bytes[0..2] != b"BM" {
        return false;
    }
    let declared_size = u32::from_le_bytes([bytes[2], bytes[3], bytes[4], bytes[5]]) as usize;
    if declared_size != bytes.len() {
        return false;
    }
    if bytes[6..10] != [0, 0, 0, 0] {
        return false;
    }
    let dib_header_size = u32::from_le_bytes([bytes[14], bytes[15], bytes[16], bytes[17]]);
    matches!(dib_header_size, 12 | 40 | 52 | 56 | 108 | 124)
}

pub(super) fn ext_for_mime(mime: &str) -> Option<&'static str> {
    match mime {
        "image/png" => Some("png"),
        "image/jpeg" | "image/jpg" => Some("jpg"),
        "image/gif" => Some("gif"),
        "image/webp" => Some("webp"),
        "image/bmp" => Some("bmp"),
        "application/pdf" => Some("pdf"),
        "text/plain" => Some("txt"),
        "text/markdown" => Some("md"),
        "text/csv" => Some("csv"),
        "application/json" => Some("json"),
        _ => None,
    }
}

pub(super) fn guess_image_mime_from_filename(name: &str) -> Option<(&'static str, &'static str)> {
    let ext = Path::new(name)
        .extension()
        .and_then(|e| e.to_str())?
        .to_ascii_lowercase();
    match ext.as_str() {
        "png" => Some(("image/png", "png")),
        "jpg" | "jpeg" => Some(("image/jpeg", "jpg")),
        "gif" => Some(("image/gif", "gif")),
        "webp" => Some(("image/webp", "webp")),
        "bmp" => Some(("image/bmp", "bmp")),
        _ => None,
    }
}

pub(super) fn guess_file_mime_from_filename(name: &str) -> Option<(&'static str, &'static str)> {
    if let Some(pair) = guess_image_mime_from_filename(name) {
        return Some(pair);
    }
    let ext = Path::new(name)
        .extension()
        .and_then(|e| e.to_str())?
        .to_ascii_lowercase();
    match ext.as_str() {
        "pdf" => Some(("application/pdf", "pdf")),
        "txt" | "log" => Some(("text/plain", "txt")),
        "md" | "markdown" => Some(("text/markdown", "md")),
        "json" => Some(("application/json", "json")),
        "csv" => Some(("text/csv", "csv")),
        "xml" => Some(("application/xml", "xml")),
        "zip" => Some(("application/zip", "zip")),
        _ => None,
    }
}

pub(super) fn ensure_extension_if_missing(
    name: String,
    kind: InboundResourceKind,
    inferred_ext: Option<&str>,
) -> String {
    if kind != InboundResourceKind::Image {
        return name;
    }
    let has_ext = Path::new(&name)
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| !e.is_empty());
    if has_ext {
        return name;
    }
    if let Some(ext) = inferred_ext {
        format!("{name}.{ext}")
    } else {
        name
    }
}
