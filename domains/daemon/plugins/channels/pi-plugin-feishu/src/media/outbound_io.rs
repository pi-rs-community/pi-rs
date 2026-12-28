use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

use pi_channel_sdk::{ChannelDeliveryError, OutboundAttachment};
use reqwest::multipart::{Form, Part};
use serde_json::Value;
use url::Url;

use super::path_safety::sanitize_filename_segment;
use super::{
    FeishuAttachmentStore, InboundResourceKind, MAX_OUTBOUND_FILE_BYTES, MAX_OUTBOUND_IMAGE_BYTES,
};
use crate::auth::{FeishuApiError, FeishuAuthClient, parse_retry_after_ms};

impl FeishuAttachmentStore {
    /// Uploads a local image file to `POST /open-apis/im/v1/images` (`image_type=message`)
    /// and returns the Feishu `image_key`.
    pub(crate) async fn upload_outbound_image(
        &self,
        auth: &FeishuAuthClient,
        attachment: &OutboundAttachment,
    ) -> Result<String, ChannelDeliveryError> {
        let (bytes, file_name) = read_outbound_file_bytes(
            &attachment.path,
            &attachment.name,
            MAX_OUTBOUND_IMAGE_BYTES,
            "image",
        )
        .await?;
        let bytes = Arc::new(bytes);
        let mime = attachment
            .mime_type
            .as_deref()
            .map(str::trim)
            .filter(|m| !m.is_empty())
            .map(str::to_owned);

        let payload = auth
            .with_bearer_retry(|token| {
                let client = auth.clone();
                let bytes = Arc::clone(&bytes);
                let file_name = file_name.clone();
                let mime = mime.clone();
                async move {
                    let part = build_multipart_part(&bytes, &file_name, mime.as_deref());
                    let form = Form::new()
                        .text("image_type", "message")
                        .part("image", part);

                    let response = client
                        .http()
                        .post(client.api_url("/open-apis/im/v1/images"))
                        .bearer_auth(&token)
                        .multipart(form)
                        .send()
                        .await
                        .map_err(|err| client.map_reqwest_error(err, Some(&token)))?;

                    let status = response.status();
                    let retry_after_ms = parse_retry_after_ms(response.headers());
                    let body = response
                        .bytes()
                        .await
                        .map_err(|err| client.map_reqwest_error(err, Some(&token)))?;
                    client.parse_feishu_json_response(status, retry_after_ms, &body, Some(&token))
                }
            })
            .await
            .map_err(|err| err.to_delivery_error())?;

        payload
            .get("data")
            .and_then(|data| data.get("image_key"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|key| !key.is_empty())
            .map(str::to_owned)
            .ok_or_else(|| {
                ChannelDeliveryError::permanent(
                    "Feishu /open-apis/im/v1/images response missing non-empty data.image_key",
                )
            })
    }

    /// Uploads a local file to `POST /open-apis/im/v1/files` (`file_type=stream`)
    /// and returns the Feishu `file_key`.
    pub(crate) async fn upload_outbound_file(
        &self,
        auth: &FeishuAuthClient,
        attachment: &OutboundAttachment,
    ) -> Result<String, ChannelDeliveryError> {
        let (bytes, file_name) = read_outbound_file_bytes(
            &attachment.path,
            &attachment.name,
            MAX_OUTBOUND_FILE_BYTES,
            "file",
        )
        .await?;
        let bytes = Arc::new(bytes);
        let mime = attachment
            .mime_type
            .as_deref()
            .map(str::trim)
            .filter(|m| !m.is_empty())
            .map(str::to_owned);

        let payload = auth
            .with_bearer_retry(|token| {
                let client = auth.clone();
                let bytes = Arc::clone(&bytes);
                let file_name = file_name.clone();
                let mime = mime.clone();
                async move {
                    let part = build_multipart_part(&bytes, &file_name, mime.as_deref());
                    let form = Form::new()
                        .text("file_type", "stream")
                        .text("file_name", file_name)
                        .part("file", part);

                    let response = client
                        .http()
                        .post(client.api_url("/open-apis/im/v1/files"))
                        .bearer_auth(&token)
                        .multipart(form)
                        .send()
                        .await
                        .map_err(|err| client.map_reqwest_error(err, Some(&token)))?;

                    let status = response.status();
                    let retry_after_ms = parse_retry_after_ms(response.headers());
                    let body = response
                        .bytes()
                        .await
                        .map_err(|err| client.map_reqwest_error(err, Some(&token)))?;
                    client.parse_feishu_json_response(status, retry_after_ms, &body, Some(&token))
                }
            })
            .await
            .map_err(|err| err.to_delivery_error())?;

        payload
            .get("data")
            .and_then(|data| data.get("file_key"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|key| !key.is_empty())
            .map(str::to_owned)
            .ok_or_else(|| {
                ChannelDeliveryError::permanent(
                    "Feishu /open-apis/im/v1/files response missing non-empty data.file_key",
                )
            })
    }
}

fn build_multipart_part(bytes: &[u8], file_name: &str, mime: Option<&str>) -> Part {
    if let Some(mime_str) = mime
        && let Ok(part) = Part::bytes(bytes.to_vec())
            .file_name(file_name.to_owned())
            .mime_str(mime_str)
    {
        return part;
    }
    Part::bytes(bytes.to_vec()).file_name(file_name.to_owned())
}

async fn read_outbound_file_bytes(
    raw_path: &str,
    preferred_name: &str,
    max_bytes: u64,
    kind_label: &'static str,
) -> Result<(Vec<u8>, String), ChannelDeliveryError> {
    let trimmed_path = raw_path.trim();
    if trimmed_path.is_empty() || trimmed_path.contains('\0') {
        return Err(ChannelDeliveryError::permanent(format!(
            "outbound {kind_label} attachment path is empty or invalid"
        )));
    }
    let path = PathBuf::from(trimmed_path);
    let preferred_name = preferred_name.to_owned();

    tokio::task::spawn_blocking(move || {
        let meta = fs::metadata(&path).map_err(|err| {
            ChannelDeliveryError::permanent(format!(
                "outbound {kind_label} attachment could not be read: {err}"
            ))
        })?;
        if !meta.is_file() {
            return Err(ChannelDeliveryError::permanent(format!(
                "outbound {kind_label} attachment is not a regular file"
            )));
        }
        if meta.len() == 0 {
            return Err(ChannelDeliveryError::permanent(format!(
                "outbound {kind_label} attachment is empty"
            )));
        }
        if meta.len() > max_bytes {
            return Err(ChannelDeliveryError::permanent(format!(
                "outbound {kind_label} attachment size {} bytes exceeds Feishu limit of {max_bytes} bytes",
                meta.len()
            )));
        }

        let bytes = fs::read(&path).map_err(|err| {
            ChannelDeliveryError::permanent(format!(
                "failed reading outbound {kind_label} attachment: {err}"
            ))
        })?;
        if bytes.is_empty() || (bytes.len() as u64) > max_bytes {
            return Err(ChannelDeliveryError::permanent(format!(
                "outbound {kind_label} attachment size {} bytes is outside valid range (1..={max_bytes})",
                bytes.len()
            )));
        }

        let raw_name = if !preferred_name.trim().is_empty() {
            preferred_name
        } else {
            path.file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("attachment")
                .to_owned()
        };
        let sanitized_name = sanitize_filename_segment(&raw_name, "attachment");
        Ok((bytes, sanitized_name))
    })
    .await
    .map_err(|err| {
        ChannelDeliveryError::permanent(format!(
            "outbound {kind_label} read task panicked: {err}"
        ))
    })?
}

pub(super) fn build_resource_download_url(
    auth: &FeishuAuthClient,
    message_id: &str,
    file_key: &str,
    kind: InboundResourceKind,
) -> Result<Url, String> {
    let mut url =
        Url::parse(&auth.api_url("/open-apis/im/v1/messages")).map_err(|err| err.to_string())?;
    {
        let mut segments = url
            .path_segments_mut()
            .map_err(|_| "base URL cannot be a base".to_owned())?;
        segments.push(message_id);
        segments.push("resources");
        segments.push(file_key);
    }
    url.query_pairs_mut().append_pair("type", kind.query_type());
    Ok(url)
}

pub(super) async fn read_bounded_body(
    response: &mut reqwest::Response,
    max_bytes: usize,
    client: &FeishuAuthClient,
    token: &str,
) -> Result<Vec<u8>, FeishuApiError> {
    let mut buf = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|err| client.map_reqwest_error(err, Some(token)))?
    {
        let remaining = max_bytes.saturating_sub(buf.len());
        if remaining == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
    }
    Ok(buf)
}
