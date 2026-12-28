mod mime;
mod outbound_io;
mod path_safety;

#[cfg(test)]
use mime::resolve_mime_and_ext;
pub(crate) use path_safety::{sanitize_filename_segment, sanitize_message_id_segment};

use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use futures::stream::{self, StreamExt};
use pi_channel_sdk::InboundAttachment;
use reqwest::header::CONTENT_DISPOSITION;

use self::mime::{
    ensure_extension_if_missing as media_ensure_ext,
    is_feishu_json_error_body as media_is_json_err, parse_mime_header as media_parse_mime,
    resolve_mime_and_ext as media_resolve_mime,
};
use self::outbound_io::{build_resource_download_url, read_bounded_body};
use self::path_safety::{
    persist_private_attachment as media_persist_private,
    reserve_unique_filename as media_reserve_unique, system_time_to_unix_ms,
};
use crate::FeishuOptions;
use crate::auth::{FeishuApiError, FeishuAuthClient, parse_retry_after_ms};

/// Hard cap on inbound attachments processed per message.
pub(crate) const MAX_ATTACHMENTS_PER_MESSAGE: usize = 8;
/// Feishu error code returned for unsupported resource downloads (e.g., emoticons / merge_forward).
pub(crate) const FEISHU_CODE_UNSUPPORTED_RESOURCE: i64 = 234_043;
/// Feishu platform limit for outbound image upload (`POST /open-apis/im/v1/images`).
pub(crate) const MAX_OUTBOUND_IMAGE_BYTES: u64 = 10 * 1024 * 1024;
/// Feishu platform limit for outbound file upload (`POST /open-apis/im/v1/files`).
pub(crate) const MAX_OUTBOUND_FILE_BYTES: u64 = 30 * 1024 * 1024;

const MAX_CONCURRENT_RESOURCE_DOWNLOADS: usize = 4;
const MAX_ERROR_BODY_READ_BYTES: usize = 64 * 1024;
const MAX_JSON_ERROR_ENVELOPE_BYTES: usize = 8 * 1024;
const MAX_MESSAGE_ID_BYTES: usize = 120;
const MAX_FILENAME_BYTES: usize = 180;
const MAX_PRESERVED_EXT_BYTES: usize = 24;
const MS_PER_DAY: u64 = 24 * 60 * 60 * 1_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InboundResourceKind {
    Image,
    File,
}

impl InboundResourceKind {
    fn query_type(self) -> &'static str {
        match self {
            Self::Image => "image",
            Self::File => "file",
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Image => "image",
            Self::File => "file",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct InboundResourceSpec {
    pub kind: InboundResourceKind,
    pub file_key: String,
    pub file_name: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct DownloadBatchResult {
    pub attachments: Vec<InboundAttachment>,
    pub notes: Vec<String>,
}

/// Manages local `0700`/`0600` inbound attachment staging, 7-day TTL GC, and outbound multipart uploads.
#[derive(Debug, Clone)]
pub(crate) struct FeishuAttachmentStore {
    root_dir: PathBuf,
    max_image_bytes: u64,
    max_file_bytes: u64,
    retention_days: u64,
}

enum ResourceFetchOutcome {
    Bytes {
        bytes: Vec<u8>,
        content_type: Option<String>,
    },
    TooLarge {
        actual: Option<u64>,
        limit: u64,
    },
    Empty,
}

enum SingleDownloadResult {
    Saved(InboundAttachment),
    Note(String),
}

impl FeishuAttachmentStore {
    /// Constructs an attachment store rooted directly at `root_dir`
    /// (typically resolved via [`FeishuOptions::resolve_attachment_dir`]).
    pub(crate) fn new(
        root_dir: PathBuf,
        max_image_bytes: u64,
        max_file_bytes: u64,
        retention_days: u64,
    ) -> Self {
        Self {
            root_dir,
            max_image_bytes,
            max_file_bytes,
            retention_days,
        }
    }

    pub(crate) fn from_options(options: &FeishuOptions) -> Self {
        Self::new(
            options.resolve_attachment_dir(),
            options.max_inbound_image_bytes,
            options.max_inbound_file_bytes,
            options.attachment_retention_days,
        )
    }

    #[cfg(test)]
    pub(crate) fn root_dir(&self) -> &Path {
        &self.root_dir
    }

    /// Concurrently downloads up to [`MAX_ATTACHMENTS_PER_MESSAGE`] resources into
    /// `<root_dir>/<sanitized_message_id>/` (`0700` dir, `0600` files), preserving input order.
    pub(crate) async fn download_message_resources(
        &self,
        auth: &FeishuAuthClient,
        message_id: &str,
        specs: &[InboundResourceSpec],
    ) -> DownloadBatchResult {
        if specs.is_empty() {
            return DownloadBatchResult::default();
        }

        let overflow = specs.len().saturating_sub(MAX_ATTACHMENTS_PER_MESSAGE);
        let limited_specs = &specs[..specs.len().min(MAX_ATTACHMENTS_PER_MESSAGE)];

        let safe_msg_dir_name = sanitize_message_id_segment(message_id);
        let msg_dir = self.root_dir.join(&safe_msg_dir_name);
        debug_assert_eq!(msg_dir.parent(), Some(self.root_dir.as_path()));

        let claimed_names = Arc::new(Mutex::new(HashSet::<String>::new()));

        let mut indexed_results: Vec<(usize, SingleDownloadResult)> =
            stream::iter(limited_specs.iter().cloned().enumerate())
                .map(|(index, spec)| {
                    let store = self.clone();
                    let auth = auth.clone();
                    let raw_message_id = message_id.to_owned();
                    let msg_dir = msg_dir.clone();
                    let claimed_names = Arc::clone(&claimed_names);
                    async move {
                        let outcome = store
                            .download_single_resource(
                                &auth,
                                &raw_message_id,
                                &msg_dir,
                                index,
                                &spec,
                                &claimed_names,
                            )
                            .await;
                        (index, outcome)
                    }
                })
                .buffer_unordered(MAX_CONCURRENT_RESOURCE_DOWNLOADS)
                .collect()
                .await;

        indexed_results.sort_by_key(|(index, _)| *index);

        let mut batch = DownloadBatchResult::default();
        for (_, item) in indexed_results {
            match item {
                SingleDownloadResult::Saved(attachment) => batch.attachments.push(attachment),
                SingleDownloadResult::Note(note) => batch.notes.push(note),
            }
        }
        if overflow > 0 {
            batch.notes.push(format!(
                "[{overflow} additional attachment(s) skipped: limit is {MAX_ATTACHMENTS_PER_MESSAGE} per message]"
            ));
        }

        batch
    }

    async fn download_single_resource(
        &self,
        auth: &FeishuAuthClient,
        raw_message_id: &str,
        msg_dir: &Path,
        index: usize,
        spec: &InboundResourceSpec,
        claimed_names: &Arc<Mutex<HashSet<String>>>,
    ) -> SingleDownloadResult {
        let file_key = spec.file_key.trim();
        let display_label = spec
            .file_name
            .as_deref()
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .unwrap_or(if file_key.is_empty() {
                spec.kind.label()
            } else {
                file_key
            });

        if file_key.is_empty() {
            return SingleDownloadResult::Note(format!(
                "[Attachment `{display_label}` skipped: missing Feishu resource key]"
            ));
        }

        let limit = match spec.kind {
            InboundResourceKind::Image => self.max_image_bytes,
            InboundResourceKind::File => self.max_file_bytes,
        };

        let url = match build_resource_download_url(auth, raw_message_id, file_key, spec.kind) {
            Ok(url) => url,
            Err(error) => {
                return SingleDownloadResult::Note(format!(
                    "[Attachment `{display_label}` skipped: invalid resource URL ({error})]"
                ));
            }
        };

        let file_name_is_json = spec
            .file_name
            .as_deref()
            .is_some_and(|name| name.trim().to_ascii_lowercase().ends_with(".json"));
        let kind = spec.kind;

        let fetch_result = auth
            .with_bearer_retry(|token| {
                let client = auth.clone();
                let url = url.clone();
                async move {
                    let mut response = client
                        .http()
                        .get(url)
                        .bearer_auth(&token)
                        .send()
                        .await
                        .map_err(|err| client.map_reqwest_error(err, Some(&token)))?;

                    let status = response.status();
                    let retry_after_ms = parse_retry_after_ms(response.headers());
                    let content_type = media_parse_mime(response.headers());
                    let has_content_disposition =
                        response.headers().contains_key(CONTENT_DISPOSITION);
                    let content_length = response.content_length();

                    if !status.is_success() {
                        let err_bytes = read_bounded_body(
                            &mut response,
                            MAX_ERROR_BODY_READ_BYTES,
                            &client,
                            &token,
                        )
                        .await?;
                        client.parse_feishu_json_response(
                            status,
                            retry_after_ms,
                            &err_bytes,
                            Some(&token),
                        )?;
                        return Err(FeishuApiError::Http {
                            status: Some(status.as_u16()),
                            message: status.canonical_reason().unwrap_or("HTTP error").to_owned(),
                            retry_after_ms,
                        });
                    }

                    if let Some(len) = content_length
                        && len > limit
                    {
                        return Ok(ResourceFetchOutcome::TooLarge {
                            actual: Some(len),
                            limit,
                        });
                    }

                    let mut bytes = Vec::with_capacity(
                        content_length
                            .map(|len| usize::try_from(len.min(limit)).unwrap_or(0))
                            .unwrap_or(0)
                            .min(64 * 1024),
                    );
                    while let Some(chunk) = response
                        .chunk()
                        .await
                        .map_err(|err| client.map_reqwest_error(err, Some(&token)))?
                    {
                        let next_len = (bytes.len() as u64).saturating_add(chunk.len() as u64);
                        if next_len > limit {
                            return Ok(ResourceFetchOutcome::TooLarge {
                                actual: None,
                                limit,
                            });
                        }
                        bytes.extend_from_slice(&chunk);
                    }

                    if media_is_json_err(
                        kind,
                        content_type.as_deref(),
                        has_content_disposition,
                        file_name_is_json,
                        &bytes,
                    ) {
                        client.parse_feishu_json_response(
                            status,
                            retry_after_ms,
                            &bytes,
                            Some(&token),
                        )?;
                    }

                    if bytes.is_empty() {
                        return Ok(ResourceFetchOutcome::Empty);
                    }

                    Ok(ResourceFetchOutcome::Bytes {
                        bytes,
                        content_type,
                    })
                }
            })
            .await;

        let (bytes, content_type) = match fetch_result {
            Ok(ResourceFetchOutcome::Bytes {
                bytes,
                content_type,
            }) => (bytes, content_type),
            Ok(ResourceFetchOutcome::TooLarge { actual, limit }) => {
                let actual_desc = actual
                    .map(|size| format!("{size} bytes"))
                    .unwrap_or_else(|| "size".to_owned());
                return SingleDownloadResult::Note(format!(
                    "[Attachment `{display_label}` skipped: {} {actual_desc} exceeds {limit} byte limit]",
                    spec.kind.label()
                ));
            }
            Ok(ResourceFetchOutcome::Empty) => {
                return SingleDownloadResult::Note(format!(
                    "[Attachment `{display_label}` skipped: empty resource payload]"
                ));
            }
            Err(error) if error.api_code() == Some(FEISHU_CODE_UNSUPPORTED_RESOURCE) => {
                return SingleDownloadResult::Note(format!(
                    "[Attachment `{display_label}` skipped: Feishu resource type is not downloadable (code {FEISHU_CODE_UNSUPPORTED_RESOURCE})]"
                ));
            }
            Err(error) => {
                return SingleDownloadResult::Note(format!(
                    "[Attachment `{display_label}` could not be downloaded: {error}]"
                ));
            }
        };

        let (mime_type, inferred_ext) = media_resolve_mime(
            spec.kind,
            content_type.as_deref(),
            spec.file_name.as_deref(),
            &bytes,
        );

        let fallback_base =
            sanitize_filename_segment(file_key, &format!("{}_{index}", spec.kind.label()));
        let base_name = match spec
            .file_name
            .as_deref()
            .map(str::trim)
            .filter(|name| !name.is_empty())
        {
            Some(raw_name) => {
                let sanitized = sanitize_filename_segment(raw_name, &fallback_base);
                media_ensure_ext(sanitized, spec.kind, inferred_ext)
            }
            None => media_ensure_ext(fallback_base, spec.kind, inferred_ext),
        };

        let unique_name = media_reserve_unique(claimed_names, &base_name, index);
        let root_dir = self.root_dir.clone();
        let msg_dir_owned = msg_dir.to_path_buf();
        let file_name_for_write = unique_name.clone();

        let write_result = tokio::task::spawn_blocking(move || {
            media_persist_private(&root_dir, &msg_dir_owned, &file_name_for_write, &bytes)
        })
        .await;

        match write_result {
            Ok(Ok(saved_path)) => SingleDownloadResult::Saved(InboundAttachment {
                name: unique_name,
                mime_type,
                uri_or_data: saved_path.to_string_lossy().into_owned(),
            }),
            Ok(Err(error)) => SingleDownloadResult::Note(format!(
                "[Attachment `{display_label}` could not be persisted locally: {error}]"
            )),
            Err(join_error) => SingleDownloadResult::Note(format!(
                "[Attachment `{display_label}` persistence task failed: {join_error}]"
            )),
        }
    }

    /// Removes staged attachment directories/files under `root_dir` older than `retention_days`.
    pub(crate) fn gc_expired(&self, now_ms: i64) -> usize {
        let retention_ms =
            i64::try_from(self.retention_days.saturating_mul(MS_PER_DAY)).unwrap_or(i64::MAX);
        let cutoff_ms = now_ms.saturating_sub(retention_ms);

        let Ok(entries) = fs::read_dir(&self.root_dir) else {
            return 0;
        };

        let mut removed = 0usize;
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(meta) = fs::symlink_metadata(&path) else {
                continue;
            };
            if meta.file_type().is_symlink() {
                continue;
            }
            let Ok(modified) = meta.modified() else {
                continue;
            };
            let Some(mtime_ms) = system_time_to_unix_ms(modified) else {
                continue;
            };
            if mtime_ms > cutoff_ms {
                continue;
            }

            if meta.is_dir() {
                if fs::remove_dir_all(&path).is_ok() {
                    removed += 1;
                }
            } else if meta.is_file() && fs::remove_file(&path).is_ok() {
                removed += 1;
            }
        }
        removed
    }
}

#[cfg(test)]
#[path = "../../tests/unit/media_tests.rs"]
mod tests;
