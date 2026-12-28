use std::borrow::Cow;

use crate::TransportError;

const DEFAULT_MAX_SSE_BUFFER_BYTES: usize = 10 * 1024 * 1024;
const DEFAULT_MAX_SSE_EVENT_DATA_BYTES: usize = 100 * 1024 * 1024;
const COMPACT_MIN_READ_POS: usize = 8192;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SseEvent {
    pub event: Cow<'static, str>,
    pub id: Option<String>,
    pub retry: Option<u64>,
    pub data: String,
}

impl Default for SseEvent {
    fn default() -> Self {
        Self {
            event: Cow::Borrowed("message"),
            id: None,
            retry: None,
            data: String::new(),
        }
    }
}

#[derive(Debug)]
pub struct SseDecoder {
    buf: Vec<u8>,
    read_pos: usize,
    /// End offset of the validated UTF-8 prefix in `buf` (`read_pos <= valid_pos <= buf.len()`).
    /// Any bytes in `valid_pos..buf.len()` are an incomplete trailing UTF-8 sequence (at most 3 bytes).
    valid_pos: usize,
    current: SseEvent,
    has_data: bool,
    bom_checked: bool,
    max_buffer_bytes: usize,
    max_event_data_bytes: usize,
}

impl Default for SseDecoder {
    fn default() -> Self {
        Self {
            buf: Vec::new(),
            read_pos: 0,
            valid_pos: 0,
            current: SseEvent::default(),
            has_data: false,
            bom_checked: false,
            max_buffer_bytes: DEFAULT_MAX_SSE_BUFFER_BYTES,
            max_event_data_bytes: DEFAULT_MAX_SSE_EVENT_DATA_BYTES,
        }
    }
}

impl SseDecoder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_limits(max_buffer_bytes: usize, max_event_data_bytes: usize) -> Self {
        Self {
            max_buffer_bytes,
            max_event_data_bytes,
            ..Self::default()
        }
    }

    pub fn push(&mut self, bytes: &[u8]) -> Result<Vec<SseEvent>, TransportError> {
        let mut events = Vec::new();
        self.push_into(bytes, &mut events)?;
        Ok(events)
    }

    pub fn push_into(
        &mut self,
        bytes: &[u8],
        out: &mut Vec<SseEvent>,
    ) -> Result<(), TransportError> {
        if self.read_pos == self.buf.len() {
            self.buf.clear();
            self.read_pos = 0;
            self.valid_pos = 0;
        }
        self.buf.extend_from_slice(bytes);
        match std::str::from_utf8(&self.buf[self.valid_pos..]) {
            Ok(_) => self.valid_pos = self.buf.len(),
            Err(error) if error.error_len().is_none() => {
                self.valid_pos += error.valid_up_to();
            }
            Err(_) => {
                return Err(TransportError::InvalidSse(
                    "stream contains invalid UTF-8".to_string(),
                ));
            }
        }
        if self.valid_pos - self.read_pos > self.max_buffer_bytes {
            return Err(TransportError::InvalidSse(format!(
                "buffer exceeds the {}-byte limit",
                self.max_buffer_bytes
            )));
        }
        self.process_lines_into(false, out)
    }

    pub fn finish(&mut self) -> Result<Option<SseEvent>, TransportError> {
        if self.valid_pos < self.buf.len() {
            return Err(TransportError::InvalidSse(
                "stream ended with an incomplete UTF-8 sequence".to_string(),
            ));
        }
        let mut events = Vec::new();
        self.process_lines_into(true, &mut events)?;
        if events.len() > 1 {
            return Err(TransportError::InvalidSse(
                "decoder finish produced multiple pending events".to_string(),
            ));
        }
        Ok(events.pop())
    }

    fn process_lines_into(
        &mut self,
        flush: bool,
        events: &mut Vec<SseEvent>,
    ) -> Result<(), TransportError> {
        while let Some((end, consumed)) = next_line(&self.buf[self.read_pos..self.valid_pos], flush)
        {
            let start = self.read_pos;
            let line_end = start + end;
            self.read_pos += consumed;
            let mut line = std::str::from_utf8(&self.buf[start..line_end])
                .map_err(|error| TransportError::InvalidSse(error.to_string()))?;
            if !self.bom_checked {
                self.bom_checked = true;
                if let Some(stripped) = line.strip_prefix('\u{feff}') {
                    line = stripped;
                }
            }
            if line.is_empty() {
                if self.has_data {
                    events.push(self.take_event());
                }
            } else {
                process_line_into(
                    line,
                    &mut self.current,
                    &mut self.has_data,
                    self.max_event_data_bytes,
                )?;
            }
        }
        if flush && self.read_pos < self.valid_pos {
            let start = self.read_pos;
            let end = self.valid_pos;
            self.read_pos = end;
            let mut line = std::str::from_utf8(&self.buf[start..end])
                .map_err(|error| TransportError::InvalidSse(error.to_string()))?;
            if !self.bom_checked {
                self.bom_checked = true;
                if let Some(stripped) = line.strip_prefix('\u{feff}') {
                    line = stripped;
                }
            }
            process_line_into(
                line.trim_end_matches('\r'),
                &mut self.current,
                &mut self.has_data,
                self.max_event_data_bytes,
            )?;
        }
        if self.read_pos == self.buf.len() {
            self.buf.clear();
            self.read_pos = 0;
            self.valid_pos = 0;
        } else if self.read_pos >= COMPACT_MIN_READ_POS && self.read_pos * 2 >= self.buf.len() {
            self.buf.drain(..self.read_pos);
            self.valid_pos -= self.read_pos;
            self.read_pos = 0;
        }
        if flush && self.has_data {
            events.push(self.take_event());
        }
        Ok(())
    }

    fn take_event(&mut self) -> SseEvent {
        let id = self.current.id.clone();
        let retry = self.current.retry;
        let event = std::mem::take(&mut self.current);
        self.current.id = id;
        self.current.retry = retry;
        self.has_data = false;
        event
    }
}

fn process_line_into(
    line: &str,
    current: &mut SseEvent,
    has_data: &mut bool,
    max_event_data_bytes: usize,
) -> Result<(), TransportError> {
    if line.starts_with(':') {
        return Ok(());
    }
    let (field, value) = line.split_once(':').map_or((line, ""), |(field, value)| {
        (field, value.strip_prefix(' ').unwrap_or(value))
    });
    match field {
        "event" => current.event = intern_event(value),
        "id" if !value.contains('\0') => current.id = Some(value.to_string()),
        "retry" if !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()) => {
            current.retry = value.parse().ok();
        }
        "data" => {
            let added = value.len() + usize::from(*has_data);
            if current.data.len().saturating_add(added) > max_event_data_bytes {
                return Err(TransportError::InvalidSse(format!(
                    "event data exceeds the {max_event_data_bytes}-byte limit"
                )));
            }
            if *has_data {
                current.data.push('\n');
            }
            current.data.push_str(value);
            *has_data = true;
        }
        _ => {}
    }
    Ok(())
}

fn next_line(bytes: &[u8], flush: bool) -> Option<(usize, usize)> {
    let index = memchr::memchr2(b'\n', b'\r', bytes)?;
    match bytes[index] {
        b'\n' => Some((index, index + 1)),
        b'\r' if index + 1 < bytes.len() => {
            Some((index, index + 1 + usize::from(bytes[index + 1] == b'\n')))
        }
        b'\r' if flush => Some((index, index + 1)),
        b'\r' => None,
        _ => unreachable!(),
    }
}

fn intern_event(value: &str) -> Cow<'static, str> {
    match value {
        "" | "message" => Cow::Borrowed("message"),
        "error" => Cow::Borrowed("error"),
        "ping" => Cow::Borrowed("ping"),
        "message_start" => Cow::Borrowed("message_start"),
        "message_stop" => Cow::Borrowed("message_stop"),
        "message_delta" => Cow::Borrowed("message_delta"),
        "content_block_start" => Cow::Borrowed("content_block_start"),
        "content_block_delta" => Cow::Borrowed("content_block_delta"),
        "content_block_stop" => Cow::Borrowed("content_block_stop"),
        value => Cow::Owned(value.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_fragmented_multiline_sse() {
        let mut decoder = SseDecoder::new();
        assert!(decoder.push(b"event: message\r").unwrap().is_empty());
        assert!(decoder.push(b"\ndata: one\r\n").unwrap().is_empty());
        let events = decoder.push(b"data: two\r\nid: 7\r\n\r\n").unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event, "message");
        assert_eq!(events[0].id.as_deref(), Some("7"));
        assert_eq!(events[0].data, "one\ntwo");
    }

    #[test]
    fn preserves_utf8_split_across_chunks() {
        let mut decoder = SseDecoder::new();
        assert!(decoder.push(b"data: \xe2").unwrap().is_empty());
        let events = decoder.push(b"\x98\x83\n\n").unwrap();
        assert_eq!(events[0].data, "☃");
    }

    #[test]
    fn carries_id_and_retry_forward() {
        let mut decoder = SseDecoder::new();
        let events = decoder
            .push(b"id: 9\nretry: 1000\ndata: a\n\ndata: b\n\n")
            .unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[1].id.as_deref(), Some("9"));
        assert_eq!(events[1].retry, Some(1000));
    }

    #[test]
    fn rejects_event_over_limit() {
        let mut decoder = SseDecoder::with_limits(100, 3);
        let error = decoder.push(b"data: four\n\n").unwrap_err();
        assert!(matches!(error, TransportError::InvalidSse(_)));
    }

    mod proptests {
        use proptest::prelude::*;

        use super::*;

        fn decode_whole(bytes: &[u8]) -> Result<Vec<SseEvent>, TransportError> {
            let mut decoder = SseDecoder::new();
            let mut events = decoder.push(bytes)?;
            if let Some(tail) = decoder.finish()? {
                events.push(tail);
            }
            Ok(events)
        }

        fn decode_chunked(
            bytes: &[u8],
            step_sizes: &[usize],
        ) -> Result<Vec<SseEvent>, TransportError> {
            let mut decoder = SseDecoder::new();
            let mut events = Vec::new();
            let mut offset = 0usize;
            let mut idx = 0usize;
            while offset < bytes.len() {
                let step = step_sizes
                    .get(idx % step_sizes.len().max(1))
                    .copied()
                    .unwrap_or(1)
                    .max(1);
                let end = (offset + step).min(bytes.len());
                events.extend(decoder.push(&bytes[offset..end])?);
                offset = end;
                idx += 1;
            }
            if let Some(tail) = decoder.finish()? {
                events.push(tail);
            }
            Ok(events)
        }

        proptest! {
            #[test]
            fn arbitrary_chunk_boundaries_match_whole_frame_decoding(
                include_bom in any::<bool>(),
                frames in prop::collection::vec(
                    (
                        prop::sample::select(vec!["", "message", "content_block_delta", "ping", "custom_evt"]),
                        prop::option::of("[a-zA-Z0-9_-]{1,12}"),
                        prop::option::of(0u64..60_000),
                        prop::collection::vec("[^\r\n]{0,48}", 1..=4),
                        prop::sample::select(vec!["\n", "\r\n", "\r"]),
                    ),
                    1..=8
                ),
                chunk_steps in prop::collection::vec(1usize..=17, 1..=32),
            ) {
                let mut stream = String::new();
                if include_bom {
                    stream.push('\u{feff}');
                }
                for (event, id, retry, data_lines, nl) in &frames {
                    stream.push_str(": comment keepalive");
                    stream.push_str(nl);
                    if !event.is_empty() {
                        stream.push_str("event: ");
                        stream.push_str(event);
                        stream.push_str(nl);
                    }
                    if let Some(id) = id {
                        stream.push_str("id: ");
                        stream.push_str(id);
                        stream.push_str(nl);
                    }
                    if let Some(retry) = retry {
                        stream.push_str(&format!("retry: {retry}{nl}"));
                    }
                    for line in data_lines {
                        stream.push_str("data: ");
                        stream.push_str(line);
                        stream.push_str(nl);
                    }
                    stream.push_str(nl);
                }
                let raw = stream.into_bytes();
                let whole = decode_whole(&raw).expect("valid generated SSE decodes");
                let chunked = decode_chunked(&raw, &chunk_steps).expect("chunked SSE decodes");
                prop_assert_eq!(whole.len(), frames.len());
                prop_assert_eq!(whole, chunked);
            }

            #[test]
            fn arbitrary_raw_bytes_never_panic_sse_decoder(
                raw in prop::collection::vec(any::<u8>(), 0..=512),
                chunk_steps in prop::collection::vec(1usize..=13, 1..=16),
            ) {
                let mut decoder = SseDecoder::with_limits(256, 256);
                let mut offset = 0usize;
                let mut idx = 0usize;
                let mut failed = false;
                while offset < raw.len() {
                    let step = chunk_steps[idx % chunk_steps.len()].max(1);
                    let end = (offset + step).min(raw.len());
                    if decoder.push(&raw[offset..end]).is_err() {
                        failed = true;
                        break;
                    }
                    offset = end;
                    idx += 1;
                }
                if !failed {
                    let _ = decoder.finish();
                }
            }
        }
    }
}
