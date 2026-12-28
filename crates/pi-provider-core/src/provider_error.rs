//! Provider failure-text classification shared by provider implementations (`aho-corasick` +
//! deterministic ASCII token scanners, zero `regex` dependency).

use std::sync::LazyLock;

use aho_corasick::AhoCorasick;

/// Category of a provider failure message, as reported by
/// [`crate::Provider::classify_error`].
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProviderErrorClass {
    /// The request exceeded the model context window or request-size limit.
    ContextOverflow,
    /// A transient provider or transport failure that may succeed when retried.
    Transient,
    /// Any other failure; callers should not retry or compact automatically.
    Other,
}

static NON_OVERFLOW_AC: LazyLock<AhoCorasick> = LazyLock::new(|| {
    AhoCorasick::builder()
        .ascii_case_insensitive(true)
        .build(["rate limit", "too many requests"])
        .expect("constant non-overflow patterns")
});

static OVERFLOW_LITERAL_AC: LazyLock<AhoCorasick> = LazyLock::new(|| {
    AhoCorasick::builder()
        .ascii_case_insensitive(true)
        .build([
            "prompt too long",
            "prompt is too long",
            "prompt exceeds max length",
            "input is too long for requested model",
            "exceeds the context window",
            "context window exceeded",
            "reduce the length of the messages",
            "exceeds the available context size",
            "greater than the context length",
            "context window exceeds limit",
            "exceeded model token limit",
            "model_context_window_exceeded",
            "range of input length should be",
            "context_length_exceeded",
            "context length exceeded",
            "context_length exceeded",
            "context length_exceeded",
            "too many tokens",
            "token limit exceeded",
        ])
        .expect("constant overflow literal patterns")
});

fn is_non_overflow(error: &str) -> bool {
    starts_with_ci(error, "throttling error:")
        || starts_with_ci(error, "service unavailable:")
        || NON_OVERFLOW_AC.is_match(error)
}

fn is_overflow(error: &str) -> bool {
    if OVERFLOW_LITERAL_AC.is_match(error) {
        return true;
    }
    has_word_bounded_ci(error, "request_too_large")
        || matches_prefix_digits_suffix(error, "decoded body exceeds ", " bytes", false)
        || matches_exceeds_maximum_context_length(error)
        || matches_ordered_pair_ci(error, "input token count", "exceeds the maximum")
        || matches_prefix_digits(error, "maximum prompt length is ", false)
        || matches_prefix_digits_suffix(error, "maximum context length is ", " tokens", false)
        || matches_exceeds_maximum_allowed_input_length(error)
        || matches_input_longer_than_context_length(error)
        || matches_prefix_digits(error, "exceeds the limit of ", false)
        || matches_prefix_digits_suffix(
            error,
            "too large for model with ",
            " maximum context length",
            false,
        )
        || matches_prompt_has_configured_context_size(error)
        || matches_http_413_anchor(error)
}

fn starts_with_ci(haystack: &str, prefix: &str) -> bool {
    haystack
        .get(..prefix.len())
        .is_some_and(|head| head.eq_ignore_ascii_case(prefix))
}

fn find_ci(haystack: &str, needle: &str) -> Option<usize> {
    if needle.is_empty() {
        return Some(0);
    }
    haystack
        .as_bytes()
        .windows(needle.len())
        .position(|window| window.eq_ignore_ascii_case(needle.as_bytes()))
}

fn has_word_bounded_ci(haystack: &str, token: &str) -> bool {
    let bytes = haystack.as_bytes();
    let mut offset = 0;
    while let Some(rel) = find_ci(&haystack[offset..], token) {
        let start = offset + rel;
        let end = start + token.len();
        let prev_ok = start == 0 || !is_ascii_word(bytes[start - 1]);
        let next_ok = end == bytes.len() || !is_ascii_word(bytes[end]);
        if prev_ok && next_ok {
            return true;
        }
        offset = start + 1;
    }
    false
}

#[inline]
fn is_ascii_word(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

fn consume_digits(input: &str, allow_commas: bool) -> Option<&str> {
    let bytes = input.as_bytes();
    let mut len = 0;
    let mut saw_digit = false;
    while len < bytes.len() {
        let b = bytes[len];
        if b.is_ascii_digit() {
            saw_digit = true;
            len += 1;
        } else if allow_commas && b == b',' {
            len += 1;
        } else {
            break;
        }
    }
    saw_digit.then(|| &input[len..])
}

fn matches_prefix_digits(haystack: &str, prefix: &str, allow_commas: bool) -> bool {
    let mut offset = 0;
    while let Some(rel) = find_ci(&haystack[offset..], prefix) {
        let after = &haystack[offset + rel + prefix.len()..];
        if consume_digits(after, allow_commas).is_some() {
            return true;
        }
        offset += rel + 1;
    }
    false
}

fn matches_prefix_digits_suffix(
    haystack: &str,
    prefix: &str,
    suffix: &str,
    allow_commas: bool,
) -> bool {
    let mut offset = 0;
    while let Some(rel) = find_ci(&haystack[offset..], prefix) {
        let after = &haystack[offset + rel + prefix.len()..];
        if let Some(rest) = consume_digits(after, allow_commas)
            && starts_with_ci(rest, suffix)
        {
            return true;
        }
        offset += rel + 1;
    }
    false
}

fn matches_ordered_pair_ci(haystack: &str, first: &str, second: &str) -> bool {
    let Some(pos) = find_ci(haystack, first) else {
        return false;
    };
    let tail = &haystack[pos + first.len()..];
    let first_line = tail.split('\n').next().unwrap_or(tail);
    find_ci(first_line, second).is_some()
}

fn consume_optional_token_word(input: &str) -> Option<&str> {
    if starts_with_ci(input, " tokens") {
        Some(&input[7..])
    } else if starts_with_ci(input, " token") {
        Some(&input[6..])
    } else {
        None
    }
}

fn matches_exceeds_maximum_context_length(haystack: &str) -> bool {
    let mut offset = 0;
    while let Some(rel) = find_ci(&haystack[offset..], "exceeds ") {
        let mut rest = &haystack[offset + rel + 8..];
        if starts_with_ci(rest, "the ") {
            rest = &rest[4..];
        }
        if starts_with_ci(rest, "model's ") {
            rest = &rest[8..];
        } else if starts_with_ci(rest, "models ") {
            rest = &rest[7..];
        }
        if starts_with_ci(rest, "maximum context length") {
            let tail = &rest[22..];
            if starts_with_ci(tail, " of ") {
                if let Some(after_num) = consume_digits(&tail[4..], true)
                    && consume_optional_token_word(after_num).is_some()
                {
                    return true;
                }
            } else {
                let trimmed = tail.trim_start();
                if let Some(in_parens) = trimmed.strip_prefix('(')
                    && let Some(after_num) = consume_digits(in_parens, true)
                    && after_num.starts_with(')')
                {
                    return true;
                }
            }
        }
        offset += rel + 1;
    }
    false
}

fn matches_exceeds_maximum_allowed_input_length(haystack: &str) -> bool {
    let mut offset = 0;
    while let Some(rel) = find_ci(&haystack[offset..], "exceeds ") {
        let mut rest = &haystack[offset + rel + 8..];
        if starts_with_ci(rest, "the ") {
            rest = &rest[4..];
        }
        let phrase = "maximum allowed input length of ";
        if starts_with_ci(rest, phrase)
            && let Some(after_num) = consume_digits(&rest[phrase.len()..], true)
            && consume_optional_token_word(after_num).is_some()
        {
            return true;
        }
        offset += rel + 1;
    }
    false
}

fn matches_input_longer_than_context_length(haystack: &str) -> bool {
    let mut offset = 0;
    while let Some(rel) = find_ci(&haystack[offset..], "input (") {
        let after = &haystack[offset + rel + 7..];
        if let Some(after_first) = consume_digits(after, false)
            && starts_with_ci(after_first, " tokens) is longer than the model")
        {
            let mut rest = &after_first[33..];
            if let Some(stripped) = rest.strip_prefix('\'') {
                rest = stripped;
            }
            let mid = "s context length (";
            if starts_with_ci(rest, mid)
                && let Some(after_second) = consume_digits(&rest[mid.len()..], false)
                && starts_with_ci(after_second, " tokens)")
            {
                return true;
            }
        }
        offset += rel + 1;
    }
    false
}

fn matches_prompt_has_configured_context_size(haystack: &str) -> bool {
    let mut offset = 0;
    while let Some(rel) = find_ci(&haystack[offset..], "prompt has ") {
        let after = &haystack[offset + rel + 11..];
        if let Some(after_first) = consume_digits(after, true)
            && let Some(after_tok) = consume_optional_token_word(after_first)
        {
            let mid = ", but the configured context size is ";
            if starts_with_ci(after_tok, mid)
                && let Some(after_second) = consume_digits(&after_tok[mid.len()..], true)
                && consume_optional_token_word(after_second).is_some()
            {
                return true;
            }
        }
        offset += rel + 1;
    }
    false
}

fn matches_http_413_anchor(haystack: &str) -> bool {
    if let Some(rest) = haystack.strip_prefix("413")
        && (rest.is_empty()
            || rest.starts_with(':')
            || rest.starts_with(|ch: char| ch.is_whitespace()))
    {
        return true;
    }
    let marker = " api error (413):";
    if let Some(pos) = find_ci(haystack, marker)
        && pos > 0
        && haystack[..pos]
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b' ' | b'-'))
    {
        return true;
    }
    false
}

/// Classifies provider failure text with Pi's provider-neutral tables.
pub fn classify_provider_error_message(error: &str) -> ProviderErrorClass {
    classify_provider_error_message_with(error, |_| false)
}

/// [`classify_provider_error_message`] plus provider-specific overflow rules.
pub fn classify_provider_error_message_with(
    error: &str,
    provider_overflow: impl FnOnce(&str) -> bool,
) -> ProviderErrorClass {
    if !is_non_overflow(error) && (is_overflow(error) || provider_overflow(error)) {
        return ProviderErrorClass::ContextOverflow;
    }
    if is_transient_provider_error_message(error) {
        ProviderErrorClass::Transient
    } else {
        ProviderErrorClass::Other
    }
}

fn is_transient_provider_error_message(error: &str) -> bool {
    let compact = error
        .chars()
        .flat_map(char::to_lowercase)
        .filter(|character| character.is_ascii_alphanumeric())
        .collect::<String>();
    let non_retryable = [
        "gousagelimiterror",
        "freeusagelimiterror",
        "monthlyusagelimitreached",
        "availablebalance",
        "insufficientquota",
        "outofbudget",
        "quotaexceeded",
        "billing",
        "subscriptionsharingusagelimitexceeded",
        "subscriptionsharingworkplaceindividualusagelimitexceeded",
    ];
    if non_retryable
        .iter()
        .any(|pattern| compact.contains(pattern))
        || has_json_error_code(error, "1308")
    {
        return false;
    }
    if error
        .split(|character: char| !character.is_ascii_alphanumeric())
        .any(|token| matches!(token, "429" | "500" | "502" | "503" | "504" | "520" | "524"))
    {
        return true;
    }
    let lower = error.to_ascii_lowercase();
    if lower
        .split(|character: char| !character.is_ascii_alphanumeric() && character != '_')
        .any(|token| {
            matches!(
                token,
                "econnreset" | "econnaborted" | "econnrefused" | "etimedout" | "epipe"
            )
        })
        || lower.split("request to ").skip(1).any(|tail| {
            tail.split_once(" failed, reason:")
                .is_some_and(|(url, _)| !url.is_empty() && !url.chars().any(char::is_whitespace))
        })
    {
        return true;
    }
    [
        "overloaded",
        "serverbusy",
        "serversarecurrentlybusy",
        "currentlyexperiencinghighdemand",
        "modelisatcapacity",
        "ratelimit",
        "toomanyrequests",
        "serviceunavailable",
        "serviceisunavailable",
        "servicetemporarilyunavailable",
        "serviceistemporarilyunavailable",
        "servererror",
        "internalerror",
        "providerreturnederror",
        "providerreturnedanerror",
        "exceededrequestbufferlimitwhileretryingupstream",
        "unabletoforwardupstream",
        "upstreamrequestfailed",
        "upstreamstreamreaderror",
        "streamwasinterrupted",
        "http2streamfailed",
        "networkerror",
        "connectionerror",
        "connectionrefused",
        "connectionlost",
        "connectionclosed",
        "connectionresetbypeer",
        "othersideclosed",
        "fetchfailed",
        "getaddrinfo",
        "enotfound",
        "eaiagain",
        "upstreamconnect",
        "resetbeforeheaders",
        "sockethangup",
        "socketconnectionwasclosed",
        "timedout",
        "timeout",
        "terminated",
        "websocketclosed",
        "websocketerror",
        "endedwithout",
        "streamendedbeforemessagestop",
        "streamendedbeforeaterminalresponseevent",
        "http2requestdidnotgetaresponse",
        "streamdisconnectedbeforecompletion",
        "cutshortafterthereplyhadbegun",
        "pendingstreamhasbeencanceled",
        "retrydelay",
        "youcanretryyourrequest",
        "tryyourrequestagain",
        "pleaseretryyourrequest",
        "resourceexhausted",
        "subscriptionsharingusageunavailable",
        "subscriptionsharinguserunavailable",
    ]
    .iter()
    .any(|pattern| compact.contains(pattern))
}

fn has_json_error_code(message: &str, code: &str) -> bool {
    message
        .to_ascii_lowercase()
        .split("\"code\"")
        .skip(1)
        .any(|tail| {
            let Some(value) = tail.trim_start().strip_prefix(':') else {
                return false;
            };
            let value = value.trim_start();
            let value = value.strip_prefix('"').unwrap_or(value);
            value
                .strip_prefix(code)
                .is_some_and(|tail| !tail.starts_with(|character: char| character.is_ascii_digit()))
        })
}

#[cfg(test)]
mod retry_tests {
    use super::{ProviderErrorClass, classify_provider_error_message};

    fn is_transient(error: &str) -> bool {
        classify_provider_error_message(error) == ProviderErrorClass::Transient
    }

    #[test]
    fn retry_classifier_prioritizes_terminal_quota_and_billing_failures() {
        assert!(is_transient("503 service unavailable"));
        assert!(is_transient("connection lost while reading stream"));
        assert!(!is_transient("429 insufficient_quota: check billing"));
    }

    #[test]
    fn retry_classifier_does_not_read_status_codes_inside_identifiers() {
        for message in [
            "HTTP 401 Unauthorized\n{\"error\":\"invalid_api_key\",\"request_id\":\"req500abc\"}",
            "400 Bad Request: maximum size is 524288 bytes",
            "invalid request abc429 def502 ghi503 jkl504 mno520 pqr524",
        ] {
            assert!(!is_transient(message), "{message}");
        }
        for message in ["HTTP 500 Internal Server Error", "upstream returned (429)"] {
            assert!(is_transient(message), "{message}");
        }
    }

    #[test]
    fn retry_classifier_treats_subscription_and_plan_quotas_as_terminal() {
        for message in [
            "HTTP 429 Too Many Requests\n{\"error\":{\"code\":\"subscription_sharing_usage_limit_exceeded\"}}",
            "429 subscription_sharing_workplace_individual_usage_limit_exceeded",
            "HTTP 429 Too Many Requests\n{\"error\":{\"code\":\"1308\",\"message\":\"limit reached\"}}",
            "429 {\"error\":{\"code\" : 1308}}",
        ] {
            assert!(!is_transient(message), "{message}");
        }
        for message in ["429 {\"code\":13080}", "429 {\"request_id\":\"1308\"}"] {
            assert!(is_transient(message), "{message}");
        }
    }

    #[test]
    fn retry_classifier_handles_current_pi_transient_errors() {
        for message in [
            "{\"type\":\"api_error\",\"message\":\"Connection closed.\"}",
            "read ECONNRESET",
            "write EPIPE",
            "connect ETIMEDOUT",
            "ECONNABORTED",
            "ECONNREFUSED",
            "HTTP 520 proxy failure",
            "server_busy",
            "servers are currently busy",
            "currently experiencing high demand",
            "model is at capacity",
            "The service is temporarily unavailable",
            "The upstream provider returned an error",
            "unable to forward upstream",
            "upstream_request_failed",
            "upstream_stream_read_error",
            "stream was interrupted",
            "HTTP/2 stream failed",
            "connection reset by peer",
            "request to https://example.test failed, reason:",
            "stream disconnected before completion",
            "cut short after the reply had begun",
            "pending stream has been canceled",
            "subscription_sharing_usage_unavailable",
            "subscription_sharing_user_unavailable",
        ] {
            assert!(is_transient(message), "{message}");
        }
        for message in ["bad field MY_EPIPE_FIELD", "invalid ID abcECONNRESET123"] {
            assert!(!is_transient(message), "{message}");
        }
    }
}

#[cfg(test)]
mod classification_tests {
    use super::{ProviderErrorClass, classify_provider_error_message};

    #[test]
    fn classify_prompt_too_long_is_overflow() {
        for message in [
            "prompt is too long: 213462 tokens > 200000 maximum",
            "413 {\"error\":{\"type\":\"request_too_large\",\"message\":\"Request exceeds the maximum size\"}}",
            "{\"error\":{\"type\":\"request_too_large\"}}",
            "400: {\"message\":\"Upstream request failed: [invalid_request_error] decoded body exceeds 50331648 bytes\"}",
            "exceeds the model's maximum context length of 128,000 tokens",
            "exceeds maximum context length (128,000)",
            "input (205000 tokens) is longer than the model's context length (200000 tokens)",
            "prompt has 130,000 tokens, but the configured context size is 128,000 tokens",
            "OpenAI API error (413): payload too large",
        ] {
            assert_eq!(
                classify_provider_error_message(message),
                ProviderErrorClass::ContextOverflow,
                "{message}"
            );
        }
        for message in [
            "invalid field my_request_too_large",
            "request_too_large_v2 rejected",
            "Arequest_too_large",
            "request_too_largeZ",
        ] {
            assert_eq!(
                classify_provider_error_message(message),
                ProviderErrorClass::Other,
                "{message}"
            );
        }
    }

    #[test]
    fn classify_rate_limit_is_transient_not_overflow() {
        for message in [
            "rate limit: too many tokens",
            "429 Too many requests: context_length_exceeded",
            "503 service unavailable",
        ] {
            assert_eq!(
                classify_provider_error_message(message),
                ProviderErrorClass::Transient,
                "{message}"
            );
        }
        assert_eq!(
            classify_provider_error_message("Throttling error: Too many tokens"),
            ProviderErrorClass::Other
        );
    }

    #[test]
    fn generic_classifier_ignores_bodyless_413() {
        for message in ["400 status code (no body)", "400 (no body)", "413(no body)"] {
            assert_eq!(
                classify_provider_error_message(message),
                ProviderErrorClass::Other,
                "{message}"
            );
        }
        assert_eq!(
            classify_provider_error_message("413 status code (no body)"),
            ProviderErrorClass::ContextOverflow
        );
    }

    #[test]
    fn provider_overflow_rules_respect_non_overflow_exclusions() {
        let bodyless = |error: &str| error.contains("(no body)");
        assert_eq!(
            super::classify_provider_error_message_with("400 (no body)", bodyless),
            ProviderErrorClass::ContextOverflow
        );
        assert_eq!(
            super::classify_provider_error_message_with("400 (no body) rate limit", bodyless),
            ProviderErrorClass::Transient
        );
    }
}
