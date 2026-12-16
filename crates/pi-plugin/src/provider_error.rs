//! Provider failure-text classification shared by provider implementations.
//!
//! The overflow tables are kept verbatim with Pi `packages/ai/src/utils/overflow.ts`;
//! the transient rules follow Pi `packages/ai/src/utils/retry.ts`. Window-based
//! (silent) overflow detection and the bounded recovery policy stay with the caller
//! because they depend on the active model and Session state.
use std::sync::LazyLock;

use regex::RegexSet;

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

// JS `\w`/`\d` are ASCII-only, hence the explicit classes. Lookarounds are not
// supported by `regex`; Pi's `(?<![a-z0-9_])request_too_large(?![a-z0-9_])` is
// expressed with consuming boundaries, which is equivalent for match detection.
static OVERFLOW: LazyLock<RegexSet> = LazyLock::new(|| {
    RegexSet::new([
        r"(?i)prompt (?:is )?too long",
        r"(?i)prompt exceeds max length",
        r"(?i)(?:^|[^a-z0-9_])request_too_large(?:[^a-z0-9_]|$)",
        r"(?i)decoded body exceeds [0-9]+ bytes",
        r"(?i)input is too long for requested model",
        r"(?i)exceeds the context window",
        r"(?i)exceeds (?:the )?(?:model'?s )?maximum context length(?: of [0-9,]+ tokens?|\s*\([0-9,]+\))",
        r"(?i)context window exceeded",
        r"(?i)input token count.*exceeds the maximum",
        r"(?i)maximum prompt length is [0-9]+",
        r"(?i)reduce the length of the messages",
        r"(?i)maximum context length is [0-9]+ tokens",
        r"(?i)exceeds (?:the )?maximum allowed input length of [0-9,]+ tokens?",
        r"(?i)input \([0-9]+ tokens\) is longer than the model'?s context length \([0-9]+ tokens\)",
        r"(?i)exceeds the limit of [0-9]+",
        r"(?i)exceeds the available context size",
        r"(?i)greater than the context length",
        r"(?i)context window exceeds limit",
        r"(?i)exceeded model token limit",
        r"(?i)too large for model with [0-9]+ maximum context length",
        r"(?i)prompt has [0-9,]+ tokens?, but the configured context size is [0-9,]+ tokens?",
        r"(?i)model_context_window_exceeded",
        r"(?i)prompt too long; exceeded (?:max )?context length",
        r"(?i)range of input length should be",
        r"(?i)context[_ ]length[_ ]exceeded",
        r"(?i)too many tokens",
        r"(?i)token limit exceeded",
        // HTTP 413 means request-size overflow regardless of provider or body text.
        r"(?i)^(?:[a-z0-9_ -]+ API error \(413\):|413(?:\s|:|$))",
    ])
    .expect("constant Pi overflow patterns")
});
static NON_OVERFLOW: LazyLock<RegexSet> = LazyLock::new(|| {
    RegexSet::new([
        r"(?i)^(Throttling error|Service unavailable):",
        r"(?i)rate limit",
        r"(?i)too many requests",
    ])
    .expect("constant Pi non-overflow patterns")
});

/// Classifies provider failure text with Pi's provider-neutral tables.
///
/// Precedence: non-overflow exclusions (throttling, rate limits) suppress the
/// overflow patterns; overflow wins over transient; transient rules then apply.
/// Vendor-specific rules belong in [`crate::Provider::classify_error`] overrides
/// (see [`classify_provider_error_message_with`]).
pub fn classify_provider_error_message(error: &str) -> ProviderErrorClass {
    classify_provider_error_message_with(error, |_| false)
}

/// [`classify_provider_error_message`] plus provider-specific overflow rules.
///
/// `provider_overflow` is consulted only when no non-overflow exclusion matches,
/// matching Pi's ordering for provider-specific overflow signals.
pub fn classify_provider_error_message_with(
    error: &str,
    provider_overflow: impl FnOnce(&str) -> bool,
) -> ProviderErrorClass {
    if !NON_OVERFLOW.is_match(error) && (OVERFLOW.is_match(error) || provider_overflow(error)) {
        return ProviderErrorClass::ContextOverflow;
    }
    if is_transient_provider_error_message(error) {
        ProviderErrorClass::Transient
    } else {
        ProviderErrorClass::Other
    }
}

// Transient provider/transport failure text using current Pi semantics.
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
    // Keep numeric boundaries: request IDs and byte counts are not HTTP statuses.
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

// Pi's ZAI plan-limit rule matches the JSON error code, not arbitrary numbers
// elsewhere in the provider message. Both numeric and string codes are valid.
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
        // Pi applies the bodyless 400/413 overflow rule only to Cerebras, so the
        // generic table leaves bodyless 400 and unspaced `413(no body)` alone.
        // A bare `413 ...` status is still overflow through the provider-neutral
        // HTTP 413 rule.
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
