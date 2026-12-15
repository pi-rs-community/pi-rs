//! Compact human-readable formatters for tokens, durations, and elapsed intervals.

/// Formats token counts compactly (`842`, `4.2k`, `128k`, `1.4M`, `12M`).
pub fn format_compact_tokens(count: u64) -> String {
    if count < 1_000 {
        count.to_string()
    } else if count < 10_000 {
        let tenths = (count as f64 / 100.0).round() / 10.0;
        format!("{tenths:.1}k")
    } else if count < 1_000_000 {
        format!("{}k", (count as f64 / 1_000.0).round() as u64)
    } else if count < 10_000_000 {
        let tenths = (count as f64 / 100_000.0).round() / 10.0;
        format!("{tenths:.1}M")
    } else {
        format!("{}M", (count as f64 / 1_000_000.0).round() as u64)
    }
}

/// Formats millisecond durations compactly (`42ms`, `1.8s`, `2m05s`).
pub fn format_compact_duration(ms: f64) -> Option<String> {
    if !ms.is_finite() || ms < 0.0 {
        return None;
    }
    if ms < 1_000.0 {
        Some(format!("{}ms", ms.round() as u64))
    } else if ms < 60_000.0 {
        Some(format!("{:.1}s", ms / 1_000.0))
    } else {
        let secs = (ms / 1_000.0).round() as u64;
        let mins = secs / 60;
        let rem = secs % 60;
        Some(format!("{mins}m{rem:02}s"))
    }
}

/// Formats whole-second elapsed intervals (`14s`, `3m09s`, `1h12m`).
pub fn format_elapsed_secs(seconds: u64) -> String {
    if seconds < 60 {
        format!("{seconds}s")
    } else if seconds < 3_600 {
        format!("{}m{:02}s", seconds / 60, seconds % 60)
    } else {
        format!("{}h{:02}m", seconds / 3_600, (seconds % 3_600) / 60)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_tokens_durations_and_elapsed() {
        assert_eq!(format_compact_tokens(842), "842");
        assert_eq!(format_compact_tokens(4_210), "4.2k");
        assert_eq!(format_compact_tokens(128_400), "128k");
        assert_eq!(format_compact_tokens(1_420_000), "1.4M");
        assert_eq!(format_compact_tokens(12_300_000), "12M");

        assert_eq!(format_compact_duration(-1.0), None);
        assert_eq!(format_compact_duration(f64::NAN), None);
        assert_eq!(format_compact_duration(42.4).as_deref(), Some("42ms"));
        assert_eq!(format_compact_duration(1_840.0).as_deref(), Some("1.8s"));
        assert_eq!(format_compact_duration(125_000.0).as_deref(), Some("2m05s"));

        assert_eq!(format_elapsed_secs(14), "14s");
        assert_eq!(format_elapsed_secs(189), "3m09s");
        assert_eq!(format_elapsed_secs(4_320), "1h12m");
    }
}
