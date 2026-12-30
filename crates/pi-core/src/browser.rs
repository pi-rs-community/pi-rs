use std::process::{Command, Stdio};

/// Validates an external browser URL, rejecting empty strings, control characters,
/// whitespace inside the URL, and any scheme other than `http://` or `https://`.
pub fn validate_external_http_url(url: &str) -> Result<&str, String> {
    if url.chars().any(char::is_control) {
        return Err("refusing to open URL containing control characters".to_string());
    }
    let trimmed = url.trim_matches(' ');
    if trimmed.is_empty() {
        return Err("refusing to open empty URL".to_string());
    }
    let rest = if trimmed
        .get(..7)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("http://"))
    {
        &trimmed[7..]
    } else if trimmed
        .get(..8)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("https://"))
    {
        &trimmed[8..]
    } else {
        return Err("refusing to open non-http(s) URL".to_string());
    };
    if rest.is_empty()
        || rest.starts_with('/')
        || rest.contains('"')
        || rest.chars().any(char::is_whitespace)
    {
        return Err("refusing to open malformed http(s) URL".to_string());
    }
    Ok(trimmed)
}

/// Builds the direct OS process invocation `(program, args)` for opening an external
/// `http://` or `https://` URL without invoking `cmd.exe` or a shell.
pub fn browser_command_for_os<'a>(
    target_os: &str,
    url: &'a str,
) -> Result<(&'static str, Vec<&'a str>), String> {
    let validated = validate_external_http_url(url)?;
    match target_os {
        "macos" => Ok(("open", vec![validated])),
        "windows" => Ok(("rundll32", vec!["url.dll,FileProtocolHandler", validated])),
        _ => Ok(("xdg-open", vec![validated])),
    }
}

/// Validates and spawns the OS default browser for an `http://` or `https://` URL
/// without shell expansion or blocking the caller's UI loop.
pub fn open_external_http_url(url: &str) -> Result<(), String> {
    let (program, args) = browser_command_for_os(std::env::consts::OS, url)?;
    let mut child = Command::new(program)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|error| error.to_string())?;
    std::thread::spawn(move || {
        let _ = child.wait();
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{browser_command_for_os, open_external_http_url, validate_external_http_url};

    #[test]
    fn rejects_non_http_and_control_chars_and_uses_rundll32_on_windows() {
        for forbidden in [
            "",
            "   ",
            "file:///System/Applications/Calculator.app",
            "file:///C:/Windows/System32/calc.exe",
            "javascript:alert(1)",
            "smb://files.example.com/share/payload.exe",
            "data:text/html,<script>alert(1)</script>",
            "custom-app://launch",
            "./relative/path",
            "/etc/passwd",
            "http://",
            "https://",
            "https:///missing-host",
            "https://example.com/path with spaces",
            "https://example.com/authorize?state=1\n--evil",
            "https://example.com/authorize?state=1\r\n",
            "\thttps://example.com/authorize",
            "https://example.com/authorize\0",
            "https://example.com/\u{1b}[31m",
            "https://example.com/\u{7f}",
            "https://example.com/\"quoted\"",
            "设计方案.md",
            "🦀🦀",
            "abcdefg🦀",
            "abcdef🦀",
        ] {
            assert!(
                validate_external_http_url(forbidden).is_err(),
                "expected {forbidden:?} to be rejected"
            );
            assert!(
                browser_command_for_os("windows", forbidden).is_err(),
                "expected windows command builder to reject {forbidden:?}"
            );
            assert!(
                open_external_http_url(forbidden).is_err(),
                "expected open_external_http_url to reject {forbidden:?}"
            );
        }

        let oauth_url = "https://auth.example.com/oauth/authorize?client_id=pi-cli&redirect_uri=http%3A%2F%2F127.0.0.1%3A8989%2Fcallback&response_type=code&scope=openid+profile&state=xyz987";
        assert_eq!(
            browser_command_for_os("windows", oauth_url),
            Ok(("rundll32", vec!["url.dll,FileProtocolHandler", oauth_url]))
        );
        assert_eq!(
            browser_command_for_os("macos", oauth_url),
            Ok(("open", vec![oauth_url]))
        );
        assert_eq!(
            browser_command_for_os("linux", oauth_url),
            Ok(("xdg-open", vec![oauth_url]))
        );
        assert_eq!(
            browser_command_for_os("windows", "  HTTPS://example.com/login?a=1&b=2  "),
            Ok((
                "rundll32",
                vec![
                    "url.dll,FileProtocolHandler",
                    "HTTPS://example.com/login?a=1&b=2"
                ]
            ))
        );
        assert_eq!(
            browser_command_for_os("macos", "https://example.com/docs/设计方案.md"),
            Ok(("open", vec!["https://example.com/docs/设计方案.md"]))
        );
    }
}
