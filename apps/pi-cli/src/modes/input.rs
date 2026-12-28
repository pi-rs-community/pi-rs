//! CLI file expansion; media processing stays in pi-media, session policy in pi-session.
use std::io::Read;
use std::path::Path;

use pi_media::image::{ImagePolicy, detect_mime_type, process_image};
use pi_session::SessionInput;

pub fn resolve_input(
    arguments: &[String],
    cwd: &Path,
    stdin_is_terminal: bool,
    auto_resize: bool,
) -> Result<Option<SessionInput>, String> {
    let stdin = if stdin_is_terminal {
        None
    } else {
        let mut text = String::new();
        std::io::stdin()
            .read_to_string(&mut text)
            .map_err(|error| error.to_string())?;
        Some(text)
    };
    prepare_input(
        arguments,
        stdin.as_deref(),
        cwd,
        &ImagePolicy {
            auto_resize,
            ..ImagePolicy::default()
        },
    )
}

pub fn prepare_input(
    arguments: &[String],
    stdin: Option<&str>,
    cwd: &Path,
    policy: &ImagePolicy,
) -> Result<Option<SessionInput>, String> {
    let mut text = stdin.unwrap_or_default().to_string();
    let mut messages = Vec::new();
    let mut images = Vec::new();
    for argument in arguments {
        let Some(file) = argument.strip_prefix('@') else {
            messages.push(argument.as_str());
            continue;
        };
        if file.is_empty() {
            return Err("@file requires a path".to_string());
        }
        let path = pi_coding::resolve_read_path(cwd, file).map_err(|error| error.to_string())?;
        let metadata =
            std::fs::metadata(&path).map_err(|_| format!("File not found: {}", path.display()))?;
        if metadata.len() == 0 && metadata.is_file() {
            continue;
        }
        let bytes = std::fs::read(&path)
            .map_err(|error| format!("Could not read file {}: {error}", path.display()))?;
        if detect_mime_type(&bytes).is_some() {
            let note = match process_image(&bytes, policy) {
                Ok(processed) => {
                    images.push(processed.content);
                    processed.hints.join("\n")
                }
                Err(error) => error.to_string(),
            };
            text.push_str(&format!(
                "<file name=\"{}\">{note}</file>\n",
                path.display()
            ));
        } else {
            let content = String::from_utf8_lossy(&bytes);
            let content = content.strip_prefix('\u{feff}').unwrap_or(&content);
            text.push_str(&format!(
                "<file name=\"{}\">\n{content}\n</file>\n",
                path.display()
            ));
        }
    }
    text.push_str(&messages.join(" "));
    if text.is_empty() && images.is_empty() {
        return Ok(None);
    }
    let input = SessionInput::new(text);
    Ok(Some(if images.is_empty() {
        input
    } else {
        input.with_images(images)
    }))
}
