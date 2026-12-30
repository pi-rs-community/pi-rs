//! Complete Nerd Font icon catalog matching `Andy8647/pi-tidy` (`nvim-web-devicons` + FA/MD/Codicon).
//!
//! Purely semantic data — returns glyphs and RGB tuples without emitting ANSI escapes.

use crate::icons_data::{FILE_EXT_RULES, FILE_NAME_RULES, FILE_STEM_RULES, PackedIconRule};

/// File icon glyph and its nvim-web-devicons truecolor RGB tint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileIconEntry {
    pub glyph: char,
    pub rgb: (u8, u8, u8),
}

impl FileIconEntry {
    #[inline]
    const fn from_rule(rule: &PackedIconRule) -> Self {
        Self {
            glyph: rule.glyph,
            rgb: (rule.rgb[0], rule.rgb[1], rule.rgb[2]),
        }
    }
}

pub const DEFAULT_FILE_GLYPH: char = '\u{f016}'; // fa-file-o
pub const DEFAULT_FILE_ICON: &str = "\u{f016}"; // fa-file-o
pub const FOLDER_ICON: &str = "\u{f07b}"; // fa-folder
pub const DEFAULT_TOOL_ICON: &str = "\u{f0ad}"; // fa-wrench
pub const THOUGHT_ICON: &str = "\u{f09d1}"; // md-brain
pub const COPY_CHIP: &str = "\u{f0192}"; // md-content_copy
pub const COPIED_CHIP: &str = "\u{f00c}"; // fa-check
pub const COPY_WORD: &str = "copy";
pub const COPIED_WORD: &str = "copied";
pub const ROBOT_ICON: &str = "\u{f06a9}"; // md-robot
pub const DELEGATE_AGENT_ICON: &str = "\u{f0849}"; // md-robot-outline / subagent

/// Message surface icons matching TS `MESSAGE_ICONS`.
pub const MESSAGE_ICON_USER: &str = "\u{f007}"; // fa-user
pub const MESSAGE_ICON_COMPACTION: &str = "\u{f066}"; // fa-compress
pub const MESSAGE_ICON_BRANCH: &str = "\u{f126}"; // fa-code-fork
pub const MESSAGE_ICON_SKILL: &str = "\u{f0d0}"; // fa-magic
pub const MESSAGE_ICON_CUSTOM: &str = "\u{f12e}"; // fa-puzzle-piece
pub const MESSAGE_ICON_INFO: &str = "\u{f05a}"; // fa-info-circle

/// Message box kind for [`message_icon`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageIconKind {
    User,
    Compaction,
    Branch,
    Skill,
    Custom,
    Info,
}

/// Returns the Nerd Font glyph for a message surface kind.
pub const fn message_icon(kind: MessageIconKind) -> &'static str {
    match kind {
        MessageIconKind::User => MESSAGE_ICON_USER,
        MessageIconKind::Compaction => MESSAGE_ICON_COMPACTION,
        MessageIconKind::Branch => MESSAGE_ICON_BRANCH,
        MessageIconKind::Skill => MESSAGE_ICON_SKILL,
        MessageIconKind::Custom => MESSAGE_ICON_CUSTOM,
        MessageIconKind::Info => MESSAGE_ICON_INFO,
    }
}

/// Returns the `(copy, copied)` labels used by code-block, message, and tool-path copy chips.
pub const fn chip_labels(icons: bool) -> (&'static str, &'static str) {
    if icons {
        (COPY_CHIP, COPIED_CHIP)
    } else {
        (COPY_WORD, COPIED_WORD)
    }
}

fn is_config_stem_ext(ext: &str) -> bool {
    matches!(
        ext,
        "js" | "cjs"
            | "mjs"
            | "ts"
            | "cts"
            | "mts"
            | "jsx"
            | "tsx"
            | "json"
            | "jsonc"
            | "json5"
            | "yaml"
            | "yml"
            | "toml"
            | "ini"
            | "cfg"
            | "conf"
            | "rc"
            | "env"
            | "local"
            | "dev"
            | "prod"
            | "staging"
            | "override"
            | "dist"
            | "example"
            | "sample"
    )
}

fn lookup_file_icon_lower(base: &str) -> Option<FileIconEntry> {
    if base.is_empty() {
        return None;
    }
    if let Ok(idx) = FILE_NAME_RULES.binary_search_by(|rule| rule.key().cmp(base)) {
        return Some(FileIconEntry::from_rule(&FILE_NAME_RULES[idx]));
    }

    // Config stem rules (`webpack.prod.mts`, `vite.staging.mts`, `tsconfig.custom.json`, `dockerfile.prod`).
    if let Some((stem, rest)) = base.split_once('.') {
        let last_ext = rest.rsplit('.').next().unwrap_or(rest);
        if is_config_stem_ext(last_ext)
            && let Ok(idx) = FILE_STEM_RULES.binary_search_by(|rule| rule.key().cmp(stem))
        {
            return Some(FileIconEntry::from_rule(&FILE_STEM_RULES[idx]));
        }
    } else if let Ok(idx) = FILE_STEM_RULES.binary_search_by(|rule| rule.key().cmp(base)) {
        return Some(FileIconEntry::from_rule(&FILE_STEM_RULES[idx]));
    }

    // Multi-dot and single-dot extension lookup (`.d.mts`, `.spec.ts`, `.rs`, `.zshrc`).
    if base.starts_with('.')
        && let Ok(idx) = FILE_EXT_RULES.binary_search_by(|rule| rule.key().cmp(base))
    {
        return Some(FileIconEntry::from_rule(&FILE_EXT_RULES[idx]));
    }
    let mut search = base;
    while let Some((_, tail)) = search.split_once('.') {
        if !tail.is_empty()
            && let Ok(idx) = FILE_EXT_RULES.binary_search_by(|rule| rule.key().cmp(tail))
        {
            return Some(FileIconEntry::from_rule(&FILE_EXT_RULES[idx]));
        }
        search = tail;
    }
    None
}

/// Zero-allocation lookup of the nvim-web-devicons entry for a file path
/// (exact basename -> config stem -> multi-dot/single-dot extension).
pub fn lookup_file_icon(path: &str) -> Option<FileIconEntry> {
    let base_raw = path.rsplit(['/', '\\']).next().unwrap_or("");
    if base_raw.is_empty() {
        return None;
    }
    if base_raw.len() <= 128 && base_raw.is_ascii() {
        let mut stack = [0u8; 128];
        for (dst, &src) in stack.iter_mut().zip(base_raw.as_bytes()) {
            *dst = src.to_ascii_lowercase();
        }
        let lower = std::str::from_utf8(&stack[..base_raw.len()]).ok()?;
        return lookup_file_icon_lower(lower);
    }
    let owned = base_raw.to_ascii_lowercase();
    lookup_file_icon_lower(&owned)
}

/// Alias for [`lookup_file_icon`].
#[inline]
pub fn file_icon(path: &str) -> Option<FileIconEntry> {
    lookup_file_icon(path)
}

/// Returns the bare Nerd Font glyph for a file path, falling back to `DEFAULT_FILE_GLYPH`.
pub fn file_glyph(path: &str) -> char {
    lookup_file_icon(path).map_or(DEFAULT_FILE_GLYPH, |entry| entry.glyph)
}

fn file_extension(path: &str) -> &str {
    let name = path.rsplit(['/', '\\']).next().unwrap_or("");
    name.rsplit_once('.')
        .filter(|(stem, _)| !stem.is_empty())
        .map_or("", |(_, ext)| ext)
}

/// Returns true when `path` targets a Markdown document.
pub fn is_markdown_path(path: &str) -> bool {
    matches!(
        file_extension(path).to_ascii_lowercase().as_str(),
        "md" | "markdown" | "mdx" | "rmd"
    )
}

/// Returns true when `path` targets a LaTeX document.
pub fn is_latex_path(path: &str) -> bool {
    matches!(
        file_extension(path).to_ascii_lowercase().as_str(),
        "tex" | "latex" | "ltx" | "sty" | "cls" | "bib"
    )
}

/// Returns true when the tool's primary argument carries a file path that should show a file-type icon.
pub fn is_path_arg_tool(tool_name: &str) -> bool {
    matches!(tool_name, "read" | "edit" | "hashline_edit" | "write")
}

/// Returns the canonical kind name used for grouping & icon lookup (`mcp__server__tool` -> `mcp`).
pub fn tool_kind_name(tool_name: &str) -> &str {
    if tool_name.starts_with("mcp__") || tool_name.starts_with("mcp:") {
        "mcp"
    } else {
        tool_name
    }
}

/// Returns the Nerd Font glyph for a tool kind, falling back to the generic wrench.
pub fn tool_kind_icon(tool_name: &str) -> &'static str {
    match tool_kind_name(tool_name) {
        "bash" | "powershell" => "\u{f018d}",     // md-console
        "read" => "\u{f06e}",                     // fa-eye
        "edit" | "hashline_edit" => "\u{f044}",   // fa-edit
        "write" => "\u{f0c7}",                    // fa-floppy-o
        "codemode" => "\u{f121}",                 // fa-code
        "grep" => "\u{f002}",                     // fa-search
        "find" => "\u{f07c}",                     // fa-folder-open
        "ls" => "\u{f07b}",                       // fa-folder
        "todo" => "\u{f046}",                     // fa-check-square-o
        "subagent" | "spawn_agent" => "\u{f0c0}", // fa-users
        "mcp" => "\u{f12e}",                      // fa-puzzle-piece
        "web_search" => "\u{f0ac}",               // fa-globe
        "web_extract" => "\u{f0c1}",              // fa-link
        _ => DEFAULT_TOOL_ICON,
    }
}

/// Returns the Nerd Font glyph for an LLM provider (`openai`, `anthropic`, `deepseek`, `google`, ...).
pub fn provider_icon(provider: Option<&str>) -> &'static str {
    match provider.unwrap_or("") {
        "openai" | "openai-codex" => "\u{ec81}",
        "anthropic" => "\u{ec82}",
        "deepseek" => "\u{f18b4}",
        "google" | "google-gemini-cli" | "google-vertex" => "\u{f02ad}",
        _ => ROBOT_ICON,
    }
}

/// Formats a reply header identity: `[<provider_icon> ]<model || provider || "agent">`.
pub fn reply_label(provider: Option<&str>, model: Option<&str>, icons: bool) -> String {
    let name = model
        .filter(|s| !s.is_empty())
        .or_else(|| provider.filter(|s| !s.is_empty()))
        .unwrap_or("agent");
    if icons {
        format!("{} {name}", provider_icon(provider))
    } else {
        name.to_string()
    }
}

fn shorten_path_with_home(path: &str, home: Option<&std::path::Path>) -> String {
    if let Some(home) = home.and_then(std::path::Path::to_str) {
        let home_trimmed = home.trim_end_matches(['/', '\\']);
        if !home_trimmed.is_empty()
            && let Some(rest) = path.strip_prefix(home_trimmed)
            && (rest.is_empty() || rest.starts_with('/') || rest.starts_with('\\'))
        {
            return format!("~{rest}");
        }
    }
    path.to_string()
}

/// Replaces `$HOME` prefix with `~` for display in frames and tool rows.
pub fn shorten_path(path: &str) -> String {
    let home = pi_core::path::user_home_dir();
    shorten_path_with_home(path, home.as_deref())
}

/// Strips a leading `cwd/` prefix when inside cwd, otherwise replaces `$HOME` with `~`.
pub fn shorten_display_path(path: &str, cwd: &str) -> String {
    let trimmed = path.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    if !cwd.is_empty() {
        let prefix = cwd.trim_end_matches(['/', '\\']);
        if let Some(rest) = trimmed.strip_prefix(prefix) {
            if rest.is_empty() {
                return ".".to_string();
            }
            if let Some(rel) = rest.strip_prefix('/').or_else(|| rest.strip_prefix('\\')) {
                return rel.to_string();
            }
        }
    }
    shorten_path(trimmed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_icon_tables_are_strictly_sorted_and_resolvable() {
        assert!(FILE_EXT_RULES.windows(2).all(|w| w[0].key() < w[1].key()));
        assert!(FILE_NAME_RULES.windows(2).all(|w| w[0].key() < w[1].key()));
        assert!(FILE_STEM_RULES.windows(2).all(|w| w[0].key() < w[1].key()));

        let rs = file_icon("src/lib.rs").expect("rust icon");
        assert_ne!(rs.glyph, '\0');
        assert!(file_icon("Cargo.toml").is_some());
        assert!(file_icon("Dockerfile").is_some());
        assert!(file_icon("README.md").is_some());
        assert!(file_icon("notes.tex").is_some());
        assert_eq!(file_glyph("no_extension_unknown_xyz"), DEFAULT_FILE_GLYPH);
        assert!(is_markdown_path("docs/README.MD"));
        assert!(is_latex_path("paper/main.tex"));
    }

    #[test]
    fn tool_and_provider_icons_match_ts_pi_tidy() {
        assert_eq!(tool_kind_icon("bash"), "\u{f018d}");
        assert_eq!(tool_kind_icon("mcp__github__list_issues"), "\u{f12e}");
        assert_eq!(tool_kind_icon("unknown_tool"), DEFAULT_TOOL_ICON);
        assert_eq!(provider_icon(Some("anthropic")), "\u{ec82}");
        assert_eq!(provider_icon(Some("openai-codex")), "\u{ec81}");
        assert_eq!(provider_icon(Some("deepseek")), "\u{f18b4}");
        assert_eq!(provider_icon(Some("google-vertex")), "\u{f02ad}");
        assert_eq!(provider_icon(Some("custom")), ROBOT_ICON);
        assert_eq!(
            reply_label(Some("anthropic"), Some("claude-sonnet-4"), true),
            "\u{ec82} claude-sonnet-4"
        );
    }

    #[test]
    fn packed_icon_lookup_matches_extension_exact_filename_and_config_stems_zero_alloc() {
        use crate::icons_data::PackedIconRule;

        assert!(
            std::mem::size_of::<PackedIconRule>() <= 12,
            "PackedIconRule must be <= 12 bytes, got {}",
            std::mem::size_of::<PackedIconRule>()
        );
        assert_eq!(
            lookup_file_icon("webpack.prod.mts"),
            lookup_file_icon("webpack.config.js")
        );
        assert_eq!(
            lookup_file_icon("vite.staging.mts"),
            lookup_file_icon("vite.config.ts")
        );
        assert_eq!(
            lookup_file_icon("tsconfig.custom.json"),
            lookup_file_icon("tsconfig.json")
        );
        assert!(lookup_file_icon("src/lib.rs").is_some());
        assert!(lookup_file_icon("Cargo.toml").is_some());
    }

    #[test]
    fn shorten_path_supports_unix_and_windows_homedrive_roots() {
        use std::ffi::OsString;
        use std::path::Path;

        let homedrive_lookup = |key: &str| match key {
            "HOMEDRIVE" => Some(OsString::from("C:")),
            "HOMEPATH" => Some(OsString::from(r"\Users\dev")),
            _ => None,
        };
        let home = pi_core::path::user_home_dir_from(homedrive_lookup);
        assert_eq!(
            shorten_path_with_home(r"C:\Users\dev\repo\src\lib.rs", home.as_deref()),
            r"~\repo\src\lib.rs"
        );
        assert_eq!(
            shorten_path_with_home("/Users/dev/repo", Some(Path::new("/Users/dev/"))),
            "~/repo"
        );
        assert_eq!(
            shorten_path_with_home("/etc/hosts", Some(Path::new("/"))),
            "/etc/hosts"
        );
    }
}
