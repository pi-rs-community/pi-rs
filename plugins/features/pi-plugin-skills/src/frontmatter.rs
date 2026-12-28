//! Lazy YAML frontmatter parsing and on-demand body loading for `SKILL.md` documents.

use std::fs::File;
use std::io::Read;
use std::path::Path;

use pi_core::{
    frontmatter::{FrontmatterStatus, parse_frontmatter},
    glob_overrides::normalize_lexical,
    path::absolute_from_current_dir as absolute,
};
use serde::Deserialize;

use crate::catalog::{SkillFileStamp, SkillInfo};

pub(crate) const MAX_NAME_LENGTH: usize = 64;
pub(crate) const MAX_DESCRIPTION_LENGTH: usize = 1024;
/// Maximum initial byte prefix read during catalog discovery to avoid touching large `SKILL.md` bodies.
pub const FRONTMATTER_PREFIX_BYTES: usize = 4096;

pub(crate) struct ParsedSkillDocument {
    pub(crate) skill: Option<SkillInfo>,
    pub(crate) warnings: Vec<String>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum FrontmatterRoot {
    Mapping(RawFrontmatter),
    Other(serde::de::IgnoredAny),
}

#[derive(Deserialize, Default)]
pub(crate) struct RawFrontmatter {
    #[serde(default, deserialize_with = "deserialize_lossy_string")]
    pub(crate) name: Option<String>,
    #[serde(default, deserialize_with = "deserialize_lossy_string")]
    pub(crate) description: Option<String>,
    #[serde(
        default,
        rename = "disable-model-invocation",
        deserialize_with = "deserialize_lossy_bool"
    )]
    pub(crate) disable_model_invocation: bool,
}

fn deserialize_lossy_string<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct Visitor;
    impl<'de> serde::de::Visitor<'de> for Visitor {
        type Value = Option<String>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("any YAML value")
        }

        fn visit_str<E>(self, value: &str) -> Result<Self::Value, E> {
            Ok(Some(value.to_string()))
        }

        fn visit_string<E>(self, value: String) -> Result<Self::Value, E> {
            Ok(Some(value))
        }

        fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_u64<E>(self, _: u64) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_unit<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_none<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_some<D2>(self, deserializer: D2) -> Result<Self::Value, D2::Error>
        where
            D2: serde::Deserializer<'de>,
        {
            deserializer.deserialize_any(self)
        }

        fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
        where
            A: serde::de::SeqAccess<'de>,
        {
            while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
            Ok(None)
        }

        fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
        where
            A: serde::de::MapAccess<'de>,
        {
            while map
                .next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?
                .is_some()
            {}
            Ok(None)
        }
    }
    deserializer.deserialize_any(Visitor)
}

fn deserialize_lossy_bool<'de, D>(deserializer: D) -> Result<bool, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct Visitor;
    impl<'de> serde::de::Visitor<'de> for Visitor {
        type Value = bool;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("any YAML value")
        }

        fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E> {
            Ok(value)
        }

        fn visit_str<E>(self, _: &str) -> Result<Self::Value, E> {
            Ok(false)
        }

        fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> {
            Ok(false)
        }

        fn visit_u64<E>(self, _: u64) -> Result<Self::Value, E> {
            Ok(false)
        }

        fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> {
            Ok(false)
        }

        fn visit_unit<E>(self) -> Result<Self::Value, E> {
            Ok(false)
        }

        fn visit_none<E>(self) -> Result<Self::Value, E> {
            Ok(false)
        }

        fn visit_some<D2>(self, deserializer: D2) -> Result<Self::Value, D2::Error>
        where
            D2: serde::Deserializer<'de>,
        {
            deserializer.deserialize_any(self)
        }

        fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
        where
            A: serde::de::SeqAccess<'de>,
        {
            while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
            Ok(false)
        }

        fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
        where
            A: serde::de::MapAccess<'de>,
        {
            while map
                .next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?
                .is_some()
            {}
            Ok(false)
        }
    }
    deserializer.deserialize_any(Visitor)
}

pub(crate) fn validate_skill_name(name: &str, warnings: &mut Vec<String>) {
    let char_count = name.chars().count();
    if char_count > MAX_NAME_LENGTH {
        warnings.push(format!(
            "name exceeds {MAX_NAME_LENGTH} characters ({char_count})"
        ));
    }
    if name.is_empty()
        || !name
            .chars()
            .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '-')
    {
        warnings.push(
            "name contains invalid characters (must be lowercase a-z, 0-9, hyphens only)"
                .to_string(),
        );
    }
    if name.starts_with('-') || name.ends_with('-') {
        warnings.push("name must not start or end with a hyphen".to_string());
    }
    if name.contains("--") {
        warnings.push("name must not contain consecutive hyphens".to_string());
    }
}

fn is_yaml_non_string_scalar(value: &str) -> bool {
    let Some(&first) = value.as_bytes().first() else {
        return true;
    };
    matches!(first, b'0'..=b'9' | b'+' | b'-' | b'.' | b'~')
        || value.eq_ignore_ascii_case("true")
        || value.eq_ignore_ascii_case("false")
        || value.eq_ignore_ascii_case("null")
        || value.eq_ignore_ascii_case("yes")
        || value.eq_ignore_ascii_case("no")
        || value.eq_ignore_ascii_case("on")
        || value.eq_ignore_ascii_case("off")
}

fn is_safe_plain_yaml_scalar(value: &str) -> bool {
    let Some(&first) = value.as_bytes().first() else {
        return false;
    };
    if matches!(
        first,
        b'"' | b'\''
            | b'|'
            | b'>'
            | b'['
            | b']'
            | b'{'
            | b'}'
            | b'&'
            | b'*'
            | b'!'
            | b'%'
            | b'@'
            | b'`'
            | b'?'
            | b'-'
            | b':'
            | b'#'
            | b','
    ) {
        return false;
    }
    !value.ends_with(':') && !value.contains(": ") && !value.contains(" #") && !value.contains('\t')
}

/// Fast-path parser for plain single-line YAML skill frontmatter.
///
/// Returns `None` on any non-trivial YAML syntax (quotes, escapes, block scalars,
/// indentation, comments, flow collections, duplicate keys, or non-string scalar
/// literals for `name`/`description`) so callers fall back to `serde_yaml` with
/// identical semantics.
pub(crate) fn try_parse_simple_frontmatter(yaml: &str) -> Option<RawFrontmatter> {
    let mut parsed = RawFrontmatter::default();
    let mut seen_keys = [""; 8];
    let mut seen_count = 0usize;

    for line in yaml.split('\n') {
        if line.trim().is_empty() {
            continue;
        }
        if line.starts_with([' ', '\t', '#']) {
            return None;
        }
        let (key, rest) = line.split_once(':')?;
        if key.is_empty()
            || !key
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return None;
        }
        if seen_keys[..seen_count].contains(&key) || seen_count >= seen_keys.len() {
            return None;
        }
        seen_keys[seen_count] = key;
        seen_count += 1;

        let rest = rest.strip_prefix(' ')?;
        let value = rest.trim();
        if !is_safe_plain_yaml_scalar(value) {
            return None;
        }

        match key {
            "name" => {
                if is_yaml_non_string_scalar(value) {
                    return None;
                }
                parsed.name = Some(value.to_string());
            }
            "description" => {
                if is_yaml_non_string_scalar(value) {
                    return None;
                }
                parsed.description = Some(value.to_string());
            }
            "disable-model-invocation" => match value {
                "true" => parsed.disable_model_invocation = true,
                "false" => parsed.disable_model_invocation = false,
                _ => return None,
            },
            _ => {}
        }
    }

    Some(parsed)
}

/// Reads only the frontmatter prefix of `path` using a stack buffer (usually a single `read()`
/// syscall with zero intermediate heap allocation), falling back to a full read only when YAML
/// frontmatter opens with `---` and does not close within `FRONTMATTER_PREFIX_BYTES`.
pub(crate) fn load_skill_metadata_with_stamp(
    path: &Path,
    declared: bool,
    capture_stamp: bool,
) -> (ParsedSkillDocument, Option<SkillFileStamp>) {
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(error) => {
            return (
                ParsedSkillDocument {
                    skill: None,
                    warnings: vec![error.to_string()],
                },
                None,
            );
        }
    };

    let stamp = capture_stamp
        .then(|| {
            file.metadata()
                .ok()
                .map(|meta| SkillFileStamp::from_metadata(&meta))
        })
        .flatten();

    let mut stack_buf = [0u8; FRONTMATTER_PREFIX_BYTES + 3];
    let mut len = 0usize;
    let mut closed_end: Option<usize> = None;

    // Fast path: most SKILL.md files fit or close frontmatter within the very first read() call.
    loop {
        match file.read(&mut stack_buf[len..FRONTMATTER_PREFIX_BYTES]) {
            Ok(0) => break,
            Ok(n) => {
                len += n;
                if let Some(end) = fast_frontmatter_closed_end(&stack_buf[..len]) {
                    closed_end = Some(end);
                    break;
                }
                if len >= FRONTMATTER_PREFIX_BYTES {
                    break;
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => {
                return (
                    ParsedSkillDocument {
                        skill: None,
                        warnings: vec![error.to_string()],
                    },
                    stamp,
                );
            }
        }
    }

    if let Some(end) = closed_end {
        match std::str::from_utf8(&stack_buf[..end]) {
            Ok(prefix) => return (parse_skill_metadata_only(path, prefix, declared), stamp),
            Err(err) => {
                return (
                    ParsedSkillDocument {
                        skill: None,
                        warnings: vec![err.to_string()],
                    },
                    stamp,
                );
            }
        }
    }

    let hit_cap = len == FRONTMATTER_PREFIX_BYTES;
    if hit_cap {
        // Complete any trailing multi-byte UTF-8 sequence split at the 4 KiB boundary.
        for _ in 0..3 {
            if std::str::from_utf8(&stack_buf[..len]).is_ok() {
                break;
            }
            match file.read(&mut stack_buf[len..len + 1]) {
                Ok(0) => break,
                Ok(n) => len += n,
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(error) => {
                    return (
                        ParsedSkillDocument {
                            skill: None,
                            warnings: vec![error.to_string()],
                        },
                        stamp,
                    );
                }
            }
        }
    }

    let prefix_str = match std::str::from_utf8(&stack_buf[..len]) {
        Ok(text) => text,
        Err(err) => {
            if !hit_cap {
                return (
                    ParsedSkillDocument {
                        skill: None,
                        warnings: vec![err.to_string()],
                    },
                    stamp,
                );
            }
            let valid_up_to = err.valid_up_to();
            match std::str::from_utf8(&stack_buf[..valid_up_to]) {
                Ok(text) => text,
                Err(e) => {
                    return (
                        ParsedSkillDocument {
                            skill: None,
                            warnings: vec![e.to_string()],
                        },
                        stamp,
                    );
                }
            }
        }
    };

    let stripped = prefix_str.strip_prefix('\u{feff}').unwrap_or(prefix_str);
    let opens_frontmatter = stripped.starts_with("---\n") || stripped.starts_with("---\r\n");
    if !opens_frontmatter || !hit_cap {
        return (parse_skill_metadata_only(path, prefix_str, declared), stamp);
    }

    let after_open = stripped
        .strip_prefix("---\r\n")
        .or_else(|| stripped.strip_prefix("---\n"))
        .unwrap_or("");
    if let Some(close_end) = find_frontmatter_closing_end(after_open) {
        let bom_len = prefix_str.len() - stripped.len();
        let open_len = stripped.len() - after_open.len();
        let end = bom_len + open_len + close_end;
        return (
            parse_skill_metadata_only(path, &prefix_str[..end], declared),
            stamp,
        );
    }

    // Rare case: YAML frontmatter itself exceeds 4 KiB; read the remainder into an owned buffer.
    let mut full = Vec::with_capacity(len * 2);
    full.extend_from_slice(&stack_buf[..len]);
    if let Err(error) = file.read_to_end(&mut full) {
        return (
            ParsedSkillDocument {
                skill: None,
                warnings: vec![error.to_string()],
            },
            stamp,
        );
    }
    match String::from_utf8(full) {
        Ok(text) => (parse_skill_metadata_only(path, &text, declared), stamp),
        Err(err) => (
            ParsedSkillDocument {
                skill: None,
                warnings: vec![err.to_string()],
            },
            stamp,
        ),
    }
}

/// Checks whether raw bytes begin with YAML frontmatter (`---\n` / `---\r\n`, with optional UTF-8
/// BOM) and contain a complete closing `---` delimiter line, returning the byte end offset.
fn fast_frontmatter_closed_end(bytes: &[u8]) -> Option<usize> {
    let bom_len = if bytes.starts_with(&[0xEF, 0xBB, 0xBF]) {
        3
    } else {
        0
    };
    let rest = &bytes[bom_len..];
    let open_len = if rest.starts_with(b"---\n") {
        4
    } else if rest.starts_with(b"---\r\n") {
        5
    } else {
        return None;
    };
    let after_open = &rest[open_len..];
    let mut offset = 0usize;
    while offset < after_open.len() {
        let line_len = memchr_newline(&after_open[offset..])?;
        let line = &after_open[offset..offset + line_len];
        let mut end = line.len();
        if end > 0 && line[end - 1] == b'\n' {
            end -= 1;
        }
        if end > 0 && line[end - 1] == b'\r' {
            end -= 1;
        }
        while end > 0 && matches!(line[end - 1], b' ' | b'\t') {
            end -= 1;
        }
        if &line[..end] == b"---" {
            return Some(bom_len + open_len + offset + line_len);
        }
        offset += line_len;
    }
    None
}

#[inline]
fn memchr_newline(bytes: &[u8]) -> Option<usize> {
    bytes.iter().position(|&b| b == b'\n').map(|pos| pos + 1)
}

fn find_frontmatter_closing_end(after_open: &str) -> Option<usize> {
    let mut offset = 0usize;
    for line in after_open.split_inclusive('\n') {
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed == "---" || trimmed.trim_end_matches([' ', '\t']) == "---" {
            return Some(offset + line.len());
        }
        offset += line.len();
    }
    None
}

/// Loads ONLY frontmatter metadata for catalog discovery (`SkillInfo.content` remains empty so
/// large `SKILL.md` bodies are never read or retained until explicitly invoked/viewed).
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn load_skill_metadata(path: &Path, declared: bool) -> ParsedSkillDocument {
    load_skill_metadata_with_stamp(path, declared, false).0
}

/// Loads and strips the YAML frontmatter of `path` on demand, returning the trimmed Markdown body.
pub(crate) fn load_skill_body(path: &Path) -> Result<String, std::io::Error> {
    let content = std::fs::read_to_string(path)?;
    Ok(extract_skill_body(&content))
}

pub(crate) fn extract_skill_body(content: &str) -> String {
    if !content.as_bytes().contains(&b'\r') {
        let stripped = content.strip_prefix('\u{feff}').unwrap_or(content);
        if let Some(after_open) = stripped.strip_prefix("---\n")
            && let Some(relative_end) = find_frontmatter_closing_end(after_open)
        {
            return after_open[relative_end..].trim().to_string();
        }
    }
    match parse_frontmatter::<FrontmatterRoot>(content) {
        Ok(doc) if doc.status != FrontmatterStatus::Unterminated => doc.body,
        _ => content.trim().to_string(),
    }
}

fn parse_skill_metadata_only(path: &Path, prefix: &str, declared: bool) -> ParsedSkillDocument {
    if !prefix.as_bytes().contains(&b'\r') {
        let stripped = prefix.strip_prefix('\u{feff}').unwrap_or(prefix);
        if let Some(after_open) = stripped.strip_prefix("---\n")
            && let Some(relative_end) = after_open.find("\n---")
        {
            let yaml = &after_open[..relative_end];
            if let Some(frontmatter) = try_parse_simple_frontmatter(yaml) {
                return finalize_parsed_skill(path, frontmatter, String::new(), declared);
            }
        }
    }

    let document = match parse_frontmatter::<FrontmatterRoot>(prefix) {
        Ok(document) if document.status != FrontmatterStatus::Unterminated => document,
        Ok(_) if !declared => {
            return ParsedSkillDocument {
                skill: None,
                warnings: Vec::new(),
            };
        }
        Ok(_) => {
            return ParsedSkillDocument {
                skill: None,
                warnings: vec!["unterminated frontmatter".to_string()],
            };
        }
        Err(_) if !declared => {
            return ParsedSkillDocument {
                skill: None,
                warnings: Vec::new(),
            };
        }
        Err(error) => {
            return ParsedSkillDocument {
                skill: None,
                warnings: vec![error.to_string()],
            };
        }
    };
    let frontmatter = match document.frontmatter {
        Some(FrontmatterRoot::Mapping(mapping)) => mapping,
        _ => RawFrontmatter::default(),
    };
    finalize_parsed_skill(path, frontmatter, String::new(), declared)
}

pub(crate) fn parse_skill_document(
    path: &Path,
    content: &str,
    declared: bool,
) -> ParsedSkillDocument {
    parse_skill_document_inner(path, content, declared)
}

#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn parse_skill_document_owned(
    path: &Path,
    content: String,
    declared: bool,
) -> ParsedSkillDocument {
    if !content.as_bytes().contains(&b'\r') {
        let stripped = content.strip_prefix('\u{feff}').unwrap_or(&content);
        let bom_len = content.len() - stripped.len();
        if let Some(after_open) = stripped.strip_prefix("---\n")
            && let Some(relative_end) = after_open.find("\n---")
        {
            let yaml = &after_open[..relative_end];
            if let Some(frontmatter) = try_parse_simple_frontmatter(yaml) {
                let body_raw_start = bom_len + 4 + relative_end + 4;
                let trimmed = content[body_raw_start..].trim();
                let body_start = trimmed.as_ptr() as usize - content.as_ptr() as usize;
                let body_len = trimmed.len();
                let mut owned = content;
                let body = if body_len == 0 {
                    String::new()
                } else if body_len * 2 >= owned.capacity() {
                    owned.truncate(body_start + body_len);
                    owned.drain(..body_start);
                    owned
                } else {
                    owned[body_start..body_start + body_len].to_string()
                };
                return finalize_parsed_skill(path, frontmatter, body, declared);
            }
        }
    }
    parse_skill_document_inner(path, &content, declared)
}

fn parse_skill_document_inner(path: &Path, content: &str, declared: bool) -> ParsedSkillDocument {
    if !content.as_bytes().contains(&b'\r') {
        let stripped = content.strip_prefix('\u{feff}').unwrap_or(content);
        if let Some(after_open) = stripped.strip_prefix("---\n")
            && let Some(relative_end) = after_open.find("\n---")
        {
            let yaml = &after_open[..relative_end];
            if let Some(frontmatter) = try_parse_simple_frontmatter(yaml) {
                let body = after_open[relative_end + 4..].trim().to_string();
                return finalize_parsed_skill(path, frontmatter, body, declared);
            }
        }
    }

    let document = match parse_frontmatter::<FrontmatterRoot>(content) {
        Ok(document) if document.status != FrontmatterStatus::Unterminated => document,
        Ok(_) if !declared => {
            return ParsedSkillDocument {
                skill: None,
                warnings: Vec::new(),
            };
        }
        Ok(_) => {
            return ParsedSkillDocument {
                skill: None,
                warnings: vec!["unterminated frontmatter".to_string()],
            };
        }
        Err(_) if !declared => {
            return ParsedSkillDocument {
                skill: None,
                warnings: Vec::new(),
            };
        }
        Err(error) => {
            return ParsedSkillDocument {
                skill: None,
                warnings: vec![error.to_string()],
            };
        }
    };
    let frontmatter = match document.frontmatter {
        Some(FrontmatterRoot::Mapping(mapping)) => mapping,
        _ => RawFrontmatter::default(),
    };
    finalize_parsed_skill(path, frontmatter, document.body, declared)
}

fn finalize_parsed_skill(
    path: &Path,
    frontmatter: RawFrontmatter,
    body: String,
    declared: bool,
) -> ParsedSkillDocument {
    let description = frontmatter
        .description
        .filter(|value| !value.trim().is_empty());
    if !declared && description.is_none() {
        return ParsedSkillDocument {
            skill: None,
            warnings: Vec::new(),
        };
    }

    let mut warnings = Vec::new();
    match &description {
        None => warnings.push("description is required".to_string()),
        Some(value) => {
            let char_count = value.chars().count();
            if char_count > MAX_DESCRIPTION_LENGTH {
                warnings.push(format!(
                    "description exceeds {MAX_DESCRIPTION_LENGTH} characters ({char_count})"
                ));
            }
        }
    }

    let parent_name = path
        .parent()
        .and_then(Path::file_name)
        .and_then(|value| value.to_str())
        .unwrap_or("skill");
    let name = frontmatter
        .name
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| parent_name.to_string());
    validate_skill_name(&name, &mut warnings);

    let Some(description) = description else {
        return ParsedSkillDocument {
            skill: None,
            warnings,
        };
    };

    ParsedSkillDocument {
        skill: Some(
            SkillInfo::from_file(name, description, normalize_lexical(&absolute(path)), body)
                .with_disable_model_invocation(frontmatter.disable_model_invocation),
        ),
        warnings,
    }
}
