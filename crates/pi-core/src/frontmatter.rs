//! Pi-compatible YAML frontmatter extraction and decoding without `serde_yaml`.

use std::borrow::Cow;
use std::fmt;

use serde::de::{
    self, DeserializeOwned, DeserializeSeed, IntoDeserializer, MapAccess, SeqAccess, Visitor,
};
use serde_json::{Map, Number, Value};

/// How a Markdown document's opening frontmatter was recognized.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrontmatterStatus {
    /// The normalized document does not begin with `---`.
    Absent,
    /// The document begins with `---` but has no closing delimiter.
    Unterminated,
    /// Both delimiters were found and `frontmatter` contains the header.
    Present,
}

/// A normalized Markdown document with an optional decoded YAML header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrontmatterDocument<T> {
    pub status: FrontmatterStatus,
    pub frontmatter: Option<T>,
    pub body: String,
}

/// Error returned when a YAML frontmatter block contains invalid syntax or fails deserialization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrontmatterError {
    message: String,
}

impl FrontmatterError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for FrontmatterError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for FrontmatterError {}

fn split_frontmatter_cow(content: &str) -> (FrontmatterStatus, Option<Cow<'_, str>>, Cow<'_, str>) {
    let content = content.strip_prefix('\u{feff}').unwrap_or(content);
    let normalized: Cow<'_, str> = if content.as_bytes().contains(&b'\r') {
        Cow::Owned(content.replace("\r\n", "\n").replace('\r', "\n"))
    } else {
        Cow::Borrowed(content)
    };
    if !normalized.starts_with("---") {
        return (FrontmatterStatus::Absent, None, normalized);
    }
    let after_open = &normalized[3..];
    if !after_open.is_empty() && !after_open.starts_with('\n') {
        return (FrontmatterStatus::Absent, None, normalized);
    }
    let Some(relative_end) = find_closing_delimiter(after_open) else {
        return (FrontmatterStatus::Unterminated, None, normalized);
    };
    let end = 3 + relative_end;
    let yaml_start = 4.min(end);
    let after_close_start = end + 4;
    match normalized {
        Cow::Borrowed(text) => (
            FrontmatterStatus::Present,
            Some(Cow::Borrowed(&text[yaml_start..end])),
            Cow::Borrowed(text[after_close_start..].trim()),
        ),
        Cow::Owned(text) => {
            let yaml = text[yaml_start..end].to_string();
            let body = text[after_close_start..].trim().to_string();
            (
                FrontmatterStatus::Present,
                Some(Cow::Owned(yaml)),
                Cow::Owned(body),
            )
        }
    }
}

fn find_closing_delimiter(after_open: &str) -> Option<usize> {
    let mut search_from = 0;
    while let Some(pos) = after_open[search_from..].find("\n---") {
        let candidate = search_from + pos;
        let rest = &after_open[candidate + 4..];
        if rest.is_empty()
            || rest.starts_with('\n')
            || rest
                .split_once('\n')
                .map_or(rest, |(line, _)| line)
                .trim()
                .is_empty()
        {
            return Some(candidate);
        }
        search_from = candidate + 4;
    }
    None
}

/// Splits Pi-style YAML frontmatter without interpreting its fields.
pub fn split_frontmatter(content: &str) -> FrontmatterDocument<String> {
    let (status, frontmatter, body) = split_frontmatter_cow(content);
    FrontmatterDocument {
        status,
        frontmatter: frontmatter.map(Cow::into_owned),
        body: body.into_owned(),
    }
}

/// Splits frontmatter and deserializes a present YAML header into `T`.
///
/// Empty, null (`~`), and comment-only headers decode as an empty mapping.
/// Missing or unterminated headers return `None`.
pub fn parse_frontmatter<T>(content: &str) -> Result<FrontmatterDocument<T>, FrontmatterError>
where
    T: DeserializeOwned,
{
    let (status, yaml, body) = split_frontmatter_cow(content);
    let frontmatter = yaml
        .map(|yaml| {
            let parsed_value = parse_yaml_document(&yaml)?;
            let effective = match parsed_value {
                Value::Null => Value::Object(Map::new()),
                other => other,
            };
            deserialize_with_field_path::<T>(effective)
        })
        .transpose()?;
    Ok(FrontmatterDocument {
        status,
        frontmatter,
        body: body.into_owned(),
    })
}

fn deserialize_with_field_path<T: DeserializeOwned>(value: Value) -> Result<T, FrontmatterError> {
    T::deserialize(PathTrackingValue(value)).map_err(|err| FrontmatterError::new(err.to_string()))
}

struct PathTrackingValue(Value);

struct PathSeqAccess {
    iter: std::iter::Enumerate<std::vec::IntoIter<Value>>,
}

impl<'de> SeqAccess<'de> for PathSeqAccess {
    type Error = serde_json::Error;

    fn next_element_seed<S>(&mut self, seed: S) -> Result<Option<S::Value>, Self::Error>
    where
        S: DeserializeSeed<'de>,
    {
        match self.iter.next() {
            Some((idx, item)) => seed
                .deserialize(PathTrackingValue(item))
                .map(Some)
                .map_err(|err| de::Error::custom(format!("[{idx}]: {err}"))),
            None => Ok(None),
        }
    }
}

struct PathMapAccess {
    iter: serde_json::map::IntoIter,
    pending: Option<(String, Value)>,
}

impl<'de> MapAccess<'de> for PathMapAccess {
    type Error = serde_json::Error;

    fn next_key_seed<K>(&mut self, seed: K) -> Result<Option<K::Value>, Self::Error>
    where
        K: DeserializeSeed<'de>,
    {
        match self.iter.next() {
            Some((key, value)) => {
                let parsed_key = seed.deserialize(key.as_str().into_deserializer())?;
                self.pending = Some((key, value));
                Ok(Some(parsed_key))
            }
            None => Ok(None),
        }
    }

    fn next_value_seed<V>(&mut self, seed: V) -> Result<V::Value, Self::Error>
    where
        V: DeserializeSeed<'de>,
    {
        let (key, value) = self
            .pending
            .take()
            .expect("next_value_seed called after next_key_seed");
        seed.deserialize(PathTrackingValue(value))
            .map_err(|err| de::Error::custom(format!("{key}: {err}")))
    }
}

macro_rules! forward_to_value {
    ($($method:ident ( $($arg:ident : $ty:ty),* ) ;)*) => {
        $(
            fn $method<V>(self $(, $arg: $ty)*, visitor: V) -> Result<V::Value, Self::Error>
            where
                V: Visitor<'de>,
            {
                match self.0 {
                    Value::Array(items) => visitor.visit_seq(PathSeqAccess {
                        iter: items.into_iter().enumerate(),
                    }),
                    Value::Object(map) => visitor.visit_map(PathMapAccess {
                        iter: map.into_iter(),
                        pending: None,
                    }),
                    other => other.$method($($arg, )* visitor),
                }
            }
        )*
    };
}

impl<'de> serde::Deserializer<'de> for PathTrackingValue {
    type Error = serde_json::Error;

    fn deserialize_any<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        match self.0 {
            Value::Array(items) => visitor.visit_seq(PathSeqAccess {
                iter: items.into_iter().enumerate(),
            }),
            Value::Object(map) => visitor.visit_map(PathMapAccess {
                iter: map.into_iter(),
                pending: None,
            }),
            other => other.deserialize_any(visitor),
        }
    }

    fn deserialize_option<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        match self.0 {
            Value::Null => visitor.visit_none(),
            other => visitor.visit_some(PathTrackingValue(other)),
        }
    }

    fn deserialize_newtype_struct<V>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_enum<V>(
        self,
        name: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        self.0.deserialize_enum(name, variants, visitor)
    }

    forward_to_value! {
        deserialize_bool();
        deserialize_i8();
        deserialize_i16();
        deserialize_i32();
        deserialize_i64();
        deserialize_i128();
        deserialize_u8();
        deserialize_u16();
        deserialize_u32();
        deserialize_u64();
        deserialize_u128();
        deserialize_f32();
        deserialize_f64();
        deserialize_char();
        deserialize_str();
        deserialize_string();
        deserialize_bytes();
        deserialize_byte_buf();
        deserialize_unit();
        deserialize_unit_struct(_name: &'static str);
        deserialize_seq();
        deserialize_tuple(_len: usize);
        deserialize_tuple_struct(_name: &'static str, _len: usize);
        deserialize_map();
        deserialize_struct(_name: &'static str, _fields: &'static [&'static str]);
        deserialize_identifier();
        deserialize_ignored_any();
    }
}

fn parse_yaml_document(yaml: &str) -> Result<Value, FrontmatterError> {
    let lines: Vec<&str> = yaml.split('\n').collect();
    let mut index = 0;
    skip_ignorable_lines(&lines, &mut index)?;
    if index >= lines.len() {
        return Ok(Value::Null);
    }
    let root_indent = line_indent(lines[index])?;
    let value = parse_block_node(&lines, &mut index, root_indent)?;
    skip_ignorable_lines(&lines, &mut index)?;
    if index < lines.len() {
        return Err(FrontmatterError::new(format!(
            "unexpected trailing YAML content at line {}: {:?}",
            index + 1,
            lines[index]
        )));
    }
    Ok(value)
}

fn skip_ignorable_lines(lines: &[&str], index: &mut usize) -> Result<(), FrontmatterError> {
    while *index < lines.len() {
        let line = lines[*index];
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            *index += 1;
        } else {
            let _ = line_indent(line)?;
            break;
        }
    }
    Ok(())
}

fn line_indent(line: &str) -> Result<usize, FrontmatterError> {
    let mut count = 0;
    for byte in line.bytes() {
        match byte {
            b' ' => count += 1,
            b'\t' => {
                return Err(FrontmatterError::new(
                    "tabs are not allowed for YAML block indentation",
                ));
            }
            _ => break,
        }
    }
    Ok(count)
}

fn parse_block_node(
    lines: &[&str],
    index: &mut usize,
    indent: usize,
) -> Result<Value, FrontmatterError> {
    skip_ignorable_lines(lines, index)?;
    if *index >= lines.len() {
        return Ok(Value::Null);
    }
    let line = lines[*index];
    let current_indent = line_indent(line)?;
    if current_indent < indent {
        return Ok(Value::Null);
    }
    let content = &line[current_indent..];
    if is_sequence_item(content) {
        parse_block_sequence(lines, index, current_indent)
    } else if split_mapping_entry(content)?.is_some() {
        parse_block_mapping(lines, index, current_indent)
    } else {
        *index += 1;
        if let Some(block_header) = parse_block_scalar_header(content)? {
            parse_block_scalar(lines, index, current_indent, block_header)
        } else {
            parse_inline_value(content)
        }
    }
}

fn is_sequence_item(content: &str) -> bool {
    content == "-"
        || content.starts_with("- ")
        || content.starts_with("-\t")
        || content
            .strip_prefix('-')
            .is_some_and(|rest| rest.trim_start().starts_with('#'))
}

fn parse_block_sequence(
    lines: &[&str],
    index: &mut usize,
    seq_indent: usize,
) -> Result<Value, FrontmatterError> {
    let mut items = Vec::new();
    while *index < lines.len() {
        skip_ignorable_lines(lines, index)?;
        if *index >= lines.len() {
            break;
        }
        let line = lines[*index];
        let current_indent = line_indent(line)?;
        if current_indent < seq_indent {
            break;
        }
        if current_indent > seq_indent {
            return Err(FrontmatterError::new(format!(
                "unexpected indentation in YAML sequence at line {}",
                *index + 1
            )));
        }
        let content = &line[current_indent..];
        if !is_sequence_item(content) {
            break;
        }
        let after_dash = &content[1..];
        let rest_trimmed = strip_unquoted_comment(after_dash).trim();
        *index += 1;
        if rest_trimmed.is_empty() {
            skip_ignorable_lines(lines, index)?;
            if *index < lines.len() && line_indent(lines[*index])? > seq_indent {
                let child_indent = line_indent(lines[*index])?;
                items.push(parse_block_node(lines, index, child_indent)?);
            } else {
                items.push(Value::Null);
            }
            continue;
        }

        let item_offset = after_dash.len() - after_dash.trim_start_matches(' ').len();
        let item_indent = seq_indent + 1 + item_offset;
        let raw_item = after_dash.trim_start_matches(' ');
        if let Some(block_header) = parse_block_scalar_header(raw_item)? {
            items.push(parse_block_scalar(lines, index, seq_indent, block_header)?);
        } else if let Some((key, val_rest)) = split_mapping_entry(raw_item)? {
            let mut map = Map::new();
            let value = parse_mapping_entry_value(lines, index, item_indent, val_rest)?;
            map.insert(key, value);
            skip_ignorable_lines(lines, index)?;
            if *index < lines.len() && line_indent(lines[*index])? == item_indent {
                parse_block_mapping_into(lines, index, item_indent, &mut map)?;
            }
            items.push(Value::Object(map));
        } else {
            items.push(parse_inline_value(raw_item)?);
        }
    }
    Ok(Value::Array(items))
}

fn parse_block_mapping(
    lines: &[&str],
    index: &mut usize,
    map_indent: usize,
) -> Result<Value, FrontmatterError> {
    let mut map = Map::new();
    parse_block_mapping_into(lines, index, map_indent, &mut map)?;
    Ok(Value::Object(map))
}

fn parse_block_mapping_into(
    lines: &[&str],
    index: &mut usize,
    map_indent: usize,
    map: &mut Map<String, Value>,
) -> Result<(), FrontmatterError> {
    while *index < lines.len() {
        skip_ignorable_lines(lines, index)?;
        if *index >= lines.len() {
            break;
        }
        let line = lines[*index];
        let current_indent = line_indent(line)?;
        if current_indent < map_indent {
            break;
        }
        if current_indent > map_indent {
            return Err(FrontmatterError::new(format!(
                "unexpected indentation in YAML mapping at line {}",
                *index + 1
            )));
        }
        let content = &line[current_indent..];
        let Some((key, val_rest)) = split_mapping_entry(content)? else {
            return Err(FrontmatterError::new(format!(
                "expected YAML mapping entry at line {}: {:?}",
                *index + 1,
                content
            )));
        };
        if map.contains_key(&key) {
            return Err(FrontmatterError::new(format!(
                "duplicate YAML mapping key {:?}",
                key
            )));
        }
        *index += 1;
        let value = parse_mapping_entry_value(lines, index, map_indent, val_rest)?;
        map.insert(key, value);
    }
    Ok(())
}

fn parse_mapping_entry_value(
    lines: &[&str],
    index: &mut usize,
    map_indent: usize,
    val_rest: &str,
) -> Result<Value, FrontmatterError> {
    let trimmed = val_rest.trim_start_matches([' ', '\t']);
    if let Some(block_header) = parse_block_scalar_header(trimmed)? {
        return parse_block_scalar(lines, index, map_indent, block_header);
    }
    let effective = strip_unquoted_comment(trimmed).trim();
    if effective.is_empty() {
        skip_ignorable_lines(lines, index)?;
        if *index >= lines.len() {
            return Ok(Value::Null);
        }
        let next_indent = line_indent(lines[*index])?;
        if next_indent > map_indent {
            return parse_block_node(lines, index, next_indent);
        }
        if next_indent == map_indent && is_sequence_item(&lines[*index][next_indent..]) {
            return parse_block_sequence(lines, index, next_indent);
        }
        return Ok(Value::Null);
    }
    parse_inline_value(trimmed)
}

fn split_mapping_entry(content: &str) -> Result<Option<(String, &str)>, FrontmatterError> {
    let trimmed = content.trim_start();
    if trimmed.starts_with('[') || trimmed.starts_with('{') || is_sequence_item(trimmed) {
        return Ok(None);
    }
    if trimmed.starts_with('"') {
        let (key, rest) = parse_double_quoted_prefix(trimmed)?;
        let rest_trimmed = rest.trim_start_matches([' ', '\t']);
        if let Some(after_colon) = rest_trimmed.strip_prefix(':')
            && (after_colon.is_empty() || after_colon.starts_with([' ', '\t']))
        {
            return Ok(Some((key, after_colon)));
        }
        return Ok(None);
    }
    if trimmed.starts_with('\'') {
        let (key, rest) = parse_single_quoted_prefix(trimmed)?;
        let rest_trimmed = rest.trim_start_matches([' ', '\t']);
        if let Some(after_colon) = rest_trimmed.strip_prefix(':')
            && (after_colon.is_empty() || after_colon.starts_with([' ', '\t']))
        {
            return Ok(Some((key, after_colon)));
        }
        return Ok(None);
    }

    let bytes = trimmed.as_bytes();
    for (idx, &byte) in bytes.iter().enumerate() {
        if byte == b'#' && (idx == 0 || matches!(bytes[idx - 1], b' ' | b'\t')) {
            break;
        }
        if byte == b':' && (idx + 1 == bytes.len() || matches!(bytes[idx + 1], b' ' | b'\t')) {
            let raw_key = trimmed[..idx].trim();
            if raw_key.is_empty() {
                return Err(FrontmatterError::new("empty YAML mapping key"));
            }
            return Ok(Some((raw_key.to_string(), &trimmed[idx + 1..])));
        }
    }
    Ok(None)
}

#[derive(Clone, Copy)]
enum BlockStyle {
    Literal,
    Folded,
}

#[derive(Clone, Copy)]
enum BlockChomp {
    Clip,
    Strip,
    Keep,
}

#[derive(Clone, Copy)]
struct BlockScalarHeader {
    style: BlockStyle,
    chomp: BlockChomp,
    explicit_indent: Option<usize>,
}

fn parse_block_scalar_header(raw: &str) -> Result<Option<BlockScalarHeader>, FrontmatterError> {
    let trimmed = raw.trim_start_matches([' ', '\t']);
    let style = if trimmed.starts_with('|') {
        BlockStyle::Literal
    } else if trimmed.starts_with('>') {
        BlockStyle::Folded
    } else {
        return Ok(None);
    };

    let mut chomp = BlockChomp::Clip;
    let mut explicit_indent = None;
    let rest = &trimmed[1..];
    let mut idx = 0;
    let bytes = rest.as_bytes();
    while idx < bytes.len() {
        match bytes[idx] {
            b'-' if matches!(chomp, BlockChomp::Clip) => {
                chomp = BlockChomp::Strip;
                idx += 1;
            }
            b'+' if matches!(chomp, BlockChomp::Clip) => {
                chomp = BlockChomp::Keep;
                idx += 1;
            }
            b'1'..=b'9' if explicit_indent.is_none() => {
                explicit_indent = Some((bytes[idx] - b'0') as usize);
                idx += 1;
            }
            b' ' | b'\t' => break,
            _ => {
                return Err(FrontmatterError::new(format!(
                    "invalid YAML block scalar header: {trimmed:?}"
                )));
            }
        }
    }
    let tail = rest[idx..].trim_start_matches([' ', '\t']);
    if !tail.is_empty() && !tail.starts_with('#') {
        return Err(FrontmatterError::new(format!(
            "invalid trailing text on YAML block scalar header: {trimmed:?}"
        )));
    }
    Ok(Some(BlockScalarHeader {
        style,
        chomp,
        explicit_indent,
    }))
}

fn parse_block_scalar(
    lines: &[&str],
    index: &mut usize,
    parent_indent: usize,
    header: BlockScalarHeader,
) -> Result<Value, FrontmatterError> {
    let mut raw_lines: Vec<&str> = Vec::new();
    let mut detected_indent = header.explicit_indent.map(|delta| parent_indent + delta);
    let mut max_blank_indent = 0usize;

    while *index < lines.len() {
        let line = lines[*index];
        if line.bytes().all(|b| b == b' ') {
            if let Some(req_indent) = detected_indent {
                if line.len() >= req_indent {
                    raw_lines.push(&line[req_indent..]);
                } else {
                    raw_lines.push("");
                }
            } else {
                max_blank_indent = max_blank_indent.max(line.len());
                raw_lines.push("");
            }
            *index += 1;
            continue;
        }

        let current_indent = line_indent(line)?;
        if let Some(req_indent) = detected_indent {
            if current_indent < req_indent {
                break;
            }
            raw_lines.push(&line[req_indent..]);
            *index += 1;
        } else {
            if current_indent <= parent_indent {
                break;
            }
            if max_blank_indent > current_indent {
                return Err(FrontmatterError::new(
                    "leading blank line in YAML block scalar is over-indented",
                ));
            }
            detected_indent = Some(current_indent);
            raw_lines.push(&line[current_indent..]);
            *index += 1;
        }
    }

    let mut trailing_empty = 0usize;
    while raw_lines.last().is_some_and(|line| line.is_empty()) {
        raw_lines.pop();
        trailing_empty += 1;
    }

    if raw_lines.is_empty() {
        let empty_result = match header.chomp {
            BlockChomp::Keep if trailing_empty > 0 => "\n".repeat(trailing_empty),
            _ => String::new(),
        };
        return Ok(Value::String(empty_result));
    }

    let mut out = match header.style {
        BlockStyle::Literal => raw_lines.join("\n"),
        BlockStyle::Folded => fold_block_lines(&raw_lines),
    };

    match header.chomp {
        BlockChomp::Strip => {}
        BlockChomp::Clip => out.push('\n'),
        BlockChomp::Keep => {
            out.push('\n');
            for _ in 0..trailing_empty {
                out.push('\n');
            }
        }
    }

    Ok(Value::String(out))
}

fn fold_block_lines(lines: &[&str]) -> String {
    let mut out = String::new();
    for (idx, &line) in lines.iter().enumerate() {
        if idx > 0 {
            let prev = lines[idx - 1];
            let prev_more_indented = prev.starts_with([' ', '\t']);
            let curr_more_indented = line.starts_with([' ', '\t']);
            if prev.is_empty() || line.is_empty() || prev_more_indented || curr_more_indented {
                out.push('\n');
            } else {
                out.push(' ');
            }
        }
        out.push_str(line);
    }
    out
}

fn parse_inline_value(raw: &str) -> Result<Value, FrontmatterError> {
    let trimmed = raw.trim_start_matches([' ', '\t']);
    if trimmed.is_empty() || trimmed.starts_with('#') {
        return Ok(Value::Null);
    }
    if trimmed.starts_with('[') || trimmed.starts_with('{') {
        let mut cursor = FlowCursor::new(trimmed);
        let value = cursor.parse_flow_value()?;
        cursor.skip_ws();
        let rest = cursor.remaining();
        if !rest.is_empty() && !rest.starts_with('#') {
            return Err(FrontmatterError::new(format!(
                "unexpected trailing tokens after YAML flow collection: {rest:?}"
            )));
        }
        return Ok(value);
    }
    if trimmed.starts_with('"') {
        let (decoded, rest) = parse_double_quoted_prefix(trimmed)?;
        let rest = rest.trim_start_matches([' ', '\t']);
        if !rest.is_empty() && !rest.starts_with('#') {
            return Err(FrontmatterError::new(format!(
                "unexpected trailing tokens after double-quoted YAML string: {rest:?}"
            )));
        }
        return Ok(Value::String(decoded));
    }
    if trimmed.starts_with('\'') {
        let (decoded, rest) = parse_single_quoted_prefix(trimmed)?;
        let rest = rest.trim_start_matches([' ', '\t']);
        if !rest.is_empty() && !rest.starts_with('#') {
            return Err(FrontmatterError::new(format!(
                "unexpected trailing tokens after single-quoted YAML string: {rest:?}"
            )));
        }
        return Ok(Value::String(decoded));
    }
    let without_comment = strip_unquoted_comment(trimmed).trim();
    parse_plain_scalar(without_comment)
}

fn strip_unquoted_comment(input: &str) -> &str {
    let bytes = input.as_bytes();
    for (idx, &byte) in bytes.iter().enumerate() {
        if byte == b'#' && (idx == 0 || matches!(bytes[idx - 1], b' ' | b'\t')) {
            return &input[..idx];
        }
    }
    input
}

fn parse_plain_scalar(scalar: &str) -> Result<Value, FrontmatterError> {
    if scalar.is_empty() || scalar == "~" || scalar.eq_ignore_ascii_case("null") {
        return Ok(Value::Null);
    }
    if matches!(scalar.as_bytes().first(), Some(b'@' | b'`')) {
        return Err(FrontmatterError::new(format!(
            "reserved YAML indicator in unquoted scalar: {scalar:?}"
        )));
    }
    if scalar.eq_ignore_ascii_case("true") {
        return Ok(Value::Bool(true));
    }
    if scalar.eq_ignore_ascii_case("false") {
        return Ok(Value::Bool(false));
    }
    if let Some(number) = try_parse_yaml_number(scalar) {
        return Ok(Value::Number(number));
    }
    Ok(Value::String(scalar.to_string()))
}

fn try_parse_yaml_number(scalar: &str) -> Option<Number> {
    if let Some(hex) = scalar
        .strip_prefix("0x")
        .or_else(|| scalar.strip_prefix("0X"))
        && !hex.is_empty()
        && let Ok(parsed) = u64::from_str_radix(hex, 16)
    {
        return Some(Number::from(parsed));
    }
    if let Some(oct) = scalar
        .strip_prefix("0o")
        .or_else(|| scalar.strip_prefix("0O"))
        && !oct.is_empty()
        && let Ok(parsed) = u64::from_str_radix(oct, 8)
    {
        return Some(Number::from(parsed));
    }
    let digits_check = scalar.strip_prefix(['+', '-']).unwrap_or(scalar);
    if !digits_check.is_empty() && digits_check.bytes().all(|b| b.is_ascii_digit()) {
        if let Ok(signed) = scalar.parse::<i64>() {
            return Some(Number::from(signed));
        }
        if let Ok(unsigned) = scalar.parse::<u64>() {
            return Some(Number::from(unsigned));
        }
    }
    if (scalar.contains('.') || scalar.contains(['e', 'E']))
        && digits_check.bytes().any(|b| b.is_ascii_digit())
        && let Ok(float) = scalar.parse::<f64>()
        && float.is_finite()
    {
        return Number::from_f64(float);
    }
    None
}

fn parse_double_quoted_prefix(input: &str) -> Result<(String, &str), FrontmatterError> {
    let after_open = input
        .strip_prefix('"')
        .ok_or_else(|| FrontmatterError::new("expected opening double quote"))?;
    let mut out = String::with_capacity(after_open.len());
    let mut chars = after_open.char_indices();
    while let Some((idx, ch)) = chars.next() {
        match ch {
            '"' => return Ok((out, &after_open[idx + 1..])),
            '\\' => {
                let Some((_, esc)) = chars.next() else {
                    return Err(FrontmatterError::new(
                        "unterminated escape sequence in double-quoted YAML string",
                    ));
                };
                match esc {
                    'n' => out.push('\n'),
                    'r' => out.push('\r'),
                    't' => out.push('\t'),
                    '0' => out.push('\0'),
                    'a' => out.push('\x07'),
                    'b' => out.push('\x08'),
                    'e' => out.push('\x1b'),
                    'f' => out.push('\x0c'),
                    'v' => out.push('\x0b'),
                    '\\' => out.push('\\'),
                    '"' => out.push('"'),
                    '/' => out.push('/'),
                    ' ' => out.push(' '),
                    'x' => out.push(take_hex_char(&mut chars, 2)?),
                    'u' => out.push(take_hex_char(&mut chars, 4)?),
                    'U' => out.push(take_hex_char(&mut chars, 8)?),
                    other => {
                        return Err(FrontmatterError::new(format!(
                            "invalid YAML escape sequence \\{other}"
                        )));
                    }
                }
            }
            other => out.push(other),
        }
    }
    Err(FrontmatterError::new(
        "unterminated double-quoted YAML string",
    ))
}

fn take_hex_char(
    chars: &mut std::str::CharIndices<'_>,
    digits: usize,
) -> Result<char, FrontmatterError> {
    let mut hex = String::with_capacity(digits);
    for _ in 0..digits {
        let Some((_, ch)) = chars.next() else {
            return Err(FrontmatterError::new("incomplete Unicode escape in YAML"));
        };
        hex.push(ch);
    }
    let code = u32::from_str_radix(&hex, 16)
        .map_err(|_| FrontmatterError::new(format!("invalid hex escape \\u{hex}")))?;
    char::from_u32(code).ok_or_else(|| FrontmatterError::new("invalid Unicode scalar value"))
}

fn parse_single_quoted_prefix(input: &str) -> Result<(String, &str), FrontmatterError> {
    let after_open = input
        .strip_prefix('\'')
        .ok_or_else(|| FrontmatterError::new("expected opening single quote"))?;
    let mut out = String::with_capacity(after_open.len());
    let mut chars = after_open.char_indices().peekable();
    while let Some((idx, ch)) = chars.next() {
        if ch == '\'' {
            if chars.peek().is_some_and(|&(_, next)| next == '\'') {
                let _ = chars.next();
                out.push('\'');
            } else {
                return Ok((out, &after_open[idx + 1..]));
            }
        } else {
            out.push(ch);
        }
    }
    Err(FrontmatterError::new(
        "unterminated single-quoted YAML string",
    ))
}

struct FlowCursor<'a> {
    src: &'a str,
}

impl<'a> FlowCursor<'a> {
    fn new(src: &'a str) -> Self {
        Self { src }
    }

    fn remaining(&self) -> &'a str {
        self.src
    }

    fn skip_ws(&mut self) {
        self.src = self.src.trim_start_matches([' ', '\t']);
    }

    fn parse_flow_value(&mut self) -> Result<Value, FrontmatterError> {
        self.skip_ws();
        let Some(&first) = self.src.as_bytes().first() else {
            return Err(FrontmatterError::new(
                "unexpected end of input in YAML flow collection",
            ));
        };
        match first {
            b'[' => self.parse_flow_seq(),
            b'{' => self.parse_flow_map(),
            b'"' => {
                let (decoded, rest) = parse_double_quoted_prefix(self.src)?;
                self.src = rest;
                Ok(Value::String(decoded))
            }
            b'\'' => {
                let (decoded, rest) = parse_single_quoted_prefix(self.src)?;
                self.src = rest;
                Ok(Value::String(decoded))
            }
            b',' | b']' | b'}' => Err(FrontmatterError::new(format!(
                "unexpected delimiter '{}' in YAML flow collection",
                first as char
            ))),
            _ => {
                let end = self.src.find([',', ']', '}']).unwrap_or(self.src.len());
                let token = strip_unquoted_comment(&self.src[..end]).trim();
                self.src = &self.src[end..];
                parse_plain_scalar(token)
            }
        }
    }

    fn parse_flow_seq(&mut self) -> Result<Value, FrontmatterError> {
        self.src = &self.src[1..];
        let mut items = Vec::new();
        loop {
            self.skip_ws();
            if let Some(rest) = self.src.strip_prefix(']') {
                self.src = rest;
                return Ok(Value::Array(items));
            }
            if self.src.is_empty() || self.src.starts_with('#') {
                return Err(FrontmatterError::new("unterminated YAML flow sequence `[`"));
            }
            items.push(self.parse_flow_value()?);
            self.skip_ws();
            if let Some(rest) = self.src.strip_prefix(',') {
                self.src = rest;
                continue;
            }
            if let Some(rest) = self.src.strip_prefix(']') {
                self.src = rest;
                return Ok(Value::Array(items));
            }
            return Err(FrontmatterError::new(format!(
                "expected `,` or `]` in YAML flow sequence, found {:?}",
                self.src
            )));
        }
    }

    fn parse_flow_map(&mut self) -> Result<Value, FrontmatterError> {
        self.src = &self.src[1..];
        let mut map = Map::new();
        loop {
            self.skip_ws();
            if let Some(rest) = self.src.strip_prefix('}') {
                self.src = rest;
                return Ok(Value::Object(map));
            }
            if self.src.is_empty() || self.src.starts_with('#') {
                return Err(FrontmatterError::new("unterminated YAML flow mapping `{`"));
            }
            let key = self.parse_flow_key()?;
            if map.contains_key(&key) {
                return Err(FrontmatterError::new(format!(
                    "duplicate YAML flow mapping key {key:?}"
                )));
            }
            self.skip_ws();
            let value = self.parse_flow_value()?;
            map.insert(key, value);
            self.skip_ws();
            if let Some(rest) = self.src.strip_prefix(',') {
                self.src = rest;
                continue;
            }
            if let Some(rest) = self.src.strip_prefix('}') {
                self.src = rest;
                return Ok(Value::Object(map));
            }
            return Err(FrontmatterError::new(format!(
                "expected `,` or `}}` in YAML flow mapping, found {:?}",
                self.src
            )));
        }
    }

    fn parse_flow_key(&mut self) -> Result<String, FrontmatterError> {
        self.skip_ws();
        let key = if self.src.starts_with('"') {
            let (decoded, rest) = parse_double_quoted_prefix(self.src)?;
            self.src = rest;
            decoded
        } else if self.src.starts_with('\'') {
            let (decoded, rest) = parse_single_quoted_prefix(self.src)?;
            self.src = rest;
            decoded
        } else {
            let Some(colon_pos) = self.src.find(':') else {
                return Err(FrontmatterError::new(
                    "expected `:` after key in YAML flow mapping",
                ));
            };
            let raw = self.src[..colon_pos].trim();
            if raw.is_empty() || raw.contains([',', '{', '}', '[', ']']) {
                return Err(FrontmatterError::new(format!(
                    "invalid key in YAML flow mapping: {raw:?}"
                )));
            }
            self.src = &self.src[colon_pos..];
            raw.to_string()
        };
        self.skip_ws();
        self.src = self
            .src
            .strip_prefix(':')
            .ok_or_else(|| FrontmatterError::new("expected `:` after flow mapping key"))?;
        Ok(key)
    }
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;

    use serde::Deserialize;

    use super::*;

    #[derive(Debug, Deserialize, PartialEq, Eq)]
    struct Header {
        name: Option<String>,
        description: Option<String>,
    }

    #[test]
    fn parses_bom_crlf_multiline_yaml_and_trims_the_body() {
        let document = parse_frontmatter::<Header>(
            "\u{feff}---\r\nname: demo\r\ndescription: |\r\n  line one\r\n  line two\r\n---\r\n\r\nBody\r\n",
        )
        .unwrap();
        assert_eq!(document.status, FrontmatterStatus::Present);
        assert_eq!(
            document.frontmatter,
            Some(Header {
                name: Some("demo".into()),
                description: Some("line one\nline two\n".into()),
            })
        );
        assert_eq!(document.body, "Body");
    }

    #[test]
    fn absent_and_unterminated_headers_remain_document_content() {
        let absent = split_frontmatter("\u{feff}Body\r\ntext");
        assert_eq!(absent.status, FrontmatterStatus::Absent);
        assert_eq!(absent.frontmatter, None);
        assert_eq!(absent.body, "Body\ntext");

        let unterminated = split_frontmatter("---\r\nname: demo\r\nBody");
        assert_eq!(unterminated.status, FrontmatterStatus::Unterminated);
        assert_eq!(unterminated.frontmatter, None);
        assert_eq!(unterminated.body, "---\nname: demo\nBody");
    }

    #[test]
    fn empty_headers_decode_as_empty_mappings_and_invalid_yaml_fails() {
        let empty = parse_frontmatter::<Header>("---\n# comment\n---\nBody").unwrap();
        assert_eq!(
            empty.frontmatter,
            Some(Header {
                name: None,
                description: None,
            })
        );
        assert!(parse_frontmatter::<Header>("---\nname: [\n---\nBody").is_err());
        assert!(parse_frontmatter::<Header>("---\nname: a\nname: b\n---\nBody").is_err());

        #[derive(Debug, Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct DepthHeader {
            #[allow(dead_code)]
            max_subagent_depth: Option<usize>,
        }
        let depth_err =
            parse_frontmatter::<DepthHeader>("---\nmaxSubagentDepth: -1\n---\nBody").unwrap_err();
        assert!(
            depth_err.to_string().contains("maxSubagentDepth"),
            "expected field path in error, got: {depth_err}"
        );
    }

    #[test]
    fn lf_fast_path_cr_only_and_nested_sequences_preserve_behavior() {
        let lf = "\u{feff}---\nname: fast\ndescription: |\n  alpha\n---\n\n  Body\n";
        let (status, yaml, body) = split_frontmatter_cow(lf);
        assert_eq!(status, FrontmatterStatus::Present);
        assert!(matches!(yaml, Some(Cow::Borrowed(_))));
        assert!(matches!(body, Cow::Borrowed(_)));
        let parsed = parse_frontmatter::<Header>(lf).unwrap();
        assert_eq!(
            parsed.frontmatter,
            Some(Header {
                name: Some("fast".into()),
                description: Some("alpha\n".into()),
            })
        );
        assert_eq!(parsed.body, "Body");

        let cr_only = "---\rname: cr\r---\r\n  CR Body\r";
        let parsed_cr = parse_frontmatter::<Header>(cr_only).unwrap();
        assert_eq!(
            parsed_cr.frontmatter,
            Some(Header {
                name: Some("cr".into()),
                description: None,
            })
        );
        assert_eq!(parsed_cr.body, "CR Body");

        let explicit_null = "---\n~\n---\nBody";
        let parsed_null = parse_frontmatter::<Header>(explicit_null).unwrap();
        assert_eq!(
            parsed_null.frontmatter,
            Some(Header {
                name: None,
                description: None,
            })
        );
    }
}
