use std::borrow::Cow;

#[inline]
fn xml_entity(byte: u8) -> Option<&'static str> {
    match byte {
        b'&' => Some("&amp;"),
        b'<' => Some("&lt;"),
        b'>' => Some("&gt;"),
        b'"' => Some("&quot;"),
        b'\'' => Some("&apos;"),
        _ => None,
    }
}

/// Escapes text for XML element content and attribute values in a single pass,
/// returning `Cow::Borrowed` when no XML metacharacters are present.
pub fn escape_xml_cow(value: &str) -> Cow<'_, str> {
    let bytes = value.as_bytes();
    let Some(first) = bytes.iter().position(|&b| xml_entity(b).is_some()) else {
        return Cow::Borrowed(value);
    };
    let mut out = String::with_capacity(value.len() + 16);
    out.push_str(&value[..first]);
    out.push_str(xml_entity(bytes[first]).expect("matched XML metacharacter"));
    let tail_start = first + 1;
    let mut last = tail_start;
    for (offset, &byte) in bytes[tail_start..].iter().enumerate() {
        if let Some(entity) = xml_entity(byte) {
            let idx = tail_start + offset;
            if idx > last {
                out.push_str(&value[last..idx]);
            }
            out.push_str(entity);
            last = idx + 1;
        }
    }
    if last < value.len() {
        out.push_str(&value[last..]);
    }
    Cow::Owned(out)
}

/// Escapes text for XML element content and attribute values in at most one allocation.
pub fn escape_xml(value: &str) -> String {
    escape_xml_cow(value).into_owned()
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;

    use super::{escape_xml, escape_xml_cow};

    #[test]
    fn single_pass_escape_xml_borrows_clean_inputs_and_escapes_all_metacharacters() {
        assert!(matches!(
            escape_xml_cow("plain-utf8-技能-text"),
            Cow::Borrowed("plain-utf8-技能-text")
        ));
        assert_eq!(escape_xml("<&>\"'"), "&lt;&amp;&gt;&quot;&apos;");
        assert_eq!(
            escape_xml("prefix<&>middle\"'suffix"),
            "prefix&lt;&amp;&gt;middle&quot;&apos;suffix"
        );
    }
}
