//! Coding-domain session metadata keys and legacy tree-entry helpers.

use pi::session::{HistoryError, SessionHeader};

pub const CODING_PARENT_SESSION_METADATA_KEY: &str = "pi.coding-agent.parentSession";
pub const CODING_LEGACY_METADATA_PREFIX: &str = "pi.coding-agent.legacy";
pub const CODING_LEGACY_SESSION_INFO_TYPE: &str = "pi.coding-agent.legacy.session_info";
pub const CODING_LEGACY_LABEL_TYPE: &str = "pi.coding-agent.legacy.label";

pub fn get_coding_parent_session(header: &SessionHeader) -> Result<Option<String>, HistoryError> {
    let Some(raw) = header.metadata_field(CODING_PARENT_SESSION_METADATA_KEY)? else {
        return Ok(None);
    };
    serde_json::from_str::<Option<String>>(raw.get()).map_err(|err| {
        HistoryError::InvalidPayload(format!(
            "invalid `{CODING_PARENT_SESSION_METADATA_KEY}` session metadata: {err}"
        ))
    })
}

pub fn set_coding_parent_session(
    header: &mut SessionHeader,
    parent_path: Option<&str>,
) -> Result<(), HistoryError> {
    header.set_metadata_value(CODING_PARENT_SESSION_METADATA_KEY, parent_path.as_ref())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coding_parent_session_metadata_round_trips_and_clears() {
        let mut header = SessionHeader::new("sess-1");
        assert_eq!(get_coding_parent_session(&header).unwrap(), None);

        set_coding_parent_session(&mut header, Some("/tmp/project/parent.jsonl")).unwrap();
        assert_eq!(
            get_coding_parent_session(&header).unwrap().as_deref(),
            Some("/tmp/project/parent.jsonl")
        );

        set_coding_parent_session(&mut header, None).unwrap();
        assert_eq!(get_coding_parent_session(&header).unwrap(), None);
    }
}
