//! Session-creation Coding workspace extension (`CreateSessionOptionsWorkspaceExt`).

use std::path::PathBuf;

use pi::session::{CreateSessionOptions, HistoryError};
use pi_workspace::{
    WORKSPACE_METADATA_KEY, WORKSPACE_WIRE_CWD_KEY, WorkspaceSpec, encode_wire_cwd,
    encode_workspace_metadata_value,
};

/// Extension trait attaching Coding workspace & `"cwd"` wire fields onto [`CreateSessionOptions`].
pub trait CreateSessionOptionsWorkspaceExt: Sized {
    /// Records `spec` in durable `"pi-rs.workspace"` metadata and sets the Pi v4 `"cwd"` wire field.
    fn with_workspace(self, spec: &WorkspaceSpec) -> Result<Self, HistoryError>;

    /// Sets the Pi v4 `"cwd"` wire field for a single-root Coding session.
    fn with_cwd(self, cwd: impl Into<PathBuf>) -> Result<Self, HistoryError>;
}

impl CreateSessionOptionsWorkspaceExt for CreateSessionOptions {
    fn with_workspace(mut self, spec: &WorkspaceSpec) -> Result<Self, HistoryError> {
        let encoded_cwd = encode_wire_cwd(spec.cwd())
            .map_err(|error| HistoryError::InvalidPayload(error.to_string()))?;
        self.wire_fields
            .insert(WORKSPACE_WIRE_CWD_KEY.to_string(), encoded_cwd);
        let encoded_meta = encode_workspace_metadata_value(spec)
            .map_err(|error| HistoryError::InvalidPayload(error.to_string()))?;
        self.metadata
            .get_or_insert_with(serde_json::Map::new)
            .insert(WORKSPACE_METADATA_KEY.to_string(), encoded_meta);
        Ok(self)
    }

    fn with_cwd(mut self, cwd: impl Into<PathBuf>) -> Result<Self, HistoryError> {
        let cwd = cwd.into();
        let encoded_cwd = encode_wire_cwd(&cwd)
            .map_err(|error| HistoryError::InvalidPayload(error.to_string()))?;
        self.wire_fields
            .insert(WORKSPACE_WIRE_CWD_KEY.to_string(), encoded_cwd);
        Ok(self)
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use pi::session::CreateSessionOptions;
    use pi_workspace::{WorkspaceRoot, WorkspaceRootId, WorkspaceSpec};

    use super::CreateSessionOptionsWorkspaceExt;

    #[test]
    fn create_session_options_workspace_ext_populates_wire_cwd_and_metadata() {
        let path = Path::new("/work");
        let spec = WorkspaceSpec::new(
            vec![
                WorkspaceRoot::external("primary", "primary", path),
                WorkspaceRoot::external("docs", "docs", path.join("docs")),
            ],
            WorkspaceRootId::new("primary"),
            path,
        )
        .unwrap();
        let options = CreateSessionOptions::ephemeral()
            .with_workspace(&spec)
            .unwrap();
        assert!(options.wire_fields.contains_key("cwd"));
        assert!(
            options
                .metadata
                .as_ref()
                .unwrap()
                .contains_key("pi-rs.workspace")
        );
    }
}
