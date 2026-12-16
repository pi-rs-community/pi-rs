use std::fs;
use std::path::Path;
use std::sync::Arc;

use pi_session_core::{
    AgentMessage, CommitDurability, HistoryError, SessionHeader, SessionRepository, SessionState,
    StagedJournal,
};
use pi_session_jsonl::{JsonlSessionRepo, create_jsonl_journal, read_jsonl, stage_session_import};
use serde_json::{Value, json};

fn custom_message(value: Value) -> AgentMessage {
    AgentMessage::custom(Arc::from(serde_json::value::to_raw_value(&value).unwrap())).unwrap()
}

async fn create_current_session(path: &Path, _cwd: &Path) {
    let state = SessionState::new();
    let (_id, batch) = state
        .prepare_append_message(custom_message(json!({
            "role": "user",
            "content": "native",
            "timestamp": 1,
            "unknownMessage": {"preserve": true}
        })))
        .unwrap();
    create_jsonl_journal(
        path,
        SessionHeader::new("native-session"),
        batch.mutations(),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn staging_api_returns_history_error() {
    let directory = tempfile::tempdir().unwrap();
    let result = stage_session_import(
        &directory.path().join("missing.jsonl"),
        &directory.path().join("destination.jsonl"),
    )
    .await;

    assert_eq!(
        std::any::type_name_of_val(&result),
        std::any::type_name::<Result<StagedJournal, HistoryError>>()
    );
    assert!(result.is_err());
}

#[tokio::test]
async fn staging_rejects_pre_v4_session_files() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("v3.jsonl");
    let destination = directory.path().join("staged.jsonl");
    fs::write(
        &source,
        "{\"type\":\"session\",\"version\":3,\"id\":\"legacy\",\"timestamp\":\"2025-01-01T00:00:00Z\",\"cwd\":\"/tmp\"}\n",
    )
    .unwrap();

    assert!(stage_session_import(&source, &destination).await.is_err());
    assert!(!destination.exists());
}

#[tokio::test]
async fn stages_v4_as_an_exact_validated_copy() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("native.jsonl");
    let destination = directory.path().join("native-copy.jsonl");
    create_current_session(&source, directory.path()).await;
    let original = fs::read(&source).unwrap();

    let staged = stage_session_import(&source, &destination).await.unwrap();

    assert!(staged.is_prevalidated());
    assert_eq!(staged.location().file_path(), Some(destination.as_path()));
    assert_eq!(fs::read(&destination).unwrap(), original);
    assert_eq!(staged.document().unwrap().entries.len(), 1);
    let _opened = staged.commit();
    assert_eq!(fs::read(&destination).unwrap(), original);
    assert_eq!(fs::read(&source).unwrap(), original);
}

#[tokio::test]
async fn v4_stage_preserves_a_missing_final_newline_until_the_first_append() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("native-no-newline.jsonl");
    let destination = directory.path().join("native-no-newline-copy.jsonl");
    create_current_session(&source, directory.path()).await;
    let mut original = fs::read(&source).unwrap();
    assert_eq!(original.pop(), Some(b'\n'));
    fs::write(&source, &original).unwrap();

    let staged = stage_session_import(&source, &destination).await.unwrap();
    assert_eq!(fs::read(&destination).unwrap(), original);
    let (opened, guard) = staged.into_parts();
    assert!(opened.is_prevalidated());
    let (_, mut state, _, mut journal) = opened.into_state_and_journal().unwrap();
    let (_id, batch) = state
        .prepare_append_message(custom_message(json!({
            "role": "user",
            "content": "continued",
            "timestamp": 2
        })))
        .unwrap();
    journal
        .append(batch.mutations(), CommitDurability::Durable)
        .await
        .unwrap();
    state.apply(batch);

    let repaired = fs::read(&destination).unwrap();
    let mut expected_prefix = original.clone();
    expected_prefix.push(b'\n');
    assert!(repaired.starts_with(&expected_prefix));
    assert_eq!(read_jsonl(&destination).unwrap().entries.len(), 2);
    assert_eq!(fs::read(&source).unwrap(), original);
    guard.commit();
}

#[tokio::test]
async fn v4_stage_preserves_a_torn_tail_until_the_first_append() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("native-torn-tail.jsonl");
    let destination = directory.path().join("native-torn-tail-copy.jsonl");
    create_current_session(&source, directory.path()).await;
    let valid_prefix = fs::read(&source).unwrap();
    let mut original = valid_prefix.clone();
    original.extend_from_slice(b"{\"kind\":\"entry\"");
    fs::write(&source, &original).unwrap();

    let staged = stage_session_import(&source, &destination).await.unwrap();
    assert_eq!(fs::read(&destination).unwrap(), original);
    let (opened, guard) = staged.into_parts();
    let (_, mut state, _, mut journal) = opened.into_state_and_journal().unwrap();
    let (_id, batch) = state
        .prepare_append_message(custom_message(json!({
            "role": "user",
            "content": "continued",
            "timestamp": 2
        })))
        .unwrap();
    journal
        .append(batch.mutations(), CommitDurability::Durable)
        .await
        .unwrap();
    state.apply(batch);

    let repaired = fs::read(&destination).unwrap();
    assert!(repaired.starts_with(&valid_prefix));
    for line in repaired
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
    {
        serde_json::from_slice::<Value>(line).unwrap();
    }
    assert_eq!(read_jsonl(&destination).unwrap().entries.len(), 2);
    assert_eq!(fs::read(&source).unwrap(), original);
    guard.commit();
}

#[cfg(unix)]
#[tokio::test]
async fn dangling_destination_is_never_followed_or_removed() {
    use std::os::unix::fs::symlink;

    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source.jsonl");
    let external = directory.path().join("external-owner.jsonl");
    let destination = directory.path().join("destination.jsonl");
    create_current_session(&source, directory.path()).await;
    symlink(&external, &destination).unwrap();

    assert!(stage_session_import(&source, &destination).await.is_err());
    assert!(
        fs::symlink_metadata(&destination)
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert!(!external.exists());
}

#[tokio::test]
async fn stage_uses_destination_permissions_instead_of_readonly_source_permissions() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("readonly-native.jsonl");
    let destination = directory.path().join("writable-stage.jsonl");
    create_current_session(&source, directory.path()).await;
    let mut permissions = fs::metadata(&source).unwrap().permissions();
    permissions.set_readonly(true);
    fs::set_permissions(&source, permissions).unwrap();

    let staged = stage_session_import(&source, &destination).await.unwrap();
    assert!(!fs::metadata(&destination).unwrap().permissions().readonly());
    let (opened, guard) = staged.into_parts();
    let (_, mut state, _, mut journal) = opened.into_state_and_journal().unwrap();
    let (_id, batch) = state
        .prepare_append_message(custom_message(json!({
            "role": "user",
            "content": "continued",
            "timestamp": 2
        })))
        .unwrap();
    journal
        .append(batch.mutations(), CommitDurability::Durable)
        .await
        .unwrap();
    state.apply(batch);
    guard.commit();

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&source, fs::Permissions::from_mode(0o600)).unwrap();
    }
    #[cfg(windows)]
    {
        let mut permissions = fs::metadata(&source).unwrap().permissions();
        permissions.set_readonly(false);
        fs::set_permissions(&source, permissions).unwrap();
    }
}

#[tokio::test]
async fn rollback_does_not_delete_a_replacement_at_the_staged_path() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source.jsonl");
    let destination = directory.path().join("staged.jsonl");
    create_current_session(&source, directory.path()).await;

    let staged = stage_session_import(&source, &destination).await.unwrap();
    fs::remove_file(&destination).unwrap();
    fs::write(&destination, b"external replacement\n").unwrap();
    drop(staged);

    assert_eq!(fs::read(&destination).unwrap(), b"external replacement\n");
}

#[tokio::test]
async fn staged_publication_rejects_path_replacement_and_preserves_the_replacement() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source.jsonl");
    let destination = directory.path().join("staged.jsonl");
    let replacement = b"external replacement\n";
    create_current_session(&source, directory.path()).await;

    let staged = stage_session_import(&source, &destination).await.unwrap();
    fs::remove_file(&destination).unwrap();
    fs::write(&destination, replacement).unwrap();

    assert!(staged.validate_publication().is_err());
    drop(staged);
    assert_eq!(fs::read(&destination).unwrap(), replacement);
}

#[tokio::test]
async fn rollback_retires_the_shared_writer_before_removing_the_stage() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source.jsonl");
    let destination = directory.path().join("staged.jsonl");
    let preserved_inode = directory.path().join("preserved-stage.jsonl");
    create_current_session(&source, directory.path()).await;

    let staged = stage_session_import(&source, &destination).await.unwrap();
    let (opened, guard) = staged.into_parts();
    let (_, mut state, _, mut journal) = opened.into_state_and_journal().unwrap();
    let (_id, first_batch) = state
        .prepare_append_message(custom_message(json!({
            "role": "user",
            "content": "open the shared writer",
            "timestamp": 3
        })))
        .unwrap();
    journal
        .append(first_batch.mutations(), CommitDurability::Durable)
        .await
        .unwrap();
    state.apply(first_batch);
    fs::hard_link(&destination, &preserved_inode).unwrap();

    drop(guard);

    assert!(!destination.exists());
    fs::rename(&preserved_inode, &destination).unwrap();
    let (_id, second_batch) = state
        .prepare_append_message(custom_message(json!({
            "role": "user",
            "content": "must never reopen a rolled-back journal",
            "timestamp": 4
        })))
        .unwrap();
    let error = journal
        .append(second_batch.mutations(), CommitDurability::Durable)
        .await
        .unwrap_err();
    assert!(
        matches!(&error, HistoryError::Io(error) if error.kind() == std::io::ErrorKind::BrokenPipe)
    );
}

#[tokio::test]
async fn failed_or_refused_staging_is_failure_clean() {
    let directory = tempfile::tempdir().unwrap();
    let valid = directory.path().join("valid.jsonl");
    create_current_session(&valid, directory.path()).await;

    let existing = directory.path().join("existing.jsonl");
    fs::write(&existing, b"external owner\n").unwrap();
    assert!(stage_session_import(&valid, &existing).await.is_err());
    assert_eq!(fs::read(&existing).unwrap(), b"external owner\n");

    let malformed = directory.path().join("malformed.jsonl");
    fs::write(
        &malformed,
        b"{\"kind\":\"header\",\"version\":4,\"id\":\"bad\"}\nnot-json\n",
    )
    .unwrap();
    let malformed_destination = directory.path().join("malformed-copy.jsonl");
    assert!(
        stage_session_import(&malformed, &malformed_destination)
            .await
            .is_err()
    );
    assert!(!malformed_destination.exists());
}

#[tokio::test]
async fn jsonl_import_rollback_removes_only_created_file() {
    let directory = tempfile::tempdir().unwrap();
    let repo = JsonlSessionRepo::new(directory.path().join("sessions"));
    let source = directory.path().join("source.jsonl");
    create_current_session(&source, directory.path()).await;
    let source_bytes = fs::read(&source).unwrap();

    // Dropping an uncommitted staged import removes the newly created staged file
    // while leaving the source intact.
    let staged = repo.import(&source.to_string_lossy()).await.unwrap();
    let created_path = staged.location().file_path().unwrap().to_path_buf();
    assert!(created_path.exists());
    assert!(staged.validate_publication().is_ok());
    assert_eq!(repo.list().await.unwrap().len(), 1);
    drop(staged);
    assert!(!created_path.exists());
    assert_eq!(fs::read(&source).unwrap(), source_bytes);
    assert!(repo.list().await.unwrap().is_empty());

    // If an external writer replaces the staged path before drop, rollback must
    // reject publication and preserve the external replacement untouched.
    let replaced_stage = repo.import(&source.to_string_lossy()).await.unwrap();
    let replaced_path = replaced_stage.location().file_path().unwrap().to_path_buf();
    let replacement = b"external owner replacement\n";
    fs::remove_file(&replaced_path).unwrap();
    fs::write(&replaced_path, replacement).unwrap();
    assert!(replaced_stage.validate_publication().is_err());
    drop(replaced_stage);
    assert_eq!(fs::read(&replaced_path).unwrap(), replacement);

    // Committing disarms rollback so the imported file stays on disk.
    let committed_stage = repo.import(&source.to_string_lossy()).await.unwrap();
    let committed_path = committed_stage
        .location()
        .file_path()
        .unwrap()
        .to_path_buf();
    let opened = committed_stage.commit();
    assert!(opened.is_prevalidated());
    assert_eq!(opened.header().id, "native-session");
    drop(opened);
    assert_eq!(fs::read(&committed_path).unwrap(), source_bytes);
}
