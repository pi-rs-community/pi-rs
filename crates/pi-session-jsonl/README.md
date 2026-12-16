# pi-session-jsonl

Optional local `.jsonl` session storage adapter built on [`pi-session-store`](../pi-session-store/README.md).

This crate owns all filesystem-specific Pi v4 JSONL persistence, executing all blocking file I/O in async trait methods on `tokio::task::spawn_blocking`:

- **`JsonlJournal`**: deferred-materialization local `.jsonl` implementation of `pi_session_store::SessionJournal` with `same-file` identity verification, torn-tail repair, and `sync_data` durability.
- **`JsonlSessionRepo`**: bucketed local directory catalog implementing async `pi_session_store::SessionRepository` (`list`, `create`, `open`, `read_document`, `fork`, `create_child`, `open_child`, `validate_child_locator`, `import`, `normalize_locator`, `delete`), plus `ExactSessionIdResolution` and `NewSessionTarget` allocation helpers.
- **Read-Only & Direct File Helpers**: `read_jsonl`, `read_jsonl_transcript`, `jsonl_metadata` (`JsonlSessionMetadata`), `create_jsonl_journal`, `open_jsonl_journal`, `stage_jsonl_fork`, `comparable_path`, `isolated_session_directory`, and `isolated_session_path`.
- **Atomic Import Staging**: async `stage_session_import` returning `pi_session_store::StagedJournal` (with zero `as_any` downcasting), preserving `same-file` handle identity validation and rollback cleanup that removes only the file created by that stage.

Generic SDK embedders that do not want local `.jsonl` files should depend on `pi` / `pi-session` / `pi-session-store` directly rather than this crate.
