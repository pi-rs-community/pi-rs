# pi-session-jsonl

Optional local `.jsonl` session storage adapter built on [`pi-session-core`](../pi-session-core/README.md).

This crate owns all filesystem-specific Pi v4 JSONL persistence, executing all blocking file I/O in async trait methods on `tokio::task::spawn_blocking`:

- **`JsonlJournal` & `SyncPolicy`**: deferred-materialization local `.jsonl` implementation of `pi_session_core::SessionJournal` with `same-file` identity verification, torn-tail repair, and configurable durability (`SyncPolicy::Strict` defaults to `sync_data` on every append; `SyncPolicy::Boundary` writes `CommitDurability::Buffered` records to the OS page cache and flushes via `sync_data` at `CommitDurability::Durable` boundaries and explicit `sync()`).
- **`JsonlSessionRepo`**: bucketed local directory catalog implementing async `pi_session_core::SessionRepository` (`list`, `find_by_id`, `create`, `open`, `read_document`, `fork`, `create_child`, `open_child`, `validate_child_locator`, `import`, `normalize_locator`, `delete`), plus `ExactSessionIdResolution` and `NewSessionTarget` allocation helpers. Exact-ID lookup checks canonical `_<id>.jsonl` / `<id>.jsonl` filenames first (verifying `header.id == id`) before falling back to parallel header scanning for renamed files.
- **Read-Only & Direct File Helpers**: `read_jsonl`, `read_jsonl_transcript`, `jsonl_metadata` (`JsonlSessionMetadata`), `create_jsonl_journal`, `create_jsonl_journal_with_sync_policy`, `open_jsonl_journal`, `open_jsonl_journal_with_sync_policy`, `stage_jsonl_fork`, `comparable_path`, `isolated_session_directory`, and `isolated_session_path`.
- **Atomic Import Staging**: async `stage_session_import` returning `pi_session_core::StagedJournal` (with zero `as_any` downcasting), preserving `same-file` handle identity validation and rollback cleanup that removes only the file created by that stage.

Generic SDK embedders that do not want local `.jsonl` files should depend on `pi` / `pi-session` / `pi-session-core` directly rather than this crate.
