# pi-session-core

Pure, zero-disk, zero-tokio Pi v4 session state, context projection, recovery reduction, and async storage ports.

`pi-session-core` has no `std::fs`, `same-file`, `tempfile`, or `tokio` dependencies in `[dependencies]`. It owns:

- **Pure Session State & Codec:** `SessionHeader`, `SessionRecord`, `SessionEntry`, `SessionMutation`, `SessionDocument`, `SessionState`, `ValidatedBatch`, `IntoJournalMessage`, `decode_jsonl_bytes`, `decode_jsonl_transcript_bytes`, `encode_mutations_jsonl`, and `encode_session_jsonl`.
  - Mutations follow a pure two-phase contract: `SessionState::validate` (or `prepare_*` builders) validates payloads and state invariants into a `ValidatedBatch` pinned to `base_sequence` (tracking conversation presence via `SessionState::has_conversation` / `ValidatedBatch::contains_conversation`), and `SessionState::apply` infallibly applies that batch after async durable I/O completes.
  - Replay decodes standard messages and common lane lifecycle records (`operation_started`, `operation_finished`, `step_attempt`, `tool_started`, `abort_requested`, `queue_cancelled`) through single-pass zero-`RawValue` fast paths, falling back automatically to the compatibility decoder for unknown fields, alternate JSON key orders, or uncommon record kinds.
- **Projection & Pure Reduction:** branch/context projection, isolated fork provenance, usage ledgers, and pure interrupted-operation recovery reduction (`validate_record_log`, `reduce_lane_state`, `reduce_lane_operation`).
- **Async Storage Ports:**
  - `SessionLocation` (`Ephemeral`, `Memory`, `File`, `Opaque`): typed persistence classification and canonical deduplication key.
  - `CommitDurability` (`Durable`, `Buffered`) and `SessionJournal`: deferred `materialize(&mut self, header, backlog)`, `append(&mut self, batch, durability)`, and `sync(&mut self)` plus `location()`, `is_materialized()`, and `modified_at_ms()`.
  - `LoadedSessionJournal`, `OpenedJournal`, `StagedJournal`, and `StagedPublicationGuard`: loaded/opened journal handles and transactional staged destinations supporting `into_parts()`, `validate_publication()`, `commit()`, and drop-time rollback.
  - `SessionRepository`: async listing, deferred creation, opening, document reading, staged fork/import, isolated child namespaces (`create_child`, `open_child`, `validate_child_locator`), locator normalization, and deletion.
  - `InMemorySessionRepository`: complete zero-disk async reference implementation supporting deferred materialization, reopen, staged fork with rollback, and isolated child sessions.

Hosts can implement `SessionJournal` and `SessionRepository` against SQLite, Postgres, S3, CBOR, or any custom storage without modifying `pi-session`. Local `.jsonl` and SQLite storage adapters live in [`crates/pi-session-store`](../pi-session-store/README.md).
