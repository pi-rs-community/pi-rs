# pi-session-store

Pure, zero-disk, zero-tokio Pi v4 session state, context projection, recovery reduction, and async storage ports.

`pi-session-store` has no `std::fs`, `same-file`, `tempfile`, or `tokio` dependencies in `[dependencies]`. It owns:

- **Pure Session State & Codec:** `SessionHeader`, `SessionRecord`, `SessionEntry`, `SessionMutation`, `SessionDocument`, `SessionState`, `ValidatedBatch`, `decode_jsonl_bytes`, `encode_mutations_jsonl`, and `encode_session_jsonl`.
  - Mutations follow a pure two-phase contract: `SessionState::validate` (or `prepare_*` builders) validates payloads and state invariants into a `ValidatedBatch` pinned to `base_sequence`, and `SessionState::apply` applies that batch after async durable I/O completes.
- **Projection & Pure Reduction:** branch/context projection, isolated fork provenance, usage ledgers, and pure interrupted-operation recovery reduction.
- **Async Storage Ports:**
  - `SessionJournal`: deferred `materialize(&mut self, header, backlog)` and `append(&mut self, batch)` plus `location()` and `modified_at_ms()`.
  - `OpenedJournal` / `StagedJournal`: opened handles and transactional staged destinations with drop-time rollback and optional `validate_publication()` checks.
  - `SessionRepository`: async listing, deferred creation, opening, document reading, staged fork/import, isolated child namespaces, locator normalization, and deletion.
  - `InMemorySessionRepository`: complete zero-disk async reference implementation supporting deferred materialization, reopen, staged fork with rollback, and isolated child sessions.

Hosts can implement `SessionJournal` and `SessionRepository` against SQLite, Postgres, S3, CBOR, or any custom storage without modifying `pi-session`. Local `.jsonl` file storage lives in [`crates/pi-session-jsonl`](../pi-session-jsonl/README.md).
