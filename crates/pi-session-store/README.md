# pi-session-store

Local session persistence adapters implementing `pi_session_core::SessionJournal` and
`pi_session_core::SessionRepository`:

- `jsonl` (default feature): Pi v4 `.jsonl` file storage, lazy materialization, torn-tail repair, and atomic fork/import staging.
- `sqlite`: SQLite-WAL `sessions.db` store with dedicated group-commit writer, WAL read pool, cross-process `session_leases`, and lazy legacy `.jsonl` import.
