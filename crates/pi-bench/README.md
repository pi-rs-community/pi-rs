# pi-bench

`pi-bench` contains reproducible performance workloads for the public seams owned by the
`pi-rs` runtime. It is an outer, test-only crate and is not a dependency of the product.

P0 covers:

- assistant stream assembly with dense text and mixed thinking/tool-call events;
- Pi v4 JSONL reopen, active-branch reconstruction, and provider projection at three sizes;
- incremental session commits after 64 through 16,384 existing entries, using an ephemeral
  `SessionStore` (zero external journal I/O) to isolate validation and in-memory apply cost from
  filesystem sync latency, plus independently owned document snapshots, warm shared snapshots, and
  shared-view refreshes after mutation at the same sizes as read-path controls;
- successful factory-backed generation reload and failed-reload retention.

`session_stream` measures the complete Agent-to-Session event bridge with 64, 1,024 and 4,096
history messages and 16 or 256 streamed deltas. Fixtures are prepared before timing; each run
includes the same prompt, persistence and settlement overhead. Compare the extra delta cost at
each history size to detect per-chunk history copying. The isolated `stream_assembly` workload
does not exercise this bridge.

`session_io` covers durable 1/4/16-entry batches with first and retained writers, long and short
forks, newest-50 branch queries, 4/16-item queue clears, fresh session allocation and explicit ID
lookup. It also separates a restored session's first prompt, its next turn (`Strict` and `Boundary`
sync policies), open plus first prompt with four native `turn_end` hooks, and 8-way parallel tool
turns (`ToolReplay::Safe` under `Strict` vs `Boundary`, plus side-effecting `ToolReplay::Never`
under `Strict`). Configuration is already persisted in those fixtures, so
the first prompt includes acquiring write access. File creation, seeding and verification happen
outside the timer, and only one fixture remains alive at a time. Verification reopens persisted
results; queue checks restore a fresh runtime. Outer record timestamps are fixed while timed writes
use the real clock. Every `Strict` durable batch retains its `sync_data` guarantee; `Boundary`
workloads flush `sync_data` at `Assistant`, side-effecting `ToolStarted`/`ToolResult` (batched once
per concurrent wave), and `OperationFinished` boundaries while writing intermediate records
(`OperationStarted`, `User`, `StepAttempt`, dynamic `System`, and `ToolReplay::Safe` records)
directly into the OS page cache.
Run with `cargo bench -p pi-bench --bench session_io`; avoid concurrent builds during measurements.
New allocations are pure path/ID construction, and explicit lookup still reads headers. Their
performance results must be interpreted separately.

`plugin_context` runs 0, 1, 4 and 16 native or JavaScript context hooks over 64 and 4,096
mixed user/assistant messages with 512-byte bodies. Its JS dispatcher measures the real Rust
adapter and outbound JSON encoding, then returns an empty batch result; Node execution, input
cloning, parsing and NAPI crossing are excluded. Reports include encoded bytes and host calls per
operation. The initial owned input clone is included equally in every case. Run with
`cargo bench -p pi-bench --bench plugin_context`; correctness and ordering are separately covered
by the context-hook, boundary and Node/NAPI regressions.

The large session-resume case also reports its replay, settled-session recovery scan, indexed
branch/context reads, document snapshot, document-based branch/context construction, and
provider-projection phases separately. A mixed large case interleaves message entries with
operation lifecycle records instead of measuring an entry-only journal. A generic typed-decode
control shows the cost of the compatibility fallback beside the message-specialized replay path.

`skills_discovery` covers `SkillCatalog::load` over 64 and 400 nested `SKILL.md` files (3 KiB
bodies) and `SkillsPlugin::before_agent_start` system-prompt catalog assembly. `include_defaults`
is disabled so host `$HOME` skill directories do not affect results.

`tool_search_io` benchmarks `GrepTool` (literal miss and regex match with `.gitignore` filtering)
and `FindTool` (`**/*.rs` match and miss) across 1,000 tracked files and 100 ignored files.

`coding_startup` lives in `domains/coding` (`cargo bench -p pi-coding --bench coding_startup`)
and measures `Pi::builder` + `create_session` + `shutdown` for an empty project,
a 12-entry `auth.json`, 400 configured skills, and 1,000 existing project session files (with
`offline = true` and `discover_extensions = false` to avoid network or host-extension variance).

`apps/pi-cli` also provides a terminal-layer suite (`tui_perf`) using `pi-bench` and `TestBackend`
to measure `discover_session_choices` catalog scanning, streaming delta transcript layout and
drawing in Dark/Light palettes, cached frame draws, and `latest_context_usage` estimation:

```sh
cargo bench -p pi-cli --bench tui_perf
```

Run every `pi-bench` suite with Cargo's release benchmark profile:

```sh
cargo bench -p pi-bench
```

Run one suite or shorten a local smoke run:

```sh
PI_BENCH_WARMUP=1 PI_BENCH_SAMPLES=3 cargo bench -p pi-bench --bench session_resume
```

Reports use the `pi.bench.v1` JSON schema and are printed to stdout. Set
`PI_BENCH_OUTPUT` to a directory to retain one JSON file per suite:

```sh
PI_BENCH_OUTPUT=/tmp/pi-bench cargo bench -p pi-bench
```

Each report records its Git revision and dirty state, Rust version, target, profile, workload
parameters, fixture identity, and min/mean/p50/p95/p99/max nanoseconds. Compare results only when
the environment and fixture hashes match. These suites do not use real providers or network I/O,
and their results are not release claims by themselves.

## Session streaming comparison

Local measurement on 2026-10-24 used aarch64 macOS, Rust 1.98.0, the release profile,
3 warmup iterations and 12 samples per case. The baseline was commit `f12552b` with the same
new benchmark copied into its source archive; the comparison used the Agent/Session convergence
changes. Fixture hashes, parameters, target, toolchain and sampling settings matched in all six
cases. Values below are p50 milliseconds for the complete timed Session operation.

| Historical messages | Deltas | Before | After |
| ---: | ---: | ---: | ---: |
| 64 | 16 | 23.99 | 24.67 |
| 64 | 256 | 26.93 | 27.90 |
| 1,024 | 16 | 31.91 | 23.09 |
| 1,024 | 256 | 35.98 | 24.78 |
| 4,096 | 16 | 30.02 | 28.97 |
| 4,096 | 256 | 90.62 | 28.53 |

The workload includes journal synchronization, so small differences include filesystem noise.
The large-history/high-delta case exposes the removed per-chunk copying; the low-delta case
does not show an improvement at every size. The Agent and Session shared-snapshot regressions
independently verify history pointer sharing across chunks and immutable retained history after
message-end hooks and context changes. No fixed speedup ratio is an acceptance requirement.

## Incremental document refresh comparison

Local measurement on 2026-10-26 compared commit `6f2b170` with incremental shared-document
refresh on an Apple M3 Pro, aarch64 macOS, Rust 1.98.0, release. Both binaries ran twice in
baseline/current/current/baseline order. Each `session_commit` case used 5 warmups and 50 samples;
fixture hashes, parameters and sampling settings matched. The table shows the range of the two
p50 measurements in microseconds for one deferred append followed by a shared-document read.

| Existing entries | Before (µs) | After (µs) |
| ---: | ---: | ---: |
| 64 | 13.959 | 2.625–2.708 |
| 1,024 | 119.250–120.625 | 2.500–2.625 |
| 4,096 | 457.291–459.833 | 2.625 |
| 16,384 | 3,313.458–3,396.375 | 2.750 |

The previous view is released before mutation in this workload. The store can therefore retain
its historical payloads and copy only the new suffix when the next reader requests a document.
Retained strong or weak snapshots require a fresh document; independently owned snapshots and
initial materialization still scale with history. The cache can retain one older document until
its next read or the store is dropped. Deferred appends do not measure filesystem sync latency.

The same alternating comparison ran `session_stream` with 3 warmups and 24 samples. At 4,096
messages and 256 deltas, whole-turn p50s were 31.02/31.42 ms before and 31.84/27.92 ms after.
This does not establish a whole-turn speedup: that workload includes journal synchronization and
does not repeatedly request full documents. The improvement above is specific to document refresh.

## Session I/O comparison

An expanded Session audit on 2026-10-26 compared the implementation-start Session snapshot with
the I/O changes on an Apple M3 Pro, macOS, Rust 1.98.0, release, with warm files and scripted
providers. Both versions used the same surrounding Agent/Plugin code and current Runtime,
including its prepared-input timestamp fix. Two uninstrumented runs per version were bracketed
around a separate instrumented run; measurements ran without concurrent compilation. The values
below are the range of the two p50s in milliseconds, with 3 warmups and 20 samples per case.

| Operation | Before (ms) | After (ms) |
| --- | ---: | ---: |
| Restored 4096-message session, first prompt, 4 native hooks | 26.983–27.222 | 14.902–15.088 |
| Same session, next prompt | 31.567–32.484 | 14.119–14.785 |
| Open session and run first prompt | 30.040–33.119 | 17.231–18.149 |
| Fork a 16384-message branch | 184.712–201.448 | 25.344–27.238 |
| Clear 4 queued inputs | 22.948–25.674 | 1.455–2.888 |
| Resolve an existing ID among 1000 session files | 356.525–583.139 | 80.049–90.906 |
| Read the newest 50 branch entries from 16384 messages | 1.492–1.529 | 0.0062–0.0063 |

The first-prompt fixture already contains configuration, so acquiring the first append handle is
included. The next prompt starts with 4098 messages. Ordinary prompts still perform four writes
and four `sync_data` calls; the instrumented first prompt spent 10.919 ms of its 14.852 ms mean in
those syncs. The 64 KiB fork buffer reduced underlying File writes from 16386 to 101 and reused
validated state without rereading the output. Queue cancellation keeps four ordinary v4 records
while committing them with one write and one sync. Writer reuse applies to Unix.

An additional `Pi::create_project_session` comparison, with optional features disabled and the same
generation assembly, measured 257.917–263.973 ms for the old scan-before-create path versus
0.499–0.501 ms for direct allocation with 1000 historical files. Its fixture verifies the canonical
project directory, seeded ID lookup and resulting session parent; project path normalization must
not silently turn a populated-directory benchmark into an empty-directory benchmark.

The expanded audit covered 274 cases plus focused checks, retaining 29740 accepted primary raw
samples. A single rename regression candidate did not recur in a separate 50-sample alternating
comparison. Filesystem timings varied between runs; the operation counts and durability regressions
provide independent evidence. The permanent `session_io` suite originally retained 23
representative workloads and now covers 27 workloads (adding `Boundary` sync-policy and 8-way
parallel tool cases), with setup and verification outside timing for future comparisons.

## `pi-rs` vs `pi-ts` baseline

Same-machine release measurements on Apple Silicon (`aarch64-macos`) comparing `pi-rs` against
TypeScript Pi (`pi-ts`, `legacy/pi` bundled production build on Node.js) with identical fixtures
and default warmup/sample counts (no concurrent builds during measurement):

### Direct comparison (`pi-ts` baseline vs `pi-rs`)

| Workload | `pi-ts` p50 | `pi-rs` p50 | `pi-rs` p95 | Comparison |
| --- | ---: | ---: | ---: | ---: |
| `session_io` / `branch_newest_50_of_16384` | 583.46 µs | 3.00 µs | 3.75 µs | 194.5× faster |
| `tui_perf` / `tui_latest_context_usage_256_messages` | 2.58 µs | 42 ns | 84 ns | 61.5× faster |
| `tui_perf` / `tui_latest_context_usage_1024_messages` | 2.50 µs | 42 ns | 42 ns | 59.5× faster |
| CLI `--help` cold start | 168.55 ms | 5.90 ms | 6.78 ms | 28.6× faster |
| CLI `--version` cold start | 140.27 ms | 6.62 ms | 8.07 ms | 21.2× faster |
| Peak RSS (`--help`) | 111.9 MiB | 9.9 MiB | — | 11.3× smaller |
| `session_io` / `allocate_new_with_1000_sessions` | 14.71 µs | 1.58 µs | 1.67 µs | 9.3× faster |
| `session_io` / `fork_16384_from_16384` | 91.99 ms | 18.16 ms | 21.73 ms | 5.1× faster |
| `tui_perf` / `tui_discover_sessions_20_project_200_other` | 12.88 ms | 3.41 ms | 4.11 ms | 3.8× faster |
| `skills_discovery` / `discover_skills_400` | 71.00 ms | 21.40 ms | 22.44 ms | 3.3× faster |
| `coding_startup` / `create_session_empty_project` | 4.54 ms | 1.50 ms | 1.76 ms | 3.0× faster |
| `coding_startup` / `create_session_with_400_skills` | 68.95 ms | 27.24 ms | 28.57 ms | 2.5× faster |
| `coding_startup` / `create_session_1000_existing_sessions` | 4.49 ms | 1.80 ms | 2.40 ms | 2.5× faster |
| `skills_discovery` / `discover_skills_64` | 8.78 ms | 3.84 ms | 5.04 ms | 2.3× faster |
| `tool_search_io` / `find_glob_rs_1000_files` | 10.64 ms | 5.38 ms | 6.57 ms | 2.0× faster |
| `coding_startup` / `create_session_with_auth_json` | 3.90 ms | 2.00 ms | 2.72 ms | 2.0× faster |
| `tool_search_io` / `find_glob_miss_1000_files` | 9.86 ms | 5.38 ms | 6.53 ms | 1.8× faster |
| `tui_perf` / `tui_incremental_streaming_markdown_20_blocks` | 181.79 µs | 121.67 µs | 154.88 µs | 1.5× faster |
| `session_resume` / `resume_large` (12,288 entries) | 19.59 ms | 13.21 ms | 14.04 ms | 1.5× faster |
| `session_resume` / `resume_medium` (3,072 entries) | 4.75 ms | 3.73 ms | 4.37 ms | 1.3× faster |
| `skills_discovery` / `before_agent_start_400_skills` | 247.88 µs | 201.38 µs | 223.67 µs | 1.2× faster |
| `session_commit` / `append_after_16384_entries` | 792 ns | 708 ns | 917 ns | 1.1× faster |
| `session_io` / `resolve_known-999_with_1000_sessions` | 49.82 ms | 46.40 ms | 50.81 ms | 1.07× faster |
| `session_io` / `resolve_missing_with_1000_sessions` | 47.90 ms | 44.99 ms | 47.72 ms | 1.06× faster |
| `session_resume` / `resume_small` (192 entries) | 407.38 µs | 407.96 µs | 470.54 µs | 1.00× (parity) |
| `tool_search_io` / `grep_literal_miss_1000_files` | 49.78 ms | 55.21 ms | 70.99 ms | 1.11× slower |
| `tool_search_io` / `grep_regex_matches_1000_files` | 43.16 ms | 49.18 ms | 57.57 ms | 1.14× slower |

Methodology notes:
- `fork_16384_from_16384` in `pi-rs` includes atomic staging, `sync_data`, and rename; `pi-ts`
  writes directly via `writeFileSync` without `fsync`.
- `tool_search_io` in `pi-ts` shells out to external `fd`/`rg` binaries; `pi-rs` runs embedded
  `ignore` and `grep-searcher` in-process with zero external process spawn (`grep` timings on
  1,000 tiny temp files are dominated by macOS APFS `open()`/`read()` latency).
- `tui_incremental_streaming_markdown_20_blocks` in `pi-rs` times full `120×40` Ratatui frame
  layout and draw; `pi-ts` times `Markdown.setText` + `Markdown.render(120)`.
- `coding_startup` measures warm in-process session creation and excludes Node.js cold process
  startup (~140 ms).

### Additional `pi-rs` runtime workloads

| Suite | Case | p50 | p95 | mean |
| --- | --- | ---: | ---: | ---: |
| `stream_assembly` | `text_256x64` / `mixed_256x64` | 9.88 µs / 13.71 µs | 14.54 / 15.04 µs | 11.57 / 13.35 µs |
| `stream_assembly` | `rpc_stream_2000x100` | 3.03 ms | 3.24 ms | 3.05 ms |
| `generation_reload` | `reload_success_16_factories` / `reload_failure` | 4.79 µs / 875 ns | 6.38 µs / 958 ns | 5.03 µs / 890 ns |
| `session_commit` | `shared_snapshot` / `refresh_shared_snapshot` (16k) | 42 ns / 666 ns | 42 ns / 834 ns | 34 ns / 704 ns |
| `session_resume` | `indexed_branch` / `indexed_context` / `projection` (12k) | 75.67 µs / 161.04 µs / 120.67 µs | 79.38 / 191.46 / 121.54 µs | 76.00 / 165.29 / 120.69 µs |
| `session_resume` | `resume_mixed_large` (12k mixed entries) | 10.47 ms | 11.56 ms | 10.47 ms |
| `session_io` | `prompt_4096_hooks_4_next_turn` (`Strict` vs `Boundary`) | 15.98 ms vs 6.10 ms | 17.00 vs 7.98 ms | -61.8% with `Boundary` |
| `session_io` | `parallel_readonly_tools_8` (`Strict` vs `Boundary`) | 46.94 ms vs 10.08 ms | 49.12 vs 14.09 ms | -78.5% with `Boundary` |
| `session_stream` | `stream_256_deltas_after_4096_messages` | 17.00 ms | 24.10 ms | 17.75 ms |
| `plugin_context` | `native_16_hooks_4096_messages` | 16.62 µs | 20.38 µs | 16.89 µs |
| `plugin_context` | `js-encode-only_16_hooks_4096_messages` | 2.05 ms | 2.27 ms | 2.07 ms |
| `coding_startup` | `create_session_online_stub_swr` (hanging remote catalog) | 3.86 ms | 4.41 ms | 3.92 ms |
| `tui_perf` | `tui_streaming_delta_dark_256_pairs` | 151.38 µs | 172.29 µs | 150.79 µs |
| `tui_perf` | `tui_draw_cached_frame_256_pairs` | 108.12 µs | 109.92 µs | 108.24 µs |
| `tui_perf` | `tui_plugin_chrome_tick_256_pairs` | 88.62 µs | 104.83 µs | 90.63 µs |
| `tui_perf` | `tui_tidy_300_turns_open_code_200_lines_fullscreen` / `no_fullscreen` | 659.42 µs / 664.58 µs | 849.33 / 797.00 µs | 668.82 / 682.70 µs |
| Release binary | `target/release/pi` (stripped, 0 dynamic exports) | 50.27 MiB | — | — |
