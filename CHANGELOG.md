# Changelog

## [2.0.0](https://github.com/pi-rs-community/pi-rs/compare/v1.0.6...v2.0.0) (2027-01-01)


### ⚠ BREAKING CHANGES

* **governance,ci,bench:** modularize architecture docs, enforce zero test retries + pyte + bench budgets, and add parser fuzzing
* **memory,skills,coding:** modularize Wiki and upgraded Hermes memory, extract session-search FTS5, lazy-load skills, and cache generation discovery
* **js-host:** slim packages/pi on NAPI with Rust schemars codegen, async pkg manager, native fast path, and daemon/ACP JS extensions
* **cli,tui,daemon:** unify local and attach TUI on SessionPort, extract daemon-cli, and shrink pi-cli <4.5k LOC
* **tui:** extract pi-markdown and pi-tui-kit, delete dead Tidy presenters, and pack icon table
* **daemon:** unify DaemonRuntime on pi-rpc v2, zero-wake scheduler, WAL pool GC, and channel-kit
* **rpc:** introduce schema-first multiplexed pi-rpc v2 and bounded delta-coalescing output queue
* **session-sqlite:** adopt SQLite-WAL primary session store with durable leases and lazy JSONL import
* **events:** unify session streaming onto cross-generation EventRingBuffer
* **session:** replace 20-lock web and dual state engines with per-session actor and sharded manager
* **engine,sdk:** unify pi-agent on ArcSwap, single ToolScheduler, async telemetry, and SDK 2.0
* **session-core:** drop 2x RawValue message retention and add EntryId(u32) compaction checkpoints
* **providers,mcp:** consolidate 13 provider crates into 4 wire crates, add ProviderAuthFlow, and decouple MCP
* **coding-tools:** consolidate 11 tool micro-crates into pi-coding-tools and decouple from pi-session
* **contracts:** split pi-plugin into zero-bloat pi-contract, pi-provider-core, pi-tui-sdk, and pi-channel-sdk

### Features

* **cli,daemon:** split opt-in pi-daemon binary and ship thin native pi launcher ([0ec5d71](https://github.com/pi-rs-community/pi-rs/commit/0ec5d71f8b4ecb0e180f7b12636c1fd3cfac948c))
* **cli,napi:** add parent-bound --mode jsonrpc-mux and isolate protocol stdout from JS console.log ([545ec32](https://github.com/pi-rs-community/pi-rs/commit/545ec32c46e58a68644a31ab3474b34f6623cdcd))
* **coding:** extract CodingSessionPool with cold getHistory, local session config, and SQLite sidecars ([1b9f296](https://github.com/pi-rs-community/pi-rs/commit/1b9f2969a9369a4d95c69ec1588a24cc570c7772))
* **coding:** share pool WorkspaceGenerationCache and persist mux permission rules ([9cbf92a](https://github.com/pi-rs-community/pi-rs/commit/9cbf92afedf204e21f2b3087c14e1a52f98c66e0))
* **core,cli,tui:** add ttft_ms tracking, daemon-off CLI guards, TUI input improvements, and pi-rs 2.0 plans ([8a32fb7](https://github.com/pi-rs-community/pi-rs/commit/8a32fb74f4af9c5040bb497b6a6f48ac86a748a1))
* **daemon,cli:** add zero-config auto-TLS, LAN Bonjour advertisement, and terminal QR pairing ([ea92a3c](https://github.com/pi-rs-community/pi-rs/commit/ea92a3cd490dd546e22c21655a46925ce40bb2f5))
* **daemon,cli:** enable JsPluginHost by default and unify interactive sessions on SQLite ([28dfbf3](https://github.com/pi-rs-community/pi-rs/commit/28dfbf3a15af61d987044f35ac85d0416417bd87))
* **daemon,rpc:** add unified interactive session pool and Remote Gateway v1 ([bfbf1d8](https://github.com/pi-rs-community/pi-rs/commit/bfbf1d81fbfe8309e6208b594745e746401dab11))
* **daemon,rpc:** expose full SQLite session CRUD, cold-open, fork, and jsPluginHost over daemon.sock ([493d70d](https://github.com/pi-rs-community/pi-rs/commit/493d70d5ec7db35e39aa1efe3709bceac03d5753))
* **daemon:** add JSONL session previews, concurrent TLS accept, and WS teardown hardening ([8b2613c](https://github.com/pi-rs-community/pi-rs/commit/8b2613c3914677c2fbb34bb0233db2bb91c5e010))
* **daemon:** add remote git branch review, deleted-file diff fix, and isolated sidecar sessions ([77ab27c](https://github.com/pi-rs-community/pi-rs/commit/77ab27c1cebd9b10a548a0227f13efebaf8294f9))
* **mux:** add lazy native notify CatalogWatcher with idle-session parking and catalog/changed push ([4ce6c00](https://github.com/pi-rs-community/pi-rs/commit/4ce6c00cedf601a6b5af34fb5c492d5708d925f6))
* **mux:** add sessionless commands/list, config/read, and permission rules RPCs ([f454972](https://github.com/pi-rs-community/pi-rs/commit/f454972d40af9d990b53fe2cbef77476896ff4b6))
* **plugins:** replace Rust-ABI cdylib boundary with Stable C-ABI v1 (pi-plugin-abi) ([4e568bd](https://github.com/pi-rs-community/pi-rs/commit/4e568bdce67c1256ca89e03f59d4c16437ca6c10))
* **rpc,coding:** add shared CodingMuxDispatcher, 15s/2s/0s SQLite lease auto-park, and schema codegen ([99e66f1](https://github.com/pi-rs-community/pi-rs/commit/99e66f15856b866f3f017af6edffe2c29a24eb8a))
* **rpc,daemon:** add get_session_inspect RPC command and remote WS forwarding ([4e19e95](https://github.com/pi-rs-community/pi-rs/commit/4e19e95e28ceaff853195598328cb1cb9325e106))
* **rpc:** introduce schema-first multiplexed pi-rpc v2 and bounded delta-coalescing output queue ([a1e9565](https://github.com/pi-rs-community/pi-rs/commit/a1e9565fd12a4e36cf925ec5c90788686f8ee4f5))
* **rpc:** introduce unified JSON-RPC 2.0 control plane protocol and codegen ([d37e173](https://github.com/pi-rs-community/pi-rs/commit/d37e1737e0e344654fef09d0d3ef1d3e46a5e37a))
* **rpc:** support sticky per-turn overrides on turn/prompt with daemon scope guard ([6423c69](https://github.com/pi-rs-community/pi-rs/commit/6423c6997920306b6041b39c2815724dc691aae6))
* **session-sqlite:** adopt SQLite-WAL primary session store with durable leases and lazy JSONL import ([907bca2](https://github.com/pi-rs-community/pi-rs/commit/907bca27a36f71dd8353bb710344b1917c79b6c5))
* **session,rpc,cli:** add suspend/pause and continue_suspended/continue_stopped turn controls ([f448c94](https://github.com/pi-rs-community/pi-rs/commit/f448c94c81763cc548825fb7e30c374bae6fedb3))
* **session:** project durable runs across RPC and TUI ([de2f808](https://github.com/pi-rs-community/pi-rs/commit/de2f8081119f141f8c19e5f80591b8127e24dc7b))


### Bug Fixes

* **agent,permissions,telemetry:** enforce post-hook permission gate and zero-alloc disabled spans ([756fe33](https://github.com/pi-rs-community/pi-rs/commit/756fe336f4a22e6d3846d3bc8a6b842982046127))
* **cli,daemon,session:** fix exit codes, flag tables, api-key handoff, schedule recovery, compaction lane state, and error surfacing ([350b836](https://github.com/pi-rs-community/pi-rs/commit/350b83615096170f0301bd57e5d461619d6406d3))
* **cli,napi,daemon:** scrub PI_API_KEY_OVERRIDE in native launcher/Node host and redact all catalog env vars ([235e1f7](https://github.com/pi-rs-community/pi-rs/commit/235e1f795955ced8d59614c708351bf0b3b9fd9c))
* **cli:** avoid slurping stdin when standalone --jsonrpc flag is used ([cc4ad65](https://github.com/pi-rs-community/pi-rs/commit/cc4ad65ef8e582704c303e099f10cd180a0b4b03))
* **codemode,hashline:** release worker permits during async tool waits, cache catalog, and lock file edits ([32e5c11](https://github.com/pi-rs-community/pi-rs/commit/32e5c11a77b6bd0fc564e7deb70e840dbc8bbb74))
* **core,mcp,skills,codemode:** confine tilde expansion and guard deep Value drop/serialization ([e2d6a0c](https://github.com/pi-rs-community/pi-rs/commit/e2d6a0c278d0ee507089ccacc2d3c39c7a68c108))
* **core,session:** guard StackSafeValue error drop, SQLite pending lease release, and progress backpressure ([634ef26](https://github.com/pi-rs-community/pi-rs/commit/634ef26d7dfaf2328a8155cd66b21f70def442d6))
* **core,tidy:** use char-boundary-safe HTTP prefix checks and user_home_dir in Tidy icons ([dc61d77](https://github.com/pi-rs-community/pi-rs/commit/dc61d7715d1392b7872a2d0b22a73cd244fc45ae))
* **core:** allow arbitrary-depth serde_stacker JSON parsing and sweep remaining recursion sites ([f3bbfc8](https://github.com/pi-rs-community/pi-rs/commit/f3bbfc815611f4bb63e4a293d04353a613d62ca7))
* **core:** guard unbounded JSON parsing with serde_stacker depth cap and add cross-platform home helper ([5e2d6ef](https://github.com/pi-rs-community/pi-rs/commit/5e2d6ef4460870f98c8ca3f762ecf4d6e27f7243))
* **daemon,coding:** harden remote gateway limits, enforce WS permissionMode scope, and pre-filter allowed_roots ([54b0edb](https://github.com/pi-rs-community/pi-rs/commit/54b0edbb5a55dda87b8c413f1545b1ec0170b479))
* **daemon,coding:** push daemon.sock profile filter pre-limit and partition taken-over live sessions ([a912f52](https://github.com/pi-rs-community/pi-rs/commit/a912f52d442a234f51c0adfa48bd2d2c193ec602))
* **daemon,rpc:** close RpcRaw RCE bypass, enforce allowed_roots containment, and bound file reads ([7a88458](https://github.com/pi-rs-community/pi-rs/commit/7a884584fe461502ef523be38d091c7801438a56))
* **daemon,tui,pi:** unify bare IPC session/list 12-field schema, harden ui-frame guards, and flush git branch on settle ([e0dd8d1](https://github.com/pi-rs-community/pi-rs/commit/e0dd8d1bc018fdb82313e32128882246b1da5352))
* **daemon:** bound untracked git diff read and preserve live sidecar on failed promote ([a724d5a](https://github.com/pi-rs-community/pi-rs/commit/a724d5a8706a85651431305e5cb89d5f849257c2))
* **daemon:** enforce pre-activation allowed_roots checks and pin canonical session/export paths ([3baaf52](https://github.com/pi-rs-community/pi-rs/commit/3baaf52a7b6b97025d493b9e065bf78a80422c79))
* **daemon:** enforce ws approval scopes, transactional rules, DST quiet hours, and unnamed timer workspaces ([3c4cd08](https://github.com/pi-rs-community/pi-rs/commit/3c4cd0879853ca58b72490d3aebbbce0511149d3))
* **daemon:** optimize SQLite list/search, propagate DB errors, strip jsonl fork parentSession, and await graceful shutdown ([5aca9ef](https://github.com/pi-rs-community/pi-rs/commit/5aca9ef4c0caa4c49eeb4e2d104b0c42b5c55689))
* **daemon:** retain SessionManager for interactive sessions and close displaced background sessions ([4531587](https://github.com/pi-rs-community/pi-rs/commit/45315875ec87d9a7abc52c3de83c006a4143b29d))
* **memory:** release advisory flock explicitly on lock guard drop ([d346e0b](https://github.com/pi-rs-community/pi-rs/commit/d346e0b11d8b4e0389355c7e8f264524fd536b90))
* **mux,cli:** enforce remote sidecar/search confinement and harden park, live history, shutdown, and npm discovery ([f01fae8](https://github.com/pi-rs-community/pi-rs/commit/f01fae8c6968215cd3c674055144b9f9d4e9252d))
* **mux,rpc:** enforce trust on live persisted rules, prevent watcher echo, include parkedSessionIds, and roll back failed prompt overrides ([3cd4c30](https://github.com/pi-rs-community/pi-rs/commit/3cd4c3087c6791719ae6162c7389dd62b4a079a2))
* **mux,rpc:** preserve partial stdout writes across EAGAIN on Node nonblocking pipes ([82cdf2a](https://github.com/pi-rs-community/pi-rs/commit/82cdf2a4afb0f63382cd3c2b629502a05e6c2fbf))
* **mux:** diff watcher directory sets to avoid redundant FSEvents stream restarts ([e5647f9](https://github.com/pi-rs-community/pi-rs/commit/e5647f938fb7773fbbbd80134f4ac31ac02b01e4))
* **mux:** prevent non-existent command roots from watching agent_dir as commands ([ce79040](https://github.com/pi-rs-community/pi-rs/commit/ce79040a5938536db19a904801e946fda78fc76a))
* **permissions:** bridge legacy security profiles, preserve overridden builtin guards, and harden rule aliases and path scopes ([eab1856](https://github.com/pi-rs-community/pi-rs/commit/eab1856028d07fc3ca7595194cf401a5eb8c2230))
* **plugins,channels:** enforce DNS SSRF and Ed25519 lock verification and forward C-ABI permission and channel v5 hooks ([71d0d7f](https://github.com/pi-rs-community/pi-rs/commit/71d0d7f0caff78e474e43ae28c5572ffe3a0dfb8))
* **plugins:** enforce HTTPS on plugin redirects, verify optional Ed25519/SHA-256 pins, and seal FfiFuture::new ([3095deb](https://github.com/pi-rs-community/pi-rs/commit/3095deb740ecbd990c0e29ee719ddaeb4463db62))
* **rpc,acp,tui,coding:** preserve session/open sessionId, sync ACP lifecycle and titles, await clipboard host ops, and confine multi-root workspaces ([95ba026](https://github.com/pi-rs-community/pi-rs/commit/95ba0263af6f75824d6ce852de6e2d667abb3572))
* **rpc,daemon,tui:** address whole-branch review findings (live v2 queue, WS v2 auth, linearizable subscribe, attach parity) ([dd8ef37](https://github.com/pi-rs-community/pi-rs/commit/dd8ef37c8fdb621f63382ead683f5a90653fb5b7))
* **rpc,daemon:** harden JSON-RPC 2.0 pairing roles, concurrent IPC requests, cancel by id, and schema notifications ([7e15450](https://github.com/pi-rs-community/pi-rs/commit/7e1545039c7b0d831a2f3727fc9c4201419e608b))
* **runtime,daemon,acp:** bound long-lived caches, channels, NAPI generations, C-ABI artifacts, and session-scoped temp files ([2678360](https://github.com/pi-rs-community/pi-rs/commit/267836083f6167d4b37d8051afe486d7e7640865))
* **sdk,macros,core:** surface PromptOutcome errors, validate #[pi::tool] args, and unify Usage addition ([e6f60a1](https://github.com/pi-rs-community/pi-rs/commit/e6f60a12c74e330544655bd13b6c4f0c57cb936e))
* **security:** scan full skill documents, default loaders fail-closed, redact credential Debug, and gate !command values ([5587208](https://github.com/pi-rs-community/pi-rs/commit/55872080890b3c63a929e86ace5cda6081d0de71))
* **session-store:** fence SQLite appends by active lease, roll back failed savepoints, and honor durable commits ([39c5b3f](https://github.com/pi-rs-community/pi-rs/commit/39c5b3f3a734a995f14250db074ae6c54cad5736))
* **session,jsonl:** hold ActivityGuard across replacement, skip snapshot clone on tool deltas, and recover writer errors ([aeed073](https://github.com/pi-rs-community/pi-rs/commit/aeed07306880ebc9210d4854e7c578bca50f10dc))
* **session,mux:** isolate sqlite sidecar/subagent storage and cold history checkpoints ([e52738c](https://github.com/pi-rs-community/pi-rs/commit/e52738c3f09479daca7a083392defc730d167485))
* **tranche-0:** preserve concurrent external journal appends, harden remote RBAC/root checks, chain permission gates, and refresh running tool timers ([0dae8ee](https://github.com/pi-rs-community/pi-rs/commit/0dae8ee465fb57c6911ca1a7f9cfbd90337c055c))
* **tranche-1:** address whole-branch review findings across ABI fingerprint, YAML/glob bounds, OAuth transport, shell kill escalation, and scope teardown ([1dbb346](https://github.com/pi-rs-community/pi-rs/commit/1dbb346c217d58fbb1db045d9dde19a03c353f12))
* **tranche-2:** close review findings across ring buffer, shell lexer, SDK stream, and SQLite leases ([8ee33b2](https://github.com/pi-rs-community/pi-rs/commit/8ee33b287a4ec451295b7edb66644b57e463fc00))
* **tranche-4:** resolve FFI waker/unwind/vtable safety, skill symlink/scope, memory scan, session-search, cache & host review findings ([403632d](https://github.com/pi-rs-community/pi-rs/commit/403632d4e59a8d13ff57a9bc8dd37c6d16f61f58))
* **tui,coding:** remove cmd.exe browser shell expansion, support Windows USERPROFILE trust, and fix Tidy clipping ([83bb477](https://github.com/pi-rs-community/pi-rs/commit/83bb477ed2b05b2c9bace6c1731eeea6c5dec912))
* **tui:** align live shell truncation snap on UTF-8 bytes and bound clipboard pipe drain ([d252f52](https://github.com/pi-rs-community/pi-rs/commit/d252f525158ad725a7728b90d36dccedb019c79c))


### Performance Improvements

* **core,session,skills,coding:** single-pass wire decode, unified arena index, and parallel skill discovery with watched-path capture ([c2b89b1](https://github.com/pi-rs-community/pi-rs/commit/c2b89b1c29c52d3d1e0f7126395c4f401a2fd8ce))
* **js-plugin,tui:** eliminate per-token NAPI roundtrips, 100ms OSC startup stall, and O(N^2) tool-delta formatting ([1589f9d](https://github.com/pi-rs-community/pi-rs/commit/1589f9d9857b953b82114a5f41c7c1925bba8a57))
* **session-core:** drop 2x RawValue message retention and add EntryId(u32) compaction checkpoints ([196be75](https://github.com/pi-rs-community/pi-rs/commit/196be75e8605f053392fc32cea24f416636ba669))
* **session-store,rpc,mux:** add SQLite summary columns, user_version migration gate, and non-blocking async lease/reader I/O ([d50be5f](https://github.com/pi-rs-community/pi-rs/commit/d50be5ff695ae54b09de76c3f82926406996088b))
* **tui,daemon,coding:** offload sync disk I/O to spawn_blocking and run TUI clipboard copies with bounded timeouts ([9399734](https://github.com/pi-rs-community/pi-rs/commit/9399734d797070871422eb75fb8d2ff8a810126d))


### Miscellaneous Chores

* **governance,ci,bench:** modularize architecture docs, enforce zero test retries + pyte + bench budgets, and add parser fuzzing ([779b2ef](https://github.com/pi-rs-community/pi-rs/commit/779b2ef3d0681536666fdde5db86ddda845820ca))


### Code Refactoring

* **cli,tui,daemon:** unify local and attach TUI on SessionPort, extract daemon-cli, and shrink pi-cli &lt;4.5k LOC ([1f61818](https://github.com/pi-rs-community/pi-rs/commit/1f61818b45d5f247e61f4e237633aca666e2208f))
* **coding-tools:** consolidate 11 tool micro-crates into pi-coding-tools and decouple from pi-session ([202852d](https://github.com/pi-rs-community/pi-rs/commit/202852d3fa8b6781ac73a44df39745d316052cbc))
* **contracts:** split pi-plugin into zero-bloat pi-contract, pi-provider-core, pi-tui-sdk, and pi-channel-sdk ([c203934](https://github.com/pi-rs-community/pi-rs/commit/c2039345f0ab4121bcb49afd5dc8fa4c7b0a1b25))
* **daemon:** unify DaemonRuntime on pi-rpc v2, zero-wake scheduler, WAL pool GC, and channel-kit ([b95dc23](https://github.com/pi-rs-community/pi-rs/commit/b95dc231b79d3ad38b859cfcced9ea6cff0c74dc))
* **engine,sdk:** unify pi-agent on ArcSwap, single ToolScheduler, async telemetry, and SDK 2.0 ([0f855ec](https://github.com/pi-rs-community/pi-rs/commit/0f855ec516b44b671ae26ca1d5ec793650b822a8))
* **events:** unify session streaming onto cross-generation EventRingBuffer ([60d3e45](https://github.com/pi-rs-community/pi-rs/commit/60d3e451ee911d5b022302f7eee05a925a77f0d8))
* **js-host:** slim packages/pi on NAPI with Rust schemars codegen, async pkg manager, native fast path, and daemon/ACP JS extensions ([c311fc9](https://github.com/pi-rs-community/pi-rs/commit/c311fc93801991e13c140777a05a98468802e2cb))
* **memory,skills,coding:** modularize Wiki and upgraded Hermes memory, extract session-search FTS5, lazy-load skills, and cache generation discovery ([74e2994](https://github.com/pi-rs-community/pi-rs/commit/74e299410bdcbacd47dacf2a09787ec65e7ea79f))
* **providers,mcp:** consolidate 13 provider crates into 4 wire crates, add ProviderAuthFlow, and decouple MCP ([0e80413](https://github.com/pi-rs-community/pi-rs/commit/0e804134a0a0d849d7769865077353bd5a51db8e))
* **session:** replace 20-lock web and dual state engines with per-session actor and sharded manager ([cab23cd](https://github.com/pi-rs-community/pi-rs/commit/cab23cdf35a36683f698df9419651346ce9b488f))
* **tui:** extract pi-markdown and pi-tui-kit, delete dead Tidy presenters, and pack icon table ([6b01131](https://github.com/pi-rs-community/pi-rs/commit/6b01131d5e7e6b43ad11ce7e4c8b2329807edb5c))

## [1.0.6](https://github.com/pi-rs-community/pi-rs/compare/v1.0.5...v1.0.6) (2026-12-21)


### Features

* migrate Codemode to DJS and harden session Stop ([#28](https://github.com/pi-rs-community/pi-rs/issues/28)) ([2fd3d83](https://github.com/pi-rs-community/pi-rs/commit/2fd3d83023ff812e9dab06586b7a4779edd77f8c))

## [1.0.5](https://github.com/pi-rs-community/pi-rs/compare/v1.0.4...v1.0.5) (2026-12-21)


### Features

* **mcp:** support in-memory ephemeral MCP servers via --mcp-server and PI_EPHEMERAL_MCP_SERVERS ([8351704](https://github.com/pi-rs-community/pi-rs/commit/8351704d77972f88271f47826ab70e1dcabcdbc8))
* **permissions:** extract pi-permissions crate and add interactive RPC/CLI/TUI permission gate ([f9745e7](https://github.com/pi-rs-community/pi-rs/commit/f9745e7604fd749deb4377c7a0ec2ce05ead053f))
* **plugin,session:** add ToolCapabilities/spec_for and system background notification queues ([1af5419](https://github.com/pi-rs-community/pi-rs/commit/1af54199a234c5017e9ca64603089a3ddb2888fd))


### Miscellaneous Chores

* set next release version to 1.0.5 ([b45b2b6](https://github.com/pi-rs-community/pi-rs/commit/b45b2b6e4320423676debc231e9a041732f4086d))

## [1.0.4](https://github.com/pi-rs-community/pi-rs/compare/v1.0.3...v1.0.4) (2026-12-20)


### Features

* **rpc,session,budget:** add live context budget fallback, O(N) tree serialization, and usage tracking mode ([9cd86ad](https://github.com/pi-rs-community/pi-rs/commit/9cd86ad3e60b7c6ebb2ae0d7001c27a31f12bccb))


### Miscellaneous Chores

* set next release version to 1.0.4 ([7e32275](https://github.com/pi-rs-community/pi-rs/commit/7e3227578bc9667dff6dd9e7c631e79d71187443))

## [1.0.3](https://github.com/pi-rs-community/pi-rs/compare/v1.0.2...v1.0.3) (2026-12-19)


### Bug Fixes

* **tidy:** keep notices out of turn folds and render info cards ([bcf05d0](https://github.com/pi-rs-community/pi-rs/commit/bcf05d0231428f34cc676154632a371f6a8eb257))

## [1.0.2](https://github.com/pi-rs-community/pi-rs/compare/v1.0.1...v1.0.2) (2026-12-18)


### Features

* **tui,session:** refine scrollbar/tidy symmetry and add prompt cache warming ([0b664e0](https://github.com/pi-rs-community/pi-rs/commit/0b664e00a4073f7f0ec2f79585a67e9e1ebcabaa))


### Miscellaneous Chores

* set next release version to 1.0.2 ([8f49b0f](https://github.com/pi-rs-community/pi-rs/commit/8f49b0fe12adeb1a37d91fb12506915458bb79a6))

## [1.0.1](https://github.com/pi-rs-community/pi-rs/compare/v1.0.0...v1.0.1) (2026-12-18)


### Features

* **core,agent,shell,session,coding,tui:** add cooperative run suspension and background shell tool detachment ([9a40ffb](https://github.com/pi-rs-community/pi-rs/commit/9a40ffb453cb68e7ee3c1a59574bfd0ea2c3830e))
* **plugin,agent,session,coding,tui:** add LiveRuntimeScope, unified background tasks, codemode detachment, and OSC 7501/7577 protocols ([a62a730](https://github.com/pi-rs-community/pi-rs/commit/a62a7309e02586b1aacd70b1e9641ffbab594731))
* **tui,settings,tidy:** add curated built-in themes and themed surface backgrounds ([0a499ae](https://github.com/pi-rs-community/pi-rs/commit/0a499ae9d228c071d9c3f7b166c7f73d6dc63fc0))
* **tui,tidy:** add scrollable max-height expanded tool viewports (Ratatui ABI 4) and tidy rail parity ([b5d6909](https://github.com/pi-rs-community/pi-rs/commit/b5d6909f69d641630f9839234719191b4236656d))
* **tui:** add forge, ink, rust, ayu, atelier, and parchment built-in themes with OSC 12 cursor color sync ([bd214e4](https://github.com/pi-rs-community/pi-rs/commit/bd214e4c869ca3b3aada003e95449ed05c557b6b))


### Bug Fixes

* **ci,extensions,plugins:** restore reload rollback, fail fast on explicit native plugins, and fix nightly bench upload ([cf3573b](https://github.com/pi-rs-community/pi-rs/commit/cf3573ba4572712e8bfeac840457c428c78af013))
* **coding,shell,mcp,tui:** fix first-party tool activation and test races ([2435d09](https://github.com/pi-rs-community/pi-rs/commit/2435d095f1ba45b4a2347870d1b33804b9538a1c))
* **extensions,plugins:** isolate startup load failures into diagnostics ([9fb506a](https://github.com/pi-rs-community/pi-rs/commit/9fb506a8ef4a1441aed3b365ea0cd19b63702591))
* **mcp:** treat self-aborted stdio tasks as clean shutdown and refine AGENTS validation tiers ([4dee60e](https://github.com/pi-rs-community/pi-rs/commit/4dee60e8be0e49f2b35f33fb99c2b49d32c80fea))
* **tidy:** align open-turn pinned box rails and distinguish default user border color ([de54aac](https://github.com/pi-rs-community/pi-rs/commit/de54aac66de6c332d28673823f5b59dd596d9b9b))
* **tui:** enhance border color distinction for user and assistant messages in Tidy plugin tests ([3d6804f](https://github.com/pi-rs-community/pi-rs/commit/3d6804f32eee8db97b02f746e752e15fae84c354))


### Miscellaneous Chores

* set next release version to 1.0.1 ([f8e967d](https://github.com/pi-rs-community/pi-rs/commit/f8e967dc9454e71652e34ea7f8144016bfe194fb))

## [1.0.0](https://github.com/pi-rs-community/pi-rs/compare/v0.8.6...v1.0.0) (2026-12-17)


### Features

* add comprehensive compaction tests and refactor session management ([b35cd1a](https://github.com/pi-rs-community/pi-rs/commit/b35cd1aded63f20facf71fa3be35750624250804))
* Add comprehensive tests and enhancements for UI command handling and session transfer ([f12552b](https://github.com/pi-rs-community/pi-rs/commit/f12552b88164554171b72fa597d5c3f5ab3c5a9e))
* add PowerShell plugin and enhance existing tools ([a04d677](https://github.com/pi-rs-community/pi-rs/commit/a04d677970a08c5f8ee7cd38f652f3a12571783d))
* add private MCP server diagnostics ([b888cd8](https://github.com/pi-rs-community/pi-rs/commit/b888cd8837bfb1f5135870aa8874c73f737e5e2c))
* add tests and implement functionality for new model operations ([f09db38](https://github.com/pi-rs-community/pi-rs/commit/f09db389616d461802bee3481cbc1cbca5128278))
* Add tests for availability and credential handling in PI plugins ([3e40060](https://github.com/pi-rs-community/pi-rs/commit/3e4006070f0ccc9514c5dd53e463ee2eea80f407))
* **budget:** add pi-plugin-budget config schema and cycle/window engine ([deee3bb](https://github.com/pi-rs-community/pi-rs/commit/deee3bba3d2708ec848c7637e3f9c670970aa431))
* **budget:** implement BudgetService, /budget command, ABI 45 plugin, and cdylib target ([71ec52d](https://github.com/pi-rs-community/pi-rs/commit/71ec52d4495babd91163b074be4dce198c3a3f62))
* **budget:** implement SQLite WAL ledger, fail-closed config store, and OAuth classifier ([f825694](https://github.com/pi-rs-community/pi-rs/commit/f825694af0b1f6f638db12d4b8f8802157a857d0))
* **ci:** enhance whitespace checking and remove redundant tests ([2b267d1](https://github.com/pi-rs-community/pi-rs/commit/2b267d103f42afca7a63112a171f859e877e8efe))
* **cli,daemon:** add lightweight pi attach console and worktree takeover resume ([b4338c3](https://github.com/pi-rs-community/pi-rs/commit/b4338c3021de70ee2a2d3ba19d4d1f07e130d201))
* **cli,docs:** gate coding auto-dream on features.memory and document wiki default ([e44af8b](https://github.com/pi-rs-community/pi-rs/commit/e44af8b69e8a0af5525af9dc839269b8395e5a28))
* **cli,feishu:** wire 0600 channels.json, offline Mock Feishu E2E suite, and docs ([f950e91](https://github.com/pi-rs-community/pi-rs/commit/f950e91027a6bafd9dcb0a4215337762c952cad8))
* **cli,rpc,daemon:** expose opt-in /continue and --resume-run and wire daemon crash continuation ([689fc54](https://github.com/pi-rs-community/pi-rs/commit/689fc549fa296933ad471a6bb9c6641b3a052660))
* **cli,sdk,coding:** align pi-cli with legacy Pi TUI and consolidate domain-neutral pi SDK ([d9c2f18](https://github.com/pi-rs-community/pi-rs/commit/d9c2f18aa9c102f3cd82102a25aae5c55049b6db))
* **cli,subagents:** modularize pi-cli architecture, enrich TUI surfaces, and decouple subagents onto ABI 38 ([6f287d2](https://github.com/pi-rs-community/pi-rs/commit/6f287d2e0e8a8fff02f45c944120b8b29c9a8df4))
* **cli:** add --tools allowlist flag for initial active tool selection ([c34b9c2](https://github.com/pi-rs-community/pi-rs/commit/c34b9c29cbe8eca3f6d70bdb87a2482d1de4353a))
* **cli:** add symmetric pi daemon dream and offline pi memory subcommands ([1b0f829](https://github.com/pi-rs-community/pi-rs/commit/1b0f829f5ca1dc08ae290811809a2a1c83948eb8))
* **cli:** wire generic UiNotification::Status into TUI extension surface ([ccb00a3](https://github.com/pi-rs-community/pi-rs/commit/ccb00a302f9a4bd91dfda4d6ae573da3cca91d58))
* **codemode:** add deterministic rquickjs PRNG, virtual UTC clock, and sandbox fingerprint ([ea4b65d](https://github.com/pi-rs-community/pi-rs/commit/ea4b65da2094021bff6dc72170def1ed98ed6389))
* **codemode:** add self-cleaning replay journal, frozen snapshots, and divergence guard ([4036937](https://github.com/pi-rs-community/pi-rs/commit/4036937e25eb4199065050eb9c0ba2107d13653f))
* **coding-eval:** add feature overrides and external project trust isolation ([4faab44](https://github.com/pi-rs-community/pi-rs/commit/4faab445eb1111ca6b2cc1b258c53cc59dfd3494))
* **coding,daemon:** wire pi-plugin-budget across sessions, subagents, and daemon ([5f8e8ca](https://github.com/pi-rs-community/pi-rs/commit/5f8e8ca84bb9536d648603db6c239c44a33d2bcf))
* **coding,memory-wiki:** add WikiMemoryPlugin with write fence and memory.json provider switching ([0696d12](https://github.com/pi-rs-community/pi-rs/commit/0696d120ab14beb3cbdc98d06673f09ed8c06eba))
* **coding:** assemble daemon session runner, lazy worktrees, and guest oncall sandbox ([93e9ea0](https://github.com/pi-rs-community/pi-rs/commit/93e9ea08ad3ab00798cc9f6292c6c8029765bbae))
* **coding:** wire built-in opt-in tidy and starline plugins under ratatui feature ([277567f](https://github.com/pi-rs-community/pi-rs/commit/277567f14bf498a6b4830eef2a33a41b4385c75c))
* **core,plugin,coding:** promote ToolReplay and declare replay_policy on read-only tools ([421290a](https://github.com/pi-rs-community/pi-rs/commit/421290a55d5d3d9517a2fc7ff520f7a417bad948))
* **daemon-kernel:** add DaemonHomeMemory skeleton, UTF-8 index reader, and checkpoint_save tool ([f4a78b5](https://github.com/pi-rs-community/pi-rs/commit/f4a78b5b574a3a50f8d6de62666a1b2d6597320e))
* **daemon-kernel:** add DreamingScheduler, dreaming_state schema, transcript delta collector, and dream IPC ([137f2fd](https://github.com/pi-rs-community/pi-rs/commit/137f2fd49c9528e70dc99c992514e7077096ff1b))
* **daemon-kernel:** add guest isolation, guestMentionBot, escalateToRule, and rule model to signals.json ([e405e3d](https://github.com/pi-rs-community/pi-rs/commit/e405e3d8f07eba57b77a436d595b0d29a17efb81))
* **daemon-kernel:** add SQLite v4 control_panel column, DaemonLogWriter, and sync control dispatch ([935e6a6](https://github.com/pi-rs-community/pi-rs/commit/935e6a61023238b5da9b7efaaa6523c1b4a7cf74))
* **daemon-kernel:** add SQLite v5, signals.json loader, and orthogonal SignalRouter ([d1ed84b](https://github.com/pi-rs-community/pi-rs/commit/d1ed84b24aff7b8d4f6fb786a0607b473cd745f1))
* **daemon-kernel:** add validated rule-level ceiling.allowReadOnly to signals.json ([1fd3f93](https://github.com/pi-rs-community/pi-rs/commit/1fd3f93fd1bcf1b622b30b6241366ba869b35045))
* **daemon-kernel:** enforce fail-closed signal ceilings, approval resume metadata, and 0-token forward dispatch ([f31005c](https://github.com/pi-rs-community/pi-rs/commit/f31005c595330e7c042d283cc43095f794066094))
* **daemon,cli:** add 24h idle Dreaming pass, pi daemon dream CLI, and architecture docs ([8579624](https://github.com/pi-rs-community/pi-rs/commit/857962450c4f5f9450a30f315f99ffada2e41833))
* **daemon,cli:** add daemon.sock IPC engine, crash supervisor, pi daemon CLI, and Node forwarding ([a446c03](https://github.com/pi-rs-community/pi-rs/commit/a446c03980616b3d2ceb22624b1b3ca8ebf676c7))
* **daemon,cli:** add pi daemon signals CLI, /panel signals view, watch_groups sync, and Project B docs ([0306fbc](https://github.com/pi-rs-community/pi-rs/commit/0306fbc98166b258fc9d3fb6481f44bef09d4465))
* **daemon,cli:** add zero-private ephemeral guest sandbox, escalate_to_owner, and signal model override ([711fe82](https://github.com/pi-rs-community/pi-rs/commit/711fe829827baecd2cb804c5c95aa5977fb5e5b6))
* **daemon,cli:** enforce signal allowReadOnly in UnattendedPolicy and surface in prompts/CLI ([ad2bf0d](https://github.com/pi-rs-community/pi-rs/commit/ad2bf0df7f3c0b90bd05461664880f5dfee71f02))
* **daemon,cli:** mount read-only Wiki store, wiki_note_save policy, and atomic memory.json hot reload ([ea46781](https://github.com/pi-rs-community/pi-rs/commit/ea4678115dcc2843961d35f797f8c10d2d818a0e))
* **daemon,coding,cli:** allow readonly && shell chains, add daemon prompt guidance, and support silent approval dismissal ([8c34994](https://github.com/pi-rs-community/pi-rs/commit/8c3499401043f5a4b4b0603cc62433f228979194))
* **daemon,coding,schedule:** add offline model catalog, read-only jobs listing, and host control panel ([e918877](https://github.com/pi-rs-community/pi-rs/commit/e9188779de2f318b044ce30857caf5127677e4ad))
* **daemon,coding:** add 300ms live progress bridge, pairing auto-receipt, and multimodal inbound attachments ([621fbcb](https://github.com/pi-rs-community/pi-rs/commit/621fbcb48c9c2431ad1dee271cd51fccb8d72b23))
* **daemon,feishu,cli:** add OwnerPermissionMode tiers, readonly allowlist, and session-scoped tool approvals ([3ba5083](https://github.com/pi-rs-community/pi-rs/commit/3ba508383d34bda2bf3ddb499fca41ce971f1ff7))
* **daemon,feishu:** stream ThinkingDelta progress, 3s elapsed heartbeat, and cleaner streaming card header ([0df61ab](https://github.com/pi-rs-community/pi-rs/commit/0df61abd59c1fee6477193f901fa4b73bb4d43e4))
* **daemon,feishu:** wire non-owner group [@bot](https://github.com/bot) guest routing and sender display names ([ccab464](https://github.com/pi-rs-community/pi-rs/commit/ccab464fb2b52bbc1e14d478db038c9076be2c27))
* **daemon,settings,feishu:** add same-thread prompt batching, selectable live steer, and async auto-mode risk classifier ([e61e3a3](https://github.com/pi-rs-community/pi-rs/commit/e61e3a360bab52f0777f5f060cec5917b34f69a4))
* **daemon:** add durable outbox, quiet hours, 48h anti-nag ledger, and local-webhook channel ([4b18ebb](https://github.com/pi-rs-community/pi-rs/commit/4b18ebb5694140bd2030d9873dd0650ca4d0ba4d))
* **daemon:** add private dir guard, SQLite WAL store, pairing, and durable inbox ([3b50880](https://github.com/pi-rs-community/pi-rs/commit/3b5088028e16bb0a3c9f8f01dc58542c87ef291c))
* **daemon:** add signal playbooks, anti-injection fence, approval resume, and DM transfer-detach ([258d9b0](https://github.com/pi-rs-community/pi-rs/commit/258d9b0eb568a9ad316c19787ea9f453dd8fb1a8))
* **daemon:** add unattended permission policy, 0-token deferral gate, and one-time approval grants ([54616ec](https://github.com/pi-rs-community/pi-rs/commit/54616ec3dba5e8097cfcf7aeccab2358c70316da))
* **daemon:** add Wiki Dreaming IPC lifecycle and Feishu /panel apply, discard, and rollback actions ([3546dff](https://github.com/pi-rs-community/pi-rs/commit/3546dff0ac075bb63f9297dce8f17681c5196f4e))
* **daemon:** implement three-phase dynamic DreamOrchestrator with zero-shell sandboxes and two-phase cursors ([fa3aeb1](https://github.com/pi-rs-community/pi-rs/commit/fa3aeb10d9baa3cc7aa99a2581ee162bad5995aa))
* **daemon:** reshape base system prompt into lean Always-On prefix and separate user instructions ([c330771](https://github.com/pi-rs-community/pi-rs/commit/c3307711cbab057a8ef09d07f1471b72360848f5))
* **daemon:** wire Lean Wakeup prefix/index/checkpoint prompt, notes fence exemption, and instructions guard ([d59af16](https://github.com/pi-rs-community/pi-rs/commit/d59af16779b8d36854ab1fe0759375ac717e95ef))
* enhance context handling in extension host and plugins ([4a78bb5](https://github.com/pi-rs-community/pi-rs/commit/4a78bb565d778432618076d05d5a403f5134252b))
* Enhance Extension UI with Pi Component Integration ([75f99c3](https://github.com/pi-rs-community/pi-rs/commit/75f99c3f8bfe43becd8618a3adf78413fee41a56))
* Enhance MCP tests and implement cleanup trace functionality ([244aa30](https://github.com/pi-rs-community/pi-rs/commit/244aa3066afefe4b88623d6546a2fb42c8bd7d7f))
* Enhance OpenRouter plugin with model catalog and support for Anthropics API ([e74d283](https://github.com/pi-rs-community/pi-rs/commit/e74d2830e02b85d90ea7b9f2e0994257e7f907e8))
* enhance replay validation and add tests for tool call results ([d260cde](https://github.com/pi-rs-community/pi-rs/commit/d260cde1d61fe75acb47fceeee8f613ce08d864a))
* enhance RPC integration, session controls and auth checks ([1fcf29a](https://github.com/pi-rs-community/pi-rs/commit/1fcf29a2af360e7f50768c070667e9f4d06d7ca1))
* **eval:** add Harbor BaseInstalledAgent adapter and static Linux pi builder ([854a136](https://github.com/pi-rs-community/pi-rs/commit/854a136061fcf6cfad2231e0644abb49da7491e4))
* **eval:** add pure core helpers and tests for Harbor pi-rs adapter ([2188386](https://github.com/pi-rs-community/pi-rs/commit/218838600c98f3b09320897d2bccf1e54812b514))
* **eval:** add tbench-eval wrapper with loopback relay and docs ([efc52ab](https://github.com/pi-rs-community/pi-rs/commit/efc52ab1c8a163df987a31cee089ca5373a0f64f))
* **eval:** add zero-dependency SWE-bench driver script and docs ([2025d3e](https://github.com/pi-rs-community/pi-rs/commit/2025d3e237d0b1eacb3d1febd36ac522415ff367))
* **eval:** support external workspaces, snapshot toggle, and max-turns guard ([e3fb1ba](https://github.com/pi-rs-community/pi-rs/commit/e3fb1babd1df05231d424956073115eb5eca7b57))
* **feishu:** add 1A/2A inbound router, card callbacks, and bidirectional attachment store ([461462a](https://github.com/pi-rs-community/pi-rs/commit/461462a1359e159703533d5c8f81b243210e1b63))
* **feishu:** add pure-WS passive watch-group observation, bot ID handling, and shared card extraction ([2c79434](https://github.com/pi-rs-community/pi-rs/commit/2c79434fee034a7f0bc386391727fc9d24944446))
* **feishu:** add top-level group context fallback and cached member display names ([658ba78](https://github.com/pi-rs-community/pi-rs/commit/658ba78e7176610497d76c154702af6c75304860))
* **feishu:** add WS sleep/pong fast reconnect, connectivity probe, and ChannelLogSink logging ([a63149e](https://github.com/pi-rs-community/pi-rs/commit/a63149ef7ef5c4a7ef40e4867cc1f92d67cad716))
* **feishu:** implement Schema 2.0 cards, CardKit streaming with PATCH fallback, thread context, and ChannelPlugin ([060c230](https://github.com/pi-rs-community/pi-rs/commit/060c230aa8bf72b4309a03d8a40c25d9c67ed204))
* **feishu:** render Schema 2.0 ControlPanel cards and route slash/callback panel actions ([e28c391](https://github.com/pi-rs-community/pi-rs/commit/e28c3918c633c62220d8bb9459e021f9d6e88ec9))
* **feishu:** scaffold pi-plugin-feishu with auth cache, pbbp2 codec, and WS long-connection client ([6081dad](https://github.com/pi-rs-community/pi-rs/commit/6081dad61a47e5974f082f210663fbc04527c511))
* Implement Codex authentication with token rotation and update OAuth handling ([4e08084](https://github.com/pi-rs-community/pi-rs/commit/4e08084bba404b47e80836ec6de6c8d64d4cbcfc))
* improve desktop history, dynamic hooks, and MCP integration ([303fe1e](https://github.com/pi-rs-community/pi-rs/commit/303fe1eb1c880925f979ae8998515aeef80eac8b))
* **install:** enhance installation script with new options for reuse and prebuilt packages ([b317167](https://github.com/pi-rs-community/pi-rs/commit/b317167846ccfc9d850c52ea839ece69a3ffb80e))
* integrate supervised MCP generations and selection recovery ([bbdb115](https://github.com/pi-rs-community/pi-rs/commit/bbdb115e9f47993ba494d3c49aaca68edcf25c6e))
* Introduce xAI provider with dynamic model loading ([e74d283](https://github.com/pi-rs-community/pi-rs/commit/e74d2830e02b85d90ea7b9f2e0994257e7f907e8))
* js plugin ([#21](https://github.com/pi-rs-community/pi-rs/issues/21)) ([8df724b](https://github.com/pi-rs-community/pi-rs/commit/8df724bff3271cc2141eeb6b583b9cb1862926a2))
* **js-extensions:** activate custom provider callbacks and Provider overload ([0016e84](https://github.com/pi-rs-community/pi-rs/commit/0016e846636b59aa0df519a2fc14198296d079a9))
* **js-extensions:** activate project_trust hook ([c8149b5](https://github.com/pi-rs-community/pi-rs/commit/c8149b5471691241333010d380fa4578c11c3c1f))
* **js-extensions:** activate resources_discover hook ([07867bb](https://github.com/pi-rs-community/pi-rs/commit/07867bb3055267b59a0ad2aa11b88af2f3cda6fc))
* **memory-wiki:** add immutable revision store, inbox-notes, two-phase cursors, and legacy migration ([3cec6f9](https://github.com/pi-rs-community/pi-rs/commit/3cec6f9381e6e8f0f6f1126579c62695d243e2d9))
* **memory-wiki:** add incremental jsonl chunking, dreaming prompts, and phase-3 verification gate ([8c2b7a4](https://github.com/pi-rs-community/pi-rs/commit/8c2b7a4ee6319cbad56f238ea794483b21cf6192))
* **memory-wiki:** scaffold domain-neutral crate with config validation and private fs guards ([36bcb38](https://github.com/pi-rs-community/pi-rs/commit/36bcb380f184baaaa9c6ad626ba08fddd82dbe41))
* **memory,coding,cli:** generalize pi-plugin-memory dreaming engine and add TUI /dream ([473ba52](https://github.com/pi-rs-community/pi-rs/commit/473ba529fd1732c2802e3c05aa7ed20873713c54))
* **memory:** default memory.json provider to wiki across memory plugins ([274731e](https://github.com/pi-rs-community/pi-rs/commit/274731e3995222b176254dcc2d18c6f2850c3d95))
* **models,plugins,tui:** align Pi v1.8.0 specialized model protocols, modularize coding plugins, and migrate org to pi-rs-community ([fd33775](https://github.com/pi-rs-community/pi-rs/commit/fd33775808bb7e9a81c8d1fa25683657811735b6))
* **openai:** support Responses API background mode deferred polling and cancellation ([35c1b1b](https://github.com/pi-rs-community/pi-rs/commit/35c1b1b4af93ad9c7ed26490bff692b3cb7f0cd9))
* **pi-cli:** add launchd and systemd --user daemon service management and single-writer logging ([7acee8c](https://github.com/pi-rs-community/pi-rs/commit/7acee8cc4890de1adf01ad19dc486b22e8d1734f))
* **pi-cli:** add pi daemon logs, doctor, and Project A documentation ([815a274](https://github.com/pi-rs-community/pi-rs/commit/815a2741c94e537adf79bb2996f11cce90a32fbd))
* **pi-cli:** drive TUI key hints and shortcuts from keybindings and platform defaults ([af7f604](https://github.com/pi-rs-community/pi-rs/commit/af7f6041f49ce8c1a389d3f9b85fd7de7335e72c))
* **pi-core:** add bounded JSON copy helpers ([70f2a21](https://github.com/pi-rs-community/pi-rs/commit/70f2a2110bd3f216b774c02b1146fa2f7675ebbe))
* **pi-core:** add budgeted raw JSON equality ([03a03e4](https://github.com/pi-rs-community/pi-rs/commit/03a03e4d201eafbf9f390685e71050e888a4063b))
* **pi-core:** add depth-independent raw JSON documents ([852fb35](https://github.com/pi-rs-community/pi-rs/commit/852fb35afb2bfbc2730a288effbd8f16d74241f5))
* **pi-core:** add iterative raw JSON operations ([3dff078](https://github.com/pi-rs-community/pi-rs/commit/3dff078d64a29fd575f6290622af3d150e61cc40))
* **pi-eval:** add generic exec and compare subcommands for external benchmarks ([516e8d1](https://github.com/pi-rs-community/pi-rs/commit/516e8d142d8b409d2a35a44c084ebacfa6d98f7a))
* **pi-plugin-codemode:** prepare raw bridge and store codecs ([28c67ad](https://github.com/pi-rs-community/pi-rs/commit/28c67adc9affe59fc2179923e281c493de9e7d6c))
* **pi-plugin-mcp:** add pi-owned peer lifecycle ([ad868f0](https://github.com/pi-rs-community/pi-rs/commit/ad868f06a5ec38f02cb12b6924a23be6ae978912))
* **pi-plugin-mcp:** add pi-owned protocol codec ([d458cb6](https://github.com/pi-rs-community/pi-rs/commit/d458cb6eae71535fb70c5b96c54df1c294a36bbf))
* **pi-plugin-mcp:** add pi-owned transports ([277116f](https://github.com/pi-rs-community/pi-rs/commit/277116f0285d28ce5d10c8148d41be2137cfc08b))
* **pi-plugin,daemon-kernel:** bump Channel ABI to v5 with ObservedSignal and POST /v1/signals/{source} ([e716d23](https://github.com/pi-rs-community/pi-rs/commit/e716d23149a12ee92e3b8ba8acfc9180966f6a2d))
* **pi-plugin:** bump Channel ABI to v4 with ControlPanel IR and ChannelLogSink ([d922be9](https://github.com/pi-rs-community/pi-rs/commit/d922be965cfdd47bbf1e195d3fbd2ebf14c85dde))
* **pi-plugin:** prepare raw plugin frame codecs ([b0c3070](https://github.com/pi-rs-community/pi-rs/commit/b0c3070289d1c6741f053175089b605f9c2e9402))
* **pi-session:** prepare raw session wire codecs ([2c530ab](https://github.com/pi-rs-community/pi-rs/commit/2c530abd1e8f6ed74188ba18eae9afe9d3e4e02f))
* **plugin,daemon:** add outbound attachment contract, SQLite v2 migration, and outbox attachment security fence ([984399d](https://github.com/pi-rs-community/pi-rs/commit/984399d25aa9617e8ee0add0b799c4d22f30cb68))
* **plugin,provider:** add deferred response contract, HttpTransport::get, and ScriptedProvider support ([c926991](https://github.com/pi-rs-community/pi-rs/commit/c9269911f4cbfc583a094b1bf1bfe48986402a53))
* **plugin,tui,starline,tidy:** add native Starline plugin on ABI 44 / Ratatui ABI 2 and harden TUI rendering & interaction ([53ea5cc](https://github.com/pi-rs-community/pi-rs/commit/53ea5cc6a2444bf41fc2dc464a8ed3cc7f4251f2))
* **plugin,tui,tidy,packages:** add Ratatui plugin SDK on ABI 42, scoped tidy settings, and modularize packages/pi ([04d82f6](https://github.com/pi-rs-community/pi-rs/commit/04d82f6367053737fcef5c4bbd867d4528791d99))
* **plugin:** add ChannelPlugin contract, ChannelPluginDriver, and native ABI v45 ([6dc6cbb](https://github.com/pi-rs-community/pi-rs/commit/6dc6cbbde5eb99c9c49140df8bc2e8b5030740de))
* prepare raw provider and RPC codecs ([b313dcf](https://github.com/pi-rs-community/pi-rs/commit/b313dcfdde3910ae569295aec6e0ceb87791bfb1))
* preserve deferred tool selection intent ([0a39767](https://github.com/pi-rs-community/pi-rs/commit/0a39767851d4a2ef90328a2a78baf0a13cf481c2))
* **prompt,agent,plugins:** align system prompt construction and request projection with legacy Pi ([6383940](https://github.com/pi-rs-community/pi-rs/commit/638394010dd90f10074ffa33e0d0394ede9ad52e))
* **providers,presentation,tidy,coding:** align provider conformance, add declarative presenters and built-in tidy plugin ([de0eaee](https://github.com/pi-rs-community/pi-rs/commit/de0eaeed60d015c5c25f979a30b2c3b4434a6cdc))
* **providers:** add pi-messages protocol, Radius dynamic gateway, and Meta/Radius OAuth ([e9ea650](https://github.com/pi-rs-community/pi-rs/commit/e9ea650e84e2235bc148c37cc08985f1b3d63997))
* reconcile MCP selection across pending discovery ([5051a45](https://github.com/pi-rs-community/pi-rs/commit/5051a4522abe491f973ea9f77f7ba2a082724321))
* Refactor AgentHarnessBuilder to own configuration and implement SessionGenerationFactory ([4fc85f7](https://github.com/pi-rs-community/pi-rs/commit/4fc85f7b6db35b6562aebcbe69ea6c84757da9e6))
* Refactor code for improved readability and maintainability across multiple files ([b9f873a](https://github.com/pi-rs-community/pi-rs/commit/b9f873ae2d3efaa9fe584ede5639380cca9735ae))
* Refactor subagent desktop functionality and remove unused code ([1c9f5fd](https://github.com/pi-rs-community/pi-rs/commit/1c9f5fda5e4165b8db1100483f4e91c09f45936f))
* **rpc:** add oracle generation and preflight scripts ([7918843](https://github.com/pi-rs-community/pi-rs/commit/7918843df7d811a2292cb031620ca3f64e4b90a4))
* **schedule,daemon:** add global timer ticker and bounded follow_up alarms ([e190e9f](https://github.com/pi-rs-community/pi-rs/commit/e190e9f353abcbebef2898eaa58c78ddf3f5dc65))
* **session,agent:** record live v4 StepAttempt/ToolStarted intents and crash-loop markers ([30aea91](https://github.com/pi-rs-community/pi-rs/commit/30aea91b4aec74e7cac4ddf0262f1061857ecf8f))
* **session,cli,rpc:** support /continue and --resume-run after manual Esc stop ([e9b63e0](https://github.com/pi-rs-community/pi-rs/commit/e9b63e0a7ac10a476612a3b54245f532131bf381))
* **session,runtime:** orchestrate live and resumed DeferredHandle polling and cancellation ([3bad23d](https://github.com/pi-rs-community/pi-rs/commit/3bad23de13c2502e1f4a6f8292ed519f4aed6fbe))
* **session:** add grouped Session handles, standalone constructors, and close API ([bbd5d52](https://github.com/pi-rs-community/pi-rs/commit/bbd5d52d97201d768c5fb86f72e367a1b60d8d5d))
* **session:** add legacy session import compatibility ([3e06c37](https://github.com/pi-rs-community/pi-rs/commit/3e06c37f515ceee6c041ac9dc5cf7683134d4adf))
* **session:** add two-phase PendingRecovery, auto-abandon gate, and Safe tool replay ([0bd62be](https://github.com/pi-rs-community/pi-rs/commit/0bd62be542243337e691fc9b15ce991bab7bc481))
* **session:** enforce native v4 session boundaries ([e70f134](https://github.com/pi-rs-community/pi-rs/commit/e70f134d7e03824333296a8d26310bd089d043e7))
* **session:** materialize persistent sessions on first user message ([a916701](https://github.com/pi-rs-community/pi-rs/commit/a91670184da8853ade2ae02c168a00f88f837f73))
* **session:** resume legacy history through staged copy ([4d3020b](https://github.com/pi-rs-community/pi-rs/commit/4d3020ba6e6970db8648af9d6481857fbc308170))
* **settings,daemon,feishu,cli:** Claude Code-style orthogonal permissions, declarative rules, and persistent rule memory ([c84017a](https://github.com/pi-rs-community/pi-rs/commit/c84017aaf2d838f6de91ab09bcf26602f11494b6))
* **skills,prompts,memory,compat:** align skills & prompts plugins with legacy Pi, modularize Hermes memory, and expand JS compat API ([0a194a4](https://github.com/pi-rs-community/pi-rs/commit/0a194a475d3241de45ff45264d10d755fce5d925))
* **stability:** add panic containment, stream idle timeouts, flight recorder, and pi doctor ([8f3d837](https://github.com/pi-rs-community/pi-rs/commit/8f3d8371002248b6047e05ecea46348aebaccaf4))
* **starline:** re-integrate pi-plugin-starline as workspace rlib with cdylib example ([1a3f8f2](https://github.com/pi-rs-community/pi-rs/commit/1a3f8f2d916eadd095128c25f332a047fc844d19))
* supervise MCP connections and refresh tool inventory ([8f4565c](https://github.com/pi-rs-community/pi-rs/commit/8f4565cf9d8ba65396fec802c552f11b065db896))
* **tidy:** re-integrate pi-plugin-tidy as workspace rlib with cdylib example ([27c603a](https://github.com/pi-rs-community/pi-rs/commit/27c603a5c5bfaddce8bc97a0e4e484eb58eba9cf))
* **tui:** add pi-tui-support plugin with diff context trimming, JSON settings store, and compact formatters ([ee18f59](https://github.com/pi-rs-community/pi-rs/commit/ee18f592f30f2b65a19b99c46158b439204fa6df))
* **workspace,plugin,plugins:** enhance multi-root workspace context and extract tidy/starline as standalone community native plugins ([f2b450a](https://github.com/pi-rs-community/pi-rs/commit/f2b450a6c82fb7183ed0ac7e7d5ff70b2d545807))


### Bug Fixes

* **acp:** observe session replacements across stale generation refresh ([6ae1b47](https://github.com/pi-rs-community/pi-rs/commit/6ae1b479b4121ad405929f0f82d9ee3bedf4f2d2))
* admit provider payload bytes before raw accounting ([c7a61a6](https://github.com/pi-rs-community/pi-rs/commit/c7a61a682ef8ff336e645d28a71a613578e9f647))
* **agent,daemon:** preserve ProviderError::Aborted stop reason and relax CI wall-clock test bounds ([a26be0d](https://github.com/pi-rs-community/pi-rs/commit/a26be0d9e481bcb89fcc1283237366ccdb50c203))
* **agent,session:** serialize queue edits, message_started, and run resume across async commits ([b4b88c3](https://github.com/pi-rs-community/pi-rs/commit/b4b88c3e4befaadf9d883cb08f35eadca8e80469))
* **agent:** serialize RunKind::Continue queue drain on queue_edit_gate ([a652ede](https://github.com/pi-rs-community/pi-rs/commit/a652edefbd2b4247d83d4b5fca1520d69bd2dc4e))
* align coding prompts and tools with current Pi ([469b923](https://github.com/pi-rs-community/pi-rs/commit/469b923f26097141e5e08f4dee3773ea624976b5))
* **budget,tui:** preserve broken startup config, avoid startup TUI flicker, and deduplicate alerts ([72dad59](https://github.com/pi-rs-community/pi-rs/commit/72dad5960c05950365abf7a5db508b203e20093b))
* **ci,cli:** sync Cargo.lock in mcp-conformance and await OAuth prompt before timeout in test ([4690c7f](https://github.com/pi-rs-community/pi-rs/commit/4690c7fb06df7c4ab6c8751eec82b026ee8755f7))
* **cli:** return non-zero error from print mode on failed assistant turns ([7db04d5](https://github.com/pi-rs-community/pi-rs/commit/7db04d5e85de07606d7f7dc1b7e8de9da8db2ac5))
* **coding,cli:** preserve extension tools on resume, sync TUI dream status trust/cwd, and drop unrelated README diff ([10809ee](https://github.com/pi-rs-community/pi-rs/commit/10809ee9f4c5fd9724313f809ae8b77fe68c8986))
* **coding,daemon,feishu:** harden guest fail-closed sandbox, native plugin isolation, model precedence, and followup routing ([3236189](https://github.com/pi-rs-community/pi-rs/commit/3236189e1a67b78288bec39c90689c119691782e))
* **coding,daemon:** offload deferred JSONL allocation and probing to spawn_blocking ([3339264](https://github.com/pi-rs-community/pi-rs/commit/333926463d612c76c7408d024a927b6932b44f7c))
* **coding:** align default wiki memory composition, skill isolation, and extension tool activation ([d48af82](https://github.com/pi-rs-community/pi-rs/commit/d48af82b0347253e0cea031d2644de3854f9e9c0))
* **coding:** bind live approval run context, read-only/worktree write guards, and repo trust ([6fbcc9c](https://github.com/pi-rs-community/pi-rs/commit/6fbcc9c447d5d888e42951b1cbaa4c06b02f6426))
* complete raw provider and RPC codec foundations ([75a367b](https://github.com/pi-rs-community/pi-rs/commit/75a367b400504e8c91cfaeba52a675eefa1c38c9))
* **conformance:** align manifest schema matrix ([15184fb](https://github.com/pi-rs-community/pi-rs/commit/15184fb6b0cc4da53baf12e60593b3fc0813b2c9))
* **conformance:** await MCP transport after preparation ([b361669](https://github.com/pi-rs-community/pi-rs/commit/b36166995e80690f97b7621c205a92b3f6ceab70))
* **conformance:** bind product run evidence ([e6375ab](https://github.com/pi-rs-community/pi-rs/commit/e6375abd174848d92efac6741f9137d72f93ac4e))
* **conformance:** bind scenario publication identity ([7f195a6](https://github.com/pi-rs-community/pi-rs/commit/7f195a6b5985a4e7aeefd43382af5e958cd0df82))
* **conformance:** close normalizer edge cases ([6f0109d](https://github.com/pi-rs-community/pi-rs/commit/6f0109d946f69903a2961351abae61f0d061a451))
* **conformance:** close sandbox process gaps ([d1b2527](https://github.com/pi-rs-community/pi-rs/commit/d1b25274221efcf696192b6d22f61f15a2163283))
* **conformance:** compare stable C11 cleanup evidence ([53d761f](https://github.com/pi-rs-community/pi-rs/commit/53d761f91758a8c121105a7236bd8ad6bad98408))
* **conformance:** derive lifecycle inventory from host ([ad795e9](https://github.com/pi-rs-community/pi-rs/commit/ad795e9fca3cdadb8b4ee24dcf19887cfed5b05f))
* **conformance:** harden immutable receipt evidence ([b72f543](https://github.com/pi-rs-community/pi-rs/commit/b72f54327d254a47a23c7eca400c4af1debff9ee))
* **conformance:** harden semantic normalization ([61997b2](https://github.com/pi-rs-community/pi-rs/commit/61997b2cc3c66b2e9faf175ce065b14e62fae4b6))
* **conformance:** isolate git configuration ([9a73ff4](https://github.com/pi-rs-community/pi-rs/commit/9a73ff4b70f44d1a4ab5f99964c7339c7e6d0be7))
* **conformance:** keep C11 scenarios self-contained ([bfe4838](https://github.com/pi-rs-community/pi-rs/commit/bfe4838fb33941faeed1b85bc6b35095b0e42874))
* **conformance:** observe lifecycle owner transitions ([5041fd0](https://github.com/pi-rs-community/pi-rs/commit/5041fd007b23c22b13ad1a36d3b21ef1c2a3d72f))
* **conformance:** scope lifecycle evidence by generation ([dd2bcab](https://github.com/pi-rs-community/pi-rs/commit/dd2bcab987d23ec61c8d8711b60368be11c1d8ed))
* **conformance:** stabilize artifact verification ([4a7cde1](https://github.com/pi-rs-community/pi-rs/commit/4a7cde10af548886dedb3e38a629eb904133585e))
* **core,agent,runtime,session:** close lost-abort race across async run admission and Agent startup ([c5835ae](https://github.com/pi-rs-community/pi-rs/commit/c5835ae14d52de8b3d67e68e371db785d8c07dd7))
* **daemon-kernel:** defer signal coalesce bucket allocation until post-limit admission ([19e07b8](https://github.com/pi-rs-community/pi-rs/commit/19e07b86f3850bd1a6e8dfdef653b8f648c899d2))
* **daemon,cli:** align signal webhook README payload and harden panel/reload polish ([b62878d](https://github.com/pi-rs-community/pi-rs/commit/b62878d8666e524e04119c8a2155782d18f6a89e))
* **daemon,cli:** fail fast on InvalidInput in supervisor and surface startup logs ([5f75dbc](https://github.com/pi-rs-community/pi-rs/commit/5f75dbca5320e32d94bf276e92d4bb70bf24d349))
* **daemon,cli:** settle failed inbox claims, make IPC approval wakes atomic, and harden daemon.log ([c1b63ea](https://github.com/pi-rs-community/pi-rs/commit/c1b63ea2062ac23d18da7cfa914c8a30d99bc6f3))
* **daemon,coding,mcp,cli:** wire readonly MCP policy, isolate guest MCP auth, refresh wake origin, and keep attach ExtensionHost ([385e8b8](https://github.com/pi-rs-community/pi-rs/commit/385e8b8d7d4fb8f5f37bddde177e570e9b047963))
* **daemon,coding:** harden progress bridge against burst lag/shutdown abort and fail-close guest attachment paths ([cb74213](https://github.com/pi-rs-community/pi-rs/commit/cb742134dd2e06b1c42651b986a3ade68b1fac16))
* **daemon,feishu,cli:** address Phase 2 whole-branch review findings (I1-I9) ([3f50e71](https://github.com/pi-rs-community/pi-rs/commit/3f50e71a4ecd87d3b7d7fcfd8428d43f0b866b07))
* **daemon,feishu,cli:** address Project B final review findings ([514d0fc](https://github.com/pi-rs-community/pi-rs/commit/514d0fc49bde88515eee04477e10cd26180a4195))
* **daemon,feishu:** harden shell ANSI-C quoting, allowReadOnly validation, and member cache ([318f249](https://github.com/pi-rs-community/pi-rs/commit/318f2490ca11ffcbe764208497869c2911b677ac))
* **daemon,feishu:** retire delivered run_ids and drain live_rx before tick flush to prevent duplicate cards ([7e25fbb](https://github.com/pi-rs-community/pi-rs/commit/7e25fbb2c531d6a87f5777a985e26e05a29a964e))
* **daemon:** address final review findings across reload, turn gates, redaction, and doctor guards ([4079118](https://github.com/pi-rs-community/pi-rs/commit/40791183216c79763ec057a445277ee78a9331f7))
* **daemon:** close persona prefix and shell instructions guard bypasses ([5295e02](https://github.com/pi-rs-community/pi-rs/commit/5295e02cccf236e12fcc327228dd15c6d6f76273))
* **daemon:** close TOCTOU race between approval resume and DM transfer-detach ([8ede8c8](https://github.com/pi-rs-community/pi-rs/commit/8ede8c8b510efaf4ad7a74c2a2ac53bab72214c9))
* **daemon:** fail closed on shell brace/glob expansion, rg --hostname-bin, git -o bundles, and guest profile clamps ([76ce9cf](https://github.com/pi-rs-community/pi-rs/commit/76ce9cfaa4e07509ebca281ce9836c1aea6e24bb))
* **daemon:** harden dreaming isolation, instructions guard, and budget cooldown ([4034b58](https://github.com/pi-rs-community/pi-rs/commit/4034b5892a1f2bbdcf31c8fef9896f57adb4c1f9))
* **daemon:** lease outbox dispatches, evict dead-letter anti-nag logs, and harden guest/webhook bounds ([4b07650](https://github.com/pi-rs-community/pi-rs/commit/4b07650a1777332cf7f412c6d11e562f1ba8d430))
* **daemon:** normalize private dir paths and enforce direct child file containment ([b9accae](https://github.com/pi-rs-community/pi-rs/commit/b9accaef769fa3a2d13906a4a45fdb235c213972))
* **daemon:** settle failed timer batch jobs, avoid dedupe lease leaks, and preserve depth on alerts ([102a4cd](https://github.com/pi-rs-community/pi-rs/commit/102a4cdf13bd98e241cf481ca9eaa0f50ace82da))
* **docs:** update README for clarity on public and internal components, enhance descriptions of Daemon plugins and memory handling ([14714d2](https://github.com/pi-rs-community/pi-rs/commit/14714d2c1006240621d59094d7bbcb712be25b23))
* **eval:** align Harbor 0.28.0 adapter, CA certs, and HTTP Host relay after live bringup ([8cbbd43](https://github.com/pi-rs-community/pi-rs/commit/8cbbd435e90d2a2d8d2bc08a5c6540f7eef19d25))
* **eval:** commit Cargo.lock, reset max-turns on command steps, and harden swebench-eval script ([e3e40ca](https://github.com/pi-rs-community/pi-rs/commit/e3e40ca1c0686a1c5bff56573bbe4de40e54d5c8))
* **eval:** harden Harbor preflight, error patterns, relay framing, and scoped credentials ([e29ce00](https://github.com/pi-rs-community/pi-rs/commit/e29ce009396393362766b180e58a2360fe5e86e0))
* **feishu:** deduplicate set_header keys and preserve popped ACKs under strict WS cancel-drain bounds ([f675dad](https://github.com/pi-rs-community/pi-rs/commit/f675dadb39f0ccb92d4be8cf25e74efcb8f30638))
* **feishu:** preserve CardKit slot when direct-reply settings close fails ([9380e56](https://github.com/pi-rs-community/pi-rs/commit/9380e56b5103ec5fc358852a4d4d29c6862436ab))
* **feishu:** reconnect immediately on pong timeout before falling back to backoff ([8435ed3](https://github.com/pi-rs-community/pi-rs/commit/8435ed3a1ba71e193057cc3529b4776d2fddf456))
* **feishu:** resolve post @-mention placeholders, tighten BMP sniffing, and cap filenames by UTF-8 bytes ([8365768](https://github.com/pi-rs-community/pi-rs/commit/83657680093875f54e768d4a02d46e1b18152942))
* **feishu:** tighten chunk boundaries, CardKit close guarantees, permission fallback, and simplified card parsing ([bebf230](https://github.com/pi-rs-community/pi-rs/commit/bebf230e56127709963975b3b39adaebf95d6090))
* **mcp:** share rustls ClientConfig via tls_backend_preconfigured while keeping per-backend HTTP pools ([166ef2d](https://github.com/pi-rs-community/pi-rs/commit/166ef2d25c2d9cbe19794298cdce396d2c49f3d4))
* **memory-wiki:** address whole-branch code review findings ([8aad43d](https://github.com/pi-rs-community/pi-rs/commit/8aad43d199d0e519a58ef93934c15d362246d8e1))
* **models:** resolve stored credentials when models.json dispatches directly ([3469d40](https://github.com/pi-rs-community/pi-rs/commit/3469d40b3c8c60d231d5834a1f0bcd5743697182))
* **napi,find,conformance:** enable napi dyn-symbols and align find/image/recovery conformance ([22b2724](https://github.com/pi-rs-community/pi-rs/commit/22b2724201d78c55636aa7312c5dd2d650d26bb4))
* **napi,mcp,conformance:** run pi-napi CLI on 8 MiB stack, allow -32602 legacy MCP fallback, and fix CI flakes ([fd35fec](https://github.com/pi-rs-community/pi-rs/commit/fd35fec4628dd3e721a87830c82ab930599eb3d2))
* **pi-cli:** normalize agent_dir and check ancestors unconditionally in service-error guards ([7cae621](https://github.com/pi-rs-community/pi-rs/commit/7cae621ce8cc8cc59ebd748b997ea1ac991c61db))
* **pi-core:** bound shared custom message transforms ([791c19e](https://github.com/pi-rs-community/pi-rs/commit/791c19e06d404b3b1f81d9b380a5f129a8b615ff))
* **pi-core:** enforce atomic budgeted JSON publication ([e7fe50d](https://github.com/pi-rs-community/pi-rs/commit/e7fe50d1d749c7b0ec2c7f1d6c8a818508151a04))
* **pi-core:** make semantic equality cooperatively budgeted ([2f740a6](https://github.com/pi-rs-community/pi-rs/commit/2f740a673cffb6621ab6b28f6628b6a14220bb97))
* **pi-plugin-codemode:** bound transaction chunk count ([420bbf2](https://github.com/pi-rs-community/pi-rs/commit/420bbf27bb78d39909f5b61ad734dab961e0768d))
* **pi-plugin-codemode:** validate transaction prefixes ([f571092](https://github.com/pi-rs-community/pi-rs/commit/f571092a18530a3ea273bd36328189b8602b0907))
* **pi-plugin-mcp:** align HTTP common-stream, discovery fallback, and step-up OAuth with MCP conformance ([3261166](https://github.com/pi-rs-community/pi-rs/commit/3261166586169a02c09639d3e9d4cf859fae5b44))
* **pi-plugin-mcp:** preserve request id correlation ([4722fb0](https://github.com/pi-rs-community/pi-rs/commit/4722fb07c970388149adbb86570f19cbce805788))
* **pi-plugin:** bound shared session adapter values ([2cf9455](https://github.com/pi-rs-community/pi-rs/commit/2cf9455b2707113bb6579add4d468aa532f6b31a))
* **pi-session:** address private codec review findings ([3ea9b28](https://github.com/pi-rs-community/pi-rs/commit/3ea9b28c1638d6270544a0c0abcb150ab48f48a4))
* **pi-session:** order batches and accept custom summaries ([2ccd71d](https://github.com/pi-rs-community/pi-rs/commit/2ccd71d020f70beffe9c43a1e661694fb28e161a))
* **plugin:** reset ChannelPluginDriver lifecycle tasks on shutdown ([b4104a4](https://github.com/pi-rs-community/pi-rs/commit/b4104a48e5626eb52c79b5c4633b1a50f81ea88b))
* preserve owned prompt and tool conformance components ([c88e3bb](https://github.com/pi-rs-community/pi-rs/commit/c88e3bb787b6cd7c5178e1dd354841c5417a42a5))
* retry transient MCP connection setup ([dec9962](https://github.com/pi-rs-community/pi-rs/commit/dec9962891be1107ef26df299367bb7313aa0267))
* **session-jsonl:** block trailing slash/dot symlink bypass in validate_child_locator ([fcfb62d](https://github.com/pi-rs-community/pi-rs/commit/fcfb62dc9f8dc88bd24e771a69bc92d02776bf04))
* **session,jsonl,subagents,docs:** address whole-branch review findings on cancel-safety, visibility, and docs ([3fbf3b1](https://github.com/pi-rs-community/pi-rs/commit/3fbf3b1eeb435ec14c5bc1303c6c7cdec9d82a7d))
* **session:** defer import validation until confirmation ([eaf0cdb](https://github.com/pi-rs-community/pi-rs/commit/eaf0cdb7a40a83038da8be245c26d2139bea3771))
* **session:** keep legacy resume observation monotonic ([7984465](https://github.com/pi-rs-community/pi-rs/commit/79844653b0f4a21501e16d2a3aa13afc680247ff))
* **session:** omit interrupted assistant turns from provider projection ([455f3f8](https://github.com/pi-rs-community/pi-rs/commit/455f3f8e811eff1c0e1114da435dc7df3b8bc708))
* **session:** preserve abort-epoch, delivery routing, and authoritative owner latch across managed generations ([9f91949](https://github.com/pi-rs-community/pi-rs/commit/9f919490363f4bf2bb46d012fecc1ba2b57658fb))
* **session:** preserve legacy resume migration notices ([6d7fabe](https://github.com/pi-rs-community/pi-rs/commit/6d7fabe2a1c36aa5570d9b2613d055cba8eb1bd0))
* **session:** serialize slot shutdown and validate manager before isolated restore locator ([fa928b7](https://github.com/pi-rs-community/pi-rs/commit/fa928b7d7d891acc14d610d00bc44bbf4bf27508))
* **subagents:** guard begin_launch cancellation and wake waiters after settlement notifications ([492ae59](https://github.com/pi-rs-community/pi-rs/commit/492ae5915800a4dde5843a9c4e990f0f652418fe))
* **tui,coding:** guard non-TUI probes/active flags, validate JSON object stores, and strengthen composition tests ([86067a7](https://github.com/pi-rs-community/pi-rs/commit/86067a7039699adfce98a85279e9a42e68811ddb))


### Performance Improvements

* **ci:** eliminate duplicate conformance rebuilds, split rust lint/test with nextest, and add PR concurrency/path gating ([d890839](https://github.com/pi-rs-community/pi-rs/commit/d890839f7f72bc204c4749bcaac7a5902f473e8b))
* **mcp:** reuse shared reqwest::Client in HttpBackend and OAuth metadata fetches ([a12eb90](https://github.com/pi-rs-community/pi-rs/commit/a12eb907161e6188266a7e4245fe8fb2339a218a))
* optimize TUI rendering, startup/journal paths, and tool discovery with benchmarks ([b96461e](https://github.com/pi-rs-community/pi-rs/commit/b96461e620228de7e684e86e4a65437a8365c727))
* **pi:** lazy-load ExtensionHost, ExtensionUI, and compat modules on CLI startup ([7f2cc1a](https://github.com/pi-rs-community/pi-rs/commit/7f2cc1a098a00d43702df1272b5065714d42488b))
* **workspace:** execute 3-wave deep performance optimization, upgrade Rust 1.100.1, and bump native ABI 48 ([4f2822a](https://github.com/pi-rs-community/pi-rs/commit/4f2822a90350768c757ac883060d519c6797e667))
* **workspace:** optimize replay, skill discovery, SQLite, and JS bridge, and refresh docs ([1f1634b](https://github.com/pi-rs-community/pi-rs/commit/1f1634b20e3ed6d0c6c1311f26614770505158d4))


### Reverts

* **eval:** remove Terminal-Bench 2.0 Harbor integration (revert 99011f3e) ([0459943](https://github.com/pi-rs-community/pi-rs/commit/045994398219535b5c05f8b2442dbb00ce673777))


### Miscellaneous Chores

* **release:** align manifest baseline to 0.8.6 for 1.0.0 release ([aab61db](https://github.com/pi-rs-community/pi-rs/commit/aab61dbe7d4822580f821a1d43439f415e0bbe5a))

## [0.8.6](https://github.com/CCherry07/pi-rs/compare/v0.8.5...v0.8.6) (2026-10-01)


### Bug Fixes

* **cli:** preserve ACP permission flags in Node host ([c38c869](https://github.com/CCherry07/pi-rs/commit/c38c8699328d88029824311585d257920d9937b3))


### Performance Improvements

* **test:** reduce workspace test startup and fixture build overhead ([65c3133](https://github.com/CCherry07/pi-rs/commit/65c31334d46ca2ca10bef72a32f9a9efcf1e4f05))

## [0.8.5](https://github.com/CCherry07/pi-rs/compare/v0.8.4...v0.8.5) (2026-10-01)


### Features

* **acp:** add opt-in tool permission requests ([690142c](https://github.com/CCherry07/pi-rs/commit/690142c0f53a94ad899ce902f84d5e9831abfc5e))
* add runtime feature switches for memory, subagents, scheduling, skills, prompt templates, and session transfer ([f00af56](https://github.com/CCherry07/pi-rs/commit/f00af568d7beb536b2211eb51d996e60a83c3eed))

## [0.8.4](https://github.com/CCherry07/pi-rs/compare/v0.8.3...v0.8.4) (2026-09-22)


### ⚠ BREAKING CHANGES

* unify agent/session plugins and consolidate native tooling

### Features

* add multi-root projects with session-scoped workspaces ([8ccec73](https://github.com/CCherry07/pi-rs/commit/8ccec73fc8b24a1b38f3701d20af8dd398f2c2a3))
* **desktop:** add multi-root workspaces and managed worktree delivery ([f5a1446](https://github.com/CCherry07/pi-rs/commit/f5a1446639918d2462c89cede4013c12314779b3))
* **desktop:** add session-aware multi-root file browsing and mentions ([b503753](https://github.com/CCherry07/pi-rs/commit/b50375356f2d38088273ca4c356256ee389b3f47))
* **desktop:** compact sidebar rows with accessible hover cards ([efb1344](https://github.com/CCherry07/pi-rs/commit/efb13440ee98a07f8d094a4dcb1e2f6587191283))
* **sdk:** add runtime feature flags and rename ProductConfig to Config ([650c6c9](https://github.com/CCherry07/pi-rs/commit/650c6c9e573ce5815874a2bd31b93c01171ef37c))


### Code Refactoring

* unify agent/session plugins and consolidate native tooling ([13667a4](https://github.com/CCherry07/pi-rs/commit/13667a4ea04283d3fd2f2177feb374f2c5560d9c))

## [0.8.3](https://github.com/CCherry07/pi-rs/compare/v0.8.2...v0.8.3) (2026-09-16)


### Performance Improvements

* **session:** optimize large session persistence ([1d20b4e](https://github.com/CCherry07/pi-rs/commit/1d20b4e5f828547f92ed21634380626557c2d449))

## [0.8.2](https://github.com/CCherry07/pi-rs/compare/v0.8.1...v0.8.2) (2026-09-15)


### Miscellaneous Chores

* release 0.8.2 ([0edb8f8](https://github.com/CCherry07/pi-rs/commit/0edb8f8231145b9add5e5295d2e6ea809a64f1bf))

## [0.8.1](https://github.com/CCherry07/pi-rs/compare/v0.8.0...v0.8.1) (2026-09-14)


### Features

* update release process to support glibc 2.36+ and enhance npm publish validation ([2639bf2](https://github.com/CCherry07/pi-rs/commit/2639bf244599d2c2ca9b788f901023c0d36ce908))


### Miscellaneous Chores

* release 0.8.1 ([05e6182](https://github.com/CCherry07/pi-rs/commit/05e6182c3691aebcf8fffc2e77dbc2c8ebe04107))

## [0.8.0](https://github.com/CCherry07/pi-rs/compare/v0.7.0...v0.8.0) (2026-09-14)


### Features

* add bounded turn inheritance for subagent forks ([518b9b9](https://github.com/CCherry07/pi-rs/commit/518b9b95b5b7857b988986c01a6c2ab86b09099c))
* add MCP and skill management to desktop settings ([5914f0c](https://github.com/CCherry07/pi-rs/commit/5914f0ce14f53655ae675240c08f1671b5cd5fa9))
* add model-backed evaluation harness and CLI ([5fd160d](https://github.com/CCherry07/pi-rs/commit/5fd160db3cd372b91f640cf54ebcac2cf03c8aa4))
* add pi-utils as a dependency in multiple packages ([d603b58](https://github.com/CCherry07/pi-rs/commit/d603b58d59d51923f3243e29659d3f939a5f1468))
* add React extension framework for Pi Desktop ([f24ad09](https://github.com/CCherry07/pi-rs/commit/f24ad09d9be4ceaacd5bbd1b4b612093feaff477))
* add reusable agent collaboration and embedded child chats ([b2177d5](https://github.com/CCherry07/pi-rs/commit/b2177d568704e450fde221eaca31b60dcf5d9fdf))
* add scoped skill curation, scheduling and image input ([dc757e5](https://github.com/CCherry07/pi-rs/commit/dc757e52daae9add9df33dd1430436346929cdfe))
* add supervised subagents and native desktop commands ([f72ad06](https://github.com/CCherry07/pi-rs/commit/f72ad06f2cd364e027fcac77cc34f2f163a43ada))
* align Hermes memory behavior ([5ebcb84](https://github.com/CCherry07/pi-rs/commit/5ebcb84849941f3e71e10f637da272be8a842fd7))
* attribute and display subagent token usage ([1d02590](https://github.com/CCherry07/pi-rs/commit/1d0259013d64ac03bf657c56d840f206ded5f2ed))
* **cli:** add RPC, ACP, and session migration ([065c012](https://github.com/CCherry07/pi-rs/commit/065c0125862dbaa63b3e42297b423957cd70317a))
* **cli:** add session import export and share ([c7c9123](https://github.com/CCherry07/pi-rs/commit/c7c9123e3b1c16d31411f5cc9d8133bfdf8116d2))
* **desktop:** add native Pi desktop application ([39f7308](https://github.com/CCherry07/pi-rs/commit/39f73081b27d3d621507a973947324961de2690a))
* **desktop:** add native plugin management settings ([23cdc7d](https://github.com/CCherry07/pi-rs/commit/23cdc7dd64ef4cd12392485fa73223b0ea88b82c))
* enhance session management with RwLock for operation gating and add thinking level to subagent profiles ([9e513b6](https://github.com/CCherry07/pi-rs/commit/9e513b6e6f9e5c4be0ce85d631ee72430ab7b5cd))
* enhance session management with session ID support ([accca9d](https://github.com/CCherry07/pi-rs/commit/accca9d1dd8ed9d24b78ea753b08bd6b6a11e0c9))
* Enhance thinking level management and update related components ([dcffc57](https://github.com/CCherry07/pi-rs/commit/dcffc57f7b452a67488bce34889e0e7f93491dfe))
* Enhance thread management with unarchive event and session summary integration ([5932bce](https://github.com/CCherry07/pi-rs/commit/5932bce169d741cb93459d6bd598181caaae5ae4))
* **extensions:** expand Pi runtime compatibility ([dece4ca](https://github.com/CCherry07/pi-rs/commit/dece4ca6ae1c2c61ffcd513fbc9a230de3da43f2))
* **extensions:** support dynamic provider registration ([8dcfca4](https://github.com/CCherry07/pi-rs/commit/8dcfca49cb3537b5bc3adef8944c1a039b70c783))
* introduce pi-plugin-tools for native plugin authoring and release management ([44cfeb3](https://github.com/CCherry07/pi-rs/commit/44cfeb3e340b63110a6335df6a89521a5b3ddd88))
* persist and restore subagent sessions across restarts ([dca6a1b](https://github.com/CCherry07/pi-rs/commit/dca6a1b690bb939278522155438f5952b5e3385f))
* **plugins:** add Hermes memory and subagent workflows ([0ebee3e](https://github.com/CCherry07/pi-rs/commit/0ebee3ec2298f5148740f72eba0dfcb64339d2f9))
* **plugins:** add rust-first session transfer ([e839807](https://github.com/CCherry07/pi-rs/commit/e839807a752f1dff5ee3ddc949e145c9744d2a18))
* **providers:** expand Pi provider coverage ([38ef6f7](https://github.com/CCherry07/pi-rs/commit/38ef6f77675f0202f08891fcb946f5534deaacad))
* **settings:** implement current non-UI runtime settings ([6a4cbcb](https://github.com/CCherry07/pi-rs/commit/6a4cbcb7a768d639ab61b59bf9eb3a5ccceae8d4))
* **subagents:** add bounded workflow orchestration ([2d2a69a](https://github.com/CCherry07/pi-rs/commit/2d2a69a0327f622ea3884edeee460edd686508c1))
* **subagents:** persist collaboration messages durably ([d4190fa](https://github.com/CCherry07/pi-rs/commit/d4190fadc439d47177bbd0a295a4a2f465dd5d0d))
* upgrade CI workflows to use Ubuntu 24.04 runners ([e9688ef](https://github.com/CCherry07/pi-rs/commit/e9688ef4ead788594368571957ffc9c77a4f8940))


### Bug Fixes

* **memory:** fall back from empty mutation batches ([7eb5715](https://github.com/CCherry07/pi-rs/commit/7eb5715722094ff989b3d2b4e4bca9f05aa3a8e4))
* preserve command display text and harden memory indexing ([719e2d7](https://github.com/CCherry07/pi-rs/commit/719e2d71e0656e9578ecf7d62cd4bc66bc995258))
* preserve session state and plugin history across reloads ([52e65b2](https://github.com/CCherry07/pi-rs/commit/52e65b2fcd48aab6cb00f42561b4d1ab0386a731))
* **session:** align token accounting with Pi ([79582c1](https://github.com/CCherry07/pi-rs/commit/79582c105d95df1429ccc2e65430ee063fa8b9c6))
* **tools:** prefer explicit edit replacements ([a911fb0](https://github.com/CCherry07/pi-rs/commit/a911fb012d86922a8fb61f2f74aefdae3f0c9342))

## [0.7.0](https://github.com/CCherry07/pi-rs/compare/v0.6.0...v0.7.0) (2026-08-26)


### Features

* align agent runtime with Pi behavior ([b9e3bc5](https://github.com/CCherry07/pi-rs/commit/b9e3bc5fcf6489b8ef02dd170d7805fc27a099de))
* route agent plugin hooks by derived interests ([616063b](https://github.com/CCherry07/pi-rs/commit/616063b74205999cde605c405663375c5ca60737))

## [0.6.0](https://github.com/CCherry07/pi-rs/compare/v0.5.1...v0.6.0) (2026-08-26)


### Features

* expand JavaScript extension and TUI compatibility ([2e1b050](https://github.com/CCherry07/pi-rs/commit/2e1b050737c862241fe3ea7066ac8bbf987b3b2a))

## [0.5.1](https://github.com/CCherry07/pi-rs/compare/v0.5.0...v0.5.1) (2026-08-26)


### Bug Fixes

* align Pi extension module compatibility ([9c6f5cc](https://github.com/CCherry07/pi-rs/commit/9c6f5cc28af18b19c106d3b4e2b6459c36c5392e))

## [0.5.0](https://github.com/CCherry07/pi-rs/compare/v0.4.1...v0.5.0) (2026-08-25)


### Features

* expand Pi-compatible extension runtime ([7ebb29d](https://github.com/CCherry07/pi-rs/commit/7ebb29d1cf8204bbe348cb63c8b68d3bc43662bf))


### Bug Fixes

* **release:** wait for npm registry propagation ([85d1d7f](https://github.com/CCherry07/pi-rs/commit/85d1d7f8a61396c4f58ee03ea0f3552bf15e506d))

## [0.4.1](https://github.com/CCherry07/pi-rs/compare/v0.4.0...v0.4.1) (2026-08-24)


### Bug Fixes

* **tui:** keep working indicator active during tools ([749dfae](https://github.com/CCherry07/pi-rs/commit/749dfae9c912ec863dad9ff4afe2556b7e31b709))

## [0.4.0](https://github.com/CCherry07/pi_rs/compare/v0.3.0...v0.4.0) (2026-08-24)


### Features

* **packages:** add JavaScript package management ([cf47850](https://github.com/CCherry07/pi_rs/commit/cf47850eeb39ba992e2a7e93c940a93e71e01c82))


### Bug Fixes

* **package:** handle missing native npm packages ([6415f88](https://github.com/CCherry07/pi_rs/commit/6415f884f304d0c1c2bd0d6273ddb81bd4a9afc0))

## [0.3.0](https://github.com/CCherry07/pi_rs/compare/v0.2.1...v0.3.0) (2026-08-24)


### Features

* **models:** support Pi models.json configuration ([8839680](https://github.com/CCherry07/pi_rs/commit/88396800a7ae4fca1bea3d7fb754522bea2b83c4))
* **providers:** sync Google and Anthropic catalogs ([53685ac](https://github.com/CCherry07/pi_rs/commit/53685ac6e87e1e3556948c8c62be884c695fe50c))


### Bug Fixes

* **session:** preserve explicit custom model selections ([67b1cbf](https://github.com/CCherry07/pi_rs/commit/67b1cbfcdf86084f65eee3f2f9dc5a5676e6793b))

## [0.2.1](https://github.com/CCherry07/pi_rs/compare/v0.2.0...v0.2.1) (2026-08-23)


### Bug Fixes

* make releases version independent ([7dec46f](https://github.com/CCherry07/pi_rs/commit/7dec46fe10e526d78f1741ab0df9bf036e4a43b5))

## [0.2.0](https://github.com/CCherry07/pi_rs/compare/v0.1.0...v0.2.0) (2026-08-23)


### Features

* add provider authentication and Pi-aligned tools ([5f7fed2](https://github.com/CCherry07/pi_rs/commit/5f7fed209d671d0848607f788d49e38adc80761c))

## 0.1.0 (2026-08-23)


### Features

* add native plugin package management ([62662fa](https://github.com/CCherry07/pi_rs/commit/62662fa005fdba21adafda05eceec40d0e0b0bab))
* add native plugin support and refine TUI integration ([db705fa](https://github.com/CCherry07/pi_rs/commit/db705fa0f016aca77a1649663c1cf1477844784a))
* add README ([3d57d71](https://github.com/CCherry07/pi_rs/commit/3d57d71e6747ad4ccb8f5bb4a3bb703278047c7d))
* add TypeScript extension host ([ec41d26](https://github.com/CCherry07/pi_rs/commit/ec41d2655a3a14819a4bb8c6c3c66eaf04c2d531))
* establish Pi-compatible Rust agent baseline ([12d6b9a](https://github.com/CCherry07/pi_rs/commit/12d6b9a05e4d676c009b5e026aa1c823c951ff0c))
* restructure frontend and automate releases ([3b0ec73](https://github.com/CCherry07/pi_rs/commit/3b0ec73b4bb653304aba3b8f4f3be8954509d61b))

## Changelog

Release Please maintains this file from Conventional Commits merged into `main`.
