//! Strongly-typed `schemars` union definitions and `RpcCommand` projection for JSON-RPC 2.0.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{
    InitializeParams, InitializeResult, JsonRpcErrorCode, JsonRpcErrorResponse,
    JsonRpcNotification, JsonRpcRequest, JsonRpcSuccessResponse, SchemaServerNotification,
    SchemaServerRequest,
};
use crate::schema::{
    RpcImageContent, RpcPermissionMode, RpcPermissionRuleBucket, RpcQueueMode,
    RpcStreamingBehavior, RpcThinkingLevel,
};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct JsonRpcProtocolSchema {
    pub jsonrpc_version: String,
    pub protocol_version: u32,
    pub request: JsonRpcRequest,
    pub success_response: JsonRpcSuccessResponse,
    pub error_response: JsonRpcErrorResponse,
    pub notification: JsonRpcNotification,
    pub initialize_params: InitializeParams,
    pub initialize_result: InitializeResult,
    pub error_code: JsonRpcErrorCode,
    pub client_method: SchemaClientMethod,
    pub server_request: SchemaServerRequest,
    pub server_notification: SchemaServerNotification,
}

/// Schema-export union of Client → Server methods.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "method", content = "params")]
pub enum SchemaClientMethod {
    #[serde(rename = "initialize")]
    Initialize(InitializeParams),
    #[serde(rename = "ping")]
    Ping {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ts: Option<i64>,
    },
    #[serde(rename = "session/list")]
    SessionList {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        workspaces: Option<Vec<String>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<usize>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "includeStats"
        )]
        include_stats: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        profile: Option<String>,
    },
    #[serde(rename = "session/getSummary")]
    SessionGetSummary {
        #[serde(rename = "sessionId")]
        session_id: String,
    },
    #[serde(rename = "session/getHistory")]
    SessionGetHistory {
        #[serde(rename = "sessionId")]
        session_id: String,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "includeTree"
        )]
        include_tree: Option<bool>,
    },
    #[serde(rename = "session/listSidecars")]
    SessionListSidecars {
        #[serde(rename = "parentSessionId")]
        parent_session_id: String,
    },
    #[serde(rename = "session/promoteSidecar")]
    SessionPromoteSidecar {
        #[serde(rename = "sessionId")]
        session_id: String,
    },
    #[serde(rename = "session/create")]
    SessionCreate {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "workspacePreset"
        )]
        workspace_preset: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "additionalDirectories"
        )]
        additional_directories: Option<Vec<String>>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "workingDirectoryOverride"
        )]
        working_directory_override: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "permissionMode"
        )]
        permission_mode: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "thinkingLevel"
        )]
        thinking_level: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "systemPrompt"
        )]
        system_prompt: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "trustOverride"
        )]
        trust_override: Option<bool>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "ephemeralMcpServers"
        )]
        ephemeral_mcp_servers: Option<Vec<Value>>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "sessionKind"
        )]
        session_kind: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "parentSessionId"
        )]
        parent_session_id: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "isolatedParentSessionId"
        )]
        isolated_parent_session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ephemeral: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        extensions: Option<Vec<String>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
    },
    #[serde(rename = "session/open")]
    SessionOpen {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        #[serde(alias = "sessionPath")]
        locator: String,
    },
    #[serde(rename = "session/switch")]
    SessionSwitch {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        #[serde(rename = "sessionPath")]
        session_path: String,
    },
    #[serde(rename = "session/new")]
    SessionNew {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "parentSession"
        )]
        parent_session: Option<String>,
    },
    #[serde(rename = "session/delete")]
    SessionDelete {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        locator: Option<String>,
    },
    #[serde(rename = "session/search")]
    SessionSearch {
        query: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        workspaces: Option<Vec<String>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        role: Option<String>,
        #[serde(default, rename = "caseSensitive")]
        case_sensitive: bool,
        #[serde(default)]
        regex: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<usize>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "maxLinesPerSession"
        )]
        max_lines_per_session: Option<usize>,
    },
    #[serde(rename = "session/subscribe")]
    SessionSubscribe {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        epoch: Option<u64>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "fromSeqExclusive",
            alias = "fromSeq"
        )]
        from_seq_exclusive: Option<u64>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "ephemeralMcpServers"
        )]
        ephemeral_mcp_servers: Option<Vec<Value>>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "systemPrompt"
        )]
        system_prompt: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "trustOverride"
        )]
        trust_override: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        extensions: Option<Vec<String>>,
    },
    #[serde(rename = "session/unsubscribe")]
    SessionUnsubscribe {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "session/releaseLease")]
    SessionReleaseLease {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "session/getState")]
    SessionGetState {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "session/setName")]
    SessionSetName {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        name: String,
    },
    #[serde(rename = "session/getMessages")]
    SessionGetMessages {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "session/getEntries")]
    SessionGetEntries {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        since: Option<String>,
    },
    #[serde(rename = "session/getRuns")]
    SessionGetRuns {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        since: Option<String>,
    },
    #[serde(rename = "session/getStats")]
    SessionGetStats {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "session/getInspect")]
    SessionGetInspect {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "session/getCommands")]
    SessionGetCommands {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "session/getLastAssistantText")]
    SessionGetLastAssistantText {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "session/exportHtml")]
    SessionExportHtml {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "outputPath"
        )]
        output_path: Option<String>,
    },
    #[serde(rename = "session/compact")]
    SessionCompact {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "customInstructions"
        )]
        custom_instructions: Option<String>,
    },
    #[serde(rename = "session/setAutoCompaction")]
    SessionSetAutoCompaction {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        enabled: bool,
    },
    #[serde(rename = "session/setAutoRetry")]
    SessionSetAutoRetry {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        enabled: bool,
    },
    #[serde(rename = "session/abortRetry")]
    SessionAbortRetry {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "session/resumeInterrupted")]
    SessionResumeInterrupted {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "restartLimit"
        )]
        restart_limit: Option<u32>,
    },
    #[serde(rename = "session/abandonInterrupted")]
    SessionAbandonInterrupted {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "turn/prompt")]
    TurnPrompt {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        message: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        images: Vec<RpcImageContent>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "streamingBehavior"
        )]
        streaming_behavior: Option<RpcStreamingBehavior>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "thinkingLevel"
        )]
        thinking_level: Option<RpcThinkingLevel>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "permissionMode"
        )]
        permission_mode: Option<RpcPermissionMode>,
    },
    #[serde(rename = "turn/steer")]
    TurnSteer {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        message: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        images: Vec<RpcImageContent>,
    },
    #[serde(rename = "turn/followUp")]
    TurnFollowUp {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        message: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        images: Vec<RpcImageContent>,
    },
    #[serde(rename = "turn/abort")]
    TurnAbort {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "turn/clearQueue")]
    TurnClearQueue {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "turn/setSteeringMode")]
    TurnSetSteeringMode {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        mode: RpcQueueMode,
    },
    #[serde(rename = "turn/setFollowUpMode")]
    TurnSetFollowUpMode {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        mode: RpcQueueMode,
    },
    #[serde(rename = "turn/suspend")]
    TurnSuspend {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    #[serde(rename = "turn/continueSuspended")]
    TurnContinueSuspended {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "turn/continueStopped")]
    TurnContinueStopped {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "turn/bash")]
    TurnBash {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        command: String,
        #[serde(default, rename = "excludeFromContext")]
        exclude_from_context: bool,
    },
    #[serde(rename = "turn/abortBash")]
    TurnAbortBash {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "model/list")]
    ModelList {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "model/set")]
    ModelSet {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        provider: String,
        #[serde(rename = "modelId")]
        model_id: String,
    },
    #[serde(rename = "model/cycle")]
    ModelCycle {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "model/listThinkingLevels")]
    ModelListThinkingLevels {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "model/setThinkingLevel")]
    ModelSetThinkingLevel {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        level: RpcThinkingLevel,
    },
    #[serde(rename = "model/cycleThinkingLevel")]
    ModelCycleThinkingLevel {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "tree/get")]
    TreeGet {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "tree/navigate")]
    TreeNavigate {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        #[serde(rename = "entryId")]
        entry_id: String,
        #[serde(default)]
        summarize: bool,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "customInstructions"
        )]
        custom_instructions: Option<String>,
        #[serde(default, rename = "replaceInstructions")]
        replace_instructions: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        label: Option<String>,
    },
    #[serde(rename = "tree/fork")]
    TreeFork {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        #[serde(rename = "entryId")]
        entry_id: String,
    },
    #[serde(rename = "tree/clone")]
    TreeClone {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "tree/getForkMessages")]
    TreeGetForkMessages {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "tree/setLabel")]
    TreeSetLabel {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        #[serde(rename = "entryId")]
        entry_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        label: Option<String>,
    },
    #[serde(rename = "permission/getMode")]
    PermissionGetMode {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "permission/setMode")]
    PermissionSetMode {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        mode: RpcPermissionMode,
    },
    #[serde(rename = "permission/getRules")]
    PermissionGetRules {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "permission/addRule")]
    PermissionAddRule {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        bucket: RpcPermissionRuleBucket,
        rule: String,
        #[serde(default = "default_true")]
        persist: bool,
    },
    #[serde(rename = "permission/removeRule")]
    PermissionRemoveRule {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        bucket: RpcPermissionRuleBucket,
        rule: String,
        #[serde(default = "default_true")]
        persist: bool,
    },
    #[serde(rename = "daemon/status")]
    DaemonStatus {},
    #[serde(rename = "daemon/reload")]
    DaemonReload {},
    #[serde(rename = "daemon/stop")]
    DaemonStop {},
    #[serde(rename = "daemon/handoff")]
    DaemonHandoff {
        #[serde(rename = "sessionIdOrPath")]
        session_id_or_path: String,
        thread: Value,
    },
    #[serde(rename = "daemon/approve")]
    DaemonApprove {
        #[serde(rename = "approvalId")]
        approval_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "actorId")]
        actor_id: Option<String>,
        #[serde(default, rename = "sessionWide")]
        session_wide: bool,
    },
    #[serde(rename = "daemon/reject")]
    DaemonReject {
        #[serde(rename = "approvalId")]
        approval_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "actorId")]
        actor_id: Option<String>,
        #[serde(default = "default_true")]
        wake: bool,
    },
    #[serde(rename = "daemon/revise")]
    DaemonRevise {
        #[serde(rename = "approvalId")]
        approval_id: String,
        instruction: String,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "actorId")]
        actor_id: Option<String>,
    },
    #[serde(rename = "daemon/pair")]
    DaemonPair {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "channelId")]
        channel_id: Option<String>,
        #[serde(default)]
        list: bool,
        #[serde(default)]
        remote: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        role: Option<String>,
    },
    #[serde(rename = "daemon/listDevices")]
    DaemonListDevices {
        #[serde(default, rename = "includeRevoked")]
        include_revoked: bool,
    },
    #[serde(rename = "daemon/revokeDevice")]
    DaemonRevokeDevice {
        #[serde(rename = "deviceId")]
        device_id: String,
    },
    #[serde(rename = "daemon/listWorktrees")]
    DaemonListWorktrees {},
    #[serde(rename = "daemon/pruneWorktrees")]
    DaemonPruneWorktrees {
        #[serde(rename = "maxIdleMs")]
        max_idle_ms: i64,
    },
    #[serde(rename = "daemon/listSignals")]
    DaemonListSignals {},
    #[serde(rename = "daemon/setSignalPaused")]
    DaemonSetSignalPaused {
        #[serde(rename = "ruleId")]
        rule_id: String,
        paused: bool,
    },
    #[serde(rename = "daemon/dreamTrigger")]
    DaemonDreamTrigger {
        #[serde(default)]
        force: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        focus: Option<String>,
        #[serde(default, rename = "dryRun")]
        dry_run: bool,
    },
    #[serde(rename = "daemon/dreamStatus")]
    DaemonDreamStatus {},
    #[serde(rename = "daemon/dreamApply")]
    DaemonDreamApply {
        #[serde(rename = "runId")]
        run_id: String,
    },
    #[serde(rename = "daemon/dreamDiscard")]
    DaemonDreamDiscard {
        #[serde(rename = "runId")]
        run_id: String,
    },
    #[serde(rename = "daemon/dreamHistory")]
    DaemonDreamHistory {},
    #[serde(rename = "daemon/dreamRollback")]
    DaemonDreamRollback {
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "targetRevision"
        )]
        target_revision: Option<u64>,
    },
    #[serde(rename = "workspace/gitStatus")]
    WorkspaceGitStatus {
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "workspaceId"
        )]
        workspace_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
    },
    #[serde(rename = "workspace/gitDiff")]
    WorkspaceGitDiff {
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "workspaceId"
        )]
        workspace_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        scope: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        file: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        base: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "maxBytes")]
        max_bytes: Option<usize>,
    },
    #[serde(rename = "workspace/gitBranches")]
    WorkspaceGitBranches {
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "workspaceId"
        )]
        workspace_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
    },
    #[serde(rename = "workspace/gitBranchChanges")]
    WorkspaceGitBranchChanges {
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "workspaceId"
        )]
        workspace_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        base: Option<String>,
    },
    #[serde(rename = "workspace/gitHunk")]
    WorkspaceGitHunk {
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "workspaceId"
        )]
        workspace_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        action: String,
        patch: String,
    },
    #[serde(rename = "workspace/gitCommit")]
    WorkspaceGitCommit {
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "workspaceId"
        )]
        workspace_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        message: String,
        #[serde(default, rename = "stageAll")]
        stage_all: bool,
    },
    #[serde(rename = "workspace/gitWorktrees")]
    WorkspaceGitWorktrees {
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "workspaceId"
        )]
        workspace_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
    },
    #[serde(rename = "workspace/fileTree")]
    WorkspaceFileTree {
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "workspaceId"
        )]
        workspace_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        path: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "maxDepth")]
        max_depth: Option<usize>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "maxEntries"
        )]
        max_entries: Option<usize>,
    },
    #[serde(rename = "workspace/fileContent")]
    WorkspaceFileContent {
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "workspaceId"
        )]
        workspace_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        path: String,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "startLine")]
        start_line: Option<usize>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "endLine")]
        end_line: Option<usize>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "maxBytes")]
        max_bytes: Option<usize>,
    },
    #[serde(rename = "workspace/fileSearch")]
    WorkspaceFileSearch {
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "workspaceId"
        )]
        workspace_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        query: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<usize>,
    },
}

const fn default_true() -> bool {
    true
}
