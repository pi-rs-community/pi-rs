//! Pi's semantic extension dialogs and notifications over the shared RPC connection.

use std::collections::HashMap;
use std::io::Cursor;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use pi_agent::permissions::{
    InteractiveApprovalDecision, InteractiveApprovalPrompt, InteractiveApprovalRequest,
};
use pi_contract::{AbortSignal, NoticeLevel, UiDialogRequest, UiDialogResponse, UiNotification};
use pi_session::{GenerationHandle, PluginUiBridge};
use serde::Serialize;
use serde_json::{Value, json};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite};
use tokio::sync::{mpsc, oneshot};

use crate::jsonrpc::{
    HandshakeTracker, IncomingJsonRpc, JsonRpcError, JsonRpcId, encode_cancel_request_ndjson,
    encode_request_ndjson, parse_incoming_jsonrpc, parse_permission_response_value,
};
use crate::output::RpcOutput;
use crate::queue::DEFAULT_RPC_QUEUE_MAX_BYTES;
use crate::raw_frame::{DecodedRpcFrame, RawRpcCodec, RawRpcReader};
use crate::schema::{
    RpcCommand, RpcEventFrame, RpcPermissionDecision, RpcRequest, RpcStreamEvent, RpcWireEnvelope,
};
use crate::v1_compat::RpcProtocolMode;

enum AnswerKind {
    Confirmation,
    Text,
}

struct Pending {
    kind: AnswerKind,
    answer: oneshot::Sender<UiDialogResponse>,
    request: Value,
}

struct PendingPermission {
    answer: oneshot::Sender<InteractiveApprovalDecision>,
    request: Value,
}

/// Wire payloads of currently unanswered interactive requests held by [`RpcUiBridge`].
///
/// Remote gateways include this snapshot on reconnect so clients never lose a
/// pending permission prompt or extension dialog across socket drops.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingRpcUiSnapshot {
    pub extension_ui: Vec<Value>,
    pub permissions: Vec<Value>,
}

#[derive(Default)]
struct State {
    closed: bool,
    pending: HashMap<String, Pending>,
    pending_permissions: HashMap<String, PendingPermission>,
}

/// A frontend bridge installed before session startup, so startup hooks may ask questions too.
pub struct RpcUiBridge {
    state: Arc<Mutex<State>>,
    pub(crate) output: RpcOutput,
    events: crate::events::RpcEventStream,
    pub(crate) handshake: HandshakeTracker,
}

impl RpcUiBridge {
    fn new(output: RpcOutput) -> Self {
        Self::with_high_watermark(output, crate::events::RPC_EVENT_HIGH_WATERMARK)
    }

    pub(crate) fn with_high_watermark(output: RpcOutput, high_watermark: usize) -> Self {
        Self {
            state: Arc::default(),
            events: crate::events::RpcEventStream::with_high_watermark(
                output.clone(),
                high_watermark,
            ),
            output,
            handshake: HandshakeTracker::new(),
        }
    }

    /// Install the cross-generation event ring cursor before startup hooks run.
    pub fn bind_generation(&self, generation: &GenerationHandle) {
        self.events.bind(generation);
    }

    pub(crate) fn set_session_id(&self, session_id: impl Into<Arc<str>>) {
        self.events.set_session_id(session_id);
    }

    pub(crate) fn protocol_mode(&self) -> RpcProtocolMode {
        self.output.protocol_mode()
    }

    pub(crate) fn drain_pending_events(&self) -> Result<(), String> {
        self.events.drain_pending()
    }

    pub(crate) async fn publication_barrier(
        &self,
        generation: &GenerationHandle,
    ) -> Result<(), String> {
        self.bind_generation(generation);
        self.events.publication_barrier(generation).await
    }

    pub(crate) fn close_events(&self) {
        self.events.close();
    }

    /// Drains synchronous notices after startup failure or session shutdown.
    pub async fn flush(&self) -> Result<(), String> {
        self.output.flush().await
    }

    /// Returns the wire payloads of all currently pending extension UI dialogs
    /// and interactive tool permission prompts.
    pub fn pending_requests_snapshot(&self) -> PendingRpcUiSnapshot {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut extension_ui: Vec<Value> = state
            .pending
            .values()
            .map(|item| item.request.clone())
            .collect();
        extension_ui.sort_by(|a, b| a["id"].as_str().cmp(&b["id"].as_str()));
        let mut permissions: Vec<Value> = state
            .pending_permissions
            .values()
            .map(|item| item.request.clone())
            .collect();
        permissions.sort_by(|a, b| a["id"].as_str().cmp(&b["id"].as_str()));
        PendingRpcUiSnapshot {
            extension_ui,
            permissions,
        }
    }

    /// Returns `true` when `msg_type` is `"permission_response"` or `"extension_ui_response"`
    /// and `id` matches a currently unanswered interactive prompt held by this bridge.
    pub fn has_pending_interaction(&self, msg_type: &str, id: &str) -> bool {
        if id.is_empty() {
            return false;
        }
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.closed {
            return false;
        }
        match msg_type {
            "permission_response" => state.pending_permissions.contains_key(id),
            "extension_ui_response" => state.pending.contains_key(id),
            _ => false,
        }
    }

    /// Routes only UI responses. Unknown IDs are deliberately ignored, as in Pi.
    fn response(&self, value: &Value) -> bool {
        if value["type"] != "extension_ui_response" {
            return false;
        }
        if let Some(id) = value["id"].as_str()
            && let Some(pending) = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .pending
                .remove(id)
        {
            let answer = if value["cancelled"] == true {
                UiDialogResponse::Cancelled
            } else {
                match pending.kind {
                    AnswerKind::Confirmation => {
                        UiDialogResponse::Confirmed(value["confirmed"] == true)
                    }
                    AnswerKind::Text => value["value"]
                        .as_str()
                        .map_or(UiDialogResponse::Cancelled, |value| {
                            UiDialogResponse::Value(value.to_owned())
                        }),
                }
            };
            let _ = pending.answer.send(answer);
        }
        true
    }

    /// Routes permission responses arriving on stdin while a turn is streaming.
    fn permission_response(&self, value: &Value) -> bool {
        if value["type"] != "permission_response" {
            return false;
        }
        let Some(id) = value["id"].as_str() else {
            return true;
        };
        let decision = match value["decision"].as_str() {
            Some("allow_once" | "allowOnce") => RpcPermissionDecision::AllowOnce,
            Some("allow_session" | "allowSession") => RpcPermissionDecision::AllowSession,
            Some("allow_always" | "allowAlways") => RpcPermissionDecision::AllowAlways {
                rule: value["rule"].as_str().map(ToOwned::to_owned),
            },
            Some("dismiss") => RpcPermissionDecision::Dismiss {
                reason: value["reason"].as_str().map(ToOwned::to_owned),
            },
            Some("revise") => RpcPermissionDecision::Revise {
                instruction: value["instruction"]
                    .as_str()
                    .or_else(|| value["reason"].as_str())
                    .unwrap_or_default()
                    .to_owned(),
            },
            _ => RpcPermissionDecision::Deny {
                reason: value["reason"].as_str().map(ToOwned::to_owned),
            },
        };
        self.answer_v2_permission_response(id, decision);
        true
    }

    pub(crate) fn answer_v2_ui_response(&self, request_id: &str, value: &Value) {
        if let Some(pending) = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pending
            .remove(request_id)
        {
            let answer = if value["cancelled"] == true {
                UiDialogResponse::Cancelled
            } else {
                match pending.kind {
                    AnswerKind::Confirmation => {
                        UiDialogResponse::Confirmed(value["confirmed"] == true)
                    }
                    AnswerKind::Text => value["value"]
                        .as_str()
                        .map_or(UiDialogResponse::Cancelled, |value| {
                            UiDialogResponse::Value(value.to_owned())
                        }),
                }
            };
            let _ = pending.answer.send(answer);
        }
    }

    pub(crate) fn answer_v2_permission_response(
        &self,
        request_id: &str,
        decision: RpcPermissionDecision,
    ) {
        if let Some(pending) = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pending_permissions
            .remove(request_id)
        {
            let _ = pending.answer.send(decision.into());
        }
    }

    pub(crate) fn current_session_identity_and_next_seq(&self) -> (Arc<str>, u64, u64) {
        let (sid, epoch) = self.events.current_session_identity();
        let seq = self.events.next_seq();
        (sid, epoch, seq)
    }

    pub(crate) fn answer_jsonrpc_response(
        &self,
        id: &JsonRpcId,
        result: Result<Value, JsonRpcError>,
    ) {
        let key = id.as_key_str();
        let has_perm = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pending_permissions
            .contains_key(key.as_ref());
        if has_perm {
            let decision = match result {
                Ok(val) => parse_permission_response_value(&val),
                Err(err) => RpcPermissionDecision::Deny {
                    reason: Some(err.message),
                },
            };
            self.answer_v2_permission_response(key.as_ref(), decision);
            return;
        }
        match result {
            Ok(val) => self.answer_v2_ui_response(key.as_ref(), &val),
            Err(_) => self.answer_v2_ui_response(key.as_ref(), &json!({ "cancelled": true })),
        }
    }

    pub(crate) fn cancel_pending(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.pending.clear();
        state.pending_permissions.clear();
    }

    fn close(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.closed = true;
        state.pending.clear();
        state.pending_permissions.clear();
    }
}

struct PermissionQuestion {
    id: String,
    state: Arc<Mutex<State>>,
}

impl Drop for PermissionQuestion {
    fn drop(&mut self) {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pending_permissions
            .remove(&self.id);
    }
}

#[async_trait]
impl InteractiveApprovalPrompt for RpcUiBridge {
    async fn prompt(
        &self,
        request: InteractiveApprovalRequest,
        signal: AbortSignal,
    ) -> InteractiveApprovalDecision {
        let id = request.request_id.clone();
        let mut payload = json!({
            "type": "permission_request",
            "id": id,
            "toolCallId": request.tool_call_id,
            "toolName": request.tool_name,
            "args": request.args,
            "summary": request.summary,
            "risk": request.risk,
            "mode": request.mode.as_str(),
            "isSubagent": request.is_subagent,
        });
        if let Some(rule) = request.suggested_rule {
            payload["suggestedRule"] = json!(rule);
        }
        if let Some(source) = request.source_session_id {
            payload["sourceSessionId"] = json!(source);
        }

        let (answer_tx, mut answer_rx) = oneshot::channel();
        {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.closed {
                return InteractiveApprovalDecision::Reject {
                    reason: Some("RPC connection closed.".to_owned()),
                };
            }
            state.pending_permissions.insert(
                id.clone(),
                PendingPermission {
                    answer: answer_tx,
                    request: payload.clone(),
                },
            );
        }
        let _guard = PermissionQuestion {
            id: id.clone(),
            state: self.state.clone(),
        };
        let _ = self.events.drain_pending();

        let emit_fut = async {
            match self.output.protocol_mode() {
                RpcProtocolMode::JsonRpc => {
                    let (session_id, _epoch) = self.events.current_session_identity();
                    let req_id = JsonRpcId::from(id.as_str());
                    let params = json!({
                        "sessionId": session_id,
                        "toolName": request.tool_name,
                        "summary": request.summary,
                        "payload": payload,
                    });
                    let bytes = encode_request_ndjson(&req_id, "permission/request", &params)
                        .map_err(|e| e.to_string())?;
                    self.output.emit_raw(bytes).await
                }
                RpcProtocolMode::V2 => {
                    let (session_id, epoch) = self.events.current_session_identity();
                    let seq = self.events.next_seq();
                    self.output
                        .enqueue_v2_event(RpcEventFrame {
                            session_id,
                            epoch,
                            seq,
                            event: RpcStreamEvent::PermissionRequest {
                                request_id: Arc::from(id.as_str()),
                                tool_name: request.tool_name.clone(),
                                summary: request.summary.clone(),
                                payload,
                            },
                        })
                        .await?;
                    self.output.flush().await
                }
                RpcProtocolMode::V1Compat => self.output.emit(payload).await,
            }
        };

        let emit_cancel_if_jsonrpc = |req_id_str: &str| {
            if self.output.protocol_mode() == RpcProtocolMode::JsonRpc
                && let Ok(bytes) = encode_cancel_request_ndjson(
                    &JsonRpcId::from(req_id_str),
                    "cancelled",
                    None,
                )
            {
                let _ = self.output.enqueue_raw_nowait(bytes);
            }
        };

        tokio::select! {
            biased;
            () = signal.wait() => {
                emit_cancel_if_jsonrpc(&id);
                InteractiveApprovalDecision::Reject {
                    reason: Some("Tool permission request cancelled; operation was not executed.".to_owned()),
                }
            }
            answer = &mut answer_rx => answer.unwrap_or_else(|_| InteractiveApprovalDecision::Reject {
                reason: Some("Tool permission request cancelled.".to_owned()),
            }),
            written = emit_fut => {
                if written.is_err() {
                    self.close();
                    InteractiveApprovalDecision::Reject {
                        reason: Some("RPC output closed.".to_owned()),
                    }
                } else {
                    tokio::select! {
                        biased;
                        () = signal.wait() => {
                            emit_cancel_if_jsonrpc(&id);
                            InteractiveApprovalDecision::Reject {
                                reason: Some("Tool permission request cancelled; operation was not executed.".to_owned()),
                            }
                        }
                        answer = answer_rx => answer.unwrap_or_else(|_| InteractiveApprovalDecision::Reject {
                            reason: Some("Tool permission request cancelled.".to_owned()),
                        }),
                    }
                }
            }
        }
    }
}

struct Question {
    id: String,
    state: Arc<Mutex<State>>,
}

impl Drop for Question {
    fn drop(&mut self) {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pending
            .remove(&self.id);
    }
}

#[async_trait]
impl PluginUiBridge for RpcUiBridge {
    fn supports_confirm(&self) -> bool {
        true
    }

    async fn confirm(&self, title: String, message: String) -> Result<Option<bool>, String> {
        let answer = self
            .dialog(UiDialogRequest::Confirm { title, message }, None)
            .await?;
        Ok(Some(matches!(
            answer,
            Some(UiDialogResponse::Confirmed(true))
        )))
    }

    async fn dialog(
        &self,
        request: UiDialogRequest,
        timeout_ms: Option<u64>,
    ) -> Result<Option<UiDialogResponse>, String> {
        let kind = match &request {
            UiDialogRequest::Confirm { .. } => AnswerKind::Confirmation,
            UiDialogRequest::Select { .. }
            | UiDialogRequest::Input { .. }
            | UiDialogRequest::Editor { .. } => AnswerKind::Text,
        };
        let mut request = serde_json::to_value(request).map_err(|error| error.to_string())?;
        // Pi's editor wire request has no timeout field.
        let timeout_ms = timeout_ms.filter(|value| *value > 0 && request["method"] != "editor");
        let id = uuid::Uuid::now_v7().to_string();
        request["type"] = json!("extension_ui_request");
        request["id"] = json!(id);
        if let Some(timeout_ms) = timeout_ms {
            request["timeout"] = json!(timeout_ms);
        }
        let (answer, result) = oneshot::channel();
        {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.closed {
                return Ok(Some(UiDialogResponse::Cancelled));
            }
            state.pending.insert(
                id.clone(),
                Pending {
                    kind,
                    answer,
                    request: request.clone(),
                },
            );
        }
        let _question = Question {
            id: id.clone(),
            state: self.state.clone(),
        };
        let _ = self.events.drain_pending();
        let emit_dialog = async {
            match self.output.protocol_mode() {
                RpcProtocolMode::JsonRpc => {
                    let (session_id, _epoch) = self.events.current_session_identity();
                    let dialog_method = request["method"].as_str().unwrap_or("dialog").to_owned();
                    let req_id = JsonRpcId::from(id.as_str());
                    let params = json!({
                        "sessionId": session_id,
                        "dialogMethod": dialog_method,
                        "payload": request,
                    });
                    let bytes = encode_request_ndjson(&req_id, "ui/request", &params)
                        .map_err(|e| e.to_string())?;
                    self.output.emit_raw(bytes).await
                }
                RpcProtocolMode::V2 => {
                    let (session_id, epoch) = self.events.current_session_identity();
                    let seq = self.events.next_seq();
                    let method = request["method"].as_str().unwrap_or("dialog").to_owned();
                    self.output
                        .enqueue_v2_event(RpcEventFrame {
                            session_id,
                            epoch,
                            seq,
                            event: RpcStreamEvent::UiRequest {
                                request_id: Arc::from(id.as_str()),
                                method,
                                payload: request,
                            },
                        })
                        .await?;
                    self.output.flush().await
                }
                RpcProtocolMode::V1Compat => self.output.emit(request).await,
            }
        };
        let answer = async {
            let mut result = result;
            tokio::select! {
                biased;
                answer = &mut result => answer.unwrap_or(UiDialogResponse::Cancelled),
                written = emit_dialog => {
                    if written.is_err() {
                        self.close();
                        UiDialogResponse::Cancelled
                    } else {
                        result.await.unwrap_or(UiDialogResponse::Cancelled)
                    }
                }
            }
        };
        Ok(Some(match timeout_ms {
            Some(timeout_ms) => match tokio::time::timeout(
                std::time::Duration::from_millis(timeout_ms),
                answer,
            )
            .await
            {
                Ok(ans) => ans,
                Err(_) => {
                    if self.output.protocol_mode() == RpcProtocolMode::JsonRpc
                        && let Ok(bytes) = encode_cancel_request_ndjson(
                            &JsonRpcId::from(id.as_str()),
                            "timeout",
                            None,
                        )
                    {
                        let _ = self.output.enqueue_raw_nowait(bytes);
                    }
                    UiDialogResponse::Cancelled
                }
            },
            None => answer.await,
        }))
    }

    fn notify(&self, level: NoticeLevel, message: String) -> Result<bool, String> {
        self.notification(UiNotification::Notify {
            message,
            level: Some(level),
        })
    }

    fn notification(&self, notification: UiNotification) -> Result<bool, String> {
        if matches!(
            self.output.protocol_mode(),
            RpcProtocolMode::JsonRpc | RpcProtocolMode::V2
        ) {
            self.events.drain_pending()?;
            let (session_id, epoch) = self.events.current_session_identity();
            let seq = self.events.next_seq();
            let event = match notification {
                UiNotification::Notify { message, level } => RpcStreamEvent::Notice {
                    level: level
                        .and_then(|l| serde_json::to_value(l).ok())
                        .and_then(|v| v.as_str().map(ToOwned::to_owned))
                        .unwrap_or_else(|| "info".to_owned()),
                    message,
                },
                other => {
                    let payload = serde_json::to_value(&other).unwrap_or(Value::Null);
                    RpcStreamEvent::UiRequest {
                        request_id: Arc::from(uuid::Uuid::now_v7().to_string()),
                        method: "notification".to_owned(),
                        payload,
                    }
                }
            };
            self.output.enqueue_v2_event_nowait(RpcEventFrame {
                session_id,
                epoch,
                seq,
                event,
            })?;
            return Ok(true);
        }
        let mut request = match notification {
            UiNotification::Notify { message, level } => {
                let mut request = json!({"method":"notify", "message":message});
                if let Some(level) = level {
                    request["notifyType"] = json!(level);
                }
                request
            }
            UiNotification::Status { key, text } => {
                let mut request = json!({"method":"setStatus", "statusKey":key});
                if let Some(text) = text {
                    request["statusText"] = json!(text);
                }
                request
            }
            UiNotification::Widget {
                key,
                lines,
                placement,
            } => {
                let mut request = json!({"method":"setWidget", "widgetKey":key});
                if let Some(lines) = lines {
                    request["widgetLines"] = json!(lines);
                }
                if let Some(placement) = placement {
                    request["widgetPlacement"] = json!(placement);
                }
                request
            }
            UiNotification::Title { title } => json!({"method":"setTitle", "title":title}),
            UiNotification::EditorText { text } => {
                json!({"method":"set_editor_text", "text":text})
            }
        };
        request["type"] = json!("extension_ui_request");
        request["id"] = json!(uuid::Uuid::now_v7().to_string());
        self.events.drain_pending()?;
        self.output.enqueue(request)?;
        Ok(true)
    }
}

/// Owns stdin from startup through shutdown. The reader answers UI messages while startup or
/// command hooks await them; ordinary commands wait until the managed session is ready.
pub struct RpcConnection {
    pub(crate) bridge: Arc<RpcUiBridge>,
    pub(crate) commands: mpsc::UnboundedReceiver<Result<RpcInput, String>>,
    reader: tokio::task::JoinHandle<()>,
}

pub(crate) enum RpcInput {
    Frame(DecodedRpcFrame),
    V2Request(RpcRequest),
    JsonRpc(IncomingJsonRpc),
    Invalid(String),
}

/// Sends JSON RPC command/UI frames into an in-process [`RpcConnection`].
#[derive(Clone)]
pub struct RpcChannelSender {
    tx: mpsc::UnboundedSender<Vec<u8>>,
}

impl RpcChannelSender {
    /// Sends one raw JSON frame (with or without trailing LF).
    pub fn send_raw(&self, mut frame: Vec<u8>) -> Result<(), String> {
        if !frame.ends_with(b"\n") {
            frame.push(b'\n');
        }
        self.tx
            .send(frame)
            .map_err(|_| "RPC connection closed".to_string())
    }

    /// Serializes and sends one JSON command or UI response frame.
    pub fn send_json(&self, value: &Value) -> Result<(), String> {
        let mut encoded = serde_json::to_vec(value).map_err(|error| error.to_string())?;
        encoded.push(b'\n');
        self.tx
            .send(encoded)
            .map_err(|_| "RPC connection closed".to_string())
    }

    pub fn is_closed(&self) -> bool {
        self.tx.is_closed()
    }
}

/// Receives individual JSON RPC output frames emitted by an in-process [`RpcConnection`].
pub struct RpcChannelReceiver {
    rx: mpsc::UnboundedReceiver<Vec<u8>>,
}

impl RpcChannelReceiver {
    /// Receives the next raw JSON frame (UTF-8 JSON bytes without trailing LF).
    pub async fn recv_raw(&mut self) -> Option<Vec<u8>> {
        self.rx.recv().await
    }

    /// Receives and parses the next JSON frame.
    pub async fn recv_json(&mut self) -> Option<Result<Value, serde_json::Error>> {
        let bytes = self.rx.recv().await?;
        Some(serde_json::from_slice(&bytes))
    }
}

impl RpcConnection {
    /// Opens a native `pi-rpc` v2 stdio connection (used by `--mode rpc-v2` / `--rpc-v2`).
    pub fn stdio() -> Self {
        Self::stdio_with_mode(RpcProtocolMode::V2)
    }

    /// Opens a legacy pi-rpc v1 stdio connection (default for `--mode rpc`).
    pub fn stdio_v1_compat() -> Self {
        Self::stdio_with_mode(RpcProtocolMode::V1Compat)
    }

    /// Opens a stdio connection with the specified [`RpcProtocolMode`].
    pub fn stdio_with_mode(mode: RpcProtocolMode) -> Self {
        Self::with_reader(
            tokio::io::BufReader::new(tokio::io::stdin()),
            RpcOutput::new_with_mode(mode),
        )
    }

    /// Creates an RPC connection over arbitrary async byte streams (legacy v1 compat mode).
    pub fn from_io(
        reader: impl AsyncBufRead + Unpin + Send + 'static,
        writer: impl AsyncWrite + Unpin + Send + 'static,
    ) -> Self {
        Self::with_reader(reader, RpcOutput::with_writer(writer))
    }

    /// Opens a native JSON-RPC 2.0 stdio connection (used by `--mode jsonrpc` / `--jsonrpc`).
    pub fn stdio_jsonrpc() -> Self {
        Self::stdio_with_mode(RpcProtocolMode::JsonRpc)
    }

    /// Creates a native JSON-RPC 2.0 connection over arbitrary async byte streams.
    pub fn from_io_jsonrpc(
        reader: impl AsyncBufRead + Unpin + Send + 'static,
        writer: impl AsyncWrite + Unpin + Send + 'static,
    ) -> Self {
        Self::from_io_jsonrpc_with_budget(reader, writer, DEFAULT_RPC_QUEUE_MAX_BYTES)
    }

    /// Creates a native JSON-RPC 2.0 connection with an explicit outbound queue byte budget.
    pub fn from_io_jsonrpc_with_budget(
        reader: impl AsyncBufRead + Unpin + Send + 'static,
        writer: impl AsyncWrite + Unpin + Send + 'static,
        max_bytes: usize,
    ) -> Self {
        Self::with_reader(
            reader,
            RpcOutput::with_writer_and_budget(writer, max_bytes, RpcProtocolMode::JsonRpc),
        )
    }

    /// Creates a native `pi-rpc` v2 connection over arbitrary async byte streams.
    pub fn from_io_v2(
        reader: impl AsyncBufRead + Unpin + Send + 'static,
        writer: impl AsyncWrite + Unpin + Send + 'static,
    ) -> Self {
        Self::from_io_v2_with_budget(reader, writer, DEFAULT_RPC_QUEUE_MAX_BYTES)
    }

    /// Creates a native `pi-rpc` v2 connection with an explicit outbound queue byte budget.
    pub fn from_io_v2_with_budget(
        reader: impl AsyncBufRead + Unpin + Send + 'static,
        writer: impl AsyncWrite + Unpin + Send + 'static,
        max_bytes: usize,
    ) -> Self {
        Self::with_reader(
            reader,
            RpcOutput::with_writer_and_budget(writer, max_bytes, RpcProtocolMode::V2),
        )
    }

    pub fn protocol_mode(&self) -> RpcProtocolMode {
        self.bridge.protocol_mode()
    }

    /// Creates an in-process channel-backed RPC connection for hosts such as `pi-daemon`.
    ///
    /// Dropping the returned [`RpcChannelSender`] signals EOF to the RPC loop; dropping
    /// [`RpcChannelReceiver`] closes outbound delivery.
    pub fn channel_pair() -> (Self, RpcChannelSender, RpcChannelReceiver) {
        let (in_tx, in_rx) = mpsc::unbounded_channel::<Vec<u8>>();
        let (out_tx, out_rx) = mpsc::unbounded_channel::<Vec<u8>>();
        let output = RpcOutput::with_channel(out_tx);
        let bridge = Arc::new(RpcUiBridge::new(output));
        let (sender, commands) = mpsc::unbounded_channel();
        let reading = bridge.clone();
        let reader = tokio::spawn(async move {
            read_channel_input(in_rx, &reading, sender).await;
            reading.close();
        });
        let connection = Self {
            bridge,
            commands,
            reader,
        };
        (
            connection,
            RpcChannelSender { tx: in_tx },
            RpcChannelReceiver { rx: out_rx },
        )
    }

    fn with_reader(reader: impl AsyncBufRead + Unpin + Send + 'static, output: RpcOutput) -> Self {
        Self::with_reader_and_watermark(reader, output, crate::events::RPC_EVENT_HIGH_WATERMARK)
    }

    pub(crate) fn with_reader_and_watermark(
        reader: impl AsyncBufRead + Unpin + Send + 'static,
        output: RpcOutput,
        high_watermark: usize,
    ) -> Self {
        let mode = output.protocol_mode();
        let bridge = Arc::new(RpcUiBridge::with_high_watermark(output, high_watermark));
        let (sender, commands) = mpsc::unbounded_channel();
        let reading = bridge.clone();
        let reader = tokio::spawn(async move {
            match mode {
                RpcProtocolMode::JsonRpc => read_input_jsonrpc(reader, &reading, sender).await,
                RpcProtocolMode::V2 => read_input_v2(reader, &reading, sender).await,
                RpcProtocolMode::V1Compat => read_input(reader, &reading, sender).await,
            }
            reading.close();
        });
        Self {
            bridge,
            commands,
            reader,
        }
    }

    pub fn ui_bridge(&self) -> Arc<RpcUiBridge> {
        self.bridge.clone()
    }
}

impl Drop for RpcConnection {
    fn drop(&mut self) {
        self.bridge.close_events();
        self.bridge.close();
        self.reader.abort();
    }
}

async fn read_bounded_line(
    reader: &mut (impl AsyncBufRead + Unpin),
    max_bytes: usize,
) -> std::io::Result<Option<Vec<u8>>> {
    let mut buf = Vec::new();
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            if buf.is_empty() {
                return Ok(None);
            }
            return Ok(Some(buf));
        }
        if let Some(newline_pos) = available.iter().position(|&b| b == b'\n') {
            let take_len = newline_pos + 1;
            if buf.len().saturating_add(take_len) > max_bytes {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("RPC frame exceeds maximum size ({max_bytes} bytes)"),
                ));
            }
            buf.extend_from_slice(&available[..newline_pos]);
            reader.consume(take_len);
            if buf.last() == Some(&b'\r') {
                buf.pop();
            }
            return Ok(Some(buf));
        }
        let chunk_len = available.len();
        if buf.len().saturating_add(chunk_len) > max_bytes {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("RPC frame exceeds maximum size ({max_bytes} bytes)"),
            ));
        }
        buf.extend_from_slice(available);
        reader.consume(chunk_len);
    }
}

async fn read_input_jsonrpc(
    mut reader: impl AsyncBufRead + Unpin,
    bridge: &RpcUiBridge,
    commands: mpsc::UnboundedSender<Result<RpcInput, String>>,
) {
    loop {
        let line = match read_bounded_line(&mut reader, DEFAULT_RPC_QUEUE_MAX_BYTES).await {
            Ok(Some(line)) => line,
            Ok(None) => return,
            Err(error) => {
                let _ = commands.send(Err(error.to_string()));
                return;
            }
        };
        if line.iter().all(|b| b.is_ascii_whitespace()) {
            continue;
        }
        match parse_incoming_jsonrpc(&line) {
            IncomingJsonRpc::Response { id, result } => {
                bridge.answer_jsonrpc_response(&id, result);
            }
            IncomingJsonRpc::Request(req) => {
                if req.method == "turn/abort" {
                    bridge.cancel_pending();
                }
                if commands
                    .send(Ok(RpcInput::JsonRpc(IncomingJsonRpc::Request(req))))
                    .is_err()
                {
                    return;
                }
            }
            other => {
                if commands.send(Ok(RpcInput::JsonRpc(other))).is_err() {
                    return;
                }
            }
        }
    }
}

async fn read_input_v2(
    mut reader: impl AsyncBufRead + Unpin,
    bridge: &RpcUiBridge,
    commands: mpsc::UnboundedSender<Result<RpcInput, String>>,
) {
    loop {
        let line = match read_bounded_line(&mut reader, DEFAULT_RPC_QUEUE_MAX_BYTES).await {
            Ok(Some(line)) => line,
            Ok(None) => return,
            Err(error) => {
                let _ = commands.send(Err(error.to_string()));
                return;
            }
        };
        if line.iter().all(|b| b.is_ascii_whitespace()) {
            continue;
        }
        match serde_json::from_slice::<RpcWireEnvelope>(&line) {
            Ok(RpcWireEnvelope::Request(req)) => {
                match &req.command {
                    RpcCommand::UiResponse { request_id, value } => {
                        bridge.answer_v2_ui_response(request_id.as_ref(), value);
                        continue;
                    }
                    RpcCommand::PermissionResponse {
                        request_id,
                        decision,
                    } => {
                        bridge.answer_v2_permission_response(request_id.as_ref(), decision.clone());
                        continue;
                    }
                    RpcCommand::Abort {} => {
                        bridge.cancel_pending();
                    }
                    _ => {}
                }
                if commands.send(Ok(RpcInput::V2Request(req))).is_err() {
                    return;
                }
            }
            Ok(_) => {
                if commands
                    .send(Ok(RpcInput::Invalid(
                        "expected pi-rpc v2 request envelope (`{\"frame\":\"request\",...}`)"
                            .to_owned(),
                    )))
                    .is_err()
                {
                    return;
                }
            }
            Err(error) => {
                if commands
                    .send(Ok(RpcInput::Invalid(format!(
                        "failed to parse pi-rpc v2 frame: {error}"
                    ))))
                    .is_err()
                {
                    return;
                }
            }
        }
    }
}

async fn read_input(
    mut reader: impl AsyncBufRead + Unpin,
    bridge: &RpcUiBridge,
    commands: mpsc::UnboundedSender<Result<RpcInput, String>>,
) {
    let codec = RawRpcCodec::standard();
    let mut raw_reader = RawRpcReader::new(codec);
    loop {
        let mut line = Vec::new();
        match reader.read_until(b'\n', &mut line).await {
            Ok(0) => return,
            Err(error) => {
                let _ = commands.send(Err(error.to_string()));
                return;
            }
            Ok(_) => {}
        }
        if !dispatch_inbound_line(line, &mut raw_reader, bridge, &commands) {
            return;
        }
    }
}

async fn read_channel_input(
    mut rx: mpsc::UnboundedReceiver<Vec<u8>>,
    bridge: &RpcUiBridge,
    commands: mpsc::UnboundedSender<Result<RpcInput, String>>,
) {
    let codec = RawRpcCodec::standard();
    let mut raw_reader = RawRpcReader::new(codec);
    while let Some(line) = rx.recv().await {
        if !dispatch_inbound_line(line, &mut raw_reader, bridge, &commands) {
            return;
        }
    }
}

fn dispatch_inbound_line(
    line: Vec<u8>,
    raw_reader: &mut RawRpcReader,
    bridge: &RpcUiBridge,
    commands: &mpsc::UnboundedSender<Result<RpcInput, String>>,
) -> bool {
    let mut source = Cursor::new(line);
    let frame = match raw_reader.next(&mut source) {
        Ok(Some(frame)) => frame,
        Ok(None) => return true,
        Err(error) => {
            return commands
                .send(Ok(RpcInput::Invalid(error.to_string())))
                .is_ok();
        }
    };
    if frame.command_type() == "extension_ui_response" {
        match serde_json::from_slice::<Value>(frame.frame().as_bytes()) {
            Ok(value) if bridge.response(&value) => return true,
            Ok(_) => {}
            Err(error) => {
                return commands
                    .send(Ok(RpcInput::Invalid(error.to_string())))
                    .is_ok();
            }
        }
    }
    if frame.command_type() == "permission_response" {
        match serde_json::from_slice::<Value>(frame.frame().as_bytes()) {
            Ok(value) if bridge.permission_response(&value) => return true,
            Ok(_) => {}
            Err(error) => {
                return commands
                    .send(Ok(RpcInput::Invalid(error.to_string())))
                    .is_ok();
            }
        }
    }
    if frame.command_type() == "abort" {
        bridge.cancel_pending();
    }
    commands.send(Ok(RpcInput::Frame(frame))).is_ok()
}

#[cfg(test)]
mod connection_tests;

#[cfg(test)]
mod tests {
    use super::*;

    use pi_contract::{
        PluginContextEpoch, PluginContextError, PresentationMode, UiWidgetPlacement,
    };
    use pi_session::{PiPluginContext, PluginContextBinding};
    use tokio::io::AsyncWriteExt;

    #[tokio::test]
    async fn semantic_notifications_use_pi_wire_before_session_startup_and_retire() {
        let (writer, reader) = tokio::io::duplex(8192);
        let bridge = Arc::new(RpcUiBridge::new(RpcOutput::with_writer(writer)));
        let epoch = PluginContextEpoch::new(Arc::new(
            PiPluginContext::new(PresentationMode::Rpc, PluginContextBinding::new())
                .with_ui_bridge(bridge.clone()),
        ));
        let ui = epoch.context().ui;
        let cases = [
            (
                UiNotification::Notify {
                    message: "ready".into(),
                    level: None,
                },
                json!({"method":"notify", "message":"ready"}),
            ),
            (
                UiNotification::Notify {
                    message: "info".into(),
                    level: Some(NoticeLevel::Info),
                },
                json!({"method":"notify", "message":"info", "notifyType":"info"}),
            ),
            (
                UiNotification::Status {
                    key: "job".into(),
                    text: Some("running".into()),
                },
                json!({"method":"setStatus", "statusKey":"job", "statusText":"running"}),
            ),
            (
                UiNotification::Status {
                    key: "job".into(),
                    text: Some(String::new()),
                },
                json!({"method":"setStatus", "statusKey":"job", "statusText":""}),
            ),
            (
                UiNotification::Status {
                    key: "job".into(),
                    text: None,
                },
                json!({"method":"setStatus", "statusKey":"job"}),
            ),
            (
                UiNotification::Widget {
                    key: "job".into(),
                    lines: Some(vec!["第一行".into(), "second".into()]),
                    placement: None,
                },
                json!({"method":"setWidget", "widgetKey":"job", "widgetLines":["第一行", "second"]}),
            ),
            (
                UiNotification::Widget {
                    key: "job".into(),
                    lines: Some(vec![]),
                    placement: Some(UiWidgetPlacement::AboveEditor),
                },
                json!({"method":"setWidget", "widgetKey":"job", "widgetLines":[], "widgetPlacement":"aboveEditor"}),
            ),
            (
                UiNotification::Widget {
                    key: "job".into(),
                    lines: None,
                    placement: Some(UiWidgetPlacement::BelowEditor),
                },
                json!({"method":"setWidget", "widgetKey":"job", "widgetPlacement":"belowEditor"}),
            ),
            (
                UiNotification::Title {
                    title: "项目".into(),
                },
                json!({"method":"setTitle", "title":"项目"}),
            ),
            (
                UiNotification::EditorText {
                    text: "draft\nnext".into(),
                },
                json!({"method":"set_editor_text", "text":"draft\nnext"}),
            ),
        ];
        for (notification, _) in &cases {
            ui.notification(notification.clone()).unwrap();
        }
        bridge.flush().await.unwrap();
        let mut lines = tokio::io::BufReader::new(reader).lines();
        let mut ids = std::collections::HashSet::new();
        for (_, expected) in cases {
            let mut request: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            let object = request.as_object_mut().unwrap();
            assert_eq!(object.remove("type"), Some(json!("extension_ui_request")));
            let id = object.remove("id").unwrap();
            assert!(ids.insert(id.as_str().unwrap().to_owned()));
            assert_eq!(request, expected);
        }
        assert!(bridge.state.lock().unwrap().pending.is_empty());
        epoch.retire();
        assert!(matches!(
            ui.notification(UiNotification::Title {
                title: "late".into()
            }),
            Err(PluginContextError::Retired)
        ));
    }

    #[tokio::test]
    async fn dialog_wire_distinguishes_omitted_and_empty_optional_text() {
        let (writer, reader) = tokio::io::duplex(4096);
        let bridge = Arc::new(RpcUiBridge::new(RpcOutput::with_writer(writer)));
        let mut lines = tokio::io::BufReader::new(reader).lines();
        for (request, field, expected) in [
            (
                UiDialogRequest::Input {
                    title: "input".into(),
                    placeholder: None,
                },
                "placeholder",
                None,
            ),
            (
                UiDialogRequest::Input {
                    title: "input".into(),
                    placeholder: Some(String::new()),
                },
                "placeholder",
                Some(json!("")),
            ),
            (
                UiDialogRequest::Editor {
                    title: "editor".into(),
                    prefill: None,
                },
                "prefill",
                None,
            ),
            (
                UiDialogRequest::Editor {
                    title: "editor".into(),
                    prefill: Some(String::new()),
                },
                "prefill",
                Some(json!("")),
            ),
        ] {
            let asking = bridge.clone();
            let pending = tokio::spawn(async move { asking.dialog(request, None).await });
            let wire: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(wire.get(field), expected.as_ref());
            bridge.response(
                &json!({"type":"extension_ui_response", "id":wire["id"], "cancelled":true}),
            );
            assert_eq!(
                pending.await.unwrap().unwrap(),
                Some(UiDialogResponse::Cancelled)
            );
        }
    }

    #[tokio::test]
    async fn confirmation_is_correlated_and_disconnect_fails_closed() {
        let (input, mut client_input) = tokio::io::duplex(4096);
        let (output, client_output) = tokio::io::duplex(4096);
        let connection = RpcConnection::with_reader(
            tokio::io::BufReader::new(input),
            RpcOutput::with_writer(output),
        );
        let bridge = connection.ui_bridge();
        let mut output = tokio::io::BufReader::new(client_output).lines();
        let request_bridge = bridge.clone();
        let pending = tokio::spawn(async move {
            request_bridge
                .confirm("permission".into(), "write?".into())
                .await
        });
        let request: Value =
            serde_json::from_str(&output.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!(request["method"], "confirm");
        client_input
            .write_all(
                b"{\"type\":\"extension_ui_response\",\"id\":\"unknown\",\"confirmed\":true}\n",
            )
            .await
            .unwrap();
        assert!(!pending.is_finished());
        client_input
            .write_all(
                format!(
                    "{}\n",
                    json!({"type":"extension_ui_response", "id":request["id"], "confirmed":true})
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        assert_eq!(pending.await.unwrap().unwrap(), Some(true));
        let request_bridge = bridge.clone();
        let pending = tokio::spawn(async move {
            request_bridge
                .confirm("permission".into(), "write again?".into())
                .await
        });
        output.next_line().await.unwrap();
        drop(client_input);
        assert_eq!(pending.await.unwrap().unwrap(), Some(false));
        assert_eq!(
            bridge
                .confirm("closed".into(), "closed".into())
                .await
                .unwrap(),
            Some(false)
        );
    }

    #[tokio::test]
    async fn dropped_confirmation_releases_its_response_slot() {
        let bridge = Arc::new(RpcUiBridge::new(RpcOutput::with_writer(tokio::io::sink())));
        let requesting = bridge.clone();
        let request = tokio::spawn(async move {
            requesting
                .confirm("permission".into(), "write?".into())
                .await
        });
        tokio::task::yield_now().await;
        assert_eq!(bridge.state.lock().unwrap().pending.len(), 1);
        request.abort();
        let _ = request.await;
        assert!(bridge.state.lock().unwrap().pending.is_empty());
    }

    #[tokio::test]
    async fn concurrent_dialogs_correlate_typed_answers_and_preserve_empty_text() {
        let (writer, reader) = tokio::io::duplex(4096);
        let bridge = Arc::new(RpcUiBridge::new(RpcOutput::with_writer(writer)));
        let mut lines = tokio::io::BufReader::new(reader).lines();
        let mut requests = Vec::new();
        for request in [
            UiDialogRequest::Select {
                title: "pick".into(),
                options: vec!["one".into(), "two".into()],
            },
            UiDialogRequest::Input {
                title: "type".into(),
                placeholder: Some("empty is valid".into()),
            },
            UiDialogRequest::Editor {
                title: "edit".into(),
                prefill: Some("old\ntext".into()),
            },
        ] {
            let asking = bridge.clone();
            let pending = tokio::spawn(async move { asking.dialog(request, None).await });
            let wire: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            requests.push((wire, pending));
        }
        assert_eq!(requests[0].0["options"], json!(["one", "two"]));
        assert_eq!(requests[1].0["placeholder"], "empty is valid");
        assert_eq!(requests[2].0["prefill"], "old\ntext");
        // Answer in reverse order, with a deliberately unrelated approval first.
        bridge
            .response(&json!({"type":"extension_ui_response", "id":"unrelated", "confirmed":true}));
        assert!(requests.iter().all(|(_, pending)| !pending.is_finished()));
        for ((wire, pending), answer) in requests.into_iter().rev().zip(["new\ntext", "", "two"]) {
            bridge.response(
                &json!({"type":"extension_ui_response", "id":wire["id"], "value":answer}),
            );
            assert_eq!(
                pending.await.unwrap().unwrap(),
                Some(UiDialogResponse::Value(answer.into()))
            );
        }
        assert!(bridge.state.lock().unwrap().pending.is_empty());
    }

    #[tokio::test]
    async fn timeout_and_cancellation_remove_dialogs_before_late_responses() {
        let (writer, reader) = tokio::io::duplex(4096);
        let bridge = Arc::new(RpcUiBridge::new(RpcOutput::with_writer(writer)));
        let mut lines = tokio::io::BufReader::new(reader).lines();
        let asking = bridge.clone();
        let timed = tokio::spawn(async move {
            asking
                .dialog(
                    UiDialogRequest::Input {
                        title: "timed".into(),
                        placeholder: None,
                    },
                    Some(10),
                )
                .await
        });
        let old: Value = serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!(old["timeout"], 10);
        assert_eq!(
            timed.await.unwrap().unwrap(),
            Some(UiDialogResponse::Cancelled)
        );
        assert!(bridge.state.lock().unwrap().pending.is_empty());
        let asking = bridge.clone();
        let active = tokio::spawn(async move {
            asking
                .dialog(
                    UiDialogRequest::Editor {
                        title: "next".into(),
                        prefill: None,
                    },
                    None,
                )
                .await
        });
        let new: Value = serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
        assert!(new.get("timeout").is_none());
        bridge.response(&json!({"type":"extension_ui_response", "id":old["id"], "value":"stale"}));
        assert_eq!(bridge.state.lock().unwrap().pending.len(), 1);
        bridge.response(&json!({"type":"extension_ui_response", "id":new["id"], "value":"discarded", "cancelled":true}));
        assert_eq!(
            active.await.unwrap().unwrap(),
            Some(UiDialogResponse::Cancelled)
        );
    }

    #[tokio::test]
    async fn startup_notices_are_written_before_the_next_question() {
        let (writer, reader) = tokio::io::duplex(4096);
        let bridge = Arc::new(RpcUiBridge::new(RpcOutput::with_writer(writer)));
        let mut lines = tokio::io::BufReader::new(reader).lines();
        assert!(
            bridge
                .notify(NoticeLevel::Warning, "startup".into())
                .unwrap()
        );
        let asking = bridge.clone();
        let pending = tokio::spawn(async move {
            asking
                .dialog(
                    UiDialogRequest::Input {
                        title: "startup question".into(),
                        placeholder: None,
                    },
                    None,
                )
                .await
        });
        let notice: Value =
            serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!(notice["method"], "notify");
        assert_eq!(notice["message"], "startup");
        assert_eq!(notice["notifyType"], "warning");
        let question: Value =
            serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!(question["method"], "input");
        bridge.close();
        assert_eq!(
            pending.await.unwrap().unwrap(),
            Some(UiDialogResponse::Cancelled)
        );
    }

    #[tokio::test]
    async fn permission_prompt_correlates_decisions_and_fails_closed_on_disconnect() {
        let (input, mut client_input) = tokio::io::duplex(4096);
        let (output, client_output) = tokio::io::duplex(4096);
        let connection = RpcConnection::with_reader(
            tokio::io::BufReader::new(input),
            RpcOutput::with_writer(output),
        );
        let bridge = connection.ui_bridge();
        let mut output = tokio::io::BufReader::new(client_output).lines();

        let cases = [
            (
                "perm-1",
                json!({"type":"permission_response","id":"perm-1","decision":"allow_once"}),
                InteractiveApprovalDecision::AllowOnce,
            ),
            (
                "perm-2",
                json!({"type":"permission_response","id":"perm-2","decision":"allow_session"}),
                InteractiveApprovalDecision::AllowSession,
            ),
            (
                "perm-3",
                json!({"type":"permission_response","id":"perm-3","decision":"allow_always","rule":"Bash(cargo test:*)"}),
                InteractiveApprovalDecision::AllowAlways {
                    rule: Some("Bash(cargo test:*)".into()),
                },
            ),
            (
                "perm-4",
                json!({"type":"permission_response","id":"perm-4","decision":"reject","reason":"not now"}),
                InteractiveApprovalDecision::Reject {
                    reason: Some("not now".into()),
                },
            ),
        ];

        for (id, response_wire, expected) in cases {
            let prompt_bridge = bridge.clone();
            let (_abort, signal) = pi_core::AbortHandle::new();
            let pending = tokio::spawn(async move {
                prompt_bridge
                    .prompt(
                        InteractiveApprovalRequest {
                            request_id: id.into(),
                            tool_call_id: "call-1".into(),
                            tool_name: "bash".into(),
                            args: json!({"command": "cargo test"}),
                            summary: "Run `cargo test`".into(),
                            risk: pi_agent::permissions::InteractiveApprovalRisk::Medium,
                            suggested_rule: Some("Bash(cargo test:*)".into()),
                            mode: pi_agent::permissions::OwnerPermissionMode::Default,
                            is_subagent: true,
                            source_session_id: Some("child-1".into()),
                        },
                        signal,
                    )
                    .await
            });
            let request: Value =
                serde_json::from_str(&output.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(request["type"], "permission_request");
            assert_eq!(request["id"], id);
            assert_eq!(request["toolName"], "bash");
            assert_eq!(request["isSubagent"], true);
            assert_eq!(request["suggestedRule"], "Bash(cargo test:*)");
            assert_eq!(request["sourceSessionId"], "child-1");

            // Unknown ID must be ignored without resolving the active prompt.
            client_input
                .write_all(
                    b"{\"type\":\"permission_response\",\"id\":\"wrong-id\",\"decision\":\"allow_once\"}\n",
                )
                .await
                .unwrap();
            tokio::task::yield_now().await;
            assert!(!pending.is_finished());

            client_input
                .write_all(format!("{response_wire}\n").as_bytes())
                .await
                .unwrap();
            assert_eq!(pending.await.unwrap(), expected);
        }

        // AbortSignal cancellation must fail closed and release the slot.
        let prompt_bridge = bridge.clone();
        let (abort, signal) = pi_core::AbortHandle::new();
        let pending = tokio::spawn(async move {
            prompt_bridge
                .prompt(
                    InteractiveApprovalRequest {
                        request_id: "perm-abort".into(),
                        tool_call_id: "call-abort".into(),
                        tool_name: "bash".into(),
                        args: json!({"command": "rm -rf /tmp/x"}),
                        summary: "Run rm".into(),
                        risk: pi_agent::permissions::InteractiveApprovalRisk::High,
                        suggested_rule: None,
                        mode: pi_agent::permissions::OwnerPermissionMode::Default,
                        is_subagent: false,
                        source_session_id: None,
                    },
                    signal,
                )
                .await
        });
        let _ = output.next_line().await.unwrap().unwrap();
        abort.abort();
        assert!(matches!(
            pending.await.unwrap(),
            InteractiveApprovalDecision::Reject { .. }
        ));
        assert!(bridge.state.lock().unwrap().pending_permissions.is_empty());

        // EOF/disconnect must also fail closed.
        let prompt_bridge = bridge.clone();
        let (_abort, signal) = pi_core::AbortHandle::new();
        let pending = tokio::spawn(async move {
            prompt_bridge
                .prompt(
                    InteractiveApprovalRequest {
                        request_id: "perm-eof".into(),
                        tool_call_id: "call-eof".into(),
                        tool_name: "write".into(),
                        args: json!({"path": "a.rs"}),
                        summary: "Write a.rs".into(),
                        risk: pi_agent::permissions::InteractiveApprovalRisk::Medium,
                        suggested_rule: None,
                        mode: pi_agent::permissions::OwnerPermissionMode::Default,
                        is_subagent: false,
                        source_session_id: None,
                    },
                    signal,
                )
                .await
        });
        let _ = output.next_line().await.unwrap().unwrap();
        drop(client_input);
        assert!(matches!(
            pending.await.unwrap(),
            InteractiveApprovalDecision::Reject { .. }
        ));
    }

    #[tokio::test]
    async fn channel_pair_delivers_individual_frames_and_tracks_pending_snapshot() {
        let (mut connection, sender, mut receiver) = RpcConnection::channel_pair();
        let bridge = connection.ui_bridge();

        assert_eq!(
            bridge.pending_requests_snapshot(),
            PendingRpcUiSnapshot::default()
        );

        // Enqueue both an extension UI dialog and an interactive permission prompt.
        let ui_bridge = bridge.clone();
        let dialog_task = tokio::spawn(async move {
            ui_bridge
                .dialog(
                    UiDialogRequest::Confirm {
                        title: "Confirm action".into(),
                        message: "Proceed?".into(),
                    },
                    None,
                )
                .await
                .unwrap()
        });
        let dialog_frame = receiver.recv_json().await.unwrap().unwrap();
        assert_eq!(dialog_frame["type"], "extension_ui_request");
        let dialog_id = dialog_frame["id"].as_str().unwrap().to_owned();

        let perm_bridge = bridge.clone();
        let (_abort, signal) = pi_core::AbortHandle::new();
        let perm_task = tokio::spawn(async move {
            perm_bridge
                .prompt(
                    InteractiveApprovalRequest {
                        request_id: "perm-snap-1".into(),
                        tool_call_id: "call-snap-1".into(),
                        tool_name: "bash".into(),
                        args: json!({"command": "git status"}),
                        summary: "Run git status".into(),
                        risk: pi_agent::permissions::InteractiveApprovalRisk::Low,
                        suggested_rule: None,
                        mode: pi_agent::permissions::OwnerPermissionMode::Default,
                        is_subagent: false,
                        source_session_id: None,
                    },
                    signal,
                )
                .await
        });
        let perm_frame = receiver.recv_json().await.unwrap().unwrap();
        assert_eq!(perm_frame["type"], "permission_request");
        assert_eq!(perm_frame["id"], "perm-snap-1");

        // Pending snapshot must contain both live wire payloads.
        let snapshot = bridge.pending_requests_snapshot();
        assert_eq!(snapshot.extension_ui.len(), 1);
        assert_eq!(snapshot.extension_ui[0]["id"], dialog_id);
        assert_eq!(snapshot.permissions.len(), 1);
        assert_eq!(snapshot.permissions[0]["id"], "perm-snap-1");

        // `has_pending_interaction` must match only the exact `(msg_type, id)` pair.
        assert!(bridge.has_pending_interaction("extension_ui_response", &dialog_id));
        assert!(!bridge.has_pending_interaction("permission_response", &dialog_id));
        assert!(bridge.has_pending_interaction("permission_response", "perm-snap-1"));
        assert!(!bridge.has_pending_interaction("extension_ui_response", "perm-snap-1"));
        assert!(!bridge.has_pending_interaction("permission_response", "forged"));
        assert!(!bridge.has_pending_interaction("permission_response", ""));
        assert!(!bridge.has_pending_interaction("bash", "perm-snap-1"));

        // Regular commands pass through to `connection.commands`.
        sender
            .send_json(&json!({"id": "cmd-1", "type": "get_state"}))
            .unwrap();
        let inbound = connection.commands.recv().await.unwrap().unwrap();
        match inbound {
            RpcInput::Frame(frame) => assert_eq!(frame.command_type(), "get_state"),
            RpcInput::V2Request(req) => panic!("unexpected v2 request on v1 channel: {req:?}"),
            RpcInput::JsonRpc(frame) => panic!("unexpected jsonrpc frame on v1 channel: {frame:?}"),
            RpcInput::Invalid(err) => panic!("unexpected invalid frame: {err}"),
        }

        // Resolving both clears them from the snapshot.
        sender
            .send_json(&json!({
                "type": "extension_ui_response",
                "id": dialog_id,
                "confirmed": true
            }))
            .unwrap();
        assert_eq!(
            dialog_task.await.unwrap(),
            Some(UiDialogResponse::Confirmed(true))
        );

        sender
            .send_json(&json!({
                "type": "permission_response",
                "id": "perm-snap-1",
                "decision": "allow_once"
            }))
            .unwrap();
        assert_eq!(
            perm_task.await.unwrap(),
            InteractiveApprovalDecision::AllowOnce
        );
        assert_eq!(
            bridge.pending_requests_snapshot(),
            PendingRpcUiSnapshot::default()
        );
        assert!(!bridge.has_pending_interaction("extension_ui_response", &dialog_id));
        assert!(!bridge.has_pending_interaction("permission_response", "perm-snap-1"));
    }
}
