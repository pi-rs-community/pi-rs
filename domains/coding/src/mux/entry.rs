//! Live in-memory interactive session entry (`InteractiveSessionEntry`), RPC channel pumping,
//! and SQLite lease parking.

use super::*;

/// RAII subscription counter guard for tracking attached clients per session.
pub struct SubscriberGuard {
    counter: Arc<AtomicUsize>,
    last_active_at: Arc<Mutex<Instant>>,
}

impl Drop for SubscriberGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::AcqRel);
        *self
            .last_active_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Instant::now();
    }
}

type PendingRpcResponses = Arc<Mutex<HashMap<String, oneshot::Sender<(Value, u64)>>>>;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct LocalSessionOverrides {
    pub(crate) system_prompt: Option<String>,
    pub(crate) trust_override: Option<bool>,
    pub(crate) ephemeral_mcp_servers: Vec<EphemeralMcpServer>,
    pub(crate) extensions: Vec<PathBuf>,
}

impl LocalSessionOverrides {
    pub(crate) fn from_create_request(req: &CreateMuxSessionRequest) -> Self {
        Self {
            system_prompt: req.system_prompt.clone(),
            trust_override: req.trust_override,
            ephemeral_mcp_servers: req.ephemeral_mcp_servers.clone(),
            extensions: req.extensions.clone(),
        }
    }

    pub(crate) fn from_subscribe_request(req: &SubscribeMuxSessionRequest) -> Self {
        Self {
            system_prompt: req.system_prompt.clone(),
            trust_override: req.trust_override,
            ephemeral_mcp_servers: req.ephemeral_mcp_servers.clone(),
            extensions: req.extensions.clone(),
        }
    }

    pub(crate) fn conflicts_with_subscribe(&self, req: &SubscribeMuxSessionRequest) -> bool {
        if let Some(ref sp) = req.system_prompt
            && self.system_prompt.as_deref() != Some(sp.as_str())
        {
            return true;
        }
        if let Some(trust) = req.trust_override
            && self.trust_override != Some(trust)
        {
            return true;
        }
        if !req.ephemeral_mcp_servers.is_empty()
            && self.ephemeral_mcp_servers != req.ephemeral_mcp_servers
        {
            return true;
        }
        if !req.extensions.is_empty() && self.extensions != req.extensions {
            return true;
        }
        false
    }
}

/// One live interactive coding session hosted in-memory inside [`CodingSessionPool`].
pub struct InteractiveSessionEntry {
    pub session_id: String,
    pub(crate) session_kind: SessionKind,
    pub(crate) ephemeral: bool,
    pub(crate) parent_session_id: Option<String>,
    pub(crate) cwd: PathBuf,
    pub(crate) workspace_preset: Option<String>,
    pub(crate) jsonl_path: Option<PathBuf>,
    pub(crate) local_overrides: LocalSessionOverrides,
    owner_manager: SessionManager,
    pub(crate) session: Session,
    rpc_sender: RpcChannelSender,
    pub(crate) rpc_ui: Arc<RpcUiBridge>,
    permissions: Arc<InteractivePermissionController>,
    hub: Arc<SessionBroadcastHub>,
    pending_responses: PendingRpcResponses,
    shutdown_tx: watch::Sender<bool>,
    rpc_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    pump_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    active_subscribers: Arc<AtomicUsize>,
    last_active_at: Arc<Mutex<Instant>>,
    catalog_stale: AtomicBool,
    readiness_rx: watch::Receiver<bool>,
    _sqlite_lease: Option<SessionLease>,
}

impl InteractiveSessionEntry {
    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    pub fn session_kind(&self) -> SessionKind {
        self.session_kind
    }

    pub fn is_ephemeral(&self) -> bool {
        self.ephemeral
    }

    pub fn parent_session_id(&self) -> Option<&str> {
        self.parent_session_id.as_deref()
    }

    pub fn cwd(&self) -> &Path {
        &self.cwd
    }

    pub fn workspace_preset(&self) -> Option<&str> {
        self.workspace_preset.as_deref()
    }

    pub fn jsonl_path(&self) -> Option<&Path> {
        self.jsonl_path.as_deref()
    }

    pub fn session(&self) -> &Session {
        &self.session
    }

    pub fn permissions(&self) -> &Arc<InteractivePermissionController> {
        &self.permissions
    }

    pub fn ui_bridge(&self) -> &Arc<RpcUiBridge> {
        &self.rpc_ui
    }

    pub fn hub(&self) -> &Arc<SessionBroadcastHub> {
        &self.hub
    }

    pub fn active_subscribers(&self) -> usize {
        self.active_subscribers.load(Ordering::Acquire)
    }

    pub fn is_idle(&self) -> bool {
        self.session.is_idle()
    }

    pub fn has_pending_interactions(&self) -> bool {
        let pending = self.rpc_ui.pending_requests_snapshot();
        !pending.permissions.is_empty() || !pending.extension_ui.is_empty()
    }

    pub fn idle_for(&self) -> Duration {
        self.last_active_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .elapsed()
    }

    pub fn touch(&self) {
        *self
            .last_active_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Instant::now();
    }

    pub fn mark_catalog_stale(&self) {
        self.catalog_stale.store(true, Ordering::Release);
    }

    pub fn is_catalog_stale(&self) -> bool {
        self.catalog_stale.load(Ordering::Acquire)
    }

    /// Awaits background generation readiness (for example async MCP/JS handshakes) before
    /// starting a turn or executing an unknown slash command.
    pub async fn wait_until_ready(&self) {
        let mut rx = self.readiness_rx.clone();
        while !*rx.borrow_and_update() {
            if rx.changed().await.is_err() {
                break;
            }
        }
    }

    pub fn acquire_subscriber_guard(&self) -> SubscriberGuard {
        self.active_subscribers.fetch_add(1, Ordering::AcqRel);
        self.touch();
        SubscriberGuard {
            counter: Arc::clone(&self.active_subscribers),
            last_active_at: Arc::clone(&self.last_active_at),
        }
    }

    /// Sends one standard `pi-rpc` JSON command and awaits its correlated response frame.
    pub async fn send_rpc_command(
        &self,
        command: Value,
        timeout: Duration,
    ) -> Result<Value, MuxError> {
        let (response, _seq) = self.send_rpc_command_with_seq(command, timeout).await?;
        Ok(response)
    }

    /// Sends one standard `pi-rpc` JSON command and returns both the response AND the exact
    /// linearizable [`SessionBroadcastHub`] `seq` at the moment the response passed through
    /// the ordered FIFO RPC output pump.
    pub async fn send_rpc_command_with_seq(
        &self,
        mut command: Value,
        timeout: Duration,
    ) -> Result<(Value, u64), MuxError> {
        self.touch();
        if command
            .get("type")
            .and_then(Value::as_str)
            .is_some_and(|t| matches!(t, "prompt" | "steer" | "follow_up"))
        {
            self.wait_until_ready().await;
            self.touch();
        }
        let Some(obj) = command.as_object_mut() else {
            return Err(MuxError::InvalidInput(
                "RPC command payload must be a JSON object".to_owned(),
            ));
        };
        let wire_id = format!("rgw_{}", Uuid::now_v7());
        obj.insert("id".to_owned(), Value::String(wire_id.clone()));

        let (tx, rx) = oneshot::channel();
        {
            self.pending_responses
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(wire_id.clone(), tx);
        }

        if let Err(err) = self.rpc_sender.send_json(&command) {
            self.pending_responses
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(&wire_id);
            return Err(MuxError::Storage(format!(
                "failed sending RPC command to session {}: {err}",
                self.session_id
            )));
        }

        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok((mut response, hub_seq))) => {
                if let Some(map) = response.as_object_mut() {
                    map.remove("id");
                }
                self.touch();
                Ok((response, hub_seq))
            }
            Ok(Err(_)) => Err(MuxError::Storage(format!(
                "interactive session {} closed before answering RPC command",
                self.session_id
            ))),
            Err(_) => {
                self.pending_responses
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .remove(&wire_id);
                Err(MuxError::Storage(format!(
                    "RPC command timed out after {}s on session {}",
                    timeout.as_secs(),
                    self.session_id
                )))
            }
        }
    }

    /// Sends a fire-and-forget raw RPC frame (`permission_response` or `extension_ui_response`)
    /// only when it matches a live pending interaction on [`RpcUiBridge`], and notifies sibling
    /// subscribers that the prompt has been resolved.
    pub fn send_rpc_raw(&self, payload: Value, actor_device: &str) -> Result<(), MuxError> {
        self.touch();
        let msg_type = payload.get("type").and_then(Value::as_str).unwrap_or("");
        if !matches!(msg_type, "permission_response" | "extension_ui_response") {
            return Err(MuxError::PermissionDenied(format!(
                "raw RPC frames only allow `permission_response` or `extension_ui_response` (got `{msg_type}`)"
            )));
        }
        let id = payload
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                MuxError::PermissionDenied(format!(
                    "`{msg_type}` requires a non-empty pending interaction `id`"
                ))
            })?;
        if !self.rpc_ui.has_pending_interaction(msg_type, id) {
            return Err(MuxError::PermissionDenied(format!(
                "no pending `{msg_type}` interaction with id `{id}` on session {}",
                self.session_id
            )));
        }
        let interaction_id = id.to_owned();

        self.rpc_sender.send_json(&payload).map_err(|err| {
            MuxError::Storage(format!(
                "failed sending raw RPC frame to session {}: {err}",
                self.session_id
            ))
        })?;

        self.hub
            .publish_interaction_resolved(interaction_id, actor_device.to_owned());
        Ok(())
    }

    /// Captures a linearizable `pi-rpc`-compatible snapshot whose `(epoch, seq)` is recorded
    /// atomically in FIFO order inside the session's RPC output pump at the exact moment
    /// `get_messages` passes through (zero skipped or duplicated events across `(seq, live]`).
    pub async fn snapshot(&self) -> Result<(u64, u64, InteractiveSessionSnapshot), MuxError> {
        let (state_resp, _) = self
            .send_rpc_command_with_seq(json!({"type": "get_state"}), INTERNAL_RPC_TIMEOUT)
            .await?;
        let (messages_resp, seq) = self
            .send_rpc_command_with_seq(json!({"type": "get_messages"}), INTERNAL_RPC_TIMEOUT)
            .await?;
        let pending = self.rpc_ui.pending_requests_snapshot();
        let epoch = self.hub.epoch();

        Ok((
            epoch,
            seq,
            InteractiveSessionSnapshot {
                session_id: self.session_id.clone(),
                profile: SessionProfile::Interactive,
                session_kind: self.session_kind,
                parent_session_id: self.parent_session_id.clone(),
                cwd: self.cwd.clone(),
                workspace_preset: self.workspace_preset.clone(),
                jsonl_path: self.jsonl_path.clone(),
                state: state_resp.get("data").cloned().unwrap_or(Value::Null),
                messages: messages_resp
                    .get("data")
                    .and_then(|d| d.get("messages"))
                    .cloned()
                    .unwrap_or_else(|| Value::Array(Vec::new())),
                pending_permissions: pending.permissions,
                pending_extension_ui: pending.extension_ui,
            },
        ))
    }

    /// Gracefully terminates the hosted RPC loop, closes the managed session (running
    /// `session_shutdown` hooks and releasing the SQLite lease), and fails any waiting callers.
    pub async fn shutdown(&self, reason: &str) {
        let _ = self.shutdown_tx.send(true);
        self.session.abort();
        self.session.abort_shell();
        let rpc_handle = self
            .rpc_task
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(mut handle) = rpc_handle
            && tokio::time::timeout(Duration::from_millis(500), &mut handle)
                .await
                .is_err()
        {
            handle.abort();
            let _ = handle.await;
        }
        let pump_handle = self
            .pump_task
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(handle) = pump_handle {
            handle.abort();
            let _ = handle.await;
        }
        {
            let mut pending = self
                .pending_responses
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            pending.clear();
        }
        let _ = self.owner_manager.close_session(&self.session).await;
        self.hub.publish_closed(reason);
    }

    pub(crate) fn persisted_updated_at_ms(&self, fallback_now_ms: i64) -> i64 {
        if let Ok(doc) = self.session.history().shared_document() {
            if let Some(last) = doc.entries.last() {
                return last.timestamp_ms;
            }
            if doc.header.created_at > 0 {
                return doc.header.created_at;
            }
        }
        self.jsonl_path
            .as_deref()
            .and_then(file_mtime_ms)
            .unwrap_or(fallback_now_ms)
    }

    /// Parks an idle session cleanly, emitting `session/parked` instead of `session_closed`
    /// and releasing its SQLite lease so other processes can acquire it without contention.
    pub async fn park(&self, updated_at_ms: i64) {
        let _ = self.shutdown_tx.send(true);
        let rpc_handle = self
            .rpc_task
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(mut handle) = rpc_handle
            && tokio::time::timeout(Duration::from_millis(500), &mut handle)
                .await
                .is_err()
        {
            handle.abort();
            let _ = handle.await;
        }
        let pump_handle = self
            .pump_task
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(handle) = pump_handle {
            handle.abort();
            let _ = handle.await;
        }
        {
            let mut pending = self
                .pending_responses
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            pending.clear();
        }
        let _ = self.owner_manager.close_session(&self.session).await;
        self.hub.publish_parked(updated_at_ms);
    }
}

impl Drop for InteractiveSessionEntry {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(handle) = self
            .rpc_task
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        {
            handle.abort();
        }
        if let Some(handle) = self
            .pump_task
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        {
            handle.abort();
        }
    }
}

impl CodingSessionPool {
    pub(crate) fn build_permission_controller(
        &self,
        config: &Config,
        requested_mode: Option<OwnerPermissionMode>,
        rpc_ui: Arc<RpcUiBridge>,
    ) -> Arc<InteractivePermissionController> {
        let trusted = config.trust_override.unwrap_or_else(|| {
            self.project_trust
                .evaluate_resource_access(&config.cwd)
                .is_ok_and(|eval| matches!(eval, crate::ProjectTrustEvaluation::Known(true)))
        });
        let loaded = self.settings.load(&config.settings_context(trusted));
        let perms = &loaded.effective().permissions;
        let settings_mode = perms
            .default_mode
            .as_deref()
            .and_then(|raw| raw.parse::<OwnerPermissionMode>().ok());
        let initial_mode = requested_mode
            .or(settings_mode)
            .unwrap_or(OwnerPermissionMode::Default);
        let initial_rules = PermissionRuleSet {
            deny: perms.deny.clone(),
            ask: perms.ask.clone(),
            allow: perms.allow.clone(),
        };
        Arc::new(
            InteractivePermissionController::new(initial_mode, initial_rules)
                .with_rule_store(Arc::new(crate::SettingsPermissionRuleStore(
                    self.settings.clone(),
                )))
                .with_approver(rpc_ui)
                .with_fail_closed_without_ui(false),
        )
    }

    pub(crate) fn build_session_manager(
        &self,
        config: Config,
        rpc_ui: Arc<RpcUiBridge>,
        permissions: Arc<InteractivePermissionController>,
    ) -> SessionManager {
        let project_trust = if config.trust_override != self.base_config.trust_override {
            let default_trust = self
                .settings
                .load(&config.settings_context(false))
                .default_project_trust();
            ProjectTrustService::new(
                &config.agent_dir,
                config.trust_override,
                false,
                default_trust,
            )
            .map(|(trust, _)| trust)
            .unwrap_or_else(|_| self.project_trust.clone())
        } else {
            self.project_trust.clone()
        };

        let mut factory = ProductSessionFactory::new(config, project_trust, self.settings.clone())
            .with_workspace_cache(Arc::clone(&self.workspace_cache))
            .with_plugin_context(PresentationMode::Rpc, PluginContextBinding::new())
            .with_plugin_ui_bridge(rpc_ui.clone())
            .with_permission_controller(permissions)
            .with_generation_binding(move |generation| {
                if generation.catalog().execution_origin() == SessionExecutionOrigin::User {
                    rpc_ui.bind_generation(generation);
                }
            });
        if let Some(ref repo) = self.sqlite_repo {
            factory = factory
                .with_sqlite_repo(Arc::clone(repo))
                .with_explicit_jsonl_persistence(false);
        }
        if let Some(ref budget) = self.budget_service {
            factory = factory.with_budget_service(Arc::clone(budget));
        }
        if let Some(ref js_host) = self.js_plugin_host {
            factory = factory.with_js_plugin_host(Arc::clone(js_host));
        }
        if let Some(ref oauth) = self.mcp_oauth_host {
            factory = factory.with_mcp_oauth_host(Arc::clone(oauth));
        }
        SessionManager::new(factory)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn spawn_hosted_entry(
        &self,
        owner_manager: SessionManager,
        session: Session,
        session_kind: SessionKind,
        ephemeral: bool,
        parent_session_id: Option<String>,
        cwd: PathBuf,
        workspace_preset: Option<String>,
        jsonl_path: Option<PathBuf>,
        local_overrides: LocalSessionOverrides,
        connection: RpcConnection,
        rpc_sender: RpcChannelSender,
        mut rpc_receiver: RpcChannelReceiver,
        rpc_ui: Arc<RpcUiBridge>,
        permissions: Arc<InteractivePermissionController>,
    ) -> Arc<InteractiveSessionEntry> {
        let session_id = session.id().to_string();
        let epoch = self.epoch_counter.fetch_add(1, Ordering::AcqRel);
        let hub = Arc::new(SessionBroadcastHub::new(session_id.clone(), epoch));
        let pending_responses: PendingRpcResponses = Arc::new(Mutex::new(HashMap::new()));
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let (_ready_tx, readiness_rx) = watch::channel(true);

        let rpc_session = session.clone();
        let rpc_perms = Some(Arc::clone(&permissions));
        let rpc_task = tokio::spawn(async move {
            let shutdown_fut = async move {
                while !*shutdown_rx.borrow_and_update() {
                    if shutdown_rx.changed().await.is_err() {
                        break;
                    }
                }
            };
            let _ = pi_rpc::rpc::run_connection_with_options(
                rpc_session,
                pi_plugin_session_transfer::export::export_html,
                connection,
                shutdown_fut,
                rpc_perms,
            )
            .await;
        });

        let pump_hub = Arc::clone(&hub);
        let pump_pending = Arc::clone(&pending_responses);
        let pump_last_active = Arc::new(Mutex::new(Instant::now()));
        let pump_touch = Arc::clone(&pump_last_active);
        let pump_task = tokio::spawn(async move {
            #[derive(Deserialize)]
            struct ShallowHead<'a> {
                #[serde(default, rename = "type")]
                kind: Option<&'a str>,
                #[serde(default)]
                id: Option<&'a str>,
            }
            while let Some(raw_frame) = rpc_receiver.recv_raw().await {
                *pump_touch
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Instant::now();
                let Ok(raw_str) = String::from_utf8(raw_frame) else {
                    continue;
                };
                if let Ok(head) = serde_json::from_str::<ShallowHead<'_>>(&raw_str)
                    && head.kind == Some("response")
                    && let Some(id) = head.id
                {
                    let waiter = pump_pending
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .remove(id);
                    if let Some(tx) = waiter {
                        if let Ok(value) = serde_json::from_str::<Value>(&raw_str) {
                            let _ = tx.send((value, pump_hub.current_seq()));
                        }
                        continue;
                    }
                }
                if let Ok(raw_val) = RawValue::from_string(raw_str) {
                    pump_hub.publish_raw_json(Arc::from(raw_val));
                }
            }
            pump_pending
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clear();
            pump_hub.publish_closed("rpc_ended");
        });

        // SQLite-backed sessions acquire and renew their own lease inside `SqliteJournal`.
        // Only acquire an auxiliary pool lease for legacy JSONL-backed interactive sessions.
        let sqlite_lease = if !ephemeral && jsonl_path.is_some() {
            if let Some(ref repo) = self.sqlite_repo {
                repo.acquire_lease(
                    &session_id,
                    self.lease_holder_kind.clone(),
                    &self.lease_holder_id,
                    self.lease_ttl_ms,
                )
                .await
                .ok()
            } else {
                None
            }
        } else {
            None
        };
        self.active_session_notify.notify_waiters();

        Arc::new(InteractiveSessionEntry {
            session_id,
            session_kind,
            ephemeral,
            parent_session_id,
            cwd,
            workspace_preset,
            jsonl_path,
            local_overrides,
            owner_manager,
            session,
            rpc_sender,
            rpc_ui,
            permissions,
            hub,
            pending_responses,
            shutdown_tx,
            rpc_task: Mutex::new(Some(rpc_task)),
            pump_task: Mutex::new(Some(pump_task)),
            active_subscribers: Arc::new(AtomicUsize::new(0)),
            last_active_at: pump_last_active,
            catalog_stale: AtomicBool::new(false),
            readiness_rx,
            _sqlite_lease: sqlite_lease,
        })
    }
}
