use super::context::{
    PiPluginContext, PluginMcpMutation, context_failed, require_command, value, values,
};
use crate::{
    LaneRecordEntry, MAIN_LANE, QueueKind, SessionDocument, SessionEntryType, SessionUsage,
    SharedSessionRecord, UsageAttribution,
};
use async_trait::async_trait;
use pi_core::{AbortSignal, AssistantMessage, CustomMessageContent, CustomMessageInput, Usage};
use pi_plugin::{
    CompactOptions, CustomEntryInput, CustomEntryReceipt, DirectCompletionRequest, ForkOptions,
    IsolatedFollowUpReceipt, IsolatedMessageReceipt, IsolatedSessionId, IsolatedSessionOutcome,
    IsolatedSessionRequest, IsolatedSessionTurnId, MessageDelivery, NavigateTreeOptions,
    NewSessionOptions, NoticeLevel, PluginContextError, PluginContextReplacement,
    PluginContextScope, SendMessageOptions, SendUserMessageOptions, SessionContextAccess,
    SessionEntryKind, SessionEntryView, SessionSnapshot, SessionUsageAdjustment,
};
use serde::Serialize;
use serde_json::json;
use serde_json::value::RawValue;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;

#[async_trait]
impl SessionContextAccess for PiPluginContext {
    fn execution_origin(&self) -> Result<pi_plugin::SessionExecutionOrigin, PluginContextError> {
        Ok(self.session()?.runtime().execution_origin())
    }

    fn upgrade_to_scope(
        &self,
        _scope: PluginContextScope,
    ) -> Result<pi_plugin::ScopeContext, PluginContextError> {
        let session = self.session()?;
        if session.runtime().execution_origin() != pi_plugin::SessionExecutionOrigin::User {
            return Err(PluginContextError::Unavailable(
                "runtime scope upgrade is only available in user sessions".into(),
            ));
        }
        session.scope_context().ok_or_else(|| {
            PluginContextError::Unavailable("runtime scope is not attached to this session".into())
        })
    }

    async fn run_ephemeral(
        &self,
        _scope: PluginContextScope,
        request: pi_plugin::EphemeralSessionRequest,
        signal: AbortSignal,
    ) -> Result<pi_plugin::EphemeralSessionOutcome, PluginContextError> {
        self.session()?
            .runtime()
            .run_ephemeral(request, signal)
            .await
            .map_err(context_failed)
    }

    fn session_snapshot(&self) -> Result<SessionSnapshot, PluginContextError> {
        let session = self.session()?;
        let document = session
            .store()
            .shared_document()
            .map_err(|error| PluginContextError::Failed(error.to_string()))?;
        let leaf_id = document
            .leaf_id(MAIN_LANE)
            .map_err(|error| PluginContextError::Failed(error.to_string()))?
            .map(str::to_owned);
        let branch_ids = document
            .branch()
            .map_err(|error| PluginContextError::Failed(error.to_string()))?
            .into_iter()
            .map(|record| record.id.clone())
            .collect::<Vec<_>>();
        let entries = document
            .entries
            .iter()
            .map(|record| session_entry_view(Arc::clone(record)))
            .collect::<Result<Vec<_>, _>>()?;
        let entry_indices = entries
            .iter()
            .enumerate()
            .map(|(index, entry)| (entry.id(), index))
            .collect::<HashMap<_, _>>();
        let branch = branch_ids
            .iter()
            .map(|id| {
                entry_indices
                    .get(id.as_str())
                    .map(|&index| entries[index].clone())
                    .ok_or_else(|| {
                        PluginContextError::Failed(format!(
                            "session branch entry is missing from the snapshot: {id}"
                        ))
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let path = session.store().session_file();
        let directory = path
            .and_then(std::path::Path::parent)
            .unwrap_or_else(|| std::path::Path::new(""))
            .to_path_buf();
        let file = session.store().materialized_file_path();
        let raw_header = value(&document.header)?;

        Ok(SessionSnapshot::new(
            document.header.id.clone(),
            directory,
            file,
            document.name.clone(),
            leaf_id,
            entries,
            branch,
            document
                .labels
                .iter()
                .map(|(target, label)| (target.clone(), label.clone()))
                .collect::<BTreeMap<_, _>>(),
            raw_header,
        ))
    }

    fn is_idle(&self) -> Result<bool, PluginContextError> {
        Ok(self.session()?.is_idle())
    }

    fn has_pending_messages(&self) -> Result<bool, PluginContextError> {
        Ok(self.session()?.has_pending_messages())
    }

    fn pending_messages(&self) -> Result<(Vec<String>, Vec<String>), PluginContextError> {
        let queue = self.session()?.snapshot().queue;
        Ok((queue.steering, queue.follow_up))
    }

    fn context_usage(&self) -> Result<Option<pi_plugin::ContextUsage>, PluginContextError> {
        self.session()?.context_usage().map_err(context_failed)
    }

    fn session_usage(&self) -> Result<Usage, PluginContextError> {
        let (_, document) = self.document()?;
        Ok(crate::aggregate_document_usage(&document))
    }

    fn session_usage_adjustments(&self) -> Result<Vec<SessionUsageAdjustment>, PluginContextError> {
        let (_, document) = self.document()?;
        Ok(document
            .records
            .iter()
            .filter_map(|record| {
                let LaneRecordEntry::Usage(usage_record) = record.record.as_ref() else {
                    return None;
                };
                let UsageAttribution::Adjustment { details, .. } = &usage_record.attribution else {
                    return None;
                };
                Some(SessionUsageAdjustment {
                    usage: usage_from_session_usage(&usage_record.usage),
                    details: details.clone(),
                })
            })
            .collect())
    }

    fn context_budget(&self) -> Result<Option<pi_core::ContextBudget>, PluginContextError> {
        Ok(self.session()?.context_budget())
    }

    fn system_prompt(&self) -> Result<String, PluginContextError> {
        Ok(self.session()?.runtime().agent().effective_system_prompt())
    }

    fn system_prompt_options(
        &self,
        scope: PluginContextScope,
    ) -> Result<Arc<RawValue>, PluginContextError> {
        require_command(scope, "getSystemPromptOptions")?;
        let session = self.session()?;
        let runtime = session.runtime();
        runtime.prompt_options().map(Ok).unwrap_or_else(|| {
            if let Some(cwd) = session.store().header().wire_field("cwd") {
                value(json!({ "cwd": cwd }))
            } else {
                value(json!({}))
            }
        })
    }

    fn render_system_prompt(&self, options: Arc<RawValue>) -> Result<String, PluginContextError> {
        self.session()?
            .runtime()
            .agent()
            .render_system_prompt_options(options)
            .map_err(context_failed)
    }

    fn session_dir(&self) -> Result<PathBuf, PluginContextError> {
        Ok(self
            .session()?
            .store()
            .session_file()
            .and_then(std::path::Path::parent)
            .unwrap_or_else(|| std::path::Path::new(""))
            .to_path_buf())
    }

    fn session_id(&self) -> Result<String, PluginContextError> {
        Ok(self.session()?.store().id().to_owned())
    }

    fn session_file(&self) -> Result<Option<PathBuf>, PluginContextError> {
        let session = self.session()?;
        Ok(session.store().materialized_file_path())
    }

    fn session_path(&self) -> Result<PathBuf, PluginContextError> {
        let session = self.session()?;
        let log = session.store();
        Ok(log
            .session_file()
            .map(std::path::Path::to_path_buf)
            .or_else(|| log.storage_key().map(PathBuf::from))
            .unwrap_or_default())
    }

    fn session_leaf_id(&self) -> Result<Option<String>, PluginContextError> {
        Ok(self.session()?.store().leaf_id())
    }

    fn session_leaf_entry(&self) -> Result<Option<Arc<RawValue>>, PluginContextError> {
        let session = self.session()?;
        session
            .store()
            .leaf_id()
            .and_then(|id| session.store().get_entry(&id))
            .as_ref()
            .map(value)
            .transpose()
    }

    fn session_entry(&self, id: &str) -> Result<Option<Arc<RawValue>>, PluginContextError> {
        self.session()?
            .store()
            .get_entry(id)
            .as_ref()
            .map(value)
            .transpose()
    }

    fn session_label(&self, id: &str) -> Result<Option<String>, PluginContextError> {
        Ok(self.session()?.store().label(id))
    }

    fn session_branch(
        &self,
        from_id: Option<&str>,
    ) -> Result<Vec<Arc<RawValue>>, PluginContextError> {
        let (_, document) = self.document()?;
        let branch = document
            .branch_at(from_id.or_else(|| document.leaf_id(MAIN_LANE).ok().flatten()))
            .map_err(|error| PluginContextError::Failed(error.to_string()))?;
        values(branch)
    }

    fn session_context_entries(&self) -> Result<Vec<Arc<RawValue>>, PluginContextError> {
        values(
            self.session()?
                .history()
                .context_entries()
                .map_err(context_failed)?,
        )
    }

    fn session_header(&self) -> Result<Arc<RawValue>, PluginContextError> {
        let header = self.session()?.store().header();
        value(header)
    }

    fn session_entries(&self) -> Result<Vec<Arc<RawValue>>, PluginContextError> {
        let (_, document) = self.document()?;
        values(&document.entries)
    }

    fn session_tree(&self) -> Result<Vec<Arc<RawValue>>, PluginContextError> {
        let (_, document) = self.document()?;
        values(session_tree(&document))
    }

    fn session_name(&self) -> Result<Option<String>, PluginContextError> {
        Ok(self.session()?.store().name())
    }

    fn active_tools(&self) -> Result<Vec<String>, PluginContextError> {
        Ok(self.session()?.runtime().active_tools())
    }

    fn register_mcp_server(
        &self,
        extension_path: String,
        name: String,
        config: Arc<RawValue>,
    ) -> Result<(), PluginContextError> {
        self.stage_mcp_mutation(PluginMcpMutation::Register {
            extension_path,
            name,
            config,
        })
    }

    fn unregister_mcp_server(
        &self,
        extension_path: String,
        name: String,
    ) -> Result<(), PluginContextError> {
        self.stage_mcp_mutation(PluginMcpMutation::Unregister {
            extension_path,
            name,
        })
    }

    fn tool_reaches_tools(&self, name: &str) -> Result<bool, PluginContextError> {
        Ok(self
            .session()?
            .runtime()
            .agent()
            .runtime()
            .registries()
            .tool(name)
            .is_some_and(|tool| tool.reaches_tools()))
    }

    fn all_tools(&self) -> Result<Vec<pi_core::ToolSpec>, PluginContextError> {
        Ok(self.session()?.runtime().tool_specs())
    }

    fn all_tool_infos(&self) -> Result<Vec<pi_plugin::ToolInfo>, PluginContextError> {
        Ok(self.session()?.runtime().tool_infos())
    }

    fn commands(&self) -> Result<Vec<pi_plugin::CommandSpec>, PluginContextError> {
        Ok(self.session()?.runtime().command_specs())
    }

    fn abort(&self) -> Result<(), PluginContextError> {
        let generation = self.session()?;
        if let Ok(owner) = self.managed_session()
            && Arc::ptr_eq(&owner.current(), &generation)
        {
            owner.abort();
        } else {
            generation.abort();
        }
        Ok(())
    }

    fn suspend(&self, reason: pi_core::SuspendReason) -> Result<(), PluginContextError> {
        let _ = self.session()?.suspend(reason);
        Ok(())
    }

    fn compact(&self, options: CompactOptions) -> Result<(), PluginContextError> {
        let session = self.session()?;
        self.runtime.spawn(async move {
            if let Err(error) = session.compact(options.custom_instructions).await
                && matches!(error, crate::SessionError::History(_))
            {
                session.record_session_diagnostic(
                    pi_plugin::SessionHook::Compact,
                    format!("background compaction storage failure: {error}"),
                );
            }
        });
        Ok(())
    }

    fn shutdown(&self) -> Result<(), PluginContextError> {
        if self.mode != pi_plugin::PresentationMode::Rpc
            && let Ok(session) = self.managed_session()
        {
            session.abort();
        }
        self.binding.request_shutdown();
        Ok(())
    }

    fn stop_signal(&self) -> Option<pi_core::AbortSignal> {
        self.managed_stop_signal()
    }

    async fn send_message(
        &self,
        message: CustomMessageInput,
        options: SendMessageOptions,
        stop: Option<pi_core::AbortSignal>,
    ) -> Result<(), PluginContextError> {
        let generation = self.session()?;
        let delivery = custom_delivery(message, options);
        if let Ok(owner) = self.managed_session()
            && Arc::ptr_eq(&owner.current(), &generation)
        {
            owner
                .dispatch_message(generation, delivery, &self.runtime, stop)
                .await
                .map_err(delivery_failed)
        } else if stop.is_some() {
            Err(PluginContextError::Retired)
        } else {
            generation
                .dispatch_message(delivery, &self.runtime)
                .await
                .map_err(delivery_failed)
        }
    }

    async fn send_user_message(
        &self,
        content: CustomMessageContent,
        options: SendUserMessageOptions,
    ) -> Result<(), PluginContextError> {
        let generation = self.session()?;
        let delivery = user_delivery(content, options);
        let result = if let Ok(owner) = self.managed_session()
            && Arc::ptr_eq(&owner.current(), &generation)
        {
            owner
                .dispatch_message(Arc::clone(&generation), delivery, &self.runtime, None)
                .await
        } else {
            Arc::clone(&generation)
                .dispatch_message(delivery, &self.runtime)
                .await
        };
        match result {
            Err(crate::SessionError::History(crate::HistoryError::InvalidPayload(message))) => {
                generation.notify_plugin(message, NoticeLevel::Error);
                Ok(())
            }
            result => result.map_err(delivery_failed),
        }
    }

    async fn append_entries(
        &self,
        entries: Vec<CustomEntryInput>,
    ) -> Result<Vec<String>, PluginContextError> {
        self.session()?
            .append_custom_records_from_plugin(entries)
            .await
            .map_err(context_failed)
    }

    async fn append_entry_with_receipt(
        &self,
        entry: CustomEntryInput,
    ) -> Result<CustomEntryReceipt, PluginContextError> {
        let record = self
            .session()?
            .append_custom_record_from_plugin(entry.custom_type, entry.data)
            .await
            .map_err(context_failed)?;
        Ok(CustomEntryReceipt {
            id: record.id.clone(),
            sequence: record.seq,
            timestamp_ms: record.timestamp_ms,
        })
    }

    async fn record_usage(
        &self,
        usage: Usage,
        details: Option<Arc<RawValue>>,
    ) -> Result<(), PluginContextError> {
        self.session()?
            .record_usage(usage, details)
            .await
            .map_err(context_failed)?;
        Ok(())
    }

    async fn set_session_name(&self, name: String) -> Result<(), PluginContextError> {
        self.session()?
            .set_session_name(Some(name))
            .await
            .map_err(context_failed)
    }

    async fn set_label(
        &self,
        entry_id: String,
        label: Option<String>,
    ) -> Result<(), PluginContextError> {
        self.session()?
            .set_label(&entry_id, label)
            .await
            .map_err(context_failed)
    }

    async fn set_active_tools(&self, tool_names: Vec<String>) -> Result<(), PluginContextError> {
        self.session()?
            .set_active_tools_from_plugin(tool_names)
            .await
            .map_err(context_failed)
    }

    async fn wait_for_idle(&self, scope: PluginContextScope) -> Result<(), PluginContextError> {
        require_command(scope, "waitForIdle")?;
        self.session()?.wait_for_idle().await;
        Ok(())
    }

    async fn send_message_and_wait(
        &self,
        scope: PluginContextScope,
        message: CustomMessageInput,
        options: SendMessageOptions,
    ) -> Result<(), PluginContextError> {
        require_command(scope, "sendMessage")?;
        let generation = self.session()?;
        let delivery = custom_delivery(message, options);
        if let Ok(owner) = self.managed_session()
            && Arc::ptr_eq(&owner.current(), &generation)
        {
            owner
                .deliver_message(generation, delivery)
                .await
                .map_err(delivery_failed)
        } else {
            generation
                .deliver_message(delivery)
                .await
                .map_err(delivery_failed)
        }
    }

    async fn send_user_message_and_wait(
        &self,
        scope: PluginContextScope,
        content: CustomMessageContent,
        options: SendUserMessageOptions,
    ) -> Result<(), PluginContextError> {
        require_command(scope, "sendUserMessage")?;
        let generation = self.session()?;
        let delivery = user_delivery(content, options);
        if let Ok(owner) = self.managed_session()
            && Arc::ptr_eq(&owner.current(), &generation)
        {
            owner
                .deliver_message(generation, delivery)
                .await
                .map_err(delivery_failed)
        } else {
            generation
                .deliver_message(delivery)
                .await
                .map_err(delivery_failed)
        }
    }

    async fn complete(
        &self,
        _scope: PluginContextScope,
        request: DirectCompletionRequest,
        signal: AbortSignal,
    ) -> Result<AssistantMessage, PluginContextError> {
        let session = self.session()?;
        let runtime = session.runtime();
        let state = runtime.agent().state();
        runtime
            .complete(
                pi_agent::RuntimeCompletionRequest {
                    system_prompt: request.system_prompt,
                    messages: request.messages,
                    model: request.model,
                    thinking_level: request.thinking_level.unwrap_or(state.thinking_level),
                    thinking_budgets: runtime.agent().thinking_budgets(),
                    max_output_tokens: request.max_output_tokens,
                    cache_retention: None,
                    routing_session_id: None,
                },
                signal,
            )
            .await
            .map_err(context_failed)
    }

    fn isolated_fork_point(
        &self,
    ) -> Result<Option<pi_plugin::IsolatedForkPoint>, PluginContextError> {
        self.session()?
            .isolated_fork_point()
            .map_err(context_failed)
    }

    async fn launch_isolated_session(
        &self,
        _scope: PluginContextScope,
        request: IsolatedSessionRequest,
        mut stops: Vec<pi_core::AbortSignal>,
    ) -> Result<IsolatedSessionId, PluginContextError> {
        // Capture the actual owner cutoff even when the caller also supplies one
        // or the generation is still awaiting managed publication.
        let local_stop = self.managed_stop_signal();
        let owner = self.wait_for_managed_session().await?;
        stops.push(local_stop.unwrap_or_else(|| owner.stop_signal()));
        owner
            .children()
            .launch_until_stop(request, stops)
            .await
            .map_err(context_failed)
    }

    async fn wait_for_isolated_session(
        &self,
        _scope: PluginContextScope,
        id: IsolatedSessionId,
    ) -> Result<IsolatedSessionOutcome, PluginContextError> {
        // Capture only the receipt channel before awaiting. Retaining a parent
        // Session here would keep its plugin runtime (and monitor owner) alive.
        let waiting = self.managed_session()?.children().waiter(&id)?;
        waiting.await
    }

    async fn wait_for_isolated_session_turn(
        &self,
        _scope: PluginContextScope,
        id: IsolatedSessionId,
        turn_id: IsolatedSessionTurnId,
    ) -> Result<IsolatedSessionOutcome, PluginContextError> {
        let waiting = self
            .managed_session()?
            .children()
            .turn_waiter(&id, &turn_id)?;
        waiting.await
    }

    async fn send_to_isolated_session(
        &self,
        _scope: PluginContextScope,
        id: IsolatedSessionId,
        content: CustomMessageContent,
    ) -> Result<IsolatedMessageReceipt, PluginContextError> {
        self.managed_session()?.children().send(&id, content).await
    }

    async fn send_custom_to_isolated_session(
        &self,
        _scope: PluginContextScope,
        id: IsolatedSessionId,
        message: CustomMessageInput,
    ) -> Result<IsolatedMessageReceipt, PluginContextError> {
        self.managed_session()?
            .children()
            .send_custom(&id, message)
            .await
    }

    async fn restore_isolated_session(
        &self,
        _scope: PluginContextScope,
        path: PathBuf,
        expected_session_id: String,
    ) -> Result<IsolatedSessionId, PluginContextError> {
        let session = self.wait_for_managed_session().await?;
        session
            .children()
            .restore_with_id(&path, Some(&expected_session_id))
            .await
            .map_err(context_failed)
    }

    async fn follow_up_isolated_session(
        &self,
        _scope: PluginContextScope,
        id: IsolatedSessionId,
        content: CustomMessageContent,
        mut stops: Vec<pi_core::AbortSignal>,
    ) -> Result<IsolatedFollowUpReceipt, PluginContextError> {
        let owner = self.managed_session()?;
        stops.push(owner.stop_signal());
        owner
            .children()
            .follow_up_until_stop(&id, content, stops)
            .await
    }

    async fn continue_isolated_session(
        &self,
        _scope: PluginContextScope,
        id: IsolatedSessionId,
        mut stops: Vec<pi_core::AbortSignal>,
    ) -> Result<IsolatedFollowUpReceipt, PluginContextError> {
        let owner = self.managed_session()?;
        stops.push(owner.stop_signal());
        owner
            .children()
            .continue_suspended_until_stop(&id, stops)
            .await
    }

    fn suspend_isolated_session_turn(
        &self,
        _scope: PluginContextScope,
        id: IsolatedSessionId,
        turn_id: IsolatedSessionTurnId,
        reason: pi_core::SuspendReason,
    ) -> Result<(), PluginContextError> {
        self.managed_session()?
            .children()
            .suspend_turn(&id, &turn_id, reason)
    }

    fn suspend_isolated_session(
        &self,
        _scope: PluginContextScope,
        id: IsolatedSessionId,
        reason: pi_core::SuspendReason,
    ) -> Result<(), PluginContextError> {
        self.managed_session()?.children().suspend(&id, reason)
    }

    fn abort_isolated_session_turn(
        &self,
        _scope: PluginContextScope,
        id: IsolatedSessionId,
        turn_id: IsolatedSessionTurnId,
    ) -> Result<(), PluginContextError> {
        self.managed_session()?.children().abort_turn(&id, &turn_id)
    }

    fn abort_isolated_session(
        &self,
        _scope: PluginContextScope,
        id: IsolatedSessionId,
    ) -> Result<(), PluginContextError> {
        self.managed_session()?.children().abort(&id)
    }

    fn isolated_session_usage(
        &self,
        _scope: PluginContextScope,
        id: IsolatedSessionId,
    ) -> Result<Usage, PluginContextError> {
        self.managed_session()?.children().usage(&id)
    }

    fn subscribe_isolated_session_progress(
        &self,
        _scope: PluginContextScope,
        id: IsolatedSessionId,
    ) -> Result<pi_plugin::IsolatedSessionProgressSubscription, PluginContextError> {
        self.managed_session()?.children().subscribe_progress(&id)
    }

    fn publish_activity(
        &self,
        _scope: PluginContextScope,
        activity: pi_plugin::ActivitySnapshot,
    ) -> Result<(), PluginContextError> {
        self.session()?.publish_activity(activity);
        Ok(())
    }

    fn clear_activity(
        &self,
        _scope: PluginContextScope,
        id: pi_plugin::ActivityId,
    ) -> Result<(), PluginContextError> {
        self.session()?.clear_activity(id);
        Ok(())
    }

    async fn new_session(
        &self,
        scope: PluginContextScope,
        options: NewSessionOptions,
    ) -> Result<PluginContextReplacement, PluginContextError> {
        require_command(scope, "newSession")?;
        let session = self.managed_session()?;
        let replacement = session.new_session(options).await.map_err(context_failed)?;
        Self::replacement(session, scope, replacement)
    }

    async fn fork(
        &self,
        scope: PluginContextScope,
        entry_id: String,
        options: ForkOptions,
    ) -> Result<PluginContextReplacement, PluginContextError> {
        require_command(scope, "fork")?;
        let session = self.managed_session()?;
        let replacement = session
            .fork_session(entry_id, options.position)
            .await
            .map_err(context_failed)?;
        Self::replacement(session, scope, replacement)
    }

    async fn navigate_tree(
        &self,
        scope: PluginContextScope,
        target_id: String,
        options: NavigateTreeOptions,
    ) -> Result<bool, PluginContextError> {
        require_command(scope, "navigateTree")?;
        let session = self.session()?;
        if options.summarize {
            session
                .summarize_branch_and_checkout(
                    &target_id,
                    options.custom_instructions,
                    options.replace_instructions,
                    options.label,
                )
                .await
                .map_err(context_failed)?;
        } else {
            session
                .checkout(Some(&target_id))
                .await
                .map_err(context_failed)?;
            if let Some(label) = options.label {
                session
                    .set_label(&target_id, Some(label))
                    .await
                    .map_err(context_failed)?;
            }
        }
        Ok(false)
    }

    async fn switch_session(
        &self,
        scope: PluginContextScope,
        session_path: PathBuf,
    ) -> Result<PluginContextReplacement, PluginContextError> {
        require_command(scope, "switchSession")?;
        let session = self.managed_session()?;
        let replacement = session
            .resume_session(session_path)
            .await
            .map_err(context_failed)?;
        Self::replacement(session, scope, replacement)
    }

    async fn switch_prepared_session(
        &self,
        scope: PluginContextScope,
        prepared: Box<dyn pi_plugin::PreparedSessionSwitch>,
    ) -> Result<PluginContextReplacement, PluginContextError> {
        require_command(scope, "switchSession")?;
        let session = self.managed_session()?;
        let replacement = session
            .resume_prepared_session(prepared)
            .await
            .map_err(context_failed)?;
        Self::replacement(session, scope, replacement)
    }

    async fn reload(
        &self,
        scope: PluginContextScope,
    ) -> Result<PluginContextReplacement, PluginContextError> {
        require_command(scope, "reload")?;
        let session = self.managed_session()?;
        session.reload().await.map_err(context_failed)?;
        Ok(PluginContextReplacement {
            cancelled: false,
            context: Some(session.current().runtime().plugin_context_handle(scope)),
        })
    }
}

fn session_entry_view(record: SharedSessionRecord) -> Result<SessionEntryView, PluginContextError> {
    let kind = match record.entry.entry_type() {
        SessionEntryType::Message => SessionEntryKind::Message,
        SessionEntryType::CustomMessage => SessionEntryKind::CustomMessage,
        SessionEntryType::ModelChange => SessionEntryKind::ModelChange,
        SessionEntryType::ThinkingLevelChange => SessionEntryKind::ThinkingLevelChange,
        SessionEntryType::ActiveToolsChange => SessionEntryKind::ActiveToolsChange,
        SessionEntryType::Compaction => SessionEntryKind::Compaction,
        SessionEntryType::BranchSummary => SessionEntryKind::BranchSummary,
        SessionEntryType::Custom => SessionEntryKind::Custom,
        SessionEntryType::ContextEdit => SessionEntryKind::ContextEdit,
    };
    let raw = value(record.as_ref())?;
    SessionEntryView::from_shared_record(record, kind, raw)
        .map_err(|error| PluginContextError::Failed(error.to_string()))
}

fn custom_delivery(
    message: CustomMessageInput,
    options: SendMessageOptions,
) -> crate::runtime::SessionDelivery {
    crate::runtime::SessionDelivery::Custom {
        message: message.into_message(crate::now_ms()),
        queue: options.deliver_as.map(delivery_queue),
        trigger_turn: options.trigger_turn,
    }
}

fn user_delivery(
    content: CustomMessageContent,
    options: SendUserMessageOptions,
) -> crate::runtime::SessionDelivery {
    crate::runtime::SessionDelivery::User {
        content,
        queue: options.deliver_as.map(delivery_queue),
        preprocess: options.expand_prompt_templates,
    }
}

fn delivery_queue(delivery: MessageDelivery) -> QueueKind {
    match delivery {
        MessageDelivery::FollowUp => QueueKind::FollowUp,
        MessageDelivery::NextTurn => QueueKind::NextRun,
        MessageDelivery::Steer => QueueKind::Steer,
    }
}

fn delivery_failed(error: crate::SessionError) -> PluginContextError {
    match error {
        crate::SessionError::History(crate::HistoryError::InvalidPayload(message)) => {
            PluginContextError::Invalid(message)
        }
        error => context_failed(error),
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SessionTreeWireNode {
    entry: SharedSessionRecord,
    children: Vec<SessionTreeWireNode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    label: Option<String>,
}

fn session_tree(document: &SessionDocument) -> Vec<SessionTreeWireNode> {
    let ids = document
        .entries
        .iter()
        .map(|entry| entry.id.as_str())
        .collect::<HashSet<_>>();
    let mut children = HashMap::<Option<String>, Vec<SharedSessionRecord>>::new();
    for entry in &document.entries {
        let parent = entry
            .parent_id
            .as_ref()
            .filter(|parent| parent.as_str() != entry.id && ids.contains(parent.as_str()))
            .cloned();
        children.entry(parent).or_default().push(entry.clone());
    }
    for entries in children.values_mut() {
        entries.sort_by_key(|entry| entry.timestamp_ms);
    }

    fn build(
        entry: SharedSessionRecord,
        children: &mut HashMap<Option<String>, Vec<SharedSessionRecord>>,
        labels: &HashMap<String, String>,
    ) -> SessionTreeWireNode {
        let descendants = children
            .remove(&Some(entry.id.clone()))
            .unwrap_or_default()
            .into_iter()
            .map(|child| build(child, children, labels))
            .collect();
        let label = labels.get(&entry.id).cloned();
        SessionTreeWireNode {
            entry,
            children: descendants,
            label,
        }
    }

    children
        .remove(&None)
        .unwrap_or_default()
        .into_iter()
        .map(|entry| build(entry, &mut children, &document.labels))
        .collect()
}

fn usage_from_session_usage(usage: &SessionUsage) -> Usage {
    let clamp = |value: i64| u64::try_from(value).unwrap_or(0);
    let input = clamp(usage.input);
    let output = clamp(usage.output);
    let cache_read = clamp(usage.cache_read);
    let cache_write = clamp(usage.cache_write);
    let total_tokens = clamp(usage.total_tokens).max(
        input
            .saturating_add(output)
            .saturating_add(cache_read)
            .saturating_add(cache_write),
    );
    Usage {
        input,
        output,
        cache_read,
        cache_write,
        cache_write_1h: usage.cache_write_1h.map(clamp),
        reasoning: usage.reasoning.map(clamp),
        image_output: usage.image_output.map(clamp),
        total_tokens,
        cost: pi_core::UsageCost {
            total_from_provider: usage.cost.total_from_provider,
            input: usage.cost.input.max(0.0),
            output: usage.cost.output.max(0.0),
            cache_read: usage.cost.cache_read.max(0.0),
            cache_write: usage.cost.cache_write.max(0.0),
            total: usage.cost.total.max(0.0),
        },
    }
}
