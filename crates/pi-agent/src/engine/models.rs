//! Non-chat model operations capture one immutable generation and never enter the chat loop.
use pi_contract::ProviderError;
use pi_core::time::unix_timestamp_ms as now_ms;
use pi_core::{
    AbortSignal, AnyModelSpec, ClassifierContext, ClassifierOptions, ClassifierResult,
    ImagesContext, ImagesOptions, ImagesResult, ModelCallStopReason, ModelId, ModelInput,
    ModelType, ProviderId,
};
use pi_provider_core::ProviderCallContext;
use pi_provider_core::ProviderFrozenRegistriesExt;
use pi_telemetry::{
    AiOperation, AiRequestEnd, AiRequestSpan, AiRequestStart, AiStopReason, SpanStatus,
};

use crate::{AgentEngine, RuntimeError};

impl AgentEngine {
    pub fn models_of_type(
        &self,
        model_type: ModelType,
        provider: Option<&ProviderId>,
    ) -> Vec<AnyModelSpec> {
        self.current_generation()
            .agent
            .registries()
            .model_runtime()
            .models_of_type(model_type, provider)
    }

    pub fn available_models_of_type(
        &self,
        model_type: ModelType,
        provider: Option<&ProviderId>,
    ) -> Vec<AnyModelSpec> {
        self.current_generation()
            .agent
            .registries()
            .model_runtime()
            .available_models_of_type(model_type, provider)
    }

    pub async fn query_available_models_of_type(
        &self,
        model_type: ModelType,
        provider: Option<&ProviderId>,
        signal: AbortSignal,
    ) -> Result<Vec<AnyModelSpec>, RuntimeError> {
        self.current_generation()
            .agent
            .registries()
            .model_runtime()
            .query_available_models_of_type(model_type, provider, signal)
            .await
            .map_err(|error| RuntimeError::Provider(error.to_string()))
    }

    pub fn model_of_type(
        &self,
        model_type: ModelType,
        provider: &ProviderId,
        model_id: &ModelId,
    ) -> Option<AnyModelSpec> {
        self.current_generation()
            .agent
            .registries()
            .model_runtime()
            .model_of_type(model_type, provider, model_id)
    }

    pub async fn classify(
        &self,
        provider: ProviderId,
        model_id: ModelId,
        request: ClassifierContext,
        options: ClassifierOptions,
        signal: AbortSignal,
    ) -> Result<ClassifierResult, RuntimeError> {
        request.validate().map_err(RuntimeError::Input)?;
        let generation = self.current_generation();
        let runtime = &generation.agent;
        let Some(AnyModelSpec::Classifier(model)) = runtime
            .registries()
            .model_runtime()
            .model_of_type(ModelType::Classifier, &provider, &model_id)
        else {
            return Err(RuntimeError::Provider(format!(
                "Unknown classifier model {provider}/{model_id}"
            )));
        };
        let implementation = runtime
            .registries()
            .provider(&provider)
            .ok_or_else(|| RuntimeError::Provider(format!("Provider {provider} is unavailable")))?;
        if !request.images.is_empty() && !model.input.contains(&ModelInput::Image) {
            return Ok(ClassifierResult::failure(
                &model,
                "Classifier model does not accept images".into(),
                ModelCallStopReason::Error,
                now_ms(),
            ));
        }
        let span = self
            .agent
            .telemetry_context()
            .start_span::<AiRequestSpan>(AiRequestStart {
                operation: AiOperation::Classify,
                provider: provider.to_string(),
                model: model_id.to_string(),
                api: model.api.clone(),
                streaming: false,
                deferred: None,
            });
        let context = ProviderCallContext::new(
            runtime.generation(),
            provider,
            model_id,
            std::sync::Arc::clone(runtime.provider_plugins()),
        );
        let result = tokio::select! {
            biased;
            () = signal.wait() => Err(ProviderError::Aborted),
            result = implementation.classify(model.clone(), request, options, context, signal.clone()) => result,
        };
        let settled = result.unwrap_or_else(|error| {
            let reason = if matches!(error, ProviderError::Aborted) {
                ModelCallStopReason::Aborted
            } else {
                ModelCallStopReason::Error
            };
            ClassifierResult::failure(&model, error.to_string(), reason, now_ms())
        });
        let stop_reason = match settled.stop_reason {
            ModelCallStopReason::Stop => AiStopReason::Stop,
            ModelCallStopReason::Error => AiStopReason::Error,
            ModelCallStopReason::Aborted => AiStopReason::Aborted,
        };
        span.set_end_attributes(AiRequestEnd {
            response_id: settled.response_id.clone(),
            stop_reason: Some(stop_reason),
            input_tokens: settled.usage.as_ref().map(|u| u.input),
            output_tokens: settled.usage.as_ref().map(|u| u.output),
            total_tokens: settled.usage.as_ref().map(|u| u.total_tokens),
            cost: settled.usage.as_ref().map(|u| u.cost.total),
            error_type: settled
                .error_message
                .as_ref()
                .map(|_| "provider".to_string()),
            ..AiRequestEnd::default()
        });
        if settled.stop_reason == ModelCallStopReason::Error {
            span.set_status(SpanStatus::Error);
        }
        span.finish();
        Ok(settled)
    }

    pub async fn generate_images(
        &self,
        provider: ProviderId,
        model_id: ModelId,
        request: ImagesContext,
        options: ImagesOptions,
        signal: AbortSignal,
    ) -> Result<ImagesResult, RuntimeError> {
        request.validate().map_err(RuntimeError::Input)?;
        let generation = self.current_generation();
        let runtime = &generation.agent;
        let Some(AnyModelSpec::Image(model)) = runtime.registries().model_runtime().model_of_type(
            ModelType::Image,
            &provider,
            &model_id,
        ) else {
            return Err(RuntimeError::Provider(format!(
                "Unknown image model {provider}/{model_id}"
            )));
        };
        let implementation = runtime
            .registries()
            .provider(&provider)
            .ok_or_else(|| RuntimeError::Provider(format!("Provider {provider} is unavailable")))?;
        if request
            .input
            .iter()
            .any(|block| matches!(block, pi_core::ContentBlock::Image(_)))
            && !model.input.contains(&ModelInput::Image)
        {
            return Ok(ImagesResult::failure(
                &model,
                "Image model does not accept image references".into(),
                ModelCallStopReason::Error,
                now_ms(),
            ));
        }
        let span = self
            .agent
            .telemetry_context()
            .start_span::<AiRequestSpan>(AiRequestStart {
                operation: AiOperation::GenerateImages,
                provider: provider.to_string(),
                model: model_id.to_string(),
                api: model.api.clone(),
                streaming: false,
                deferred: None,
            });
        let context = ProviderCallContext::new(
            runtime.generation(),
            provider,
            model_id,
            std::sync::Arc::clone(runtime.provider_plugins()),
        );
        let result = tokio::select! {
            biased;
            () = signal.wait() => Err(ProviderError::Aborted),
            result = implementation.generate_images(model.clone(), request, options, context, signal.clone()) => result,
        };
        let settled = result.unwrap_or_else(|error| {
            let reason = if matches!(error, ProviderError::Aborted) {
                ModelCallStopReason::Aborted
            } else {
                ModelCallStopReason::Error
            };
            ImagesResult::failure(&model, error.to_string(), reason, now_ms())
        });
        let stop_reason = match settled.stop_reason {
            ModelCallStopReason::Stop => AiStopReason::Stop,
            ModelCallStopReason::Error => AiStopReason::Error,
            ModelCallStopReason::Aborted => AiStopReason::Aborted,
        };
        span.set_end_attributes(AiRequestEnd {
            response_id: settled.response_id.clone(),
            stop_reason: Some(stop_reason),
            input_tokens: settled.usage.as_ref().map(|u| u.input),
            output_tokens: settled.usage.as_ref().map(|u| u.output),
            total_tokens: settled.usage.as_ref().map(|u| u.total_tokens),
            cost: settled.usage.as_ref().map(|u| u.cost.total),
            error_type: settled
                .error_message
                .as_ref()
                .map(|_| "provider".to_string()),
            ..AiRequestEnd::default()
        });
        if settled.stop_reason == ModelCallStopReason::Error {
            span.set_status(SpanStatus::Error);
        }
        span.finish();
        Ok(settled)
    }
}

#[cfg(test)]
mod tests;
