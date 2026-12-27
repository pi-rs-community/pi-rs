//! Built-in classifier/image catalog generated from the fixed legacy Pi oracle.
//!
//! Regenerate with `python3 scripts/sync-specialized-model-catalog.py` and verify
//! with its `--check` mode. The generator reads only checked-in files.

#[cfg(test)]
use pi_provider_core::ProviderFrozenRegistriesExt;
#[cfg(test)]
use pi_provider_core::ProviderRegistriesBuilderExt;
use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

use pi_core::{AnyModelSpec, ModelType, ProviderId};
use serde_json::Value;

use crate::models::config::{PreparedProvider, compile_extension_provider};

pub(crate) struct CompiledBuiltinSpecialized {
    pub provider: Arc<PreparedProvider>,
    pub classifier_models: Arc<[Arc<AnyModelSpec>]>,
    pub image_models: Arc<[Arc<AnyModelSpec>]>,
}

pub(crate) fn builtin_compiled_specialized()
-> &'static BTreeMap<ProviderId, CompiledBuiltinSpecialized> {
    static CATALOG: OnceLock<BTreeMap<ProviderId, CompiledBuiltinSpecialized>> = OnceLock::new();
    CATALOG.get_or_init(|| {
        use std::io::Read;
        let compressed = include_bytes!(concat!(env!("OUT_DIR"), "/specialized.json.gz"));
        let mut json = Vec::with_capacity(64 * 1024);
        flate2::read::GzDecoder::new(&compressed[..])
            .read_to_end(&mut json)
            .expect("decompress checked-in specialized model catalog");
        let raw: BTreeMap<String, Value> =
            serde_json::from_slice(&json).expect("checked-in specialized model catalog");
        let empty_keys = BTreeMap::new();
        raw.into_iter()
            .map(|(provider, config)| {
                let id = ProviderId::new(provider);
                let mut compiled = compile_extension_provider(&id, config, &empty_keys)
                    .expect("checked-in specialized model catalog must compile");
                compiled.replace_models = false;
                let classifier_models: Arc<[Arc<AnyModelSpec>]> = compiled
                    .models
                    .iter()
                    .filter(|model| model.kind == ModelType::Classifier)
                    .map(|model| Arc::new(model.catalog()))
                    .collect();
                let image_models: Arc<[Arc<AnyModelSpec>]> = compiled
                    .models
                    .iter()
                    .filter(|model| model.kind == ModelType::Image)
                    .map(|model| Arc::new(model.catalog()))
                    .collect();
                (
                    id,
                    CompiledBuiltinSpecialized {
                        provider: Arc::new(compiled),
                        classifier_models,
                        image_models,
                    },
                )
            })
            .collect()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use pi_contract::{RegistriesBuilder, Result};
    use pi_core::{
        AbortHandle, AnyModelSpec, ClassifierContext, ClassifierOptions, ContentBlock,
        ImagesContext, ImagesOptions, ModelSpec, ModelType, PluginId, TextContent,
    };
    use pi_provider_core::{HttpResponse, HttpTransport, TransportError};
    use pi_provider_core::{
        Provider, ProviderCallContext, ProviderPlugin, ProviderRegisterContext,
    };
    use serde_json::json;
    use std::sync::{Arc, Mutex};

    struct ChatProvider;
    #[async_trait]
    impl Provider for ChatProvider {
        fn id(&self) -> pi_core::ProviderId {
            "openai".into()
        }
    }
    struct ChatCatalog;
    #[pi_provider_core::provider_plugin]
    impl ProviderPlugin for ChatCatalog {
        fn id(&self) -> PluginId {
            "chat-catalog".into()
        }
        fn register(&self, context: &mut ProviderRegisterContext<'_>) -> Result<()> {
            context.register_provider(Arc::new(ChatProvider))?;
            let mut model = ModelSpec::new("openai", "gpt-6-luna", "Chat Luna", "openai-responses");
            model.base_url = Some("http://chat-provider.test/v1".into());
            model.context_window = 123456;
            context.register_model(model)
        }
    }

    #[test]
    fn generated_builtins_register_complete_typed_metadata_without_replacing_chat() {
        let directory = tempfile::tempdir().unwrap();
        let options = crate::models::ModelsPluginOptions::new(directory.path().join("models.json"))
            .with_builtin_specialized_models();
        let plugin = crate::models::ModelsPlugin::load(options).unwrap();
        let (_, _, before) = RegistriesBuilder::new()
            .register_plugin_sets(vec![], vec![Arc::new(ChatCatalog)])
            .unwrap();
        let (_, _, after) = RegistriesBuilder::new()
            .register_plugin_sets(vec![], vec![Arc::new(ChatCatalog), Arc::new(plugin)])
            .unwrap();
        let runtime = after.model_runtime();
        assert_eq!(runtime.models(), before.model_runtime().models());
        assert_eq!(
            runtime.models_of_type(ModelType::Classifier, None).len(),
            104
        );
        assert_eq!(runtime.models_of_type(ModelType::Image, None).len(), 75);

        let classifier = runtime
            .model_of_type(
                ModelType::Classifier,
                &"openai".into(),
                &"gpt-6-luna".into(),
            )
            .unwrap();
        assert!(matches!(classifier, AnyModelSpec::Classifier(model)
            if model.api == "openai-decisions"
                && model.context_window == 922_000
                && model.input == vec![pi_core::ModelInput::Text, pi_core::ModelInput::Image]
                && model.cost.tiers[0].input_tokens_above == 272_000));

        let image = runtime
            .model_of_type(
                ModelType::Image,
                &"openrouter".into(),
                &"black-forest-labs/flux-3-image".into(),
            )
            .unwrap();
        assert!(matches!(image, AnyModelSpec::Image(model)
            if model.api == "openrouter-images"
                && model.output == vec![pi_core::ModelInput::Image]
                && model
                    .input_limits
                    .as_deref()
                    .unwrap()
                    .images
                    .unwrap()
                    .resize
                    .unwrap()
                    .max_width
                    == Some(2000)));
        assert!(
            runtime
                .model_of_type(
                    ModelType::Classifier,
                    &"vercel-ai-gateway".into(),
                    &"typesafe-ai/jev-1.14.0".into(),
                )
                .is_some()
        );
        for (kind, provider, id, expected_api) in [
            (
                ModelType::Classifier,
                "baseten",
                "decision-models/baseten-bison-latest",
                "typesafe-system-one",
            ),
            (
                ModelType::Classifier,
                "opencode-go",
                "jev-1.14",
                "typesafe-system-one",
            ),
            (
                ModelType::Classifier,
                "github-copilot",
                "gpt-6-luna-decisions",
                "openai-decisions",
            ),
            (ModelType::Classifier, "radius", "clef", "pi-decision"),
            (
                ModelType::Image,
                "openrouter",
                "google/gemini-3.1-flash-image",
                "openrouter-chat-images",
            ),
        ] {
            let found = runtime
                .model_of_type(kind, &provider.into(), &id.into())
                .unwrap_or_else(|| panic!("missing {provider}/{id}"));
            let actual_api = match &found {
                AnyModelSpec::Classifier(m) => m.api.as_str(),
                AnyModelSpec::Image(m) => m.api.as_str(),
                AnyModelSpec::Chat(m) => m.api.as_str(),
            };
            assert_eq!(actual_api, expected_api, "{provider}/{id}");
        }
    }

    #[test]
    fn file_routing_overrides_specialized_defaults_and_typed_custom_models_upsert() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("models.json");
        std::fs::write(&path,json!({"providers":{"typesafe":{"baseUrl":"http://local-proxy.test/v2","models":[{"type":"classifier","id":"custom"}]}}}).to_string()).unwrap();
        let plugin = crate::models::ModelsPlugin::load(
            crate::models::ModelsPluginOptions::new(&path).with_builtin_specialized_models(),
        )
        .unwrap();
        let (_, _, registries) = RegistriesBuilder::new()
            .register_plugin_sets(vec![], vec![Arc::new(plugin)])
            .unwrap();
        let models = registries
            .model_runtime()
            .models_of_type(ModelType::Classifier, Some(&"typesafe".into()));
        assert_eq!(models.len(), 2);
        for model in models {
            assert!(matches!(model,AnyModelSpec::Classifier(model)
                if model.api=="typesafe-system-one"
                    && model.base_url.as_deref()==Some("http://local-proxy.test/v2")));
        }
    }

    type CapturedRequest = (String, Value);

    #[derive(Default)]
    struct CatalogTransport {
        requests: Mutex<Vec<CapturedRequest>>,
    }

    #[async_trait]
    impl HttpTransport for CatalogTransport {
        async fn post_json(
            &self,
            url: &str,
            _headers: &BTreeMap<String, String>,
            body: &std::sync::Arc<serde_json::value::RawValue>,
            _signal: pi_core::AbortSignal,
        ) -> std::result::Result<HttpResponse, TransportError> {
            self.requests.lock().unwrap().push((
                url.to_string(),
                serde_json::from_slice(body.get().as_bytes()).unwrap(),
            ));
            let response = if url.ends_with("/decisions") {
                json!({"answers":[{"name":"approved","type":"predicate","probability":0.9}]})
            } else if url.ends_with("/images") {
                json!({"data":[{"b64_json":"cG5n","media_type":"image/png"}]})
            } else {
                assert!(url.ends_with("/chat/completions"), "{url}");
                json!({"id":"image-response","choices":[{"message":{"images":[
                    {"image_url":{"url":"data:image/png;base64,cG5n"}}
                ]}}]})
            };
            let bytes = pi_provider_core::Bytes::from(response.to_string());
            Ok(HttpResponse {
                status: 200,
                content_type: Some("application/json".into()),
                headers: vec![],
                body: Box::pin(futures::stream::once(async move { Ok(bytes) })),
            })
        }
    }

    #[tokio::test]
    async fn generated_entries_drive_real_specialized_protocol_payloads() {
        let directory = tempfile::tempdir().unwrap();
        let transport = Arc::new(CatalogTransport::default());
        let options = crate::models::ModelsPluginOptions::new(directory.path().join("models.json"))
            .with_builtin_specialized_models()
            .runtime_api_key("openai", "openai-fixture")
            .runtime_api_key("openrouter", "openrouter-fixture");
        let plugin =
            crate::models::ModelsPlugin::load_with_transport(options, transport.clone()).unwrap();
        let (_, _, registries) = RegistriesBuilder::new()
            .register_plugin_sets(vec![], vec![Arc::new(plugin)])
            .unwrap();
        let runtime = registries.model_runtime();

        let AnyModelSpec::Classifier(classifier) = runtime
            .model_of_type(
                ModelType::Classifier,
                &"openai".into(),
                &"gpt-6-luna".into(),
            )
            .unwrap()
        else {
            panic!("classifier model")
        };
        let classifier_context: ClassifierContext = serde_json::from_value(json!({
            "state":{"text":"ship it"},
            "questions":{"approved":{"type":"bool","instructions":"Approve?","criteria":{"true":"yes","false":"no"}}}
        })).unwrap();
        let classifier_result = registries
            .provider(&classifier.provider)
            .unwrap()
            .classify(
                classifier.clone(),
                classifier_context,
                ClassifierOptions::default(),
                ProviderCallContext::without_plugins(
                    classifier.provider.clone(),
                    classifier.id.clone(),
                ),
                AbortHandle::new().1,
            )
            .await
            .unwrap();
        assert_eq!(
            classifier_result.stop_reason,
            pi_core::ModelCallStopReason::Stop
        );

        let AnyModelSpec::Image(image) = runtime
            .model_of_type(
                ModelType::Image,
                &"openrouter".into(),
                &"black-forest-labs/flux-3-image".into(),
            )
            .unwrap()
        else {
            panic!("image model")
        };
        let image_result = registries
            .provider(&image.provider)
            .unwrap()
            .generate_images(
                image.clone(),
                ImagesContext {
                    input: vec![ContentBlock::Text(TextContent::new("draw a tree"))],
                },
                ImagesOptions::default(),
                ProviderCallContext::without_plugins(image.provider.clone(), image.id.clone()),
                AbortHandle::new().1,
            )
            .await
            .unwrap();
        assert_eq!(image_result.stop_reason, pi_core::ModelCallStopReason::Stop);
        assert!(
            matches!(&image_result.output[0], ContentBlock::Image(value) if value.mime_type == "image/png")
        );

        let requests = transport.requests.lock().unwrap();
        assert_eq!(requests[0].0, "https://api.openai.com/v1/decisions");
        assert_eq!(requests[0].1["model"], "gpt-6-luna");
        assert_eq!(requests[0].1["questions"][0]["name"], "approved");
        if image.api == "openrouter-images" {
            assert_eq!(requests[1].0, "https://openrouter.ai/api/v1/images");
            assert_eq!(requests[1].1["model"], "black-forest-labs/flux-3-image");
            assert_eq!(requests[1].1["response_format"], "b64_json");
        } else {
            assert_eq!(
                requests[1].0,
                "https://openrouter.ai/api/v1/chat/completions"
            );
            assert_eq!(requests[1].1["model"], "black-forest-labs/flux-3-image");
            assert_eq!(requests[1].1["modalities"], json!(["image"]));
        }
    }
}
