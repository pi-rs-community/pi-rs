use super::*;

#[tokio::test]
async fn new_session_preserves_a_custom_model_outside_the_catalog() {
    struct Catalog;

    #[pi_provider_core::provider_plugin]
    impl pi_provider_core::ProviderPlugin for Catalog {
        fn id(&self) -> pi_core::PluginId {
            pi_core::PluginId::new("catalog")
        }

        fn register(
            &self,
            context: &mut pi_provider_core::ProviderRegisterContext<'_>,
        ) -> pi_contract::Result<()> {
            context.register_model(pi_core::ModelSpec::new(
                "scripted",
                "registered",
                "Registered",
                "test",
            ))
        }
    }

    let runtime = PiRuntime::builder()
        .provider(ScriptedProviderPlugin::scripted([]))
        .provider(Catalog)
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("unlisted"),
            ..AgentOptions::default()
        })
        .build()
        .unwrap();

    let session = Generation::create_ephemeral(runtime, Default::default())
        .await
        .unwrap();
    let state = session.runtime().agent().state();

    assert_eq!(state.provider_id.as_str(), "scripted");
    assert_eq!(state.model_id.as_str(), "unlisted");
}

#[tokio::test]
async fn active_context_window_tracks_catalog_model_switches() {
    struct Catalog;

    #[pi_provider_core::provider_plugin]
    impl pi_provider_core::ProviderPlugin for Catalog {
        fn id(&self) -> pi_core::PluginId {
            pi_core::PluginId::new("catalog")
        }

        fn register(
            &self,
            context: &mut pi_provider_core::ProviderRegisterContext<'_>,
        ) -> pi_contract::Result<()> {
            let mut small = pi_core::ModelSpec::new("scripted", "small", "Small", "test");
            small.context_window = 100;
            context.register_model(small)?;
            let mut large = pi_core::ModelSpec::new("scripted", "large", "Large", "test");
            large.context_window = 1_000;
            context.register_model(large)
        }
    }

    let runtime = PiRuntime::builder()
        .provider(ScriptedProviderPlugin::scripted([]))
        .provider(Catalog)
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("small"),
            ..AgentOptions::default()
        })
        .build()
        .unwrap();
    let session = Generation::create_ephemeral(runtime, Default::default())
        .await
        .unwrap();

    assert_eq!(session.active_context_window(), Some(100));
    session
        .set_model(ProviderId::new("scripted"), ModelId::new("large"))
        .await
        .unwrap();
    assert_eq!(session.active_context_window(), Some(1_000));
}

#[tokio::test]
async fn thinking_changes_and_model_switches_clamp_to_catalog_capabilities() {
    struct Catalog;

    #[pi_provider_core::provider_plugin]
    impl pi_provider_core::ProviderPlugin for Catalog {
        fn id(&self) -> pi_core::PluginId {
            pi_core::PluginId::new("thinking-catalog")
        }

        fn register(
            &self,
            context: &mut pi_provider_core::ProviderRegisterContext<'_>,
        ) -> pi_contract::Result<()> {
            let mut sparse = pi_core::ModelSpec::new("scripted", "sparse", "Sparse", "test");
            sparse.reasoning = true;
            sparse.thinking_level_map.insert("off".to_string(), None);
            sparse
                .thinking_level_map
                .insert("minimal".to_string(), None);
            sparse.thinking_level_map.insert("low".to_string(), None);
            sparse.thinking_level_map.insert("medium".to_string(), None);
            context.register_model(sparse)?;
            context.register_model(pi_core::ModelSpec::new(
                "scripted", "plain", "Plain", "test",
            ))
        }
    }

    let runtime = PiRuntime::builder()
        .provider(ScriptedProviderPlugin::scripted([]))
        .provider(Catalog)
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("sparse"),
            thinking_level: ThinkingLevel::High,
            ..AgentOptions::default()
        })
        .build()
        .unwrap();
    let session = Generation::create_ephemeral(runtime, Default::default())
        .await
        .unwrap();

    session
        .set_thinking_level(ThinkingLevel::Low)
        .await
        .unwrap();
    assert_eq!(
        session.runtime().agent().state().thinking_level,
        ThinkingLevel::High
    );

    session
        .set_model(ProviderId::new("scripted"), ModelId::new("plain"))
        .await
        .unwrap();
    assert_eq!(
        session.runtime().agent().state().thinking_level,
        ThinkingLevel::Off
    );
    let document = session.store().load().unwrap();
    let thinking_entries = document
        .entries
        .iter()
        .filter_map(|record| match record.entry.as_ref() {
            SessionEntry::ThinkingLevelChange(entry) => Some(entry.thinking_level.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(thinking_entries, ["high", "off"]);
}
