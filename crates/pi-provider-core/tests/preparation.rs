use std::sync::Arc;

use pi_contract::prelude::*;
use pi_provider_core::{ProviderPlugin, ProviderPluginDriver};

struct ConfiguredProviderPlugin(String);

#[pi_provider_core::provider_plugin]
impl ProviderPlugin for ConfiguredProviderPlugin {
    type Options = String;

    fn prepare(_: &PrepareContext, options: Self::Options) -> PrepareResult<Option<Self>> {
        Ok(Some(Self(options)))
    }

    fn id(&self) -> PluginId {
        PluginId::new(&self.0)
    }
}

struct HostProviderPlugin;

#[pi_provider_core::provider_plugin]
impl ProviderPlugin for HostProviderPlugin {
    fn id(&self) -> PluginId {
        PluginId::new("host-provider")
    }
}

fn context() -> PrepareContext {
    PrepareContext::new(Environment::empty())
}

#[test]
fn typed_provider_plugin_construction_and_host_injection_contracts() {
    fn prepare_provider<P: ProviderPlugin>(options: P::Options) -> P {
        P::prepare(&context(), options).unwrap().unwrap()
    }

    let providers: Vec<Arc<dyn ProviderPlugin>> = vec![
        Arc::new(prepare_provider::<ConfiguredProviderPlugin>(
            "configured-provider".into(),
        )),
        Arc::new(HostProviderPlugin),
    ];
    let driver = ProviderPluginDriver::new(providers).unwrap();
    assert_eq!(
        driver.plugin_order(),
        ["configured-provider".into(), "host-provider".into()]
    );

    let provider = HostProviderPlugin::prepare(&context(), ());
    assert!(
        matches!(provider, Err(PrepareError::Initialization(message))
        if message.contains("host-provided factory") && message.contains("ProviderPlugin::prepare"))
    );
}
