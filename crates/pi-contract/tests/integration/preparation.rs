use std::sync::Arc;

use pi_contract::prelude::*;

struct ConfiguredPlugin(String);

#[pi_contract::plugin]
impl Plugin for ConfiguredPlugin {
    type Options = String;

    fn prepare(_: &PrepareContext, options: Self::Options) -> PrepareResult<Option<Self>> {
        Ok(Some(Self(options)))
    }

    fn id(&self) -> PluginId {
        PluginId::new(&self.0)
    }
}

struct HostPlugin;

#[pi_contract::plugin]
impl Plugin for HostPlugin {
    fn id(&self) -> PluginId {
        PluginId::new("host")
    }
}

fn context() -> PrepareContext {
    PrepareContext::new(Environment::empty())
}

#[test]
fn typed_construction_and_mixed_trait_objects_share_the_plugin_contracts() {
    fn prepare<P: Plugin>(options: P::Options) -> P {
        P::prepare(&context(), options).unwrap().unwrap()
    }

    let plugins: Vec<Arc<dyn Plugin>> = vec![
        Arc::new(prepare::<ConfiguredPlugin>("configured".into())),
        Arc::new(HostPlugin),
    ];
    let driver = PluginDriver::new(plugins).unwrap();
    assert_eq!(driver.plugin_order(), ["configured".into(), "host".into()]);
}

#[test]
fn host_injected_plugins_reject_typed_preparation_instead_of_disabling_silently() {
    let plugin = HostPlugin::prepare(&context(), ());
    assert!(matches!(plugin, Err(PrepareError::Initialization(message))
        if message.contains("host-provided factory") && message.contains("Plugin::prepare")));
}
