//! Host-side plugin loading, installation, authoring, and native ABI descriptors.
#![deny(unsafe_code)]
#![deny(unsafe_op_in_unsafe_fn)]

pub const HOST_TARGET: &str = env!("PI_PLUGIN_HOST_TARGET");

#[cfg(feature = "abi")]
#[allow(unsafe_code)]
pub mod native;
#[cfg(all(feature = "abi", feature = "channel-abi"))]
pub use pi_macros::{channel, channel as native_channel};
#[cfg(feature = "abi")]
pub use pi_macros::{native_plugin, provider as native_provider};

#[cfg(feature = "authoring")]
pub mod authoring;
#[cfg(feature = "install")]
pub mod install;
#[cfg(feature = "loader")]
#[allow(unsafe_code)]
pub mod loader;
#[cfg(all(feature = "loader", feature = "channel-abi"))]
pub use loader::NativeChannelPluginFactory;
#[cfg(feature = "loader")]
pub use loader::{
    LoadedNativePlugins, NativePluginDescriptor, NativePluginDiagnostic, NativePluginDiscovery,
    NativePluginError, NativePluginFactory, NativePluginLoader, NativePluginLoaderOptions,
    NativePlugins, NativeProviderPluginFactory,
};
