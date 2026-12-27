//! Native `cdylib` build target for `pi-plugin-tidy`.
//!
//! Build with:
//! `cargo check -p pi-plugin-tidy --features native --example tidy-cdylib`

use pi_contract::prelude::*;
use pi_plugin_tidy::TidyPlugin;
use pi_tui_sdk::{TuiPlugin, TuiRegisterContext};

struct NativeTidyPlugin(TidyPlugin);

#[pi_plugin_manager::native_plugin(factory, ratatui, id = "tidy")]
impl Plugin for NativeTidyPlugin {
    type Options = serde_json::Value;

    fn prepare(context: &PrepareContext, options: Self::Options) -> PrepareResult<Option<Self>> {
        <TidyPlugin as Plugin>::prepare(context, options).map(|opt| opt.map(Self))
    }

    fn register(&self, context: &mut RegisterContext<'_>) -> Result<()> {
        self.0.register(context)
    }
}

impl TuiPlugin for NativeTidyPlugin {
    fn register_tui(&self, ctx: &mut TuiRegisterContext<'_>) -> Result<()> {
        self.0.register_tui(ctx)
    }
}

#[allow(dead_code)]
fn main() {}
