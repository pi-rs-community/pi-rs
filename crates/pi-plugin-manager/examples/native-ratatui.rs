//! Example external Stable C-ABI v1 `cdylib` UI plugin using declarative `UiSurfaceFrame`
//! over `HostVTableV1` (no `ratatui` ABI coupling).
//!
//! Build with:
//! `cargo build -p pi-plugin-manager --no-default-features --example native-ratatui --features abi`

use std::sync::Arc;

use pi_contract::prelude::*;

#[derive(Default)]
struct NativeDeclarativeUiDemoPlugin;

#[pi_plugin_manager::native_plugin(id = "native-ratatui-demo")]
impl Plugin for NativeDeclarativeUiDemoPlugin {
    fn register(&self, context: &mut RegisterContext<'_>) -> Result<()> {
        context.register_command(Arc::new(DemoOverlayCommand))?;
        Ok(())
    }
}

struct DemoOverlayCommand;

#[async_trait]
impl Command for DemoOverlayCommand {
    fn spec(&self) -> CommandSpec {
        CommandSpec {
            name: "demo-overlay".into(),
            description: "Open a declarative C-ABI v1 counter overlay".into(),
            argument_hint: None,
        }
    }

    async fn execute(
        &self,
        context: CommandContext,
        _args: String,
    ) -> std::result::Result<CommandOutcome, CommandError> {
        if !context.ui.is_available().unwrap_or(false) {
            let _ = context.ui.notify(
                NoticeLevel::Info,
                "native-ratatui demo running headless (no interactive UI surface)",
            );
            return Ok(CommandOutcome::Handled);
        }
        let result = context
            .ui
            .custom(DemoCounterComponent { count: 0 }, context.signal().clone())
            .await?;
        if let Some(value) = result {
            let _ = context.ui.notify(
                NoticeLevel::Info,
                format!("Native C-ABI v1 overlay confirmed: {value}"),
            );
        }
        Ok(CommandOutcome::Handled)
    }
}

struct DemoCounterComponent {
    count: u32,
}

impl UiComponent for DemoCounterComponent {
    type Output = u32;

    fn render(&mut self) -> PluginContextResult<UiSurfaceFrame> {
        Ok(UiSurfaceFrame {
            regions: vec![UiRegion {
                id: "demo-counter".into(),
                placement: UiRegionPlacement::Overlay,
                root: UiNode::new(
                    "panel",
                    UiNodeKind::Panel {
                        title: "native-ratatui demo".into(),
                        child: Box::new(UiNode::new(
                            "col",
                            UiNodeKind::Column {
                                gap: 1,
                                children: vec![
                                    UiNode::text("count", format!("Counter: {}", self.count)),
                                    UiNode::new(
                                        "inc",
                                        UiNodeKind::Button {
                                            text: "Increment".into(),
                                        },
                                    ),
                                    UiNode::new(
                                        "confirm",
                                        UiNodeKind::Button {
                                            text: "Confirm".into(),
                                        },
                                    ),
                                ],
                            },
                        )),
                    },
                ),
                overlay: Some(UiOverlayOptions {
                    width: Some(48),
                    ..Default::default()
                }),
            }],
            ..Default::default()
        })
    }

    fn handle_event(
        &mut self,
        event: UiSurfaceEvent,
    ) -> PluginContextResult<UiComponentUpdate<Self::Output>> {
        if let UiSurfaceEvent::Interaction { node_id, event, .. } = event {
            match event {
                UiInteraction::Activate if node_id == "inc" => {
                    self.count = self.count.saturating_add(1);
                }
                UiInteraction::Activate if node_id == "confirm" => {
                    return Ok(UiComponentUpdate::Complete(self.count));
                }
                UiInteraction::Cancel => return Ok(UiComponentUpdate::Cancel),
                _ => {}
            }
        }
        Ok(UiComponentUpdate::Continue(Vec::new()))
    }
}
