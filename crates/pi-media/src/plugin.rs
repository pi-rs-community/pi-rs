//! Domain-neutral policy hook that converts and resizes images returned by tools
//! to match the active model's inline image limits.

use pi_contract::{AgentPluginContext, Plugin, PluginError, ToolResultEvent, ToolResultPatch};
use pi_core::{ContentBlock, PluginId};

use crate::image::{ImagePolicy, is_image_pre_normalized, normalize_tool_result_images};

pub const DEFAULT_PLUGIN_ID: &str = "tool-result-image-normalizer";

#[derive(Clone, Debug)]
pub struct ToolResultImageNormalizer {
    plugin_id: PluginId,
    auto_resize: bool,
}

impl Default for ToolResultImageNormalizer {
    fn default() -> Self {
        Self::new(true)
    }
}

impl ToolResultImageNormalizer {
    pub fn new(auto_resize: bool) -> Self {
        Self {
            plugin_id: PluginId::new(DEFAULT_PLUGIN_ID),
            auto_resize,
        }
    }

    pub fn with_plugin_id(mut self, plugin_id: impl Into<PluginId>) -> Self {
        self.plugin_id = plugin_id.into();
        self
    }
}

#[pi_contract::plugin]
impl Plugin for ToolResultImageNormalizer {
    fn id(&self) -> PluginId {
        self.plugin_id.clone()
    }

    async fn tool_result(
        &self,
        context: AgentPluginContext,
        event: ToolResultEvent,
    ) -> Result<ToolResultPatch, PluginError> {
        if !event
            .result
            .content
            .iter()
            .any(|block| matches!(block, ContentBlock::Image(_)))
        {
            return Ok(ToolResultPatch::default());
        }
        let resize_options = context
            .models
            .current()?
            .and_then(|model| model.input_limits)
            .and_then(|limits| limits.images)
            .and_then(|images| images.resize)
            .unwrap_or_default();
        let policy = ImagePolicy {
            auto_resize: self.auto_resize,
            ..ImagePolicy::default()
        }
        .with_resize_options(resize_options);

        // Fast path: skip cloning `content`, spawning a blocking worker, and decoding base64
        // when every image block in the result was already normalized by `ReadTool` / `process_image`
        // under this exact `ImagePolicy`.
        let all_pre_normalized = event
            .result
            .content
            .iter()
            .filter_map(|block| match block {
                ContentBlock::Image(image) => Some(image),
                _ => None,
            })
            .all(|image| is_image_pre_normalized(image, &policy));
        if all_pre_normalized {
            return Ok(ToolResultPatch::default());
        }

        let structured_content = event.result.structured_content.clone();
        let result = event.result;
        let normalized = tokio::task::spawn_blocking(move || {
            normalize_tool_result_images(&result.content, &policy)
        })
        .await;

        match normalized {
            Ok(Some(content)) => Ok(ToolResultPatch {
                content: Some(content),
                structured_content,
                ..ToolResultPatch::default()
            }),
            Ok(None) => Ok(ToolResultPatch::default()),
            Err(error) => {
                context.report_hook_error(
                    "tool_result",
                    format!("image normalization worker failed: {error}"),
                );
                Ok(ToolResultPatch::default())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use base64::Engine as _;
    use pi_contract::{AgentHook, AgentHookInterests};

    use super::*;
    use crate::image::process_image;

    #[test]
    fn normalizer_is_a_hook_only_generation_plugin_and_recognizes_pre_normalized_images() {
        let default_plugin = ToolResultImageNormalizer::default();
        assert_eq!(default_plugin.id().as_str(), DEFAULT_PLUGIN_ID);
        assert_eq!(
            default_plugin.hook_interests(),
            AgentHookInterests::from_hooks(&[AgentHook::ToolResult])
        );

        let custom = ToolResultImageNormalizer::new(false).with_plugin_id("custom-normalizer");
        assert_eq!(custom.id().as_str(), "custom-normalizer");

        let png_bytes = base64::engine::general_purpose::STANDARD
            .decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGNgYGD4DwABBAEAX+XDSwAAAABJRU5ErkJggg==")
            .unwrap();
        let policy = ImagePolicy::default();
        let processed = process_image(&png_bytes, &policy).unwrap();
        assert!(
            is_image_pre_normalized(&processed.content, &policy),
            "process_image output must be recognized as pre-normalized for matching policy"
        );
        let stricter_policy = ImagePolicy {
            max_encoded_bytes: 4,
            ..policy
        };
        assert!(
            !is_image_pre_normalized(&processed.content, &stricter_policy),
            "different ImagePolicy must not short-circuit normalization"
        );
    }
}
