//! Model and thinking-level choice collectors for Starline's floating picker popovers.

use pi_contract::ModelsContext;
use pi_core::ThinkingLevel;

use super::snapshot::StarlineSessionSnapshot;

const MAX_UNSCOPED_MODELS: usize = 8;

/// One selectable model row in Starline's floating Model picker popover.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ModelPickerChoice {
    pub(crate) provider: String,
    pub(crate) id: String,
    pub(crate) thinking_level: Option<ThinkingLevel>,
    pub(crate) current: bool,
}

/// Model choices shown in the Model pill popover (`scoped` first, else `available` capped at 8).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ModelPickerChoices {
    pub(crate) choices: Vec<ModelPickerChoice>,
    pub(crate) more: usize,
}

/// Thinking levels supported by the active model for the Thinking pill popover.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ThinkingPickerChoices {
    pub(crate) levels: Vec<ThinkingLevel>,
    pub(crate) current: Option<ThinkingLevel>,
    pub(crate) reasoning_supported: bool,
}

pub(crate) fn collect_model_choices(
    models: Option<&ModelsContext>,
    snap: &StarlineSessionSnapshot,
) -> ModelPickerChoices {
    if let Some(models) = models {
        let current_pair = models
            .current()
            .ok()
            .flatten()
            .map(|m| (m.provider.to_string(), m.id.to_string()))
            .or_else(|| {
                models
                    .selection()
                    .ok()
                    .flatten()
                    .map(|s| (s.provider.to_string(), s.model_id.to_string()))
            })
            .or_else(|| {
                (!snap.provider.is_empty() && !snap.model.is_empty())
                    .then(|| (snap.provider.clone(), snap.model.clone()))
            });

        let is_current = |provider: &str, id: &str| {
            current_pair
                .as_ref()
                .is_some_and(|(cp, cid)| cp == provider && cid == id)
        };

        let scoped = models.scoped().unwrap_or_default();
        if !scoped.is_empty() {
            let choices = scoped
                .into_iter()
                .map(|entry| {
                    let provider = entry.model.provider.to_string();
                    let id = entry.model.id.to_string();
                    let current = is_current(&provider, &id);
                    ModelPickerChoice {
                        provider,
                        id,
                        thinking_level: entry.thinking_level,
                        current,
                    }
                })
                .collect();
            return ModelPickerChoices { choices, more: 0 };
        }

        let available = models.available().unwrap_or_default();
        let mut choices: Vec<ModelPickerChoice> = available
            .iter()
            .take(MAX_UNSCOPED_MODELS)
            .map(|m| {
                let provider = m.provider.to_string();
                let id = m.id.to_string();
                let current = is_current(&provider, &id);
                ModelPickerChoice {
                    provider,
                    id,
                    thinking_level: None,
                    current,
                }
            })
            .collect();
        let more = available.len().saturating_sub(choices.len());
        if let Some((cp, cid)) = current_pair
            && !choices.iter().any(|c| c.provider == cp && c.id == cid)
        {
            choices.insert(
                0,
                ModelPickerChoice {
                    provider: cp,
                    id: cid,
                    thinking_level: None,
                    current: true,
                },
            );
        }
        return ModelPickerChoices { choices, more };
    }

    if !snap.provider.is_empty() && !snap.model.is_empty() {
        return ModelPickerChoices {
            choices: vec![ModelPickerChoice {
                provider: snap.provider.clone(),
                id: snap.model.clone(),
                thinking_level: None,
                current: true,
            }],
            more: 0,
        };
    }

    ModelPickerChoices::default()
}

pub(crate) fn collect_thinking_choices(
    models: Option<&ModelsContext>,
    snap: &StarlineSessionSnapshot,
) -> ThinkingPickerChoices {
    if let Some(models) = models {
        let current = models
            .thinking_level()
            .ok()
            .flatten()
            .or_else(|| snap.thinking.trim().parse::<ThinkingLevel>().ok());
        if let Some(model) = models.current().ok().flatten() {
            if !model.reasoning {
                return ThinkingPickerChoices {
                    levels: Vec::new(),
                    current,
                    reasoning_supported: false,
                };
            }
            return ThinkingPickerChoices {
                levels: model.supported_thinking_levels(),
                current,
                reasoning_supported: true,
            };
        }
        if let Some(current) = current {
            return ThinkingPickerChoices {
                levels: default_thinking_levels(),
                current: Some(current),
                reasoning_supported: true,
            };
        }
    }

    if let Ok(current) = snap.thinking.trim().parse::<ThinkingLevel>() {
        return ThinkingPickerChoices {
            levels: default_thinking_levels(),
            current: Some(current),
            reasoning_supported: true,
        };
    }

    ThinkingPickerChoices::default()
}

fn default_thinking_levels() -> Vec<ThinkingLevel> {
    vec![
        ThinkingLevel::Off,
        ThinkingLevel::Minimal,
        ThinkingLevel::Low,
        ThinkingLevel::Medium,
        ThinkingLevel::High,
    ]
}
