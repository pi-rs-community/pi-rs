use std::collections::BTreeMap;
use std::path::PathBuf;
use std::str::FromStr;

use pi_eval::EvalCase;

/// Coding resource-loading requirements for one evaluation case.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CodingEvalOptions {
    pub discover_extensions: bool,
    pub requires_js_host: bool,
    pub trust_project: bool,
}

impl Default for CodingEvalOptions {
    fn default() -> Self {
        Self {
            discover_extensions: false,
            requires_js_host: false,
            trust_project: true,
        }
    }
}

/// First-party Coding feature toggles applied to isolated evaluation settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CodingFeatureFlag {
    Hashline,
    Memory,
    Subagents,
    Schedule,
    Skills,
    PromptTemplates,
    SessionTransfer,
}

impl CodingFeatureFlag {
    pub fn settings_key(self) -> &'static str {
        match self {
            Self::Hashline => "hashline",
            Self::Memory => "memory",
            Self::Subagents => "subagents",
            Self::Schedule => "schedule",
            Self::Skills => "skills",
            Self::PromptTemplates => "promptTemplates",
            Self::SessionTransfer => "sessionTransfer",
        }
    }
}

impl FromStr for CodingFeatureFlag {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let normalized = value
            .trim()
            .chars()
            .filter(|ch| *ch != '-' && *ch != '_')
            .flat_map(char::to_lowercase)
            .collect::<String>();
        match normalized.as_str() {
            "hashline" => Ok(Self::Hashline),
            "memory" => Ok(Self::Memory),
            "subagents" => Ok(Self::Subagents),
            "schedule" => Ok(Self::Schedule),
            "skills" => Ok(Self::Skills),
            "prompttemplates" => Ok(Self::PromptTemplates),
            "sessiontransfer" => Ok(Self::SessionTransfer),
            _ => Err(format!(
                "unknown coding feature flag `{value}`; expected one of: hashline, memory, subagents, schedule, skills, prompt-templates, session-transfer"
            )),
        }
    }
}

/// A generic evaluation case with explicit Coding preparation options.
#[derive(Clone)]
pub struct CodingEvalCase {
    pub case: EvalCase,
    pub options: CodingEvalOptions,
}

impl CodingEvalCase {
    pub fn new(case: EvalCase) -> Self {
        Self {
            case,
            options: CodingEvalOptions::default(),
        }
    }

    pub fn discover_extensions(mut self, discover: bool) -> Self {
        self.options.discover_extensions = discover;
        self
    }

    pub fn requires_js_host(mut self, required: bool) -> Self {
        self.options.requires_js_host = required;
        self
    }

    pub fn trust_project(mut self, trust: bool) -> Self {
        self.options.trust_project = trust;
        self
    }
}

impl From<EvalCase> for CodingEvalCase {
    fn from(case: EvalCase) -> Self {
        Self::new(case)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum CodingEvalSystemPrompt {
    #[default]
    Default,
    WithoutPiDocumentation,
}

/// Product configuration that varies across comparative Coding runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodingEvalVariant {
    pub name: String,
    pub system_prompt: CodingEvalSystemPrompt,
    pub extensions: Vec<String>,
    pub native_plugins: Vec<PathBuf>,
    pub feature_overrides: BTreeMap<CodingFeatureFlag, bool>,
}

impl CodingEvalVariant {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            system_prompt: CodingEvalSystemPrompt::Default,
            extensions: Vec::new(),
            native_plugins: Vec::new(),
            feature_overrides: BTreeMap::new(),
        }
    }

    pub fn system_prompt(mut self, treatment: CodingEvalSystemPrompt) -> Self {
        self.system_prompt = treatment;
        self
    }

    pub fn extension(mut self, source: impl Into<String>) -> Self {
        self.extensions.push(source.into());
        self
    }

    pub fn native_plugin(mut self, path: impl Into<PathBuf>) -> Self {
        self.native_plugins.push(path.into());
        self
    }

    pub fn feature(mut self, flag: CodingFeatureFlag, enabled: bool) -> Self {
        self.feature_overrides.insert(flag, enabled);
        self
    }
}

impl From<String> for CodingEvalVariant {
    fn from(name: String) -> Self {
        Self::new(name)
    }
}

impl From<&str> for CodingEvalVariant {
    fn from(name: &str) -> Self {
        Self::new(name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coding_feature_flag_parses_kebab_snake_and_camel_case() {
        assert_eq!(
            "hashline".parse::<CodingFeatureFlag>().unwrap(),
            CodingFeatureFlag::Hashline
        );
        assert_eq!(
            "prompt-templates".parse::<CodingFeatureFlag>().unwrap(),
            CodingFeatureFlag::PromptTemplates
        );
        assert_eq!(
            "prompt_templates".parse::<CodingFeatureFlag>().unwrap(),
            CodingFeatureFlag::PromptTemplates
        );
        assert_eq!(
            "promptTemplates".parse::<CodingFeatureFlag>().unwrap(),
            CodingFeatureFlag::PromptTemplates
        );
        assert_eq!(
            "session-transfer".parse::<CodingFeatureFlag>().unwrap(),
            CodingFeatureFlag::SessionTransfer
        );
        assert_eq!(
            "sessionTransfer".parse::<CodingFeatureFlag>().unwrap(),
            CodingFeatureFlag::SessionTransfer
        );
        assert!("unknown-flag".parse::<CodingFeatureFlag>().is_err());
    }
}
