#![deny(unsafe_code)]

//! Unified Coding filesystem, search, shell, and background-task toolset (`pi-coding-tools`).

use std::sync::Arc;

use pi_contract::{Plugin, RegisterContext, ToolPresenter};
use pi_core::PluginId;

pub mod bash;
pub mod edit;
pub mod find;
pub mod grep;
pub mod hashline_edit;
pub mod images;
pub mod ls;
pub mod powershell;
pub mod read;
pub mod support;
pub mod write;

/// Declarative metadata for a first-party Coding tool replacing ad-hoc tool-name string tables.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CodingToolDescriptor {
    pub name: &'static str,
    pub default_base: bool,
    pub optional_base: bool,
    pub background_capable: bool,
    pub feature_gated: bool,
}

pub const CODING_TOOL_DESCRIPTORS: &[CodingToolDescriptor] = &[
    CodingToolDescriptor {
        name: "read",
        default_base: true,
        optional_base: false,
        background_capable: false,
        feature_gated: false,
    },
    CodingToolDescriptor {
        name: "bash",
        default_base: true,
        optional_base: false,
        background_capable: true,
        feature_gated: false,
    },
    CodingToolDescriptor {
        name: "edit",
        default_base: true,
        optional_base: false,
        background_capable: false,
        feature_gated: false,
    },
    CodingToolDescriptor {
        name: "write",
        default_base: true,
        optional_base: false,
        background_capable: false,
        feature_gated: false,
    },
    CodingToolDescriptor {
        name: "powershell",
        default_base: false,
        optional_base: true,
        background_capable: true,
        feature_gated: false,
    },
    CodingToolDescriptor {
        name: "grep",
        default_base: false,
        optional_base: true,
        background_capable: false,
        feature_gated: false,
    },
    CodingToolDescriptor {
        name: "find",
        default_base: false,
        optional_base: true,
        background_capable: false,
        feature_gated: false,
    },
    CodingToolDescriptor {
        name: "ls",
        default_base: false,
        optional_base: true,
        background_capable: false,
        feature_gated: false,
    },
    CodingToolDescriptor {
        name: "bg_task",
        default_base: false,
        optional_base: false,
        background_capable: false,
        feature_gated: true,
    },
    CodingToolDescriptor {
        name: "hashline_edit",
        default_base: false,
        optional_base: false,
        background_capable: false,
        feature_gated: true,
    },
];

pub fn descriptor_for_coding_tool(name: &str) -> Option<&'static CodingToolDescriptor> {
    CODING_TOOL_DESCRIPTORS
        .iter()
        .find(|desc| desc.name == name)
}

pub fn default_base_coding_tool_names() -> impl Iterator<Item = &'static str> {
    CODING_TOOL_DESCRIPTORS
        .iter()
        .filter(|desc| desc.default_base)
        .map(|desc| desc.name)
}

pub fn optional_base_coding_tool_names() -> impl Iterator<Item = &'static str> {
    CODING_TOOL_DESCRIPTORS
        .iter()
        .filter(|desc| desc.optional_base)
        .map(|desc| desc.name)
}

pub fn is_first_party_coding_tool(name: &str) -> bool {
    descriptor_for_coding_tool(name).is_some()
}

pub fn is_background_capable_coding_tool(name: &str) -> bool {
    descriptor_for_coding_tool(name).is_some_and(|desc| desc.background_capable)
}

/// Returns all `(PluginId, Arc<dyn ToolPresenter>)` pairs for the built-in Coding tools.
pub fn coding_tool_presenters() -> Vec<(PluginId, Arc<dyn ToolPresenter>)> {
    vec![
        (PluginId::new("read"), Arc::new(read::ReadPresenter)),
        (PluginId::new("write-tool"), Arc::new(write::WritePresenter)),
        (PluginId::new("edit-tool"), Arc::new(edit::EditPresenter)),
        (
            PluginId::new("hashline-edit-tool"),
            Arc::new(hashline_edit::HashlineEditPresenter),
        ),
        (PluginId::new("bash-tool"), Arc::new(bash::BashPresenter)),
        (
            PluginId::new("powershell-tool"),
            Arc::new(powershell::PowerShellPresenter),
        ),
        (PluginId::new("grep-tool"), Arc::new(grep::GrepPresenter)),
        (PluginId::new("find-tool"), Arc::new(find::FindPresenter)),
        (PluginId::new("ls-tool"), Arc::new(ls::LsPresenter)),
    ]
}

/// Unified [`Plugin`] registering the built-in Coding filesystem, search, and shell tools.
#[derive(Clone)]
pub struct CodingToolset {
    auto_resize_images: bool,
    hashline: bool,
    include_powershell: bool,
    bash_options: bash::BashToolOptions,
    powershell_options: powershell::PowerShellToolOptions,
}

impl Default for CodingToolset {
    fn default() -> Self {
        Self {
            auto_resize_images: true,
            hashline: false,
            include_powershell: cfg!(windows),
            bash_options: bash::BashToolOptions::default(),
            powershell_options: powershell::PowerShellToolOptions::default(),
        }
    }
}

impl CodingToolset {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_auto_resize_images(mut self, auto_resize_images: bool) -> Self {
        self.auto_resize_images = auto_resize_images;
        self
    }

    pub fn with_hashline(mut self, hashline: bool) -> Self {
        self.hashline = hashline;
        self
    }

    pub fn with_powershell(mut self, include_powershell: bool) -> Self {
        self.include_powershell = include_powershell;
        self
    }

    pub fn with_bash_options(mut self, bash_options: bash::BashToolOptions) -> Self {
        self.bash_options = bash_options;
        self
    }

    pub fn with_powershell_options(
        mut self,
        powershell_options: powershell::PowerShellToolOptions,
    ) -> Self {
        self.powershell_options = powershell_options;
        self
    }
}

#[pi_contract::plugin]
impl Plugin for CodingToolset {
    fn id(&self) -> PluginId {
        PluginId::new("coding-tools")
    }

    fn register(&self, context: &mut RegisterContext<'_>) -> pi_contract::Result<()> {
        read::ConfiguredReadPlugin::new(self.auto_resize_images)
            .with_hashline(self.hashline)
            .register(context)?;
        grep::ConfiguredGrepPlugin::new(self.hashline).register(context)?;
        find::FindPlugin.register(context)?;
        ls::LsPlugin.register(context)?;
        write::WritePlugin.register(context)?;
        edit::EditPlugin.register(context)?;
        bash::ConfiguredBashPlugin::new(self.bash_options.clone()).register(context)?;
        if self.include_powershell {
            powershell::ConfiguredPowerShellPlugin::new(self.powershell_options.clone())
                .register(context)?;
        }
        if self.hashline {
            hashline_edit::HashlineEditPlugin.register(context)?;
        }
        Ok(())
    }
}
