//! First-party `skills_list`, `skill_view` (lazy body load), `skill_manage` (CRUD),
//! and `SkillsToolPresenter`.

use std::fs;
use std::io::Write;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use pi_core::{ContentBlock, TextContent, ToolCallId, ToolExecutionMode, ToolResult, ToolSpec};
use pi_plugin::{
    FrameStyle, Presentation, PresentationDensity, PresentationIconSet, SemanticColor, StatusIcon,
    StyleColor, Tool, ToolContext, ToolError, ToolPresentationContext, ToolPresenter,
    ToolUpdateSink, ViewBlock, ViewLine, ViewSpan, ViewStyle,
};
use serde_json::{Value, json, value::RawValue};

use crate::catalog::{SkillActivityObserver, SkillCatalog, SkillInfo, SkillOrigin};
use crate::frontmatter::parse_skill_document;

pub const SKILLS_LIST_TOOL_NAME: &str = "skills_list";
pub const SKILL_VIEW_TOOL_NAME: &str = "skill_view";
pub const SKILL_MANAGE_TOOL_NAME: &str = "skill_manage";

const MAX_SKILL_DOCUMENT_BYTES: usize = 2 * 1024 * 1024;
const ALLOWED_SUPPORT_DIRS: &[&str] = &["references", "templates", "scripts", "assets"];

/// Optional security validator callback injected by host products (e.g. `MemorySecurityScanner`).
pub type SkillContentValidator = Arc<dyn Fn(&str) -> Result<(), String> + Send + Sync>;

/// Writable roots and guards shared by `skills_list`, `skill_view`, and `skill_manage`.
#[derive(Clone)]
pub struct SkillToolRoots {
    pub user_root: PathBuf,
    pub project_root: Option<PathBuf>,
    pub content_validator: Option<SkillContentValidator>,
    pub activity_observer: Option<Arc<dyn SkillActivityObserver>>,
}

impl SkillToolRoots {
    pub fn new(user_root: impl Into<PathBuf>, project_root: Option<PathBuf>) -> Self {
        Self {
            user_root: user_root.into(),
            project_root,
            content_validator: None,
            activity_observer: None,
        }
    }

    pub fn with_content_validator(mut self, validator: SkillContentValidator) -> Self {
        self.content_validator = Some(validator);
        self
    }

    pub fn with_activity_observer(
        mut self,
        observer: Option<Arc<dyn SkillActivityObserver>>,
    ) -> Self {
        self.activity_observer = observer;
        self
    }
}

#[derive(Clone)]
pub(crate) struct SkillsListTool {
    catalog: SkillCatalog,
    roots: SkillToolRoots,
}

impl SkillsListTool {
    pub(crate) fn new(catalog: SkillCatalog, roots: SkillToolRoots) -> Self {
        Self { catalog, roots }
    }
}

#[async_trait]
impl Tool for SkillsListTool {
    fn permission_profile(&self, _args: &RawValue) -> pi_plugin::ToolPermissionProfile {
        pi_plugin::ToolPermissionProfile::read_only().with_rule_name("SkillsList")
    }

    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: SKILLS_LIST_TOOL_NAME.to_string(),
            label: "List Skills".to_string(),
            description: "List available Pi skills (name, description, location, scope). Optionally filter by query substring.".to_string(),
            parameters: schema_raw(json!({
                "type": "object",
                "properties": {
                    "query": { "type": "string", "description": "Optional case-insensitive filter matching skill name or description." },
                    "scope": { "type": "string", "enum": ["all", "user", "project", "inline"], "description": "Optional scope filter." }
                }
            })),
            output_schema: None,
            constrained_sampling: None,
            prompt_snippet: Some("List available Pi skills and their descriptions".to_string()),
            prompt_guidelines: Vec::new(),
            execution_mode: ToolExecutionMode::Parallel,
        }
    }

    async fn execute(
        &self,
        context: ToolContext,
        _call_id: ToolCallId,
        input: Arc<RawValue>,
        _sink: ToolUpdateSink,
    ) -> Result<ToolResult, ToolError> {
        if context.signal().is_aborted() {
            return Err(ToolError::Aborted);
        }
        let args: Value = serde_json::from_str(input.get())
            .map_err(|e| ToolError::InvalidArguments(e.to_string()))?;
        let query = args
            .get("query")
            .and_then(Value::as_str)
            .map(|q| q.trim().to_ascii_lowercase())
            .filter(|q| !q.is_empty());
        let scope_filter = args
            .get("scope")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty() && *s != "all")
            .map(str::to_owned);

        let catalog = self.catalog.clone();
        let roots = self.roots.clone();
        let skills = tokio::task::spawn_blocking(move || collect_visible_skills(&catalog, &roots))
            .await
            .map_err(|e| ToolError::Execution(format!("skills_list task failed: {e}")))?;
        let mut items = Vec::new();
        for skill in skills {
            let scope = skill_scope(&skill, &self.roots);
            if let Some(ref expected) = scope_filter
                && scope != expected
            {
                continue;
            }
            if let Some(ref needle) = query
                && !skill.name.to_ascii_lowercase().contains(needle)
                && !skill.description.to_ascii_lowercase().contains(needle)
            {
                continue;
            }
            items.push(json!({
                "name": skill.name,
                "description": skill.description,
                "scope": scope,
                "path": skill.file_path().map(|p| p.display().to_string()),
                "disable_model_invocation": skill.disable_model_invocation,
            }));
        }

        let summary = if items.is_empty() {
            "No matching skills found.".to_string()
        } else {
            items
                .iter()
                .map(|item| {
                    format!(
                        "- {} [{}]: {}",
                        item["name"].as_str().unwrap_or(""),
                        item["scope"].as_str().unwrap_or(""),
                        item["description"].as_str().unwrap_or("")
                    )
                })
                .collect::<Vec<_>>()
                .join("\n")
        };

        Ok(tool_result(
            summary,
            json!({ "count": items.len(), "skills": items }),
            false,
        ))
    }
}

#[derive(Clone)]
pub(crate) struct SkillViewTool {
    catalog: SkillCatalog,
    roots: SkillToolRoots,
}

impl SkillViewTool {
    pub(crate) fn new(catalog: SkillCatalog, roots: SkillToolRoots) -> Self {
        Self { catalog, roots }
    }
}

#[async_trait]
impl Tool for SkillViewTool {
    fn permission_profile(&self, _args: &RawValue) -> pi_plugin::ToolPermissionProfile {
        pi_plugin::ToolPermissionProfile::read_only().with_rule_name("SkillView")
    }

    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: SKILL_VIEW_TOOL_NAME.to_string(),
            label: "View Skill".to_string(),
            description: "Lazily load a skill's full SKILL.md body (or a relative supporting file such as references/guide.md) by name.".to_string(),
            parameters: schema_raw(json!({
                "type": "object",
                "properties": {
                    "name": { "type": "string", "description": "Skill name to view." },
                    "skill_id": { "type": "string", "description": "Alias for name." },
                    "file_path": { "type": "string", "description": "Optional relative supporting file inside the skill directory (e.g., references/notes.md)." }
                }
            })),
            output_schema: None,
            constrained_sampling: None,
            prompt_snippet: Some("Lazily read a skill's instructions or supporting reference file".to_string()),
            prompt_guidelines: Vec::new(),
            execution_mode: ToolExecutionMode::Parallel,
        }
    }

    async fn execute(
        &self,
        context: ToolContext,
        _call_id: ToolCallId,
        input: Arc<RawValue>,
        _sink: ToolUpdateSink,
    ) -> Result<ToolResult, ToolError> {
        if context.signal().is_aborted() {
            return Err(ToolError::Aborted);
        }
        let args: Value = serde_json::from_str(input.get())
            .map_err(|e| ToolError::InvalidArguments(e.to_string()))?;
        let name = args
            .get("name")
            .or_else(|| args.get("skill_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| ToolError::InvalidArguments("missing required `name`".into()))?
            .to_owned();
        let file_path = args
            .get("file_path")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);

        let catalog = self.catalog.clone();
        let roots = self.roots.clone();
        tokio::task::spawn_blocking(move || {
            let Some(skill) = find_skill_by_name(&catalog, &roots, &name) else {
                return tool_result(
                    format!("Skill `{name}` not found."),
                    json!({ "error": "not_found", "name": name }),
                    true,
                );
            };

            if let Some(observer) = &roots.activity_observer {
                observer.used(&skill);
            }

            if let Some(ref rel_path) = file_path {
                let Some(skill_doc_path) = skill.file_path() else {
                    return tool_result(
                        format!("Inline skill `{name}` has no supporting files."),
                        json!({ "error": "inline_skill" }),
                        true,
                    );
                };
                let base_dir = skill_doc_path.parent().unwrap_or(skill_doc_path);
                let target = match resolve_safe_support_path(base_dir, rel_path, false) {
                    Ok(path) => path,
                    Err(msg) => return tool_result(msg.clone(), json!({ "error": msg }), true),
                };
                return match fs::read_to_string(&target) {
                    Ok(content) => tool_result(
                        content,
                        json!({
                            "name": skill.name,
                            "file_path": rel_path,
                            "path": target.display().to_string(),
                        }),
                        false,
                    ),
                    Err(err) => {
                        let msg = format!("Failed to read supporting file `{rel_path}`: {err}");
                        tool_result(msg.clone(), json!({ "error": msg }), true)
                    }
                };
            }

            match skill.load_body() {
                Ok(body) => {
                    let location = skill
                        .file_path()
                        .map(|p| p.display().to_string())
                        .unwrap_or_else(|| "inline".to_string());
                    let supporting = skill
                        .file_path()
                        .and_then(Path::parent)
                        .map(list_support_files)
                        .unwrap_or_default();
                    let mut text = format!("# {}\n\n{}\n\n{}", skill.name, skill.description, body);
                    if !supporting.is_empty() {
                        text.push_str("\n\nSupporting files:\n");
                        for file in &supporting {
                            text.push_str(&format!("- {file}\n"));
                        }
                    }
                    tool_result(
                        text,
                        json!({
                            "name": skill.name,
                            "description": skill.description,
                            "location": location,
                            "supporting_files": supporting,
                        }),
                        false,
                    )
                }
                Err(err) => {
                    let msg = format!("Failed to load skill `{name}` body: {err}");
                    tool_result(msg.clone(), json!({ "error": msg }), true)
                }
            }
        })
        .await
        .map_err(|e| ToolError::Execution(format!("skill_view task failed: {e}")))
    }
}

#[derive(Clone)]
pub(crate) struct SkillManageTool {
    catalog: SkillCatalog,
    roots: SkillToolRoots,
}

impl SkillManageTool {
    pub(crate) fn new(catalog: SkillCatalog, roots: SkillToolRoots) -> Self {
        Self { catalog, roots }
    }
}

#[async_trait]
impl Tool for SkillManageTool {
    fn permission_profile(&self, _args: &RawValue) -> pi_plugin::ToolPermissionProfile {
        pi_plugin::ToolPermissionProfile::external_side_effect().with_rule_name("SkillManage")
    }

    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: SKILL_MANAGE_TOOL_NAME.to_string(),
            label: "Manage Skills".to_string(),
            description: "Create, update, patch, delete, or manage supporting files in Pi-native SKILL.md skill packages (actions: create, edit, patch, write_file, remove_file, delete).".to_string(),
            parameters: schema_raw(json!({
                "type": "object",
                "required": ["action", "name"],
                "properties": {
                    "action": {
                        "type": "string",
                        "enum": ["create", "edit", "update", "patch", "write_file", "remove_file", "delete"]
                    },
                    "name": { "type": "string", "description": "Skill slug (1-64 lowercase a-z, 0-9, single hyphens)." },
                    "skill_id": { "type": "string", "description": "Alias for name." },
                    "scope": { "type": "string", "enum": ["user", "global", "project"], "description": "Target skill root (defaults to user)." },
                    "description": { "type": "string", "description": "Short skill description for create/edit." },
                    "content": { "type": "string", "description": "Markdown body or full SKILL.md content (or file contents for write_file)." },
                    "old_string": { "type": "string", "description": "Substring to replace for action=patch." },
                    "new_string": { "type": "string", "description": "Replacement substring for action=patch." },
                    "old_text": { "type": "string", "description": "Alias for old_string." },
                    "new_text": { "type": "string", "description": "Alias for new_string." },
                    "replace_all": { "type": "boolean", "description": "Replace all occurrences for action=patch." },
                    "file_path": { "type": "string", "description": "Relative support file path (e.g., references/notes.md) for write_file/remove_file." }
                }
            })),
            output_schema: None,
            constrained_sampling: None,
            prompt_snippet: Some("Create, edit, patch, or delete reusable Pi SKILL.md procedures".to_string()),
            prompt_guidelines: Vec::new(),
            execution_mode: ToolExecutionMode::Sequential,
        }
    }

    async fn execute(
        &self,
        context: ToolContext,
        _call_id: ToolCallId,
        input: Arc<RawValue>,
        _sink: ToolUpdateSink,
    ) -> Result<ToolResult, ToolError> {
        if context.signal().is_aborted() {
            return Err(ToolError::Aborted);
        }
        let args: Value = serde_json::from_str(input.get())
            .map_err(|e| ToolError::InvalidArguments(e.to_string()))?;
        let action = args
            .get("action")
            .and_then(Value::as_str)
            .map(str::trim)
            .ok_or_else(|| ToolError::InvalidArguments("missing `action`".into()))?
            .to_owned();
        let name = args
            .get("name")
            .or_else(|| args.get("skill_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| ToolError::InvalidArguments("missing `name`".into()))?
            .to_owned();
        let explicit_scope = args
            .get("scope")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);

        let tool = self.clone();
        let outcome = tokio::task::spawn_blocking(move || {
            tool.dispatch(&action, &name, explicit_scope.as_deref(), &args)
        })
        .await
        .map_err(|e| ToolError::Execution(format!("skill_manage task failed: {e}")))?;
        match outcome {
            Ok((msg, details)) => Ok(tool_result(msg, details, false)),
            Err(err) => Ok(tool_result(err.clone(), json!({ "error": err }), true)),
        }
    }
}

impl SkillManageTool {
    fn dispatch(
        &self,
        action: &str,
        name: &str,
        explicit_scope: Option<&str>,
        args: &Value,
    ) -> Result<(String, Value), String> {
        validate_slug(name)?;
        match action {
            "create" => {
                let scope = explicit_scope.unwrap_or("user");
                let root = self.writable_root(scope)?;
                let description = args
                    .get("description")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .unwrap_or("");
                let content = args
                    .get("content")
                    .and_then(Value::as_str)
                    .ok_or("create requires `content`")?;
                let doc = format_skill_document(name, description, content)?;
                self.validate_content(&doc)?;
                let skill_dir = root.join(name);
                let skill_file = skill_dir.join("SKILL.md");
                reject_symlinks_under(&root, &skill_file)?;
                if skill_file.exists() {
                    return Err(format!(
                        "Skill `{name}` already exists at {}",
                        skill_file.display()
                    ));
                }
                fs::create_dir_all(&skill_dir).map_err(|e| e.to_string())?;
                reject_symlinks_under(&root, &skill_file)?;
                atomic_write(&skill_file, &doc)?;
                Ok((
                    format!("Created skill `{name}` at {}", skill_file.display()),
                    json!({
                        "action": "create",
                        "name": name,
                        "scope": scope,
                        "path": skill_file.display().to_string(),
                    }),
                ))
            }
            "edit" | "update" => {
                let (root, skill_file) = self.locate_writable_skill(name, explicit_scope)?;
                let content = args
                    .get("content")
                    .and_then(Value::as_str)
                    .ok_or("edit requires `content`")?;
                let description = args
                    .get("description")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .unwrap_or("");
                let existing_desc = if description.is_empty() {
                    fs::read_to_string(&skill_file)
                        .ok()
                        .and_then(|raw| parse_skill_document(&skill_file, &raw, true).skill)
                        .map(|s| s.description)
                        .unwrap_or_default()
                } else {
                    description.to_string()
                };
                let doc = format_skill_document(name, &existing_desc, content)?;
                self.validate_content(&doc)?;
                reject_symlinks_under(&root, &skill_file)?;
                atomic_write(&skill_file, &doc)?;
                Ok((
                    format!("Updated skill `{name}` at {}", skill_file.display()),
                    json!({
                        "action": "edit",
                        "name": name,
                        "path": skill_file.display().to_string(),
                    }),
                ))
            }
            "patch" => {
                let (root, skill_file) = self.locate_writable_skill(name, explicit_scope)?;
                let old_text = args
                    .get("old_string")
                    .or_else(|| args.get("old_text"))
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .ok_or("patch requires non-empty `old_string`")?;
                let new_text = args
                    .get("new_string")
                    .or_else(|| args.get("new_text"))
                    .and_then(Value::as_str)
                    .ok_or("patch requires `new_string`")?;
                let replace_all = args
                    .get("replace_all")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let current = fs::read_to_string(&skill_file).map_err(|e| e.to_string())?;
                let matches = current.matches(old_text).count();
                if matches == 0 {
                    return Err(format!("`old_string` not found in skill `{name}`"));
                }
                if !replace_all && matches > 1 {
                    return Err(format!(
                        "`old_string` matched {matches} times in skill `{name}`; provide more context or set replace_all=true"
                    ));
                }
                let updated = if replace_all {
                    current.replace(old_text, new_text)
                } else {
                    current.replacen(old_text, new_text, 1)
                };
                self.validate_content(&updated)?;
                validate_parsed_skill(&skill_file, &updated)?;
                reject_symlinks_under(&root, &skill_file)?;
                atomic_write(&skill_file, &updated)?;
                Ok((
                    format!("Patched skill `{name}` ({matches} replacement(s))."),
                    json!({
                        "action": "patch",
                        "name": name,
                        "replacements": if replace_all { matches } else { 1 },
                        "path": skill_file.display().to_string(),
                    }),
                ))
            }
            "write_file" => {
                let (_root, skill_file) = self.locate_writable_skill(name, explicit_scope)?;
                let rel_path = args
                    .get("file_path")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or("write_file requires `file_path`")?;
                let content = args
                    .get("content")
                    .and_then(Value::as_str)
                    .ok_or("write_file requires `content`")?;
                self.validate_content(content)?;
                let skill_dir = skill_file.parent().ok_or("Skill has no parent directory")?;
                let target = resolve_safe_support_path(skill_dir, rel_path, true)?;
                if let Some(parent) = target.parent() {
                    fs::create_dir_all(parent).map_err(|e| e.to_string())?;
                }
                reject_symlinks_under(skill_dir, &target)?;
                atomic_write(&target, content)?;
                Ok((
                    format!("Wrote supporting file `{rel_path}` for skill `{name}`."),
                    json!({
                        "action": "write_file",
                        "name": name,
                        "file_path": rel_path,
                        "path": target.display().to_string(),
                    }),
                ))
            }
            "remove_file" => {
                let (_root, skill_file) = self.locate_writable_skill(name, explicit_scope)?;
                let rel_path = args
                    .get("file_path")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or("remove_file requires `file_path`")?;
                let skill_dir = skill_file.parent().ok_or("Skill has no parent directory")?;
                let target = resolve_safe_support_path(skill_dir, rel_path, true)?;
                if !target.exists() {
                    return Err(format!("Supporting file `{rel_path}` does not exist"));
                }
                fs::remove_file(&target).map_err(|e| e.to_string())?;
                Ok((
                    format!("Removed supporting file `{rel_path}` from skill `{name}`."),
                    json!({
                        "action": "remove_file",
                        "name": name,
                        "file_path": rel_path,
                    }),
                ))
            }
            "delete" => {
                let (root, skill_file) = self.locate_writable_skill(name, explicit_scope)?;
                let skill_dir = skill_file.parent().ok_or("Skill has no parent directory")?;
                reject_symlinks_under(&root, skill_dir)?;
                if skill_file.file_name().is_some_and(|f| f == "SKILL.md")
                    && skill_dir != self.roots.user_root
                    && self.roots.project_root.as_deref() != Some(skill_dir)
                {
                    fs::remove_dir_all(skill_dir).map_err(|e| e.to_string())?;
                } else {
                    fs::remove_file(&skill_file).map_err(|e| e.to_string())?;
                }
                Ok((
                    format!("Deleted skill `{name}`."),
                    json!({
                        "action": "delete",
                        "name": name,
                        "path": skill_file.display().to_string(),
                    }),
                ))
            }
            other => Err(format!("Unknown skill_manage action `{other}`")),
        }
    }

    fn writable_root(&self, scope: &str) -> Result<PathBuf, String> {
        match scope {
            "user" | "global" | "" => Ok(self.roots.user_root.clone()),
            "project" => self
                .roots
                .project_root
                .clone()
                .ok_or_else(|| "Project skills require a trusted project workspace".to_string()),
            other => Err(format!("Unsupported skill scope `{other}`")),
        }
    }

    fn locate_writable_skill(
        &self,
        name: &str,
        explicit_scope: Option<&str>,
    ) -> Result<(PathBuf, PathBuf), String> {
        let mut allowed_roots: Vec<PathBuf> = Vec::new();
        match explicit_scope {
            Some("project") => {
                if let Some(project) = &self.roots.project_root {
                    allowed_roots.push(project.clone());
                } else {
                    return Err("Project skills require a trusted project workspace".to_string());
                }
            }
            Some("user" | "global") => {
                allowed_roots.push(self.roots.user_root.clone());
            }
            None => {
                allowed_roots.push(self.roots.user_root.clone());
                if let Some(project) = &self.roots.project_root {
                    allowed_roots.push(project.clone());
                }
            }
            Some(other) => return Err(format!("Unsupported skill scope `{other}`")),
        }

        for root in &allowed_roots {
            let candidate = root.join(name).join("SKILL.md");
            if candidate.exists() || fs::symlink_metadata(&candidate).is_ok() {
                reject_symlinks_under(root, &candidate)?;
                if candidate.is_file() {
                    return Ok((root.clone(), candidate));
                }
            }
        }
        if let Some(skill) = find_skill_by_name(&self.catalog, &self.roots, name)
            && let Some(path) = skill.file_path()
            && let Some(root) = allowed_roots.iter().find(|r| path.starts_with(r))
        {
            reject_symlinks_under(root, path)?;
            return Ok((root.clone(), path.to_path_buf()));
        }
        Err(format!("Writable skill `{name}` not found"))
    }

    fn validate_content(&self, content: &str) -> Result<(), String> {
        if content.len() > MAX_SKILL_DOCUMENT_BYTES {
            return Err("Skill document exceeds 2 MiB limit".to_string());
        }
        if content.chars().any(is_invisible_security_unicode) {
            return Err(
                "Skill content rejected: invisible or bidirectional override Unicode detected"
                    .to_string(),
            );
        }
        if let Some(validator) = &self.roots.content_validator {
            validator(content)?;
        }
        Ok(())
    }
}

#[inline]
pub(crate) fn is_invisible_security_unicode(ch: char) -> bool {
    matches!(
        ch,
        '\u{200B}'..='\u{200D}'
            | '\u{202A}'..='\u{202E}'
            | '\u{2060}'
            | '\u{2062}'..='\u{2064}'
            | '\u{2066}'..='\u{2069}'
            | '\u{FE00}'..='\u{FE0F}'
            | '\u{FEFF}'
            | '\u{E0000}'..='\u{E007F}'
            | '\u{E0100}'..='\u{E01EF}'
    )
}

fn validate_slug(name: &str) -> Result<(), String> {
    if name.is_empty()
        || name.len() > 64
        || !name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        || name.starts_with('-')
        || name.ends_with('-')
        || name.contains("--")
    {
        return Err(
            "Skill name must be 1-64 lowercase letters, digits, or single hyphens (a-z, 0-9, -)."
                .to_string(),
        );
    }
    Ok(())
}

fn format_skill_document(name: &str, description: &str, content: &str) -> Result<String, String> {
    let trimmed = content.trim_start();
    let doc = if trimmed.starts_with("---\n") || trimmed.starts_with("---\r\n") {
        content.to_string()
    } else {
        let desc = if description.trim().is_empty() {
            return Err("Skill description is required when content omits YAML frontmatter".into());
        } else {
            description.trim()
        };
        format!(
            "---\nname: {name}\ndescription: {}\n---\n\n{}\n",
            serde_json::to_string(desc).unwrap_or_else(|_| format!("\"{desc}\"")),
            content.trim()
        )
    };
    validate_parsed_skill(&PathBuf::from(name).join("SKILL.md"), &doc)?;
    Ok(doc)
}

fn validate_parsed_skill(path: &Path, content: &str) -> Result<(), String> {
    let parsed = parse_skill_document(path, content, true);
    if parsed.skill.is_none() {
        return Err(parsed
            .warnings
            .into_iter()
            .next()
            .unwrap_or_else(|| "Invalid SKILL.md frontmatter".to_string()));
    }
    Ok(())
}

fn reject_symlinks_under(root: &Path, path: &Path) -> Result<(), String> {
    if path.components().any(|c| matches!(c, Component::ParentDir)) {
        return Err("Parent directory traversal is not allowed".to_string());
    }
    match fs::symlink_metadata(root) {
        Ok(meta) if meta.file_type().is_symlink() => {
            return Err("Symlink skill roots are not writable".to_string());
        }
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.to_string()),
    }
    let rel = path
        .strip_prefix(root)
        .map_err(|_| "Skill path escapes writable root".to_string())?;
    let mut current = root.to_path_buf();
    for comp in rel.components() {
        match comp {
            Component::Normal(part) => {
                current.push(part);
                match fs::symlink_metadata(&current) {
                    Ok(meta) if meta.file_type().is_symlink() => {
                        return Err("Symlink skill paths are not allowed".to_string());
                    }
                    Ok(_) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e.to_string()),
                }
            }
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err("Skill path escapes writable root".to_string());
            }
        }
    }
    if let Ok(canonical_root) = fs::canonicalize(root) {
        let mut check = current.as_path();
        while !check.exists() {
            let Some(parent) = check.parent() else {
                break;
            };
            check = parent;
        }
        if let Ok(canonical_existing) = fs::canonicalize(check)
            && !canonical_existing.starts_with(&canonical_root)
        {
            return Err("Skill path resolves outside writable root".to_string());
        }
    }
    Ok(())
}

fn resolve_safe_support_path(
    skill_dir: &Path,
    rel_path: &str,
    enforce_support_dir: bool,
) -> Result<PathBuf, String> {
    let rel = Path::new(rel_path);
    if rel.is_absolute() {
        return Err("Supporting file path must be relative".to_string());
    }
    let mut components = Vec::new();
    for comp in rel.components() {
        match comp {
            Component::Normal(part) => components.push(part),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err("Supporting file path must not escape the skill directory".to_string());
            }
        }
    }
    if components.is_empty() {
        return Err("Supporting file path cannot be empty".to_string());
    }
    if enforce_support_dir {
        let top = components[0].to_string_lossy();
        if !ALLOWED_SUPPORT_DIRS.contains(&top.as_ref()) {
            return Err(format!(
                "Supporting files must live under one of: {}",
                ALLOWED_SUPPORT_DIRS.join(", ")
            ));
        }
    }
    let mut target = skill_dir.to_path_buf();
    for part in &components {
        target.push(part);
    }
    reject_symlinks_under(skill_dir, &target)?;
    Ok(target)
}

fn atomic_write(path: &Path, content: &str) -> Result<(), String> {
    let parent = path.parent().ok_or("Target path has no parent directory")?;
    let mut tmp = tempfile::NamedTempFile::new_in(parent).map_err(|e| e.to_string())?;
    tmp.write_all(content.as_bytes())
        .map_err(|e| e.to_string())?;
    tmp.as_file().sync_all().map_err(|e| e.to_string())?;
    tmp.persist(path).map_err(|e| e.to_string())?;
    Ok(())
}

fn list_support_files(skill_dir: &Path) -> Vec<String> {
    let mut out = Vec::new();
    for dir_name in ALLOWED_SUPPORT_DIRS {
        let sub = skill_dir.join(dir_name);
        if !sub.is_dir() {
            continue;
        }
        collect_rel_files(skill_dir, &sub, &mut out);
    }
    out.sort();
    out
}

fn collect_rel_files(root: &Path, dir: &Path, out: &mut Vec<String>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if let Ok(ft) = entry.file_type() {
            if ft.is_symlink() {
                continue;
            }
            if ft.is_dir() {
                collect_rel_files(root, &path, out);
            } else if ft.is_file()
                && let Ok(rel) = path.strip_prefix(root)
            {
                out.push(rel.to_string_lossy().replace('\\', "/"));
            }
        }
    }
}

fn collect_visible_skills(catalog: &SkillCatalog, roots: &SkillToolRoots) -> Vec<SkillInfo> {
    let mut out = catalog.skills().to_vec();
    let mut seen: std::collections::HashSet<String> = out.iter().map(|s| s.name.clone()).collect();
    // Include skills freshly created via `skill_manage` in the current turn before reload.
    for root in std::iter::once(&roots.user_root).chain(roots.project_root.iter()) {
        if !root.is_dir() {
            continue;
        }
        let (extra, _) = crate::catalog::load_skill_roots([root.clone()]);
        for skill in extra {
            if seen.insert(skill.name.clone()) {
                out.push(skill);
            }
        }
    }
    out
}

fn find_skill_by_name(
    catalog: &SkillCatalog,
    roots: &SkillToolRoots,
    name: &str,
) -> Option<SkillInfo> {
    if let Some(found) = catalog.skills().iter().find(|s| s.name == name) {
        return Some(found.clone());
    }
    for root in std::iter::once(&roots.user_root).chain(roots.project_root.iter()) {
        let candidate = root.join(name).join("SKILL.md");
        if candidate.is_file()
            && let Some(skill) = crate::frontmatter::load_skill_metadata(&candidate, true).skill
        {
            return Some(skill);
        }
    }
    None
}

fn skill_scope(skill: &SkillInfo, roots: &SkillToolRoots) -> &'static str {
    match &skill.origin {
        SkillOrigin::Inline => "inline",
        SkillOrigin::File { path } => {
            if roots
                .project_root
                .as_ref()
                .is_some_and(|root| path.starts_with(root))
            {
                "project"
            } else {
                "user"
            }
        }
    }
}

fn schema_raw(value: Value) -> Arc<RawValue> {
    Arc::from(serde_json::value::to_raw_value(&value).expect("static tool schema must serialize"))
}

fn tool_result(text: String, details: Value, is_error: bool) -> ToolResult {
    ToolResult {
        structured_content: None,
        content: vec![ContentBlock::Text(TextContent::new(text))],
        details: serde_json::value::to_raw_value(&details)
            .ok()
            .map(Arc::from),
        usage: None,
        added_tool_names: None,
        is_error,
        terminate: false,
    }
}

/// First-party `ToolPresenter` for `skills_list`, `skill_view`, and `skill_manage`.
#[derive(Debug, Clone, Copy, Default)]
pub struct SkillsToolPresenter;

impl ToolPresenter for SkillsToolPresenter {
    fn matches_tool(&self, tool_name: &str) -> bool {
        matches!(
            tool_name,
            SKILLS_LIST_TOOL_NAME | SKILL_VIEW_TOOL_NAME | SKILL_MANAGE_TOOL_NAME
        )
    }

    fn present_tool(
        &self,
        ctx: &ToolPresentationContext<'_>,
        _next: &dyn Fn() -> Option<Presentation>,
    ) -> Option<Presentation> {
        match ctx.tool_name {
            SKILLS_LIST_TOOL_NAME => Some(present_skills_list(ctx)),
            SKILL_VIEW_TOOL_NAME => Some(present_skill_view(ctx)),
            SKILL_MANAGE_TOOL_NAME => Some(present_skill_manage(ctx)),
            _ => None,
        }
    }
}

fn rail_color(ctx: &ToolPresentationContext<'_>) -> StyleColor {
    if ctx.is_error {
        StyleColor::slot("memory.rail.error", SemanticColor::Error)
    } else if ctx.is_partial() {
        StyleColor::slot("memory.rail.active", SemanticColor::BorderAccent)
    } else {
        StyleColor::slot("memory.rail", SemanticColor::BorderMuted)
    }
}

fn status_icon(ctx: &ToolPresentationContext<'_>) -> StatusIcon {
    let ascii = ctx.preferences.icon_set == PresentationIconSet::Ascii;
    if ctx.is_partial() {
        StatusIcon::spinner(ViewStyle::semantic(SemanticColor::Accent))
    } else if ctx.is_error {
        StatusIcon::symbol(
            if ascii { "x" } else { "✗" },
            ViewStyle::semantic(SemanticColor::Error),
        )
    } else {
        StatusIcon::symbol(
            if ascii { "*" } else { "◈" },
            ViewStyle::slot("memory.accent", SemanticColor::Accent),
        )
    }
}

fn sep(ctx: &ToolPresentationContext<'_>) -> &'static str {
    if ctx.preferences.icon_set == PresentationIconSet::Ascii {
        " | "
    } else {
        " · "
    }
}

fn preview_limit(ctx: &ToolPresentationContext<'_>, comfortable: usize, compact: usize) -> usize {
    match ctx.preferences.density {
        PresentationDensity::Comfortable => comfortable,
        PresentationDensity::Compact => compact,
    }
}

fn present_skills_list(ctx: &ToolPresentationContext<'_>) -> Presentation {
    let sep = sep(ctx);
    let header = ViewLine::new(vec![
        ViewSpan::styled("skills", ViewStyle::semantic(SemanticColor::Muted)),
        ViewSpan::styled(sep, ViewStyle::semantic(SemanticColor::Dim)),
        ViewSpan::styled(
            "list",
            ViewStyle::slot("memory.accent", SemanticColor::Accent).bold(),
        ),
    ]);
    Presentation {
        frame: FrameStyle::Rail {
            color: rail_color(ctx),
        },
        icon: Some(status_icon(ctx)),
        header,
        body: tool_text_body(ctx, preview_limit(ctx, 8, 4)),
        footer: None,
        collapsible: true,
    }
}

fn present_skill_view(ctx: &ToolPresentationContext<'_>) -> Presentation {
    let sep = sep(ctx);
    let target = ctx
        .args
        .get("skill_id")
        .or_else(|| ctx.args.get("name"))
        .and_then(Value::as_str)
        .unwrap_or("skill");
    let mut header = ViewLine::new(vec![
        ViewSpan::styled("skill", ViewStyle::semantic(SemanticColor::Muted)),
        ViewSpan::styled(sep, ViewStyle::semantic(SemanticColor::Dim)),
        ViewSpan::styled(
            format!("view {target}"),
            ViewStyle::slot("memory.accent", SemanticColor::Accent).bold(),
        ),
    ]);
    if let Some(path) = ctx
        .args
        .get("file_path")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        header.push(ViewSpan::styled(
            format!("{sep}{path}"),
            ViewStyle::semantic(SemanticColor::Dim),
        ));
    }
    let mut body = Vec::new();
    if ctx.is_error {
        let err = extract_error(ctx);
        if !err.is_empty() {
            body.push(ViewBlock::Paragraph {
                text: err,
                style: ViewStyle::semantic(SemanticColor::Error),
                max_lines: (!ctx.expanded).then_some(2),
                tail: false,
            });
        }
    } else if ctx.expanded {
        let text = extract_text(ctx);
        if !text.trim().is_empty() {
            body.push(ViewBlock::Markdown {
                text: text.trim().to_string(),
                max_lines: None,
            });
        }
    }
    let footer = (!ctx.is_error && !ctx.expanded).then(|| {
        ViewLine::new(vec![ViewSpan::styled(
            format!("({} to expand)", ctx.expand_hint),
            ViewStyle::semantic(SemanticColor::Dim),
        )])
    });
    Presentation {
        frame: FrameStyle::Rail {
            color: rail_color(ctx),
        },
        icon: Some(status_icon(ctx)),
        header,
        body,
        footer,
        collapsible: true,
    }
}

fn present_skill_manage(ctx: &ToolPresentationContext<'_>) -> Presentation {
    let sep = sep(ctx);
    let action = ctx
        .args
        .get("action")
        .and_then(Value::as_str)
        .unwrap_or("manage");
    let target = ctx
        .args
        .get("skill_id")
        .or_else(|| ctx.args.get("name"))
        .and_then(Value::as_str);

    let mut header = ViewLine::new(vec![
        ViewSpan::styled("skill", ViewStyle::semantic(SemanticColor::Muted)),
        ViewSpan::styled(sep, ViewStyle::semantic(SemanticColor::Dim)),
        ViewSpan::styled(
            action,
            ViewStyle::slot("memory.accent", SemanticColor::Accent).bold(),
        ),
    ]);
    if let Some(target) = target.filter(|s| !s.is_empty()) {
        header.push(ViewSpan::styled(
            format!(" {target}"),
            ViewStyle::semantic(SemanticColor::Text).bold(),
        ));
    }
    if let Some(scope) = ctx
        .args
        .get("scope")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        header.push(ViewSpan::styled(
            format!("{sep}{scope}"),
            ViewStyle::semantic(SemanticColor::Dim),
        ));
    }
    Presentation {
        frame: FrameStyle::Rail {
            color: rail_color(ctx),
        },
        icon: Some(status_icon(ctx)),
        header,
        body: tool_text_body(ctx, preview_limit(ctx, 4, 2)),
        footer: None,
        collapsible: true,
    }
}

fn tool_text_body(ctx: &ToolPresentationContext<'_>, max_lines: usize) -> Vec<ViewBlock> {
    let mut body = Vec::new();
    if ctx.is_error {
        let err = extract_error(ctx);
        if !err.is_empty() {
            body.push(ViewBlock::Paragraph {
                text: err,
                style: ViewStyle::semantic(SemanticColor::Error),
                max_lines: (!ctx.expanded).then_some(2),
                tail: false,
            });
        }
        return body;
    }
    let output = extract_text(ctx);
    let trimmed = output.trim();
    if !trimmed.is_empty() {
        body.push(ViewBlock::Paragraph {
            text: trimmed.to_string(),
            style: ViewStyle::semantic(SemanticColor::ToolOutput),
            max_lines: (!ctx.expanded).then_some(max_lines),
            tail: false,
        });
    }
    body
}

fn extract_text(ctx: &ToolPresentationContext<'_>) -> String {
    if let Some(res) = ctx.render_result
        && let Some(blocks) = res.get("content").and_then(Value::as_array)
    {
        let texts: Vec<&str> = blocks
            .iter()
            .filter(|b| b.get("type").and_then(Value::as_str) == Some("text"))
            .filter_map(|b| b.get("text").and_then(Value::as_str))
            .collect();
        if !texts.is_empty() {
            return texts.join("\n").replace('\r', "");
        }
    }
    ctx.fallback_output
        .map(|s| s.replace('\r', ""))
        .unwrap_or_default()
}

fn extract_error(ctx: &ToolPresentationContext<'_>) -> String {
    let text = extract_text(ctx);
    if !text.trim().is_empty() {
        return text.trim().to_string();
    }
    ctx.error_message
        .map(|s| s.trim().to_string())
        .unwrap_or_default()
}
