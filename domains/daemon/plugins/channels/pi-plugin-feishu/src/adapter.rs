//! Built-in [`ChannelAdapterDescriptor`] implementation for `pi-plugin-feishu`.

use std::path::{Path, PathBuf};

use pi_channel_sdk::{
    ChannelAdapterDescriptor, ChannelConfigLoadOutcome, ChannelPlugin, PreparedChannelAdapter,
};
use serde_json::{Map, Value};

use crate::{FEISHU_CHANNEL_ID, FeishuCardMode, FeishuChannelPlugin, FeishuOptions};

const UNCONFIGURED_FILE_SUMMARY: &str = "channels.json valid; Feishu channel disabled/unconfigured";
const ABSENT_ENV_SUMMARY: &str =
    "channels.json absent and FEISHU_APP_ID unset (only local-webhook available if configured)";

/// Returns the static [`ChannelAdapterDescriptor`] for the built-in Feishu / Lark channel plugin.
pub const fn feishu_channel_adapter() -> ChannelAdapterDescriptor {
    ChannelAdapterDescriptor {
        channel_id: FEISHU_CHANNEL_ID,
        online_check_id: "feishu_online",
        display_name: "Feishu",
        load_config: load_feishu_adapter_config,
        extract_raw_secrets: extract_feishu_raw_secrets,
        service_env_secret_warning: detect_feishu_service_env_warning,
    }
}

fn default_feishu_attachment_dir(agent_dir: &Path) -> PathBuf {
    agent_dir
        .join("daemon")
        .join("attachments")
        .join(FEISHU_CHANNEL_ID)
}

fn redact_secret(message: &str, secret: Option<&str>) -> String {
    match secret.map(str::trim).filter(|s| !s.is_empty()) {
        Some(sec) => message.replace(sec, "<redacted>"),
        None => message.to_owned(),
    }
}

fn parse_feishu_card_mode_env(raw: &str) -> Result<FeishuCardMode, String> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "auto" => Ok(FeishuCardMode::Auto),
        "cardkit" => Ok(FeishuCardMode::CardKit),
        "patch" => Ok(FeishuCardMode::Patch),
        other => Err(format!(
            "invalid FEISHU_CARD_MODE `{other}`: expected `auto`, `cardkit`, or `patch`"
        )),
    }
}

fn validate_and_resolve_secret(
    options: &FeishuOptions,
    get_env: &dyn Fn(&str) -> Option<String>,
) -> Result<String, String> {
    if options.channel_id.trim().is_empty() {
        return Err("Feishu channelId must not be empty".to_owned());
    }
    if options.app_id.trim().is_empty() {
        return Err("Feishu appId must not be empty".to_owned());
    }
    options.resolve_base_url().map_err(|err| err.to_string())?;
    if let Some(raw_var) = options.app_secret_env.as_deref() {
        let var_name = raw_var.trim();
        if var_name.is_empty() {
            return Err("Feishu appSecretEnv must not be empty".to_owned());
        }
        let value = get_env(var_name)
            .ok_or_else(|| format!("Feishu appSecretEnv `{var_name}` is not set"))?;
        let trimmed = value.trim();
        if trimmed.is_empty() {
            return Err(format!("Feishu appSecretEnv `{var_name}` is empty"));
        }
        Ok(trimmed.to_owned())
    } else if let Some(raw_secret) = options.app_secret.as_deref() {
        let trimmed = raw_secret.trim();
        if trimmed.is_empty() {
            return Err("Feishu appSecret must not be empty".to_owned());
        }
        Ok(trimmed.to_owned())
    } else {
        Err("Feishu requires either appSecretEnv or appSecret".to_owned())
    }
}

fn build_prepared_feishu(
    mut options: FeishuOptions,
    resolved_secret: String,
    file_present: bool,
) -> Result<ChannelConfigLoadOutcome, String> {
    let base_url = options
        .resolve_base_url()
        .unwrap_or_else(|_| options.domain.clone());
    let secret_source = match options.app_secret_env.as_deref() {
        Some(var_name) => format!("appSecretEnv (`{}` set)", var_name.trim()),
        None => "inline appSecret (redacted)".to_owned(),
    };
    let source_label = if file_present {
        "channels.json"
    } else {
        "environment variables"
    };
    let config_details = vec![
        format!("feishu.appId: {}", options.app_id),
        format!("feishu.baseUrl: {base_url}"),
        format!("feishu.secretSource: {secret_source}"),
    ];
    let config_summary = format!(
        "{source_label} valid; Feishu enabled (appId: {}, domain: {})",
        options.app_id, options.domain
    );

    // Always populate `resolved_secret` in-memory and clear `app_secret_env` so
    // `FeishuChannelPlugin::from_options` uses the secret resolved via `get_env` rather
    // than re-reading ambient `std::env::var` when both `appSecret` and `appSecretEnv` exist.
    options.app_secret = Some(resolved_secret);
    options.app_secret_env = None;
    let channel_id = options.channel_id.trim().to_owned();
    let plugin = FeishuChannelPlugin::from_options(options).map_err(|err| err.to_string())?;
    Ok(ChannelConfigLoadOutcome::Enabled(PreparedChannelAdapter {
        channel_id,
        plugin: Box::new(plugin) as Box<dyn ChannelPlugin>,
        config_details,
        config_summary,
    }))
}

fn load_feishu_adapter_config(
    agent_dir: &Path,
    channels_root: Option<&Map<String, Value>>,
    file_present: bool,
    get_env: &dyn Fn(&str) -> Option<String>,
) -> Result<ChannelConfigLoadOutcome, String> {
    let path = agent_dir.join("channels.json");
    let env_secret = get_env("FEISHU_APP_SECRET")
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty());

    if let Some(root_obj) = channels_root
        && let Some(feishu_val) = root_obj.get(FEISHU_CHANNEL_ID)
        && !feishu_val.is_null()
    {
        let inline_secret = feishu_val
            .as_object()
            .and_then(|obj| obj.get("appSecret"))
            .and_then(Value::as_str)
            .map(str::to_owned);

        let mut options: FeishuOptions =
            serde_json::from_value(feishu_val.clone()).map_err(|err| {
                let msg = redact_secret(&err.to_string(), inline_secret.as_deref());
                let msg = redact_secret(&msg, env_secret.as_deref());
                format!(
                    "invalid `feishu` configuration in {}: {msg}",
                    path.display()
                )
            })?;

        if !options.enabled {
            return Ok(ChannelConfigLoadOutcome::Disabled {
                unconfigured_file_summary: UNCONFIGURED_FILE_SUMMARY,
                absent_env_summary: ABSENT_ENV_SUMMARY,
            });
        }

        if options
            .attachment_dir
            .as_ref()
            .is_none_or(|dir| dir.as_os_str().is_empty())
        {
            options.attachment_dir = Some(default_feishu_attachment_dir(agent_dir));
        }

        let resolved = validate_and_resolve_secret(&options, get_env).map_err(|err| {
            let msg = redact_secret(&err, inline_secret.as_deref());
            let msg = redact_secret(&msg, env_secret.as_deref());
            format!(
                "invalid `feishu` configuration in {}: {msg}",
                path.display()
            )
        })?;

        return build_prepared_feishu(options, resolved, file_present);
    }

    let Some(app_id) = get_env("FEISHU_APP_ID")
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
    else {
        return Ok(ChannelConfigLoadOutcome::Disabled {
            unconfigured_file_summary: UNCONFIGURED_FILE_SUMMARY,
            absent_env_summary: ABSENT_ENV_SUMMARY,
        });
    };

    if env_secret.is_none() {
        return Err("FEISHU_APP_ID is set but FEISHU_APP_SECRET is missing".to_owned());
    }

    let domain = get_env("FEISHU_DOMAIN")
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| FEISHU_CHANNEL_ID.to_owned());
    let card_mode = match get_env("FEISHU_CARD_MODE")
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
    {
        Some(raw) => parse_feishu_card_mode_env(&raw)?,
        None => FeishuCardMode::default(),
    };

    let options = FeishuOptions {
        enabled: true,
        domain,
        app_id,
        app_secret: None,
        app_secret_env: Some("FEISHU_APP_SECRET".to_owned()),
        card_mode,
        attachment_dir: Some(default_feishu_attachment_dir(agent_dir)),
        ..FeishuOptions::default()
    };

    let resolved = validate_and_resolve_secret(&options, get_env).map_err(|err| {
        let msg = redact_secret(&err, env_secret.as_deref());
        format!("invalid Feishu environment configuration: {msg}")
    })?;

    build_prepared_feishu(options, resolved, false)
}

fn extract_feishu_raw_secrets(
    channels_root: Option<&Map<String, Value>>,
    get_env: &dyn Fn(&str) -> Option<String>,
) -> Vec<String> {
    let mut out = Vec::new();
    let mut push = |candidate: Option<&str>| {
        if let Some(trimmed) = candidate.map(str::trim).filter(|s| !s.is_empty())
            && !out.iter().any(|existing| existing == trimmed)
        {
            out.push(trimmed.to_owned());
        }
    };
    if let Some(val) = get_env("FEISHU_APP_SECRET") {
        push(Some(&val));
    }
    if let Some(feishu) = channels_root
        .and_then(|root| root.get(FEISHU_CHANNEL_ID))
        .and_then(Value::as_object)
    {
        push(feishu.get("appSecret").and_then(Value::as_str));
        if let Some(env_name) = feishu
            .get("appSecretEnv")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            && let Some(val) = get_env(env_name)
        {
            push(Some(&val));
        }
    }
    out
}

fn detect_feishu_service_env_warning(
    channels_path: &Path,
    channels_root: Option<&Map<String, Value>>,
    get_env: &dyn Fn(&str) -> Option<String>,
) -> Option<String> {
    if let Some(feishu) = channels_root
        .and_then(|root| root.get(FEISHU_CHANNEL_ID))
        .and_then(Value::as_object)
    {
        let enabled = feishu
            .get("enabled")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        if !enabled {
            return None;
        }
        let uses_env = feishu
            .get("appSecretEnv")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.trim().is_empty());
        if uses_env {
            return Some(format!(
                "Feishu configuration relies on `appSecretEnv`, which OS user services do not inherit from your shell; consider storing `feishu.appSecret` (and removing `appSecretEnv`) in `0600` {}.",
                channels_path.display()
            ));
        }
        return None;
    }
    let env_secret_present = get_env("FEISHU_APP_SECRET").is_some_and(|s| !s.trim().is_empty());
    if env_secret_present {
        return Some(format!(
            "FEISHU_APP_SECRET is set in your shell environment, which OS user services do not inherit; store Feishu credentials in `0600` {} before relying on unattended restarts.",
            channels_path.display()
        ));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn feishu_adapter_loads_env_and_json_redacts_secrets_and_merges_watch_conversations() {
        let temp = tempfile::tempdir().unwrap();
        let agent_dir = temp.path();
        let adapter = feishu_channel_adapter();
        let no_env = |_key: &str| -> Option<String> { None };

        // 1. Absent file + no env -> Disabled.
        assert!(matches!(
            (adapter.load_config)(agent_dir, None, false, &no_env).unwrap(),
            ChannelConfigLoadOutcome::Disabled { .. }
        ));

        // 2. FEISHU_APP_ID without FEISHU_APP_SECRET -> clear error.
        let missing_err = match (adapter.load_config)(agent_dir, None, false, &|key| match key {
            "FEISHU_APP_ID" => Some("cli_env_1".to_owned()),
            _ => None,
        }) {
            Err(err) => err,
            Ok(_) => panic!("missing FEISHU_APP_SECRET must error"),
        };
        assert!(missing_err.contains("FEISHU_APP_ID is set but FEISHU_APP_SECRET is missing"));

        // 3. Valid env fallback including FEISHU_CARD_MODE=patch + watch merge + secret redaction.
        let ChannelConfigLoadOutcome::Enabled(mut prepared) =
            (adapter.load_config)(agent_dir, None, false, &|key| match key {
                "FEISHU_APP_ID" => Some("cli_env_1".to_owned()),
                "FEISHU_APP_SECRET" => Some("sec_env_1".to_owned()),
                "FEISHU_DOMAIN" => Some("lark".to_owned()),
                "FEISHU_CARD_MODE" => Some("patch".to_owned()),
                _ => None,
            })
            .expect("valid env fallback")
        else {
            panic!("expected Enabled outcome");
        };
        assert_eq!(prepared.channel_id, "feishu");
        assert!(prepared.config_summary.contains("cli_env_1"));
        assert!(prepared.config_summary.contains("lark"));
        assert_eq!(
            prepared.plugin.secret_values_to_redact(),
            vec!["sec_env_1".to_owned()]
        );
        prepared
            .plugin
            .merge_watch_conversations(&["oc_alpha".to_owned(), "oc_beta".to_owned()]);
        assert_eq!(
            prepared.plugin.watch_conversations(),
            vec!["oc_alpha".to_owned(), "oc_beta".to_owned()]
        );

        // 4. Unknown JSON key inside `feishu` redacts inline `appSecret`.
        let sentinel = "super_secret_never_leak_554433";
        let bad_root = json!({
            "feishu": {
                "appId": "cli_bad",
                "appSecret": sentinel,
                "unknownKey": true
            }
        });
        let err = match (adapter.load_config)(agent_dir, bad_root.as_object(), true, &no_env) {
            Err(err) => err,
            Ok(_) => panic!("unknown feishu key must fail"),
        };
        assert!(!err.contains(sentinel), "error leaked appSecret: {err}");

        // 5. Raw secret extraction & service env warnings.
        let env_root = json!({
            "feishu": {
                "enabled": true,
                "appId": "cli_1",
                "appSecretEnv": "CUSTOM_FEISHU_SEC"
            }
        });
        let extracted = (adapter.extract_raw_secrets)(env_root.as_object(), &|k| match k {
            "CUSTOM_FEISHU_SEC" => Some("custom_val".to_owned()),
            _ => None,
        });
        assert_eq!(extracted, vec!["custom_val".to_owned()]);
        let warn = (adapter.service_env_secret_warning)(
            &agent_dir.join("channels.json"),
            env_root.as_object(),
            &no_env,
        )
        .expect("appSecretEnv must emit service warning");
        assert!(warn.contains("appSecretEnv"));

        // 6. Both `appSecret` and `appSecretEnv` set: `load_config` must still use injected `get_env`
        //    (without falling back to global `std::env::var`), and `service_env_secret_warning` must still warn!
        let both_root = json!({
            "feishu": {
                "enabled": true,
                "appId": "cli_both",
                "appSecret": "stale_inline_unused",
                "appSecretEnv": "INJECTED_ONLY_FEISHU_SECRET"
            }
        });
        let ChannelConfigLoadOutcome::Enabled(both_prepared) =
            (adapter.load_config)(agent_dir, both_root.as_object(), true, &|k| match k {
                "INJECTED_ONLY_FEISHU_SECRET" => Some("resolved_from_injected_closure".to_owned()),
                _ => None,
            })
            .expect("coexisting appSecret + appSecretEnv must honor injected get_env")
        else {
            panic!("expected Enabled outcome");
        };
        assert_eq!(
            both_prepared.plugin.secret_values_to_redact(),
            vec!["resolved_from_injected_closure".to_owned()]
        );
        assert!(
            (adapter.service_env_secret_warning)(
                &agent_dir.join("channels.json"),
                both_root.as_object(),
                &no_env,
            )
            .is_some(),
            "service_env_secret_warning must still warn when appSecretEnv overrides inline appSecret"
        );

        // 7. Explicitly disabled `feishu` in `channels.json` must NOT emit a false shell env warning.
        let disabled_root = json!({
            "feishu": {
                "enabled": false,
                "appId": "cli_off"
            }
        });
        assert_eq!(
            (adapter.service_env_secret_warning)(
                &agent_dir.join("channels.json"),
                disabled_root.as_object(),
                &|k| match k {
                    "FEISHU_APP_SECRET" => Some("shell_env_present".to_owned()),
                    _ => None,
                },
            ),
            None,
            "disabled feishu config must not trigger shell FEISHU_APP_SECRET warning"
        );
    }
}
