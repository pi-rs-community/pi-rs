use std::collections::BTreeMap;
use std::io::{IsTerminal, Write};
use std::path::Path;

use pi_coding::{
    AuthPrompter, StoredCredential, modify_credentials, oauth_supported_in, open_browser,
    provider_catalog, radius_oauth_gateway, read_credentials, run_amazon_bedrock_auth_with,
    run_cloudflare_auth_with, run_google_vertex_auth_with, run_provider_oauth_with,
    validate_provider_id,
};

use crate::cli::AuthCommand;

struct StdioAuthPrompter;

#[async_trait::async_trait]
impl AuthPrompter for StdioAuthPrompter {
    fn is_interactive(&self) -> bool {
        std::io::stdin().is_terminal()
    }

    async fn show_info(&self, message: &str) {
        println!("{message}");
    }

    async fn show_auth_url(&self, url: &str, instructions: Option<&str>) {
        if let Some(instructions) = instructions {
            println!("{instructions}\n{url}");
        } else {
            println!("Open this URL to authorize:\n{url}");
        }
        if let Err(error) = open_browser(url) {
            eprintln!("Could not open the browser automatically: {error}");
        }
    }

    async fn show_device_code(&self, verification_uri: &str, user_code: &str) {
        println!("Open this URL to authorize:\n{verification_uri}");
        println!("Verification code: {user_code}");
        if let Err(error) = open_browser(verification_uri) {
            eprintln!("Could not open the browser automatically: {error}");
        }
    }

    async fn prompt_select(&self, title: &str, options: &[&str]) -> Result<usize, String> {
        println!("{title}:");
        for (idx, option) in options.iter().enumerate() {
            println!("  {}) {option}", idx + 1);
        }
        let raw = prompt_line("Selection number: ")?;
        if raw.is_empty() && !options.is_empty() {
            return Ok(0);
        }
        if let Ok(num) = raw.parse::<usize>()
            && let Some(idx) = num.checked_sub(1)
            && idx < options.len()
        {
            return Ok(idx);
        }
        let lower = raw.to_ascii_lowercase();
        if let Some(idx) = options
            .iter()
            .position(|opt| opt.to_ascii_lowercase().starts_with(&lower))
        {
            return Ok(idx);
        }
        Err(format!("unknown selection {raw:?}"))
    }

    async fn prompt_input(
        &self,
        message: &str,
        _placeholder: Option<&str>,
        secret: bool,
    ) -> Result<String, String> {
        if secret {
            if !std::io::stdin().is_terminal() {
                return Err(format!("{message} requires an interactive terminal"));
            }
            rpassword::prompt_password(format!("{message}: "))
                .map_err(|error| format!("failed to read secret: {error}"))
                .map(|s| s.trim().to_string())
        } else {
            prompt_line(&format!("{message}: "))
        }
    }
}

pub(crate) async fn run(agent_dir: &Path, command: &AuthCommand) -> Result<(), String> {
    match command {
        AuthCommand::Check { .. } => {
            return Err("auth check requires the exit-code-aware CLI entry point".into());
        }
        AuthCommand::Login {
            provider,
            api_key,
            oauth,
            oauth_token,
            token,
            refresh_token,
            expires,
        } => {
            let provider = select_provider(agent_dir, provider.as_deref())?;
            let radius_gateway = radius_oauth_gateway(agent_dir, &provider);
            if *oauth {
                let credential = run_provider_oauth_with(
                    agent_dir,
                    &provider,
                    radius_gateway.is_some(),
                    &StdioAuthPrompter,
                )
                .await?;
                modify_credentials(agent_dir, |credentials| {
                    credentials.insert(provider.clone(), credential);
                })?;
                println!("OAuth login successful for {provider}.");
                return Ok(());
            }
            if *oauth_token && !oauth_supported_in(agent_dir, &provider) {
                return Err(format!(
                    "provider {provider:?} does not support stored OAuth tokens"
                ));
            }
            if *oauth_token && provider == "openai" {
                return Err("OpenAI ChatGPT OAuth requires its issued client ID; use `pi auth login openai --oauth`".into());
            }
            if !*api_key && !*oauth_token && token.is_none() {
                let credential = match provider.as_str() {
                    "amazon-bedrock" => {
                        Some(run_amazon_bedrock_auth_with(&StdioAuthPrompter).await?)
                    }
                    "google-vertex" => Some(run_google_vertex_auth_with(&StdioAuthPrompter).await?),
                    "cloudflare-workers-ai" | "cloudflare-ai-gateway" => {
                        Some(run_cloudflare_auth_with(&provider, &StdioAuthPrompter).await?)
                    }
                    _ => None,
                };
                if let Some(credential) = credential {
                    modify_credentials(agent_dir, |credentials| {
                        credentials.insert(provider.clone(), credential);
                    })?;
                    println!("Stored authentication configuration for {provider}.");
                    return Ok(());
                }
            }
            let use_oauth = if !*api_key && !*oauth_token && token.is_none() {
                select_auth_type(agent_dir, &provider)?
            } else {
                false
            };
            if use_oauth {
                let credential = run_provider_oauth_with(
                    agent_dir,
                    &provider,
                    radius_gateway.is_some(),
                    &StdioAuthPrompter,
                )
                .await?;
                modify_credentials(agent_dir, |credentials| {
                    credentials.insert(provider.clone(), credential);
                })?;
                println!("OAuth login successful for {provider}.");
                return Ok(());
            }
            let secret = match token {
                Some(token) => token.trim().to_string(),
                None if std::io::stdin().is_terminal() => rpassword::prompt_password(format!(
                    "{} for {provider}: ",
                    if *oauth_token {
                        "OAuth access token"
                    } else {
                        "API key"
                    }
                ))
                .map_err(|error| format!("failed to read secret: {error}"))?
                .trim()
                .to_string(),
                None => {
                    return Err(
                        "auth login requires a terminal prompt or the hidden --token option"
                            .to_string(),
                    );
                }
            };
            if secret.is_empty() {
                return Err("credential cannot be empty".to_string());
            }
            let credential = if *oauth_token {
                let mut extra = BTreeMap::new();
                if provider == "radius" || radius_gateway.is_some() {
                    let gateway = radius_gateway
                        .map(|(_, gw)| gw)
                        .unwrap_or_else(pi_coding::radius::radius_gateway_url);
                    extra.insert("oauthProvider".into(), serde_json::json!("radius"));
                    extra.insert("gatewayUrl".into(), serde_json::json!(gateway));
                }
                StoredCredential::Oauth {
                    access: secret,
                    refresh: refresh_token.clone().unwrap_or_default(),
                    expires: expires.unwrap_or(0.0),
                    extra,
                }
            } else {
                StoredCredential::ApiKey {
                    key: Some(secret),
                    env: BTreeMap::new(),
                    extra: BTreeMap::new(),
                }
            };
            modify_credentials(agent_dir, |credentials| {
                credentials.insert(provider.clone(), credential);
            })?;
            println!(
                "Stored {} credential for {provider}.",
                if *oauth_token { "OAuth" } else { "API key" }
            );
        }
        AuthCommand::Logout { provider } => {
            validate_provider_id(provider)?;
            let removed =
                modify_credentials(agent_dir, |credentials| credentials.remove(provider))?;
            if removed.is_some() {
                println!("Removed stored credential for {provider}.");
            } else {
                println!("No stored credential for {provider}.");
            }
        }
        AuthCommand::Status { provider } => {
            let credentials = read_credentials(&agent_dir.join("auth.json"))?;
            if let Some(provider) = provider {
                validate_provider_id(provider)?;
                match credentials.get(provider) {
                    Some(credential) => println!("{provider}\t{}\tstored", credential.kind()),
                    None => println!("{provider}\tunconfigured"),
                }
            } else if credentials.is_empty() {
                println!("No stored credentials.");
            } else {
                for (provider, credential) in credentials {
                    println!("{provider}\t{}\tstored", credential.kind());
                }
            }
        }
    }
    Ok(())
}

pub(crate) async fn check(
    config: &pi_coding::Config,
    command: &AuthCommand,
) -> Result<i32, String> {
    let AuthCommand::Check {
        provider,
        model,
        json,
        credentials,
        no_refresh,
    } = command
    else {
        return Err("expected auth check".into());
    };
    let result = pi_coding::check_auth(
        config,
        &pi_coding::AuthCheckOptions {
            provider: provider.clone(),
            model: model.clone(),
            credentials: *credentials,
            no_refresh: *no_refresh,
        },
    )
    .await;
    if *json {
        println!(
            "{}",
            serde_json::to_string(&result).map_err(|error| error.to_string())?
        );
    } else {
        println!(
            "{}",
            result
                .credentials
                .as_deref()
                .unwrap_or(result.status.as_str())
        );
    }
    Ok(result.status.exit_code())
}

fn select_provider(agent_dir: &Path, requested: Option<&str>) -> Result<String, String> {
    if let Some(provider) = requested.map(str::trim).filter(|value| !value.is_empty()) {
        validate_provider_id(provider)?;
        return Ok(provider.to_string());
    }
    if !std::io::stdin().is_terminal() {
        return Err("auth login requires a provider in non-interactive mode".to_string());
    }
    let providers = provider_catalog(agent_dir)?;
    println!("Select provider to configure:");
    for (index, provider) in providers.iter().enumerate() {
        let methods = match provider.as_str() {
            "amazon-bedrock" => "AWS credentials or bearer token",
            "google-vertex" => "API key, ADC, or service account",
            _ if oauth_supported_in(agent_dir, provider) => "OAuth or API key",
            _ => "API key",
        };
        println!("  {}) {provider} ({methods})", index + 1);
    }
    let selection = prompt_line("Provider number or ID: ")?;
    if let Ok(index) = selection.parse::<usize>()
        && let Some(provider) = index.checked_sub(1).and_then(|index| providers.get(index))
    {
        return Ok(provider.clone());
    }
    validate_provider_id(&selection)?;
    Ok(selection)
}

fn select_auth_type(agent_dir: &Path, provider: &str) -> Result<bool, String> {
    if !oauth_supported_in(agent_dir, provider) {
        return Ok(false);
    }
    println!(
        "Select authentication for {provider}:\n  1) OAuth subscription/browser login\n  2) API key"
    );
    match prompt_line("Authentication number: ")?.as_str() {
        "1" | "oauth" => Ok(true),
        "2" | "api" | "api_key" => Ok(false),
        value => Err(format!("unknown authentication selection {value:?}")),
    }
}

fn prompt_line(prompt: &str) -> Result<String, String> {
    print!("{prompt}");
    std::io::stdout()
        .flush()
        .map_err(|error| error.to_string())?;
    let mut input = String::new();
    std::io::stdin()
        .read_line(&mut input)
        .map_err(|error| error.to_string())?;
    Ok(input.trim().to_string())
}
