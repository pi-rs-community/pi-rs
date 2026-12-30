use std::collections::BTreeMap;
use std::path::Path;

use crate::{StoredCredential, modify_credentials, read_credentials};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthProviderInfo {
    pub id: String,
    pub supports_oauth: bool,
    pub stored_kind: Option<&'static str>,
}

/// Returns `true` when `provider` is authenticated via a stored OAuth/subscription credential.
pub fn is_oauth_authenticated(agent_dir: Option<&Path>, provider: &str) -> bool {
    let Some(dir) = agent_dir else {
        return false;
    };
    read_credentials(dir)
        .ok()
        .and_then(|creds| creds.get(provider).cloned())
        .is_some_and(|cred| matches!(cred, StoredCredential::Oauth { .. }))
}

/// Interactive prompt abstraction shared between CLI stdio (`pi auth login`) and the
/// inline TUI `/login` dialog.
#[async_trait::async_trait]
pub trait AuthPrompter: Send + Sync {
    fn is_interactive(&self) -> bool {
        true
    }
    async fn show_info(&self, message: &str);
    async fn show_auth_url(&self, url: &str, instructions: Option<&str>);
    async fn show_device_code(&self, verification_uri: &str, user_code: &str);
    async fn prompt_select(&self, title: &str, options: &[&str]) -> Result<usize, String>;
    async fn prompt_input(
        &self,
        message: &str,
        placeholder: Option<&str>,
        secret: bool,
    ) -> Result<String, String>;
}

pub fn run_logout(agent_dir: &Path, provider: &str) -> Result<String, String> {
    validate_provider_id(provider)?;
    let removed = modify_credentials(agent_dir, |credentials| credentials.remove(provider))?;
    if removed.is_some() {
        Ok(format!(
            "Removed stored credential for {provider} · environment and models.json credentials are unchanged"
        ))
    } else {
        Ok(format!("No stored credential for {provider}."))
    }
}

pub async fn run_login_with_prompter(
    agent_dir: &Path,
    provider: &str,
    prompter: &dyn AuthPrompter,
) -> Result<String, String> {
    validate_provider_id(provider)?;
    let radius_gateway = radius_oauth_gateway(agent_dir, provider);
    let specialized = match provider {
        "amazon-bedrock" => Some(run_amazon_bedrock_auth_with(prompter).await?),
        "google-vertex" => Some(run_google_vertex_auth_with(prompter).await?),
        "cloudflare-workers-ai" | "cloudflare-ai-gateway" => {
            Some(run_cloudflare_auth_with(provider, prompter).await?)
        }
        _ => None,
    };
    if let Some(credential) = specialized {
        modify_credentials(agent_dir, |credentials| {
            credentials.insert(provider.to_string(), credential);
        })?;
        return Ok(format!("Configured authentication for {provider}"));
    }

    let use_oauth = if oauth_supported_in(agent_dir, provider) {
        let choice = prompter
            .prompt_select(
                &format!("Select authentication for {provider}"),
                &["OAuth subscription/browser login", "API key"],
            )
            .await?;
        choice == 0
    } else {
        false
    };

    let credential = if use_oauth {
        run_provider_oauth_with(agent_dir, provider, radius_gateway.is_some(), prompter).await?
    } else {
        let secret = prompter
            .prompt_input(&format!("API key for {provider}"), None, true)
            .await?;
        let trimmed = secret.trim().to_string();
        if trimmed.is_empty() {
            return Err("credential cannot be empty".to_string());
        }
        StoredCredential::ApiKey {
            key: Some(trimmed),
            env: BTreeMap::new(),
            extra: BTreeMap::new(),
        }
    };
    modify_credentials(agent_dir, |credentials| {
        credentials.insert(provider.to_string(), credential);
    })?;
    Ok(format!("Configured authentication for {provider}"))
}

pub fn login_provider_catalog(agent_dir: &Path) -> Result<Vec<AuthProviderInfo>, String> {
    let credentials = read_credentials(&agent_dir.join("auth.json"))?;
    Ok(provider_catalog(agent_dir)?
        .into_iter()
        .map(|id| AuthProviderInfo {
            supports_oauth: oauth_supported_in(agent_dir, &id),
            stored_kind: credentials.get(&id).map(StoredCredential::kind),
            id,
        })
        .collect())
}

pub fn logout_provider_catalog(agent_dir: &Path) -> Result<Vec<AuthProviderInfo>, String> {
    Ok(read_credentials(&agent_dir.join("auth.json"))?
        .into_iter()
        .map(|(id, credential)| AuthProviderInfo {
            supports_oauth: oauth_supported_in(agent_dir, &id),
            stored_kind: Some(credential.kind()),
            id,
        })
        .collect())
}

struct AuthFlowPrompterAdapter<'a>(&'a dyn AuthPrompter);

#[async_trait::async_trait]
impl pi_provider_core::AuthFlowPrompter for AuthFlowPrompterAdapter<'_> {
    async fn present_prompt(
        &self,
        prompt: pi_provider_core::AuthFlowPromptKind,
    ) -> Result<(), String> {
        match prompt {
            pi_provider_core::AuthFlowPromptKind::AuthorizationUrl { url, instructions } => {
                self.0.show_auth_url(&url, instructions.as_deref()).await;
            }
            pi_provider_core::AuthFlowPromptKind::DeviceCode {
                verification_uri,
                user_code,
                message,
            } => {
                self.0.show_device_code(&verification_uri, &user_code).await;
                if let Some(message) = message {
                    self.0.show_info(&message).await;
                }
            }
        }
        Ok(())
    }

    async fn prompt_input(&self, prompt: &str, secret: bool) -> Result<String, String> {
        if secret && !self.0.is_interactive() {
            return Err(format!("{prompt} requires an interactive terminal"));
        }
        self.0.prompt_input(prompt, None, secret).await
    }
}

fn load_or_create_chatgpt_device_id(agent_dir: &Path) -> Result<String, String> {
    std::fs::create_dir_all(agent_dir).map_err(|error| error.to_string())?;
    let path = agent_dir.join("device-id");
    match std::fs::read_to_string(&path) {
        Ok(value) => Ok(value.trim().to_owned()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let value = uuid::Uuid::now_v7().to_string();
            std::fs::write(&path, &value).map_err(|error| error.to_string())?;
            Ok(value)
        }
        Err(error) => Err(error.to_string()),
    }
}

pub async fn run_provider_oauth_with(
    agent_dir: &Path,
    provider: &str,
    has_radius_gateway: bool,
    prompter: &dyn AuthPrompter,
) -> Result<StoredCredential, String> {
    if provider == "radius" || has_radius_gateway {
        return run_radius_oauth(agent_dir, provider, prompter).await;
    }
    let chatgpt_device_id = if provider == "openai" {
        Some(load_or_create_chatgpt_device_id(agent_dir)?)
    } else {
        None
    };
    let flow = crate::builtin_oauth_flow(provider, chatgpt_device_id)
        .ok_or_else(|| format!("provider {provider:?} does not support browser/device OAuth"))?;
    let (_abort_handle, signal) = pi_core::AbortHandle::new();
    let store = pi_provider_core::CredentialStore::new();
    let transport = crate::host::settings::configured_transport_for_agent_dir(agent_dir)?;
    flow.login(
        &store,
        transport.as_ref(),
        &AuthFlowPrompterAdapter(prompter),
        signal,
    )
    .await
}

pub async fn run_amazon_bedrock_auth_with(
    prompter: &dyn AuthPrompter,
) -> Result<StoredCredential, String> {
    let selection = prompter
        .prompt_select(
            "Select Amazon Bedrock authentication method",
            &[
                "Bearer token",
                "AWS profile",
                "Existing AWS credential chain",
            ],
        )
        .await?;
    match selection {
        0 => {
            let token = prompter
                .prompt_input("Amazon Bedrock bearer token", None, true)
                .await?;
            let token = token.trim();
            if token.is_empty() {
                return Err("Amazon Bedrock bearer token cannot be empty".to_string());
            }
            Ok(StoredCredential::ApiKey {
                key: Some(token.to_string()),
                env: BTreeMap::new(),
                extra: BTreeMap::new(),
            })
        }
        1 => {
            let profile = prompter
                .prompt_input("AWS profile name", Some("default"), false)
                .await?;
            validate_environment_value("AWS profile", &profile)?;
            Ok(StoredCredential::ApiKey {
                key: None,
                env: BTreeMap::from([("AWS_PROFILE".to_string(), profile)]),
                extra: BTreeMap::new(),
            })
        }
        _ => Ok(StoredCredential::ApiKey {
            key: None,
            env: BTreeMap::new(),
            extra: BTreeMap::new(),
        }),
    }
}

pub async fn run_google_vertex_auth_with(
    prompter: &dyn AuthPrompter,
) -> Result<StoredCredential, String> {
    let selection = prompter
        .prompt_select(
            "Select Google Vertex AI authentication method",
            &[
                "Google Cloud API key",
                "Application Default Credentials",
                "Service account credentials file",
            ],
        )
        .await?;
    if selection == 0 {
        let key = prompter
            .prompt_input("Google Cloud API key", None, true)
            .await?;
        let key = key.trim();
        if key.is_empty() {
            return Err("Google Cloud API key cannot be empty".to_string());
        }
        return Ok(StoredCredential::ApiKey {
            key: Some(key.to_string()),
            env: BTreeMap::new(),
            extra: BTreeMap::new(),
        });
    }
    let service_account = selection == 2;
    let project = prompter
        .prompt_input("Google Cloud project ID", Some("my-gcp-project"), false)
        .await?;
    validate_environment_value("Google Cloud project ID", &project)?;
    let location = prompter
        .prompt_input("Google Cloud location", Some("us-central1"), false)
        .await?;
    validate_environment_value("Google Cloud location", &location)?;
    let mut env = BTreeMap::from([
        ("GOOGLE_CLOUD_PROJECT".to_string(), project),
        ("GOOGLE_CLOUD_LOCATION".to_string(), location),
    ]);
    if service_account {
        let path = prompter
            .prompt_input(
                "Service account credentials file path",
                Some("/path/to/key.json"),
                false,
            )
            .await?;
        validate_environment_value("service account credentials path", &path)?;
        env.insert("GOOGLE_APPLICATION_CREDENTIALS".to_string(), path);
    }
    Ok(StoredCredential::ApiKey {
        key: None,
        env,
        extra: BTreeMap::new(),
    })
}

pub async fn run_cloudflare_auth_with(
    provider: &str,
    prompter: &dyn AuthPrompter,
) -> Result<StoredCredential, String> {
    let key = prompter
        .prompt_input("Cloudflare API key", None, true)
        .await?;
    validate_environment_value("Cloudflare API key", &key)?;
    let account = prompter
        .prompt_input("Cloudflare account ID", None, false)
        .await?;
    validate_environment_value("Cloudflare account ID", &account)?;
    let mut env = BTreeMap::from([("CLOUDFLARE_ACCOUNT_ID".into(), account)]);
    if provider == "cloudflare-ai-gateway" {
        let gateway = prompter
            .prompt_input("Cloudflare AI Gateway ID", None, false)
            .await?;
        validate_environment_value("Cloudflare AI Gateway ID", &gateway)?;
        env.insert("CLOUDFLARE_GATEWAY_ID".into(), gateway);
    }
    Ok(StoredCredential::ApiKey {
        key: Some(key),
        env,
        extra: BTreeMap::new(),
    })
}

pub fn validate_environment_value(label: &str, value: &str) -> Result<(), String> {
    if value.trim().is_empty() || value.contains(['\r', '\n', '\0']) {
        Err(format!(
            "{label} cannot be empty or contain control characters"
        ))
    } else {
        Ok(())
    }
}

pub fn open_browser(url: &str) -> Result<(), String> {
    pi_core::browser::open_external_http_url(url)
}

pub fn provider_catalog(agent_dir: &Path) -> Result<Vec<String>, String> {
    let mut providers = crate::auth_catalog_builtin_provider_ids();
    let configured =
        crate::ModelsPlugin::load(crate::ModelsPluginOptions::for_agent_dir(agent_dir))
            .map_err(|error| error.to_string())?;
    providers.extend(
        configured
            .provider_ids()
            .into_iter()
            .map(|provider| provider.as_str().to_string()),
    );
    providers.extend(read_credentials(&agent_dir.join("auth.json"))?.into_keys());
    providers.sort();
    providers.dedup();
    Ok(providers)
}

pub fn oauth_supported(provider: &str) -> bool {
    crate::builtin_provider_supports_oauth(provider)
}

pub fn radius_oauth_gateway(agent_dir: &Path, provider: &str) -> Option<(String, String)> {
    let models =
        crate::ModelsPlugin::load(crate::ModelsPluginOptions::for_agent_dir(agent_dir)).ok()?;
    models
        .radius_oauth_providers()
        .into_iter()
        .find(|(id, _, _)| id.as_str() == provider)
        .map(|(_, name, base_url)| (name, crate::radius::gateway_from_base_url(&base_url)))
}

pub fn oauth_supported_in(agent_dir: &Path, provider: &str) -> bool {
    oauth_supported(provider) || radius_oauth_gateway(agent_dir, provider).is_some()
}

pub fn validate_provider_id(provider: &str) -> Result<(), String> {
    if provider.is_empty()
        || provider.len() > 128
        || !provider
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
    {
        return Err(format!("invalid provider ID {provider:?}"));
    }
    Ok(())
}

async fn run_radius_oauth(
    agent_dir: &Path,
    provider: &str,
    prompter: &dyn AuthPrompter,
) -> Result<StoredCredential, String> {
    let (display_name, gateway) = radius_oauth_gateway(agent_dir, provider)
        .unwrap_or_else(|| ("Radius".to_string(), crate::radius::radius_gateway_url()));
    let use_browser = if prompter.is_interactive() {
        prompter
            .prompt_select(
                &format!("Sign in to {display_name}"),
                &[
                    "Sign in with browser (recommended)",
                    "Sign in with device code (when signing in from another device)",
                ],
            )
            .await?
            == 0
    } else {
        false
    };

    let transport = crate::host::settings::configured_transport_for_agent_dir(agent_dir)?;
    let value = if use_browser {
        run_radius_browser_oauth(&display_name, &gateway, transport.as_ref(), prompter).await?
    } else {
        run_radius_device_oauth(&display_name, &gateway, transport.as_ref(), prompter).await?
    };

    let mut extra = BTreeMap::from([
        ("oauthProvider".into(), serde_json::json!("radius")),
        ("gatewayUrl".into(), serde_json::json!(gateway)),
    ]);
    if let Some(scope) = value.scope {
        extra.insert("scope".into(), serde_json::json!(scope));
    }
    Ok(StoredCredential::Oauth {
        access: value.access,
        refresh: value.refresh,
        expires: value.expires as f64,
        extra,
    })
}

async fn run_radius_device_oauth(
    display_name: &str,
    gateway: &str,
    transport: &dyn pi_provider_core::HttpTransport,
    prompter: &dyn AuthPrompter,
) -> Result<crate::radius::oauth::Credential, String> {
    let (_abort, signal) = pi_core::AbortHandle::new();
    let device = crate::radius::oauth::start_device_authorization_with_transport(
        gateway,
        transport,
        signal.clone(),
    )
    .await?;
    prompter
        .show_device_code(&device.verification_uri, &device.user_code)
        .await;
    prompter
        .show_info(&format!(
            "Waiting for {display_name} device authorization..."
        ))
        .await;
    crate::radius::oauth::poll_device_authorization_with_transport(&device, transport, signal).await
}

async fn run_radius_browser_oauth(
    display_name: &str,
    gateway: &str,
    transport: &dyn pi_provider_core::HttpTransport,
    prompter: &dyn AuthPrompter,
) -> Result<crate::radius::oauth::Credential, String> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let (_abort, signal) = pi_core::AbortHandle::new();
    let authorization_endpoint =
        crate::radius::oauth::discover_authorization_endpoint_with_transport(
            gateway,
            transport,
            signal.clone(),
        )
        .await?;
    let verifier = format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    );
    let challenge = crate::pkce_s256_challenge(&verifier);
    let state = uuid::Uuid::new_v4().to_string();
    let listener = tokio::net::TcpListener::bind((
        crate::radius::RADIUS_CALLBACK_HOST,
        crate::radius::RADIUS_CALLBACK_PORT,
    ))
    .await
    .map_err(|error| {
        format!(
            "failed to bind Radius OAuth callback listener on {}:{}: {error} (try device-code sign-in instead)",
            crate::radius::RADIUS_CALLBACK_HOST,
            crate::radius::RADIUS_CALLBACK_PORT
        )
    })?;
    let authorize_url = crate::radius::oauth::build_authorization_url(
        &authorization_endpoint,
        crate::radius::RADIUS_REDIRECT_URI,
        &challenge,
        &state,
    )?;
    prompter
        .show_auth_url(
            &authorize_url,
            Some(&format!(
                "Listening on {} — open this URL to sign in to {display_name}:",
                crate::radius::RADIUS_REDIRECT_URI
            )),
        )
        .await;

    tokio::time::timeout(std::time::Duration::from_secs(300), async {
        loop {
            let (mut socket, _) = listener
                .accept()
                .await
                .map_err(|error| format!("OAuth callback accept failed: {error}"))?;
            let mut buffer = [0u8; 8192];
            let count = socket
                .read(&mut buffer)
                .await
                .map_err(|error| format!("OAuth callback read failed: {error}"))?;
            if count == 0 {
                continue;
            }
            let request = String::from_utf8_lossy(&buffer[..count]);
            let Some(request_line) = request.lines().next() else {
                continue;
            };
            let mut parts = request_line.split_whitespace();
            let method = parts.next().unwrap_or("");
            let target = parts.next().unwrap_or("/");
            if method != "GET" {
                let _ = write_callback_html(
                    &mut socket,
                    "405 Method Not Allowed",
                    "Method not allowed.",
                )
                .await;
                continue;
            }
            let Ok(parsed) = url::Url::parse(&format!("http://localhost{target}")) else {
                let _ =
                    write_callback_html(&mut socket, "400 Bad Request", "Invalid callback URL.")
                        .await;
                continue;
            };
            if parsed.path() != crate::radius::RADIUS_CALLBACK_PATH {
                let _ = socket
                    .write_all(
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .await;
                continue;
            }
            let params: BTreeMap<String, String> = parsed.query_pairs().into_owned().collect();
            if let Some(error) = params.get("error") {
                let description = params
                    .get("error_description")
                    .map(String::as_str)
                    .unwrap_or(error.as_str());
                let _ = write_callback_html(
                    &mut socket,
                    "400 Bad Request",
                    "Authentication failed. You can close this window.",
                )
                .await;
                return Err(format!("Radius OAuth authorization failed: {description}"));
            }
            if params.get("state").map(String::as_str) != Some(state.as_str()) {
                let _ = write_callback_html(
                    &mut socket,
                    "400 Bad Request",
                    "Invalid OAuth state. You can close this window.",
                )
                .await;
                return Err("Radius OAuth callback state mismatch".to_string());
            }
            let Some(code) = params.get("code").filter(|code| !code.is_empty()) else {
                let _ = write_callback_html(
                    &mut socket,
                    "400 Bad Request",
                    "Missing authorization code. You can close this window.",
                )
                .await;
                return Err("Radius OAuth callback missing authorization code".to_string());
            };
            match crate::radius::oauth::exchange_authorization_code_with_transport(
                gateway,
                crate::radius::RADIUS_REDIRECT_URI,
                code,
                &verifier,
                transport,
                signal,
            )
            .await
            {
                Ok(credential) => {
                    let _ = write_callback_html(
                        &mut socket,
                        "200 OK",
                        "Authentication complete. You can close this window and return to pi.",
                    )
                    .await;
                    return Ok(credential);
                }
                Err(error) => {
                    let _ = write_callback_html(
                        &mut socket,
                        "500 Internal Server Error",
                        "Token exchange failed. You can close this window.",
                    )
                    .await;
                    return Err(error);
                }
            }
        }
    })
    .await
    .map_err(|_| "Radius OAuth callback timed out.".to_string())?
}

async fn write_callback_html(
    socket: &mut tokio::net::TcpStream,
    status: &str,
    message: &str,
) -> std::io::Result<()> {
    use tokio::io::AsyncWriteExt;
    let body = format!(
        "<!doctype html><html><head><meta charset=\"utf-8\"><title>Pi OAuth</title></head><body><p>{message}</p></body></html>"
    );
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    socket.write_all(response.as_bytes()).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::read_stored_credential;

    #[test]
    fn provider_catalog_includes_jsonc_custom_providers() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(
            directory.path().join("models.json"),
            r#"{
              // Third-party providers use API-key auth by default.
              "providers": {
                "acme-gateway": {
                  "api": "openai-completions",
                  "baseUrl": "https://gateway.example/v1",
                  "models": [{"id":"model"}]
                }
              }
            }"#,
        )
        .unwrap();
        assert!(
            provider_catalog(directory.path())
                .unwrap()
                .contains(&"acme-gateway".to_string())
        );
        assert!(!oauth_supported("acme-gateway"));
    }

    #[test]
    fn login_catalog_includes_all_builtin_provider_auth_surfaces() {
        let directory = tempfile::tempdir().unwrap();

        let catalog = login_provider_catalog(directory.path()).unwrap();
        for provider in [
            "amazon-bedrock",
            "azure-openai-responses",
            "github-copilot",
            "google",
            "google-vertex",
            "mistral",
            "openrouter",
        ] {
            assert!(
                catalog.iter().any(|candidate| candidate.id == provider),
                "missing {provider}"
            );
        }

        let google = catalog
            .iter()
            .find(|provider| provider.id == "google")
            .unwrap();
        assert!(!google.supports_oauth);
        assert_eq!(google.stored_kind, None);
        assert!(
            catalog
                .iter()
                .find(|provider| provider.id == "openrouter")
                .unwrap()
                .supports_oauth
        );
    }

    #[test]
    fn tui_auth_catalogs_distinguish_login_options_from_stored_credentials() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(
            directory.path().join("auth.json"),
            r#"{
              "anthropic": {"type":"oauth","access":"token","refresh":"refresh","expires":123},
              "private-gateway": {"type":"api_key","key":"secret"}
            }"#,
        )
        .unwrap();

        let login = login_provider_catalog(directory.path()).unwrap();
        assert!(login.iter().any(|provider| {
            provider.id == "anthropic"
                && provider.supports_oauth
                && provider.stored_kind == Some("oauth")
        }));
        assert!(login.iter().any(|provider| {
            provider.id == "openai-compatible" && provider.stored_kind.is_none()
        }));

        let logout = logout_provider_catalog(directory.path()).unwrap();
        assert_eq!(logout.len(), 2);
        assert!(logout.iter().any(|provider| {
            provider.id == "private-gateway" && provider.stored_kind == Some("api_key")
        }));
    }

    #[test]
    fn reads_pi_api_key_and_oauth_shapes() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(
            directory.path().join("auth.json"),
            r#"{
              "anthropic": {"type":"oauth","access":"token","refresh":"refresh","expires":123},
              "xai": {"type":"api_key","key":"xai-key","env":{"region":"test"}},
              "github-copilot": {"type":"oauth","access":"copilot","refresh":"github","expires":123,"availableModelIds":["gpt-4.1"]}
            }"#,
        )
        .unwrap();

        let anthropic = read_stored_credential(directory.path(), "anthropic")
            .unwrap()
            .unwrap();
        assert!(anthropic.is_oauth());
        assert_eq!(anthropic.secret(), Some("token"));
        let xai = read_stored_credential(directory.path(), "xai")
            .unwrap()
            .unwrap();
        assert!(!xai.is_oauth());
        assert_eq!(xai.secret(), Some("xai-key"));
        let copilot = read_stored_credential(directory.path(), "github-copilot")
            .unwrap()
            .unwrap();
        assert_eq!(
            copilot.extra_strings("availableModelIds"),
            Some(vec!["gpt-4.1".to_string()])
        );
    }
}
