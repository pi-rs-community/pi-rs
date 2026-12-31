//! Remote gateway device pairing, Bearer token persistence, scoped authorization,
//! and short-lived one-time WebSocket tickets (`pi-daemon-kernel`).

use std::collections::HashMap;
use std::fmt::Write as _;
use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::{Arc, Mutex};

use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::inbox::pairing::{draw_unique_six_digit_code, is_six_digit_code, require_non_empty};
use crate::storage::classify_sqlite_error;
use crate::{DaemonError, DaemonStore, MAX_PAIRING_CODE_ATTEMPTS, PAIRING_CODE_TTL_MS};

/// `pairing_codes.channel_id` namespace reserved for remote Pie/client device pairing.
pub const REMOTE_DEVICE_CHANNEL_ID: &str = "remote-device";

/// `daemon_meta` key storing this host's stable UUID (`hostId`).
pub const REMOTE_HOST_ID_META_KEY: &str = "remote_host_id";

/// `daemon_meta` key storing the role bound to the currently active remote pairing code.
pub const REMOTE_PAIRING_ROLE_META_KEY: &str = "remote_pairing_role";

/// `daemon_meta` key storing whether the active remote pairing code opted into `admin:pair`.
const REMOTE_PAIRING_ALLOW_ADMIN_META_KEY: &str = "remote_pairing_allow_admin";

/// Default sliding expiration for paired remote device tokens (30 days).
pub const DEFAULT_REMOTE_DEVICE_TTL_MS: i64 = 30 * 24 * 60 * 60 * 1_000;

/// Minimum interval between `last_used_at_ms` / sliding TTL SQLite writes per token (60 seconds).
const TOKEN_TOUCH_DEBOUNCE_MS: i64 = 60 * 1_000;

/// Default lifetime for short-lived one-time WebSocket upgrade tickets (30 seconds).
pub const DEFAULT_WS_TICKET_TTL_MS: i64 = 30 * 1_000;

/// Hard ceiling on unconsumed in-memory one-time WebSocket upgrade tickets.
pub const MAX_ACTIVE_WS_TICKETS: usize = 1024;

/// Client platform reported during remote device pairing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RemoteDevicePlatform {
    Ios,
    Ipados,
    Macos,
    Cli,
    Other,
}

impl RemoteDevicePlatform {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ios => "ios",
            Self::Ipados => "ipados",
            Self::Macos => "macos",
            Self::Cli => "cli",
            Self::Other => "other",
        }
    }
}

impl FromStr for RemoteDevicePlatform {
    type Err = DaemonError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "ios" => Ok(Self::Ios),
            "ipados" => Ok(Self::Ipados),
            "macos" => Ok(Self::Macos),
            "cli" => Ok(Self::Cli),
            "other" => Ok(Self::Other),
            other => Err(DaemonError::InvalidInput(format!(
                "unsupported remote device platform `{other}`"
            ))),
        }
    }
}

/// High-level authorization role assigned to a paired remote device.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RemoteDeviceRole {
    Owner,
    Approver,
    Observer,
}

impl RemoteDeviceRole {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Owner => "owner",
            Self::Approver => "approver",
            Self::Observer => "observer",
        }
    }

    pub fn default_scopes(self) -> Vec<RemoteScope> {
        match self {
            Self::Observer => vec![
                RemoteScope::HostRead,
                RemoteScope::SessionRead,
                RemoteScope::GitRead,
                RemoteScope::FilesRead,
            ],
            Self::Approver => vec![
                RemoteScope::HostRead,
                RemoteScope::SessionRead,
                RemoteScope::ApprovalDecide,
                RemoteScope::GitRead,
                RemoteScope::FilesRead,
            ],
            Self::Owner => vec![
                RemoteScope::HostRead,
                RemoteScope::SessionRead,
                RemoteScope::SessionWrite,
                RemoteScope::ApprovalDecide,
                RemoteScope::GitRead,
                RemoteScope::GitWrite,
                RemoteScope::FilesRead,
                RemoteScope::FilesWrite,
                RemoteScope::PermissionMode,
            ],
        }
    }
}

impl FromStr for RemoteDeviceRole {
    type Err = DaemonError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "owner" => Ok(Self::Owner),
            "approver" => Ok(Self::Approver),
            "observer" => Ok(Self::Observer),
            other => Err(DaemonError::InvalidInput(format!(
                "unsupported remote device role `{other}` (expected owner, approver, or observer)"
            ))),
        }
    }
}

/// Method-level authorization scope checked on every HTTP endpoint and WS message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum RemoteScope {
    #[serde(rename = "host:read")]
    HostRead,
    #[serde(rename = "session:read")]
    SessionRead,
    #[serde(rename = "session:write")]
    SessionWrite,
    #[serde(rename = "approval:decide")]
    ApprovalDecide,
    #[serde(rename = "git:read")]
    GitRead,
    #[serde(rename = "git:write")]
    GitWrite,
    #[serde(rename = "files:read")]
    FilesRead,
    #[serde(rename = "files:write")]
    FilesWrite,
    #[serde(rename = "permission:mode")]
    PermissionMode,
    #[serde(rename = "admin:pair")]
    AdminPair,
}

/// Persisted metadata for a paired remote device (never contains plaintext tokens or hashes).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteDeviceRecord {
    pub device_id: String,
    pub device_name: String,
    pub platform: RemoteDevicePlatform,
    pub role: RemoteDeviceRole,
    pub scopes: Vec<RemoteScope>,
    pub created_at_ms: i64,
    pub last_used_at_ms: i64,
    pub expires_at_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revoked_at_ms: Option<i64>,
}

/// Newly issued one-time 6-digit remote device pairing code.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IssuedRemotePairingCode {
    pub host_id: String,
    pub code: String,
    pub role: RemoteDeviceRole,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub allow_admin_pair: bool,
    pub issued_at_ms: i64,
    pub expires_at_ms: i64,
}

/// Result returned once on successful remote device pairing redemption.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PairedRemoteDevice {
    pub host_id: String,
    pub device: RemoteDeviceRecord,
    pub device_token: String,
}

/// Short-lived one-time WebSocket upgrade ticket minted from a valid Bearer token.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WsTicketGrant {
    pub ticket: String,
    pub expires_at_ms: i64,
    pub device_id: String,
    pub scopes: Vec<RemoteScope>,
}

/// Verified caller identity attached to authenticated remote HTTP/WS requests.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthenticatedRemoteDevice {
    pub device_id: String,
    pub device_name: String,
    pub platform: RemoteDevicePlatform,
    pub role: RemoteDeviceRole,
    pub scopes: Vec<RemoteScope>,
}

impl AuthenticatedRemoteDevice {
    pub fn has_scope(&self, scope: RemoteScope) -> bool {
        self.scopes.contains(&scope)
    }
}

/// Live bound remote gateway runtime info reported in daemon status and pairing reports.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteGatewayRuntimeInfo {
    pub listen_addr: SocketAddr,
    pub scheme: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cert_spki_fingerprint: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub routes: Vec<String>,
}

/// Report returned by `daemon/pair` (`remote: true`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemotePairReport {
    pub host_id: String,
    pub code: String,
    pub role: RemoteDeviceRole,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub allow_admin_pair: bool,
    pub issued_at_ms: i64,
    pub expires_at_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_gateway: Option<RemoteGatewayRuntimeInfo>,
    pub pairing_uri: String,
}

#[derive(Debug, Clone)]
struct StoredWsTicket {
    auth: AuthenticatedRemoteDevice,
    expires_at_ms: i64,
}

/// Manages remote device pairing, persistent device tokens, and in-memory one-time WS tickets.
#[derive(Debug, Clone)]
pub struct RemoteAuthService {
    store: DaemonStore,
    ws_tickets: Arc<Mutex<HashMap<String, StoredWsTicket>>>,
    device_ttl_ms: i64,
    ws_ticket_ttl_ms: i64,
}

impl RemoteAuthService {
    pub fn new(store: DaemonStore) -> Self {
        Self {
            store,
            ws_tickets: Arc::new(Mutex::new(HashMap::new())),
            device_ttl_ms: DEFAULT_REMOTE_DEVICE_TTL_MS,
            ws_ticket_ttl_ms: DEFAULT_WS_TICKET_TTL_MS,
        }
    }

    pub fn with_ttls(mut self, device_ttl_ms: i64, ws_ticket_ttl_ms: i64) -> Self {
        self.device_ttl_ms = device_ttl_ms.max(1_000);
        self.ws_ticket_ttl_ms = ws_ticket_ttl_ms.max(1_000);
        self
    }

    pub fn store(&self) -> &DaemonStore {
        &self.store
    }

    /// Test-only helper to delete or overwrite raw `daemon_meta` rows for fail-closed verification.
    #[doc(hidden)]
    pub fn set_raw_meta_for_test(
        &self,
        key: &str,
        value_json: Option<&str>,
    ) -> Result<(), DaemonError> {
        self.store.with_immediate_tx(|tx| {
            match value_json {
                Some(val) => {
                    tx.execute(
                        "INSERT INTO daemon_meta (key, value_json, updated_at_ms)
                         VALUES (?1, ?2, 0)
                         ON CONFLICT(key) DO UPDATE SET value_json = excluded.value_json",
                        params![key, val],
                    )
                    .map_err(classify_sqlite_error)?;
                }
                None => {
                    tx.execute("DELETE FROM daemon_meta WHERE key = ?1", params![key])
                        .map_err(classify_sqlite_error)?;
                }
            }
            Ok(())
        })
    }

    /// Returns the durable host UUID, creating and persisting one on first call.
    pub fn ensure_host_id(&self, now_ms: i64) -> Result<String, DaemonError> {
        self.store.with_immediate_tx(|tx| {
            let existing: Option<String> = tx
                .query_row(
                    "SELECT value_json FROM daemon_meta WHERE key = ?1",
                    params![REMOTE_HOST_ID_META_KEY],
                    |row| row.get(0),
                )
                .optional()
                .map_err(classify_sqlite_error)?;
            if let Some(raw) = existing {
                let parsed: String = serde_json::from_str(&raw).map_err(|error| {
                    DaemonError::FatalStorage(format!(
                        "corrupt remote_host_id JSON in daemon_meta: {error}"
                    ))
                })?;
                if !parsed.trim().is_empty() {
                    return Ok(parsed);
                }
            }

            let host_id = Uuid::new_v4().to_string();
            let encoded = serde_json::to_string(&host_id).map_err(|error| {
                DaemonError::FatalStorage(format!("failed serializing remote_host_id: {error}"))
            })?;
            tx.execute(
                "INSERT INTO daemon_meta (key, value_json, updated_at_ms)
                 VALUES (?1, ?2, ?3)
                 ON CONFLICT(key) DO UPDATE SET
                     value_json = excluded.value_json,
                     updated_at_ms = excluded.updated_at_ms",
                params![REMOTE_HOST_ID_META_KEY, encoded, now_ms],
            )
            .map_err(classify_sqlite_error)?;
            Ok(host_id)
        })
    }

    /// Issues a fresh 6-digit remote device pairing code valid for 10 minutes, invalidating
    /// any previous unredeemed remote pairing code.
    pub fn issue_pairing_code(
        &self,
        role: RemoteDeviceRole,
        now_ms: i64,
    ) -> Result<IssuedRemotePairingCode, DaemonError> {
        self.issue_pairing_code_with_options(role, false, now_ms)
    }

    /// Issues a fresh 6-digit remote device pairing code with optional `admin:pair` scope opt-in.
    pub fn issue_pairing_code_with_options(
        &self,
        role: RemoteDeviceRole,
        allow_admin_pair: bool,
        now_ms: i64,
    ) -> Result<IssuedRemotePairingCode, DaemonError> {
        if allow_admin_pair && role != RemoteDeviceRole::Owner {
            return Err(DaemonError::InvalidInput(
                "`allow_admin_pair` (`admin:pair` scope) can only be granted to the `owner` role"
                    .to_owned(),
            ));
        }
        let host_id = self.ensure_host_id(now_ms)?;
        let expires_at_ms = now_ms.saturating_add(PAIRING_CODE_TTL_MS);
        let role_json = serde_json::to_string(&role).map_err(|error| {
            DaemonError::FatalStorage(format!("failed serializing pairing role: {error}"))
        })?;
        let allow_admin_json = serde_json::to_string(&allow_admin_pair).map_err(|error| {
            DaemonError::FatalStorage(format!(
                "failed serializing pairing allow_admin_pair flag: {error}"
            ))
        })?;

        let code = self.store.with_immediate_tx(|tx| {
            tx.execute(
                "DELETE FROM pairing_codes
                 WHERE redeemed_at_ms IS NULL AND (channel_id = ?1 OR expires_at_ms <= ?2)",
                params![REMOTE_DEVICE_CHANNEL_ID, now_ms],
            )
            .map_err(classify_sqlite_error)?;

            let code = draw_unique_six_digit_code(tx, REMOTE_DEVICE_CHANNEL_ID)?;
            tx.execute(
                "INSERT OR REPLACE INTO pairing_codes (
                    channel_id, code, issued_at_ms, expires_at_ms, failed_attempts, redeemed_at_ms, redeemed_by
                 ) VALUES (?1, ?2, ?3, ?4, 0, NULL, NULL)",
                params![REMOTE_DEVICE_CHANNEL_ID, code, now_ms, expires_at_ms],
            )
            .map_err(classify_sqlite_error)?;
            tx.execute(
                "INSERT INTO daemon_meta (key, value_json, updated_at_ms)
                 VALUES (?1, ?2, ?3)
                 ON CONFLICT(key) DO UPDATE SET
                     value_json = excluded.value_json,
                     updated_at_ms = excluded.updated_at_ms",
                params![REMOTE_PAIRING_ROLE_META_KEY, role_json, now_ms],
            )
            .map_err(classify_sqlite_error)?;
            tx.execute(
                "INSERT INTO daemon_meta (key, value_json, updated_at_ms)
                 VALUES (?1, ?2, ?3)
                 ON CONFLICT(key) DO UPDATE SET
                     value_json = excluded.value_json,
                     updated_at_ms = excluded.updated_at_ms",
                params![REMOTE_PAIRING_ALLOW_ADMIN_META_KEY, allow_admin_json, now_ms],
            )
            .map_err(classify_sqlite_error)?;
            Ok(code)
        })?;

        Ok(IssuedRemotePairingCode {
            host_id,
            code,
            role,
            allow_admin_pair,
            issued_at_ms: now_ms,
            expires_at_ms,
        })
    }

    /// Redeems an active 6-digit remote pairing code and mints a persistent device token.
    ///
    /// Invalid attempts increment `failed_attempts` and lock out the active code after
    /// [`MAX_PAIRING_CODE_ATTEMPTS`] failures.
    pub fn redeem_pairing_code(
        &self,
        code: &str,
        device_name: &str,
        platform: RemoteDevicePlatform,
        now_ms: i64,
    ) -> Result<Option<PairedRemoteDevice>, DaemonError> {
        let device_name = require_non_empty(device_name, "device_name")?.to_owned();
        if device_name.chars().count() > 120 {
            return Err(DaemonError::InvalidInput(
                "device_name must be at most 120 characters".to_owned(),
            ));
        }

        let trimmed_code = code.trim();
        let host_id = self.ensure_host_id(now_ms)?;
        let device_id = format!("dev_{}", Uuid::now_v7());
        let device_token = generate_secret_token("pir");
        let token_hash = sha256_hex(device_token.as_bytes());
        let expires_at_ms = now_ms.saturating_add(self.device_ttl_ms);

        self.store.with_immediate_tx(|tx| {
            let valid_format = is_six_digit_code(trimmed_code);
            let updated = if valid_format {
                tx.execute(
                    "UPDATE pairing_codes
                     SET redeemed_at_ms = ?1,
                         redeemed_by = ?2
                     WHERE channel_id = ?3
                       AND code = ?4
                       AND redeemed_at_ms IS NULL
                       AND expires_at_ms > ?1
                       AND failed_attempts < ?5",
                    params![
                        now_ms,
                        device_id,
                        REMOTE_DEVICE_CHANNEL_ID,
                        trimmed_code,
                        MAX_PAIRING_CODE_ATTEMPTS
                    ],
                )
                .map_err(classify_sqlite_error)?
            } else {
                0
            };

            if updated == 0 {
                tx.execute(
                    "UPDATE pairing_codes
                     SET failed_attempts = failed_attempts + 1
                     WHERE channel_id = ?1
                       AND redeemed_at_ms IS NULL
                       AND expires_at_ms > ?2",
                    params![REMOTE_DEVICE_CHANNEL_ID, now_ms],
                )
                .map_err(classify_sqlite_error)?;
                let deleted = tx
                    .execute(
                        "DELETE FROM pairing_codes
                         WHERE channel_id = ?1
                           AND redeemed_at_ms IS NULL
                           AND failed_attempts >= ?2",
                        params![REMOTE_DEVICE_CHANNEL_ID, MAX_PAIRING_CODE_ATTEMPTS],
                    )
                    .map_err(classify_sqlite_error)?;
                if deleted > 0 {
                    tx.execute(
                        "DELETE FROM daemon_meta WHERE key IN (?1, ?2)",
                        params![
                            REMOTE_PAIRING_ROLE_META_KEY,
                            REMOTE_PAIRING_ALLOW_ADMIN_META_KEY
                        ],
                    )
                    .map_err(classify_sqlite_error)?;
                }
                return Ok(None);
            }

            let role_raw: String = tx
                .query_row(
                    "SELECT value_json FROM daemon_meta WHERE key = ?1",
                    params![REMOTE_PAIRING_ROLE_META_KEY],
                    |row| row.get(0),
                )
                .optional()
                .map_err(classify_sqlite_error)?
                .ok_or_else(|| {
                    DaemonError::FatalStorage(
                        "missing `remote_pairing_role` in daemon_meta for active pairing code"
                            .to_owned(),
                    )
                })?;
            let role = serde_json::from_str::<RemoteDeviceRole>(&role_raw).map_err(|error| {
                DaemonError::FatalStorage(format!(
                    "corrupt `remote_pairing_role` JSON in daemon_meta: {error}"
                ))
            })?;

            let allow_admin_raw: Option<String> = tx
                .query_row(
                    "SELECT value_json FROM daemon_meta WHERE key = ?1",
                    params![REMOTE_PAIRING_ALLOW_ADMIN_META_KEY],
                    |row| row.get(0),
                )
                .optional()
                .map_err(classify_sqlite_error)?;
            let allow_admin_pair = match allow_admin_raw {
                Some(raw) => serde_json::from_str::<bool>(&raw).map_err(|error| {
                    DaemonError::FatalStorage(format!(
                        "corrupt `remote_pairing_allow_admin` JSON in daemon_meta: {error}"
                    ))
                })?,
                None => false,
            };

            tx.execute(
                "DELETE FROM daemon_meta WHERE key IN (?1, ?2)",
                params![
                    REMOTE_PAIRING_ROLE_META_KEY,
                    REMOTE_PAIRING_ALLOW_ADMIN_META_KEY
                ],
            )
            .map_err(classify_sqlite_error)?;

            let mut scopes = role.default_scopes();
            if allow_admin_pair && !scopes.contains(&RemoteScope::AdminPair) {
                scopes.push(RemoteScope::AdminPair);
            }
            let scopes_json = serde_json::to_string(&scopes).map_err(|error| {
                DaemonError::FatalStorage(format!("failed serializing device scopes: {error}"))
            })?;

            tx.execute(
                "INSERT INTO remote_devices (
                    device_id, device_name, platform, role, scopes_json, token_hash,
                    created_at_ms, last_used_at_ms, expires_at_ms, revoked_at_ms
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?7, ?8, NULL)",
                params![
                    device_id,
                    device_name,
                    platform.as_str(),
                    role.as_str(),
                    scopes_json,
                    token_hash,
                    now_ms,
                    expires_at_ms
                ],
            )
            .map_err(classify_sqlite_error)?;

            Ok(Some(PairedRemoteDevice {
                host_id,
                device: RemoteDeviceRecord {
                    device_id,
                    device_name,
                    platform,
                    role,
                    scopes,
                    created_at_ms: now_ms,
                    last_used_at_ms: now_ms,
                    expires_at_ms,
                    revoked_at_ms: None,
                },
                device_token,
            }))
        })
    }

    /// Validates a Bearer device token and slides its expiration window forward when active.
    pub fn authenticate_bearer(
        &self,
        token: &str,
        now_ms: i64,
    ) -> Result<Option<AuthenticatedRemoteDevice>, DaemonError> {
        let trimmed = token.trim();
        if trimmed.is_empty() {
            return Ok(None);
        }
        let token_hash = sha256_hex(trimmed.as_bytes());
        let row_opt = self.store.with_conn(|conn| {
            conn.query_row(
                "SELECT device_id, device_name, platform, role, scopes_json, last_used_at_ms, expires_at_ms, revoked_at_ms
                 FROM remote_devices
                 WHERE token_hash = ?1",
                params![token_hash],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, String>(4)?,
                        row.get::<_, i64>(5)?,
                        row.get::<_, i64>(6)?,
                        row.get::<_, Option<i64>>(7)?,
                    ))
                },
            )
            .optional()
            .map_err(classify_sqlite_error)
        })?;

        let Some((
            device_id,
            device_name,
            platform_raw,
            role_raw,
            scopes_json,
            last_used_at_ms,
            expires_at_ms,
            revoked_at_ms,
        )) = row_opt
        else {
            return Ok(None);
        };

        if revoked_at_ms.is_some() || expires_at_ms <= now_ms {
            return Ok(None);
        }

        let platform = RemoteDevicePlatform::from_str(&platform_raw)?;
        let role = RemoteDeviceRole::from_str(&role_raw)?;
        let scopes: Vec<RemoteScope> = serde_json::from_str(&scopes_json).map_err(|error| {
            DaemonError::FatalStorage(format!(
                "corrupt remote_devices.scopes_json for {device_id}: {error}"
            ))
        })?;

        if now_ms.saturating_sub(last_used_at_ms) >= TOKEN_TOUCH_DEBOUNCE_MS {
            let next_expires_at_ms = now_ms.saturating_add(self.device_ttl_ms);
            let _ = self.store.with_immediate_tx(|tx| {
                tx.execute(
                    "UPDATE remote_devices
                     SET last_used_at_ms = ?1,
                         expires_at_ms = CASE WHEN expires_at_ms < ?2 THEN ?2 ELSE expires_at_ms END
                     WHERE device_id = ?3 AND revoked_at_ms IS NULL",
                    params![now_ms, next_expires_at_ms, device_id],
                )
                .map_err(classify_sqlite_error)?;
                Ok(())
            });
        }

        Ok(Some(AuthenticatedRemoteDevice {
            device_id,
            device_name,
            platform,
            role,
            scopes,
        }))
    }

    /// Mints a short-lived one-time WebSocket upgrade ticket bound to `auth`, pruning expired
    /// tickets first and enforcing [`MAX_ACTIVE_WS_TICKETS`].
    pub fn mint_ws_ticket(
        &self,
        auth: &AuthenticatedRemoteDevice,
        now_ms: i64,
    ) -> Result<WsTicketGrant, DaemonError> {
        let ticket = generate_secret_token("wst");
        let ticket_hash = sha256_hex(ticket.as_bytes());
        let expires_at_ms = now_ms.saturating_add(self.ws_ticket_ttl_ms);

        let mut map = self
            .ws_tickets
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        map.retain(|_, stored| stored.expires_at_ms > now_ms);
        if map.len() >= MAX_ACTIVE_WS_TICKETS {
            return Err(DaemonError::TransientStorage(format!(
                "active WebSocket ticket limit ({MAX_ACTIVE_WS_TICKETS}) reached"
            )));
        }
        map.insert(
            ticket_hash,
            StoredWsTicket {
                auth: auth.clone(),
                expires_at_ms,
            },
        );

        Ok(WsTicketGrant {
            ticket,
            expires_at_ms,
            device_id: auth.device_id.clone(),
            scopes: auth.scopes.clone(),
        })
    }

    /// Consumes a one-time WebSocket upgrade ticket, verifying both expiry and that
    /// the owning device has not since been revoked in `state.db`.
    pub fn consume_ws_ticket(
        &self,
        ticket: &str,
        now_ms: i64,
    ) -> Result<Option<AuthenticatedRemoteDevice>, DaemonError> {
        let trimmed = ticket.trim();
        if trimmed.is_empty() {
            return Ok(None);
        }
        let ticket_hash = sha256_hex(trimmed.as_bytes());
        let stored = {
            let mut map = self
                .ws_tickets
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            map.retain(|_, entry| entry.expires_at_ms > now_ms);
            map.remove(&ticket_hash)
        };
        let Some(entry) = stored else {
            return Ok(None);
        };
        if entry.expires_at_ms <= now_ms {
            return Ok(None);
        }

        let still_active = self.store.with_conn(|conn| {
            let row: Option<(Option<i64>, i64)> = conn
                .query_row(
                    "SELECT revoked_at_ms, expires_at_ms FROM remote_devices WHERE device_id = ?1",
                    params![entry.auth.device_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()
                .map_err(classify_sqlite_error)?;
            Ok(matches!(row, Some((None, exp)) if exp > now_ms))
        })?;
        if !still_active {
            return Ok(None);
        }

        Ok(Some(entry.auth))
    }

    /// Lists paired remote devices ordered newest first.
    pub fn list_devices(
        &self,
        include_revoked: bool,
    ) -> Result<Vec<RemoteDeviceRecord>, DaemonError> {
        self.store.with_conn(|conn| {
            let sql = if include_revoked {
                "SELECT device_id, device_name, platform, role, scopes_json, created_at_ms, last_used_at_ms, expires_at_ms, revoked_at_ms
                 FROM remote_devices
                 ORDER BY created_at_ms DESC"
            } else {
                "SELECT device_id, device_name, platform, role, scopes_json, created_at_ms, last_used_at_ms, expires_at_ms, revoked_at_ms
                 FROM remote_devices
                 WHERE revoked_at_ms IS NULL
                 ORDER BY created_at_ms DESC"
            };
            let mut stmt = conn.prepare_cached(sql).map_err(classify_sqlite_error)?;
            let mut rows = stmt.query([]).map_err(classify_sqlite_error)?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().map_err(classify_sqlite_error)? {
                let device_id: String = row.get(0).map_err(classify_sqlite_error)?;
                let device_name: String = row.get(1).map_err(classify_sqlite_error)?;
                let platform_raw: String = row.get(2).map_err(classify_sqlite_error)?;
                let role_raw: String = row.get(3).map_err(classify_sqlite_error)?;
                let scopes_json: String = row.get(4).map_err(classify_sqlite_error)?;
                let created_at_ms: i64 = row.get(5).map_err(classify_sqlite_error)?;
                let last_used_at_ms: i64 = row.get(6).map_err(classify_sqlite_error)?;
                let expires_at_ms: i64 = row.get(7).map_err(classify_sqlite_error)?;
                let revoked_at_ms: Option<i64> = row.get(8).map_err(classify_sqlite_error)?;
                let scopes: Vec<RemoteScope> = serde_json::from_str(&scopes_json).map_err(|error| {
                    DaemonError::FatalStorage(format!(
                        "corrupt remote_devices.scopes_json for {device_id}: {error}"
                    ))
                })?;
                out.push(RemoteDeviceRecord {
                    device_id,
                    device_name,
                    platform: RemoteDevicePlatform::from_str(&platform_raw)?,
                    role: RemoteDeviceRole::from_str(&role_raw)?,
                    scopes,
                    created_at_ms,
                    last_used_at_ms,
                    expires_at_ms,
                    revoked_at_ms,
                });
            }
            Ok(out)
        })
    }

    /// Revokes a paired device and purges any unconsumed WebSocket tickets belonging to it.
    pub fn revoke_device(&self, device_id: &str, now_ms: i64) -> Result<bool, DaemonError> {
        let device_id = require_non_empty(device_id, "device_id")?;
        let changed = self.store.with_immediate_tx(|tx| {
            let updated = tx
                .execute(
                    "UPDATE remote_devices
                     SET revoked_at_ms = ?1
                     WHERE device_id = ?2 AND revoked_at_ms IS NULL",
                    params![now_ms, device_id],
                )
                .map_err(classify_sqlite_error)?;
            Ok(updated > 0)
        })?;

        let mut map = self
            .ws_tickets
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        map.retain(|_, stored| stored.auth.device_id != device_id);

        Ok(changed)
    }

    /// Updates the granted [`RemoteScope`] set for an existing active device and invalidates
    /// any unconsumed WebSocket tickets carrying stale scopes for that device.
    pub fn set_device_scopes(
        &self,
        device_id: &str,
        scopes: &[RemoteScope],
    ) -> Result<bool, DaemonError> {
        let device_id = require_non_empty(device_id, "device_id")?;
        let scopes_json = serde_json::to_string(scopes).map_err(|error| {
            DaemonError::FatalStorage(format!("failed serializing device scopes: {error}"))
        })?;
        let changed = self.store.with_immediate_tx(|tx| {
            let updated = tx
                .execute(
                    "UPDATE remote_devices
                     SET scopes_json = ?1
                     WHERE device_id = ?2 AND revoked_at_ms IS NULL",
                    params![scopes_json, device_id],
                )
                .map_err(classify_sqlite_error)?;
            Ok(updated > 0)
        })?;

        let mut map = self
            .ws_tickets
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        map.retain(|_, stored| stored.auth.device_id != device_id);

        Ok(changed)
    }
}

/// Builds a compact `pie-pair://v1` URI suitable for QR encoding and manual copy/paste.
pub fn build_remote_pairing_uri(
    host_id: &str,
    code: &str,
    expires_at_ms: i64,
    gateway: Option<&RemoteGatewayRuntimeInfo>,
) -> String {
    let mut uri = format!(
        "pie-pair://v1?host={}&code={}&exp={expires_at_ms}",
        percent_encode_query_component(host_id),
        percent_encode_query_component(code),
    );
    if let Some(info) = gateway {
        if let Some(ref pin) = info.cert_spki_fingerprint {
            let _ = write!(uri, "&pin={}", percent_encode_query_component(pin));
        }
        for route in &info.routes {
            let _ = write!(uri, "&route={}", percent_encode_query_component(route));
        }
    }
    uri
}

fn generate_secret_token(prefix: &str) -> String {
    // 256 bits of OS CSPRNG entropy via two UUIDv4 draws.
    let first = Uuid::new_v4();
    let second = Uuid::new_v4();
    let mut raw = [0u8; 32];
    raw[..16].copy_from_slice(first.as_bytes());
    raw[16..].copy_from_slice(second.as_bytes());
    format!("{prefix}_{}", bytes_to_hex(&raw))
}

fn sha256_hex(input: &[u8]) -> String {
    let digest = Sha256::digest(input);
    bytes_to_hex(&digest)
}

fn bytes_to_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

fn percent_encode_query_component(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::PrivateDaemonDir;

    fn test_auth() -> (tempfile::TempDir, RemoteAuthService) {
        let sandbox = tempfile::tempdir().expect("tempdir");
        let dir = PrivateDaemonDir::open(&sandbox.path().join("agent")).expect("daemon dir");
        let store = DaemonStore::open(&dir).expect("store");
        (sandbox, RemoteAuthService::new(store))
    }

    #[test]
    fn pair_redeem_authenticate_ticket_and_revoke_lifecycle() {
        let (_sandbox, auth) = test_auth();
        let now = 1_700_000_000_000_i64;

        let issued = auth
            .issue_pairing_code(RemoteDeviceRole::Owner, now)
            .expect("issue pairing code");
        assert_eq!(issued.code.len(), 6);
        assert_eq!(auth.ensure_host_id(now).unwrap(), issued.host_id);

        // Redeem once succeeds and yields a device token.
        let paired = auth
            .redeem_pairing_code(
                &issued.code,
                "iPhone 17 Pro",
                RemoteDevicePlatform::Ios,
                now + 500,
            )
            .expect("redeem")
            .expect("paired device");
        assert_eq!(paired.host_id, issued.host_id);
        assert_eq!(paired.device.role, RemoteDeviceRole::Owner);
        assert!(paired.device_token.starts_with("pir_"));

        // Reusing the same code fails.
        assert!(
            auth.redeem_pairing_code(
                &issued.code,
                "Second Phone",
                RemoteDevicePlatform::Ios,
                now + 600
            )
            .unwrap()
            .is_none()
        );

        // Bearer authentication succeeds and checks scopes.
        let verified = auth
            .authenticate_bearer(&paired.device_token, now + 120_000)
            .expect("auth")
            .expect("verified device");
        assert_eq!(verified.device_id, paired.device.device_id);
        assert!(verified.has_scope(RemoteScope::SessionWrite));
        assert!(verified.has_scope(RemoteScope::ApprovalDecide));

        // WS ticket is strictly one-time.
        let grant = auth.mint_ws_ticket(&verified, now + 120_000).unwrap();
        assert!(grant.ticket.starts_with("wst_"));
        let consumed = auth
            .consume_ws_ticket(&grant.ticket, now + 125_000)
            .expect("consume")
            .expect("valid ticket");
        assert_eq!(consumed.device_id, verified.device_id);
        assert!(
            auth.consume_ws_ticket(&grant.ticket, now + 125_001)
                .unwrap()
                .is_none()
        );

        // Mint another ticket then revoke device -> both bearer and ticket are rejected.
        let second_grant = auth.mint_ws_ticket(&verified, now + 130_000).unwrap();
        assert!(
            auth.revoke_device(&verified.device_id, now + 131_000)
                .unwrap()
        );
        assert!(
            auth.authenticate_bearer(&paired.device_token, now + 132_000)
                .unwrap()
                .is_none()
        );
        assert!(
            auth.consume_ws_ticket(&second_grant.ticket, now + 132_000)
                .unwrap()
                .is_none()
        );

        assert!(auth.list_devices(false).unwrap().is_empty());
        assert_eq!(auth.list_devices(true).unwrap().len(), 1);
    }

    #[test]
    fn brute_force_invalidates_active_remote_pairing_code() {
        let (_sandbox, auth) = test_auth();
        let now = 1_700_000_000_000_i64;

        let issued = auth
            .issue_pairing_code(RemoteDeviceRole::Approver, now)
            .expect("issue");
        let wrong = if issued.code == "000000" {
            "111111"
        } else {
            "000000"
        };
        for i in 0..MAX_PAIRING_CODE_ATTEMPTS {
            assert!(
                auth.redeem_pairing_code(
                    wrong,
                    "Attacker",
                    RemoteDevicePlatform::Other,
                    now + i + 1
                )
                .unwrap()
                .is_none()
            );
        }
        // Even the real code must now be invalidated.
        assert!(
            auth.redeem_pairing_code(
                &issued.code,
                "Real Phone",
                RemoteDevicePlatform::Ios,
                now + 100
            )
            .unwrap()
            .is_none()
        );
    }

    #[test]
    fn expired_ws_ticket_and_expired_device_token_are_rejected() {
        let (_sandbox, auth) = test_auth();
        let auth = auth.with_ttls(5_000, 2_000);
        let now = 1_700_000_000_000_i64;

        let issued = auth
            .issue_pairing_code(RemoteDeviceRole::Observer, now)
            .unwrap();
        let paired = auth
            .redeem_pairing_code(&issued.code, "iPad", RemoteDevicePlatform::Ipados, now)
            .unwrap()
            .unwrap();
        let verified = auth
            .authenticate_bearer(&paired.device_token, now + 500)
            .unwrap()
            .unwrap();
        assert!(!verified.has_scope(RemoteScope::SessionWrite));
        assert!(verified.has_scope(RemoteScope::SessionRead));

        let grant = auth.mint_ws_ticket(&verified, now + 500).unwrap();
        assert!(
            auth.consume_ws_ticket(&grant.ticket, now + 3_000)
                .unwrap()
                .is_none()
        );
        assert!(
            auth.authenticate_bearer(&paired.device_token, now + 6_000)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn ws_ticket_cap_prunes_expired_and_allow_admin_pair_is_opt_in_while_corrupt_meta_fails_closed()
    {
        let (_sandbox, auth) = test_auth();
        let auth = auth.with_ttls(30_000, 2_000);
        let now = 1_700_000_000_000_i64;

        // Default Owner pairing omits AdminPair; opt-in `allow_admin_pair` grants AdminPair.
        let default_code = auth
            .issue_pairing_code(RemoteDeviceRole::Owner, now)
            .unwrap();
        let default_paired = auth
            .redeem_pairing_code(
                &default_code.code,
                "Default Owner",
                RemoteDevicePlatform::Macos,
                now + 10,
            )
            .unwrap()
            .unwrap();
        assert!(
            !default_paired
                .device
                .scopes
                .contains(&RemoteScope::AdminPair)
        );

        let admin_code = auth
            .issue_pairing_code_with_options(RemoteDeviceRole::Owner, true, now + 20)
            .unwrap();
        assert!(admin_code.allow_admin_pair);
        let admin_paired = auth
            .redeem_pairing_code(
                &admin_code.code,
                "Admin Owner",
                RemoteDevicePlatform::Macos,
                now + 30,
            )
            .unwrap()
            .unwrap();
        assert!(admin_paired.device.scopes.contains(&RemoteScope::AdminPair));

        // Corrupt JSON in `remote_pairing_role` fails closed with `DaemonError::FatalStorage`.
        let corrupt_code = auth
            .issue_pairing_code(RemoteDeviceRole::Observer, now + 40)
            .unwrap();
        auth.set_raw_meta_for_test(REMOTE_PAIRING_ROLE_META_KEY, Some("{not-valid-json"))
            .unwrap();
        let corrupt_err = auth
            .redeem_pairing_code(
                &corrupt_code.code,
                "Corrupt Meta Client",
                RemoteDevicePlatform::Ios,
                now + 50,
            )
            .unwrap_err();
        assert!(matches!(corrupt_err, DaemonError::FatalStorage(_)));

        // Cap `ws_tickets` at `MAX_ACTIVE_WS_TICKETS`, pruning expired entries before checking capacity.
        let verified = auth
            .authenticate_bearer(&default_paired.device_token, now + 100)
            .unwrap()
            .unwrap();
        for _ in 0..MAX_ACTIVE_WS_TICKETS {
            auth.mint_ws_ticket(&verified, now + 100).unwrap();
        }
        assert!(auth.mint_ws_ticket(&verified, now + 100).is_err());

        // Advance past the 2_000ms ticket TTL -> expired tickets are pruned before checking capacity.
        assert!(auth.mint_ws_ticket(&verified, now + 3_000).is_ok());
    }

    #[test]
    fn issue_pairing_code_with_options_rejects_allow_admin_pair_for_non_owner_roles() {
        let (_sandbox, auth) = test_auth();
        let now = 1_700_000_000_000_i64;
        for role in [RemoteDeviceRole::Observer, RemoteDeviceRole::Approver] {
            let err = auth
                .issue_pairing_code_with_options(role, true, now)
                .expect_err("non-owner role must not be issued allow_admin_pair");
            assert!(
                matches!(err, DaemonError::InvalidInput(_)),
                "expected InvalidInput for role {role:?}, got {err:?}"
            );
        }
    }
}
