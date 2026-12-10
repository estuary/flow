use anyhow::Context;
use std::path::PathBuf;

use flow_client_next::{
    DEFAULT_AGENT_URL, DEFAULT_CONFIG_ENCRYPTION_URL, DEFAULT_DASHBOARD_URL,
    DEFAULT_PG_PUBLIC_TOKEN, DEFAULT_PG_URL,
    user_auth::{RefreshToken, UserToken},
};

/// Configuration of `flowctl`.
///
/// We generally keep this minimal and prefer to use built-in default
/// or local value fallbacks, because that means we can update these
/// defaults in future releases of flowctl without breaking local
/// User configuration.
#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct Config {
    /// URL endpoint of the Flow control-plane Agent API.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_url: Option<url::Url>,
    /// URL of the Flow UI, which will be used as a base when flowctl generates links to it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dashboard_url: Option<url::Url>,
    /// ID of the current draft, or None if no draft is configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub draft: Option<models::Id>,
    /// Public (shared) anonymous token of the control-plane API.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pg_public_token: Option<String>,
    /// URL endpoint of the Flow control-plane PostgREST API.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pg_url: Option<url::Url>,
    /// Users's access token for the control-plane API.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_access_token: Option<String>,
    /// User's refresh token for the control-plane API,
    /// used to generate access_token when it's unset or expires.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_refresh_token: Option<RefreshToken>,
    /// URL endpoint for the config encryption service.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_encryption_url: Option<url::Url>,

    // The sealed form of `user_access_token`, if the profile was loaded sealed.
    #[serde(skip)]
    sealed_access_token: Option<SealedAccessToken>,
}

/// A profile may be a sops document which seals its access token as
/// `user_access_token_sops`, using `mac_only_encrypted` so that its plain
/// fields may change. flowctl unseals it on load, and never encrypts. While the
/// access token is unchanged, flowctl writes back its sealed value and `sops`
/// stanza exactly as loaded, so the plain token is never written to disk.
#[derive(Debug)]
struct SealedAccessToken {
    // Unsealed value of the access token.
    access_token: String,
    // Sealed value of `user_access_token_sops`.
    sealed: serde_json::Value,
    // The profile's `sops` stanza.
    sops: serde_json::Value,
}

impl Config {
    pub fn selected_draft(&self) -> anyhow::Result<models::Id> {
        self.draft
            .ok_or(anyhow::anyhow!("No draft is currently selected"))
    }

    pub fn get_agent_url(&self) -> &url::Url {
        self.agent_url.as_ref().unwrap_or(&DEFAULT_AGENT_URL)
    }

    pub fn get_dashboard_url(&self) -> &url::Url {
        self.dashboard_url
            .as_ref()
            .unwrap_or(&DEFAULT_DASHBOARD_URL)
    }

    pub fn get_pg_public_token(&self) -> &str {
        self.pg_public_token
            .as_deref()
            .unwrap_or(DEFAULT_PG_PUBLIC_TOKEN)
    }

    pub fn get_pg_url(&self) -> &url::Url {
        self.pg_url.as_ref().unwrap_or(&DEFAULT_PG_URL)
    }

    pub fn get_config_encryption_url(&self) -> &url::Url {
        self.config_encryption_url
            .as_ref()
            .unwrap_or(&DEFAULT_CONFIG_ENCRYPTION_URL)
    }

    /// Loads the config corresponding to the given named `profile`.
    /// This loads from:
    /// - $HOME/.config/flowctl/${profile}.json on linux
    /// - $HOME/Library/Application Support/flowctl/${profile}.json on macos
    ///
    /// A sealed profile is unsealed by running `sops`, which finds its age key
    /// in the default location (see `SealedAccessToken`).
    pub async fn load(profile: &str) -> anyhow::Result<Config> {
        let config_file = Config::file_path(profile)?;
        let config = match std::fs::read(&config_file) {
            Ok(v) => {
                let cfg = Config::parse(v).await.with_context(|| {
                    format!(
                        "failed to parse flowctl config at {}",
                        config_file.to_string_lossy(),
                    )
                })?;
                tracing::debug!(path = %config_file.display(), "loaded and used config");
                cfg
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                // We don't use warn here, because it's likely that every new user
                // would see that the very first time they run the CLI. But in other
                // scenarios, this is likely to be very useful information.
                tracing::info!(path = %config_file.display(), profile = %profile,
                    "no config file found at path, using default");
                Config::default()
            }
            Err(err) => {
                return Err(err).context("failed to read config");
            }
        };

        Ok(config)
    }

    async fn parse(content: Vec<u8>) -> anyhow::Result<Config> {
        let doc: serde_json::Map<String, serde_json::Value> = serde_json::from_slice(&content)?;

        let Some(sops) = doc.get("sops") else {
            return Ok(serde_json::from_value(serde_json::Value::Object(doc))?);
        };
        let sealed = doc.get(SEALED_ACCESS_TOKEN).cloned();

        let unsealed =
            unseal::decrypt_sops(&models::RawValue::from_string(String::from_utf8(content)?)?)
                .await
                .context("failed to unseal profile")?;
        let mut config: Config = serde_json::from_str(unsealed.get())?;

        if let (Some(sealed), Some(access_token)) = (sealed, &config.user_access_token) {
            config.sealed_access_token = Some(SealedAccessToken {
                access_token: access_token.clone(),
                sealed,
                sops: sops.clone(),
            });
        }
        Ok(config)
    }

    /// Serialize the config, sealing its access token if it's unchanged since
    /// it was loaded sealed.
    fn serialize(&self) -> anyhow::Result<Vec<u8>> {
        let serde_json::Value::Object(mut doc) = serde_json::to_value(self)? else {
            unreachable!("Config serializes as an object");
        };
        if let Some(SealedAccessToken {
            access_token,
            sealed,
            sops,
        }) = &self.sealed_access_token
            && self.user_access_token.as_ref() == Some(access_token)
        {
            doc.remove("user_access_token");
            doc.insert(SEALED_ACCESS_TOKEN.to_string(), sealed.clone());
            doc.insert("sops".to_string(), sops.clone());
        }
        Ok(serde_json::to_vec_pretty(&doc)?)
    }

    /// Parse a `FLOW_AUTH_TOKEN` credential from the environment, if present.
    ///
    /// A value with three dot-delimited segments is a JWT access token, and
    /// anything else is a base64-encoded refresh-token JSON. Returns `None` when
    /// the variable is unset.
    pub fn env_user_token() -> anyhow::Result<Option<UserToken>> {
        let Ok(env_token) = std::env::var(FLOW_AUTH_TOKEN) else {
            return Ok(None);
        };

        if env_token.split('.').count() == 3 {
            tracing::info!("using FLOW_AUTH_TOKEN environment access token");
            Ok(Some(UserToken {
                access_token: Some(env_token),
                refresh_token: None,
            }))
        } else {
            let decoded =
                tokens::jwt::parse_base64(&env_token).context("FLOW_AUTH_TOKEN is not base64")?;
            let refresh_token: RefreshToken =
                serde_json::from_slice(&decoded).context("FLOW_AUTH_TOKEN is invalid JSON")?;

            tracing::info!("using FLOW_AUTH_TOKEN environment refresh token");
            Ok(Some(UserToken {
                access_token: None,
                refresh_token: Some(refresh_token),
            }))
        }
    }

    /// Write the config to the file corresponding to the given named `profile`.
    /// The file path is determined as documented in `load`.
    pub fn write(&self, profile: &str) -> anyhow::Result<()> {
        let ser = self.serialize()?;
        let dir = Config::config_dir()?;
        std::fs::create_dir_all(&dir).context("creating config dir")?;

        // It's important that we persist the config file atomically, so that
        // concurrent invocations of flowctl don't accidentially observe the
        // truncated file before we overwrite it. The `persist` function will
        // use a rename in order to ensure that the operation is atomic. In
        // order for that to work, we must ensure that `temp` and `real` are on
        // the same filesystem, which is why we use the config directory as the
        // temp dir.
        let temp = tempfile::NamedTempFile::new_in(dir)?;
        std::fs::write(&temp, &ser).context("writing config")?;

        let real = Config::file_path(profile)?;
        temp.persist(real).context("persisting config file")?;

        Ok(())
    }

    /// Build a base PostgREST client carrying the public `apikey` header.
    /// The user's bearer access token (if any) is applied per-request by
    /// `flow_client_next::postgrest::exec`, not baked into this client.
    pub fn build_pg(&self) -> postgrest::Postgrest {
        let user_agent = format!("flowctl-{}", env!("CARGO_PKG_VERSION"));
        flow_client_next::postgrest::new_client(self.get_pg_url(), self.get_pg_public_token())
            .insert_header("user-agent", user_agent)
    }

    /// Build a REST client for the control-plane agent API.
    pub fn build_rest(&self) -> flow_client_next::rest::Client {
        let user_agent = format!("flowctl-{}", env!("CARGO_PKG_VERSION"));
        flow_client_next::rest::Client::new(self.get_agent_url(), &user_agent)
    }

    /// Atomically persist just the user token fields to the named profile's
    /// config file, preserving all other on-disk fields. This is the single
    /// writer of token state during a run (startup bootstrap, the rotation
    /// observer, and `auth login`), so refresh-token rotations are durably
    /// captured as they happen rather than only at process exit.
    pub async fn persist_tokens(
        profile: &str,
        tokens: &flow_client_next::user_auth::UserToken,
    ) -> anyhow::Result<()> {
        let mut config = Config::load(profile).await?;
        config.user_access_token = tokens.access_token.clone();
        config.user_refresh_token = tokens.refresh_token.clone();
        config.write(profile)
    }

    fn config_dir() -> anyhow::Result<PathBuf> {
        let path = dirs::config_dir()
            .context("couldn't determine user config directory")?
            .join("flowctl");
        Ok(path)
    }

    fn file_path(profile: &str) -> anyhow::Result<PathBuf> {
        let path = Config::config_dir()?.join(format!("{profile}.json"));
        Ok(path)
    }
}

// Field of a sealed profile which holds its sealed access token. sops strips
// the `_sops` suffix on unsealing.
const SEALED_ACCESS_TOKEN: &str = "user_access_token_sops";

// Environment variable inspected for an auth credential: either a JWT access
// token, or a base64-encoded refresh token JSON.
const FLOW_AUTH_TOKEN: &str = "FLOW_AUTH_TOKEN";

#[cfg(test)]
mod test {
    use super::Config;

    // Private half of the age recipient which sealed `testdata/sealed-profile.json`.
    const TEST_AGE_KEY: &str =
        "AGE-SECRET-KEY-15MFEDTF629Z9MFVZN2QJR3425M4NEFNFDUVJK6DA5C50YMTES9GSDAE005";

    // The token sealed within `testdata/sealed-profile.json`.
    const SEALED_TOKEN: &str = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJhdWQiOiJhdXRoZW50aWNhdGVkIiwiaWF0IjoxNzAwMDAwMDAwLCJleHAiOjE3MDAwMDE4MDAsInN1YiI6IjExMTExMTExLTExMTEtMTExMS0xMTExLTExMTExMTExMTExMSIsInJvbGUiOiJwb3N0Z3Jlc3RfY2FudF91c2VfdGhpc190b2tlbiIsImNhcGFiaWxpdHlfbWFzayI6WyJWaWV3ZXIiXSwicHJlZml4X21hc2siOlsiYWNtZUNvLyJdfQ.Vtm2LjF7fhOXVEyeUiGmxPWdKvnW-FioTpEWD4dqbgw";

    #[tokio::test]
    async fn sealed_profile_round_trip() {
        // SAFETY: nextest runs each test in its own process, so no other
        // thread reads the environment concurrently.
        unsafe { std::env::set_var("SOPS_AGE_KEY", TEST_AGE_KEY) };

        let fixture = include_bytes!("testdata/sealed-profile.json");
        let fixture_doc: serde_json::Value = serde_json::from_slice(fixture).unwrap();

        let mut config = Config::parse(fixture.to_vec()).await.unwrap();
        assert_eq!(config.user_access_token.as_deref(), Some(SEALED_TOKEN));
        assert_eq!(
            config.get_agent_url().as_str(),
            "https://agent.example.test/"
        );

        // An unchanged token is written back sealed, exactly as loaded, while
        // plain fields change.
        config.draft = Some(models::Id::new([1, 2, 3, 4, 5, 6, 7, 8]));
        let written = config.serialize().unwrap();
        let written_doc: serde_json::Value = serde_json::from_slice(&written).unwrap();
        assert_eq!(
            written_doc["user_access_token_sops"],
            fixture_doc["user_access_token_sops"]
        );
        assert_eq!(written_doc["sops"], fixture_doc["sops"]);
        insta::assert_json_snapshot!(written_doc, {
            ".user_access_token_sops" => "[sealed]",
            ".sops" => "[sops]",
        }, @r#"
        {
          "agent_url": "https://agent.example.test/",
          "config_encryption_url": "https://config-encryption.example.test/",
          "dashboard_url": "https://dashboard.example.test/",
          "draft": "0102030405060708",
          "sops": "[sops]",
          "user_access_token_sops": "[sealed]"
        }
        "#);

        // Because only the sealed token is MAC'd, the written profile still
        // unseals.
        let reloaded = Config::parse(written).await.unwrap();
        assert_eq!(reloaded.user_access_token.as_deref(), Some(SEALED_TOKEN));
        assert_eq!(reloaded.draft, config.draft);

        // A changed token is written in plain text.
        config.user_access_token = Some("a.rotated.token".to_string());
        let written: serde_json::Value =
            serde_json::from_slice(&config.serialize().unwrap()).unwrap();
        insta::assert_json_snapshot!(written, @r#"
        {
          "agent_url": "https://agent.example.test/",
          "config_encryption_url": "https://config-encryption.example.test/",
          "dashboard_url": "https://dashboard.example.test/",
          "draft": "0102030405060708",
          "user_access_token": "a.rotated.token"
        }
        "#);
    }

    #[tokio::test]
    async fn plain_profile_round_trip() {
        let fixture = br#"{"draft":"0102030405060708","user_access_token":"a.plain.token"}"#;
        let config = Config::parse(fixture.to_vec()).await.unwrap();
        let written: serde_json::Value =
            serde_json::from_slice(&config.serialize().unwrap()).unwrap();
        insta::assert_json_snapshot!(written, @r#"
        {
          "draft": "0102030405060708",
          "user_access_token": "a.plain.token"
        }
        "#);
    }
}
