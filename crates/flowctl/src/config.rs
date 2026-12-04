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

    // Legacy API stanza, which is being phased out.
    #[serde(default, skip_serializing)]
    api: Option<DeprecatedAPISection>,

    // Endpoints of the environment, which take precedence over the profile's
    // and are never written to it. The control plane passes them to each
    // sandbox command, whose workspace profile then holds only state.
    #[serde(skip)]
    env_agent_url: Option<url::Url>,
    #[serde(skip)]
    env_dashboard_url: Option<url::Url>,
    #[serde(skip)]
    env_config_encryption_url: Option<url::Url>,
}

#[derive(Debug, serde::Deserialize)]
struct DeprecatedAPISection {
    #[allow(dead_code)]
    endpoint: url::Url,
    #[allow(dead_code)]
    public_token: String,
    access_token: String,
    refresh_token: Option<RefreshToken>,
}

impl Config {
    pub fn selected_draft(&self) -> anyhow::Result<models::Id> {
        self.draft
            .ok_or(anyhow::anyhow!("No draft is currently selected"))
    }

    pub fn get_agent_url(&self) -> &url::Url {
        (self.env_agent_url.as_ref())
            .or(self.agent_url.as_ref())
            .unwrap_or(&DEFAULT_AGENT_URL)
    }

    pub fn get_dashboard_url(&self) -> &url::Url {
        (self.env_dashboard_url.as_ref())
            .or(self.dashboard_url.as_ref())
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
        (self.env_config_encryption_url.as_ref())
            .or(self.config_encryption_url.as_ref())
            .unwrap_or(&DEFAULT_CONFIG_ENCRYPTION_URL)
    }

    /// Loads the config corresponding to the given named `profile`, with the
    /// endpoints of FLOW_AGENT_URL, FLOW_DASHBOARD_URL, and
    /// FLOW_CONFIG_ENCRYPTION_URL in place of its own. This loads from:
    /// - $HOME/.config/flowctl/${profile}.json on linux
    /// - $HOME/Library/Application Support/flowctl/${profile}.json on macos
    pub fn load(profile: &str) -> anyhow::Result<Config> {
        let config_file = Config::file_path(profile)?;
        let mut config = match std::fs::read(&config_file) {
            Ok(v) => {
                let cfg = serde_json::from_slice(&v).with_context(|| {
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

        // Migrate legacy portions of the config.
        if let Some(DeprecatedAPISection {
            endpoint: _,
            public_token: _,
            access_token,
            refresh_token,
        }) = config.api.take()
        {
            config.user_access_token = Some(access_token);
            config.user_refresh_token = refresh_token;
        }

        config.env_agent_url = env_url(FLOW_AGENT_URL)?;
        config.env_dashboard_url = env_url(FLOW_DASHBOARD_URL)?;
        config.env_config_encryption_url = env_url(FLOW_CONFIG_ENCRYPTION_URL)?;

        Ok(config)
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
        let ser = serde_json::to_vec_pretty(self)?;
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
    pub fn persist_tokens(
        profile: &str,
        tokens: &flow_client_next::user_auth::UserToken,
    ) -> anyhow::Result<()> {
        let mut config = Config::load(profile)?;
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

/// Parse URL environment variable `name`, if it's set.
fn env_url(name: &str) -> anyhow::Result<Option<url::Url>> {
    let Ok(value) = std::env::var(name) else {
        return Ok(None);
    };
    let url = url::Url::parse(&value).with_context(|| format!("{name} is not a URL"))?;
    Ok(Some(url))
}

// Environment variables naming endpoints, in place of the profile's.
const FLOW_AGENT_URL: &str = "FLOW_AGENT_URL";
const FLOW_DASHBOARD_URL: &str = "FLOW_DASHBOARD_URL";
const FLOW_CONFIG_ENCRYPTION_URL: &str = "FLOW_CONFIG_ENCRYPTION_URL";

// Environment variable inspected for an auth credential: either a JWT access
// token, or a base64-encoded refresh token JSON.
const FLOW_AUTH_TOKEN: &str = "FLOW_AUTH_TOKEN";
