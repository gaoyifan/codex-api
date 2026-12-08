use std::{
    collections::{BTreeMap, HashSet},
    net::SocketAddr,
    path::{Path, PathBuf},
};

use anyhow::{Context, anyhow, bail};
use rust_decimal::Decimal;
use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Deserializer, de};
use serde_json::Value;
use url::Url;

use crate::store::{EffectiveModel, ModelCandidates, ModelRates, QuotaLimits};

const DEFAULT_UPSTREAM_BASE_URL: &str = "https://chatgpt.com/backend-api/codex";
const DEFAULT_OAUTH_TOKEN_URL: &str = "https://auth.openai.com/oauth/token";
const DEFAULT_HARD_LIMIT_USD: &str = "600.00";
const DEFAULT_STATE_FILE_MODE: u32 = 0o600;
pub(crate) const REASONING_EFFORTS: [&str; 8] = [
    "none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra",
];

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Config {
    pub(crate) server: ServerConfig,
    pub(crate) state: StateConfig,
    pub(crate) upstream: UpstreamConfig,
    #[serde(default)]
    pub(crate) fallback_model: Option<String>,
    pub(crate) api_keys: Vec<ApiKeyConfig>,
    pub(crate) model_prices: BTreeMap<String, ModelPrice>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ServerConfig {
    pub(crate) listen: SocketAddr,
    #[serde(default)]
    pub(crate) enable_websockets: bool,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StateConfig {
    pub(crate) path: PathBuf,
    #[serde(
        default = "default_state_file_mode",
        deserialize_with = "deserialize_file_mode"
    )]
    pub(crate) file_mode: u32,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct UpstreamConfig {
    #[serde(
        default = "default_upstream_base_url",
        deserialize_with = "deserialize_url"
    )]
    pub(crate) base_url: Url,
    #[serde(
        default = "default_oauth_token_url",
        deserialize_with = "deserialize_url"
    )]
    pub(crate) oauth_token_url: Url,
    #[serde(default)]
    pub(crate) accounts: BTreeMap<String, PathBuf>,
    #[serde(default)]
    pub(crate) supports_websockets: bool,
}

impl UpstreamConfig {
    pub(crate) fn account_auth_file(&self, name: &str) -> anyhow::Result<&Path> {
        self.accounts
            .get(name)
            .map(PathBuf::as_path)
            .ok_or_else(|| anyhow!("unknown Codex account {name:?}"))
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ApiKeyConfig {
    pub(crate) id: String,
    pub(crate) secret: SecretString,
    pub(crate) max_concurrent_requests: usize,
    pub(crate) quota: Option<QuotaLimits>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ApiKeyConfigInput {
    id: String,
    secret: Option<SecretString>,
    secret_file: Option<PathBuf>,
    #[serde(default = "default_max_concurrent_requests")]
    max_concurrent_requests: usize,
    #[serde(default, deserialize_with = "deserialize_optional_decimal")]
    weekly_limit_usd: Option<Decimal>,
    #[serde(default, deserialize_with = "deserialize_optional_decimal")]
    hard_limit_usd: Option<Decimal>,
}

impl<'de> Deserialize<'de> for ApiKeyConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let input = ApiKeyConfigInput::deserialize(deserializer)?;
        let secret = match (input.secret, input.secret_file) {
            (Some(secret), None) => secret,
            (None, Some(path)) => {
                let mut secret = std::fs::read_to_string(&path).map_err(|error| {
                    de::Error::custom(format!(
                        "failed to read API key secret file {}: {error}",
                        path.display()
                    ))
                })?;
                if secret.ends_with("\r\n") {
                    secret.truncate(secret.len() - 2);
                } else if secret.ends_with('\n') {
                    secret.pop();
                }
                SecretString::from(secret)
            }
            (Some(_), Some(_)) | (None, None) => {
                return Err(de::Error::custom(
                    "API key must set exactly one of secret or secret_file",
                ));
            }
        };

        let quota = match (input.weekly_limit_usd, input.hard_limit_usd) {
            (None, Some(_)) => {
                return Err(de::Error::custom(
                    "API key hard_limit_usd requires weekly_limit_usd",
                ));
            }
            (None, None) => None,
            (Some(weekly_limit_usd), hard_limit_usd) => Some(QuotaLimits {
                weekly_limit_usd,
                hard_limit_usd: hard_limit_usd.unwrap_or_else(|| {
                    DEFAULT_HARD_LIMIT_USD
                        .parse()
                        .expect("default hard limit is valid")
                }),
            }),
        };

        Ok(Self {
            id: input.id,
            secret,
            max_concurrent_requests: input.max_concurrent_requests,
            quota,
        })
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ModelPrice {
    #[serde(deserialize_with = "deserialize_decimal")]
    pub(crate) input_usd_per_million: Decimal,
    #[serde(deserialize_with = "deserialize_decimal")]
    pub(crate) cached_input_usd_per_million: Decimal,
    #[serde(deserialize_with = "deserialize_decimal")]
    pub(crate) output_usd_per_million: Decimal,
    #[serde(default)]
    max_reasoning_effort: Option<String>,
}

impl Config {
    pub(crate) fn load(path: &Path) -> anyhow::Result<Self> {
        let contents = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read configuration file {}", path.display()))?;
        let config = toml::from_str::<Self>(&contents).map_err(|mut error| {
            // TOML's normal display includes the offending source line, which can
            // contain an API key. Preserve its field path and message without
            // retaining any configuration contents in the returned error.
            error.set_input(None);
            anyhow!("invalid configuration: {error}")
        })?;
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> anyhow::Result<()> {
        if self.state.path.as_os_str().is_empty() {
            bail!("configuration state.path must not be empty");
        }
        if !self.upstream.accounts.contains_key("default") {
            bail!("configuration requires upstream.accounts.default");
        }
        for (name, auth_file) in &self.upstream.accounts {
            if name.is_empty()
                || !name
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
            {
                bail!("invalid Codex account name {name:?}");
            }
            if auth_file.as_os_str().is_empty() {
                bail!("configuration upstream.accounts.{name} must not be empty");
            }
        }
        validate_http_url("upstream.base_url", &self.upstream.base_url)?;
        validate_http_url("upstream.oauth_token_url", &self.upstream.oauth_token_url)?;

        if self.server.enable_websockets && !self.upstream.supports_websockets {
            bail!(
                "configuration enables downstream WebSockets while upstream.supports_websockets is false"
            );
        }

        if self.api_keys.is_empty() {
            bail!("configuration api_keys must contain at least one key");
        }
        let mut ids = HashSet::with_capacity(self.api_keys.len());
        let mut secrets = HashSet::with_capacity(self.api_keys.len());
        for api_key in &self.api_keys {
            if api_key.max_concurrent_requests == 0
                || api_key.max_concurrent_requests > tokio::sync::Semaphore::MAX_PERMITS
            {
                bail!(
                    "configuration API key max_concurrent_requests must be between 1 and {}",
                    tokio::sync::Semaphore::MAX_PERMITS
                );
            }
            if api_key.id.is_empty() {
                bail!("configuration api_keys id must not be empty");
            }
            let secret = api_key.secret.expose_secret();
            if secret.is_empty() {
                bail!("configuration api_keys secret must not be empty");
            }
            if secret.bytes().any(|byte| byte.is_ascii_whitespace()) {
                bail!("configuration api_keys secret must not contain ASCII whitespace");
            }
            if !ids.insert(api_key.id.as_str()) {
                bail!(
                    "configuration contains duplicate API key id {:?}",
                    api_key.id
                );
            }
            if !secrets.insert(secret) {
                bail!("configuration contains a duplicate API key secret");
            }
            if let Some(QuotaLimits {
                weekly_limit_usd: soft,
                hard_limit_usd: hard,
            }) = api_key.quota
            {
                if soft < Decimal::ZERO {
                    bail!("configuration API key weekly_limit_usd must be non-negative");
                }
                if hard < Decimal::ZERO {
                    bail!("configuration API key hard_limit_usd must be non-negative");
                }
                if self.fallback_model.is_some() && hard <= soft {
                    bail!(
                        "configuration API key hard_limit_usd must be greater than weekly_limit_usd when fallback_model is set"
                    );
                }
                if hard < soft {
                    bail!(
                        "configuration API key hard_limit_usd must be greater than or equal to weekly_limit_usd"
                    );
                }
            }
        }

        if self.model_prices.is_empty() {
            bail!("configuration model_prices must contain at least one model");
        }
        for (model, price) in &self.model_prices {
            if model.is_empty() {
                bail!("configuration model_prices contains an empty model name");
            }
            if price.input_usd_per_million < Decimal::ZERO {
                bail!("configuration model {model:?} input price must be non-negative");
            }
            if price.cached_input_usd_per_million < Decimal::ZERO {
                bail!("configuration model {model:?} cached input price must be non-negative");
            }
            if price.output_usd_per_million < Decimal::ZERO {
                bail!("configuration model {model:?} output price must be non-negative");
            }
            if price
                .max_reasoning_effort
                .as_deref()
                .is_some_and(|effort| reasoning_effort_rank(effort).is_none())
            {
                bail!("configuration model {model:?} has an invalid max_reasoning_effort");
            }
        }

        if let Some(fallback_model) = &self.fallback_model {
            if fallback_model.is_empty() {
                bail!("configuration fallback_model must not be empty");
            }
            if !self.model_prices.contains_key(fallback_model) {
                bail!(
                    "configuration fallback_model {fallback_model:?} is not present in model_prices"
                );
            }
        }

        Ok(())
    }

    pub(crate) fn model_candidates(
        &self,
        model: &str,
        reasoning_effort: Option<&str>,
    ) -> Option<ModelCandidates> {
        Some(ModelCandidates {
            primary: self.effective_model(model, reasoning_effort)?,
            fallback: self.fallback_model.as_deref().map(|fallback| {
                self.effective_model(fallback, reasoning_effort)
                    .expect("configured fallback model must have prices")
            }),
        })
    }

    fn effective_model(
        &self,
        model: &str,
        reasoning_effort: Option<&str>,
    ) -> Option<EffectiveModel> {
        let price = self.model_prices.get(model)?;
        let reasoning_effort = reasoning_effort.map(|requested| {
            let Some(maximum) = price.max_reasoning_effort.as_deref() else {
                return requested.to_owned();
            };
            match reasoning_effort_rank(requested) {
                Some(rank) if rank > reasoning_effort_rank(maximum).expect("validated limit") => {
                    maximum.to_owned()
                }
                _ => requested.to_owned(),
            }
        });
        Some(EffectiveModel {
            model: model.to_owned(),
            reasoning_effort,
            rates: ModelRates {
                input_usd_per_million: price.input_usd_per_million,
                cached_input_usd_per_million: price.cached_input_usd_per_million,
                output_usd_per_million: price.output_usd_per_million,
            },
        })
    }
}

fn default_max_concurrent_requests() -> usize {
    3
}

pub(crate) fn apply_effective_request(body: &mut Value, effective_model: &EffectiveModel) {
    let object = body
        .as_object_mut()
        .expect("validated upstream request must be an object");
    object.insert(
        "model".to_owned(),
        Value::String(effective_model.model.clone()),
    );
    if let Some(reasoning_effort) = &effective_model.reasoning_effort {
        *body
            .pointer_mut("/reasoning/effort")
            .expect("effective reasoning effort came from this request") =
            Value::String(reasoning_effort.clone());
    }
}

fn reasoning_effort_rank(value: &str) -> Option<usize> {
    REASONING_EFFORTS.iter().position(|effort| *effort == value)
}

fn deserialize_url<'de, D>(deserializer: D) -> Result<Url, D::Error>
where
    D: Deserializer<'de>,
{
    let value = String::deserialize(deserializer)?;
    Url::parse(&value).map_err(de::Error::custom)
}

fn deserialize_decimal<'de, D>(deserializer: D) -> Result<Decimal, D::Error>
where
    D: Deserializer<'de>,
{
    let value = String::deserialize(deserializer)?;
    value.parse().map_err(de::Error::custom)
}

fn deserialize_optional_decimal<'de, D>(deserializer: D) -> Result<Option<Decimal>, D::Error>
where
    D: Deserializer<'de>,
{
    Option::<String>::deserialize(deserializer)?
        .map(|value| value.parse().map_err(de::Error::custom))
        .transpose()
}

fn deserialize_file_mode<'de, D>(deserializer: D) -> Result<u32, D::Error>
where
    D: Deserializer<'de>,
{
    let value = String::deserialize(deserializer)?;
    if value.len() != 4
        || !value.starts_with('0')
        || !value.bytes().all(|byte| matches!(byte, b'0'..=b'7'))
    {
        return Err(de::Error::custom(
            "file mode must be a four-digit octal string such as \"0600\"",
        ));
    }
    u32::from_str_radix(&value, 8).map_err(de::Error::custom)
}

fn default_state_file_mode() -> u32 {
    DEFAULT_STATE_FILE_MODE
}

fn default_upstream_base_url() -> Url {
    Url::parse(DEFAULT_UPSTREAM_BASE_URL).expect("hard-coded upstream URL is valid")
}

fn default_oauth_token_url() -> Url {
    Url::parse(DEFAULT_OAUTH_TOKEN_URL).expect("hard-coded OAuth URL is valid")
}

fn validate_http_url(name: &str, url: &Url) -> anyhow::Result<()> {
    if !matches!(url.scheme(), "http" | "https") {
        bail!("configuration {name} must use http or https");
    }
    Ok(())
}
