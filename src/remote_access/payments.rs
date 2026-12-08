//! The hosted relay's operator-supplied payment gateway. Connection diagnostics
//! and relay authorization do not infer payment state from browser results.

use std::{
    collections::BTreeMap,
    env,
    path::{Path, PathBuf},
    time::Duration,
};

use axum::http::HeaderMap;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::{DateTime, TimeDelta, Utc};
use hmac::{Hmac, Mac};
use reqwest::{Client, Response, Url, header};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use sqlx::AnyPool;
use thiserror::Error;
use tokio::io::AsyncReadExt;
use uuid::Uuid;
use zeroize::Zeroizing;

use super::billing::{
    Billing, BillingError, BillingMode, PaymentAction, UsageReceipt, UsageTerms, VerifiedPayment,
};

const ENV_CONFIG: &str = "ELIXIR_RELAY_PAYMENTS_CONFIG";
const ENV_TOKEN: &str = "ELIXIR_RELAY_PAYMENT_API_TOKEN";
const ENV_WEBHOOK_KEY: &str = "ELIXIR_RELAY_PAYMENT_WEBHOOK_KEY";
const MAX_BODY: usize = 16 * 1024;
const MAX_CA_FILE: usize = 64 * 1024;
const MAX_PLANS: usize = 32;
const CHECKOUT_TTL: i64 = 60 * 60;
const PORTAL_TTL: i64 = 15 * 60;
const CALLBACK_CLOCK_WINDOW: i64 = 5 * 60;
const TIMESTAMP_HEADER: &str = "x-elixir-payment-timestamp";
const SIGNATURE_HEADER: &str = "x-elixir-payment-signature";
const CALLBACK_DOMAIN: &[u8] = b"elixir.relay.payment.v1\0";
const USAGE_BATCH_SIZE: i64 = 128;
const USAGE_BATCH_NAMESPACE: Uuid = Uuid::from_u128(0x0eb8_e2a1_fb59_415e_aebc_661469c4897e);
const USAGE_MAX_PENDING_AGE_MS: i64 = 5 * 60 * 1000;
const USAGE_PENDING_RECEIPT_LIMIT: i64 = 65_536;

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS hosted_relay_payment_checkouts (
    request_id TEXT PRIMARY KEY,
    installation_id TEXT NOT NULL,
    plan_id TEXT NOT NULL,
    provider_plan_id TEXT NOT NULL,
    mode TEXT NOT NULL CHECK (mode IN ('prepaid', 'usage_based')),
    currency TEXT NOT NULL,
    price_minor BIGINT NOT NULL CHECK (price_minor > 0),
    unit_bytes BIGINT NOT NULL CHECK (unit_bytes > 0),
    monthly_cap_minor BIGINT,
    monthly_cap_bytes BIGINT,
    created_at BIGINT NOT NULL,
    expires_at BIGINT NOT NULL,
    provider_session_id TEXT UNIQUE,
    provider_customer_id TEXT,
    checkout_url TEXT,
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'complete', 'cancelled'))
);
CREATE INDEX IF NOT EXISTS hosted_relay_payment_installation
    ON hosted_relay_payment_checkouts(installation_id);
CREATE TABLE IF NOT EXISTS hosted_relay_payment_customers (
    installation_id TEXT PRIMARY KEY,
    provider_customer_id TEXT NOT NULL UNIQUE
);
CREATE TABLE IF NOT EXISTS hosted_relay_payment_callbacks (
    event_id TEXT PRIMARY KEY,
    checkout_id TEXT NOT NULL REFERENCES hosted_relay_payment_checkouts(request_id),
    fingerprint TEXT NOT NULL,
    completed BIGINT NOT NULL DEFAULT 0 CHECK (completed IN (0, 1))
);
";

#[derive(Debug, Error)]
pub enum PaymentError {
    #[error("invalid hosted payment configuration")]
    InvalidConfig,
    #[error("invalid hosted payment request")]
    InvalidInput,
    #[error("invalid hosted payment callback authentication")]
    BadSignature,
    #[error("hosted payment checkout is unavailable")]
    UnknownCheckout,
    #[error("a previous hosted payment request has different inputs")]
    ConflictingReplay,
    #[error("hosted usage authorization is unavailable")]
    FundingUnavailable,
    #[error("the hosted payment gateway is unavailable")]
    ProviderUnavailable,
    #[error("hosted payment storage operation failed")]
    Storage(#[from] sqlx::Error),
    #[error("hosted payment ledger rejected the event")]
    Billing(#[from] BillingError),
}

pub type Result<T> = std::result::Result<T, PaymentError>;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    api_origin: String,
    api_ca_pem_file: Option<PathBuf>,
    browser_origins: Vec<String>,
    return_url: String,
    plans: Vec<ConfiguredPlan>,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfiguredPlan {
    id: String,
    provider_plan_id: String,
    mode: BillingMode,
    currency: String,
    price_minor: u64,
    unit_bytes: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct PlanOffer {
    pub id: String,
    pub mode: BillingMode,
    pub currency: String,
    pub price_minor: u64,
    pub unit_bytes: u64,
}

impl From<&ConfiguredPlan> for PlanOffer {
    fn from(value: &ConfiguredPlan) -> Self {
        Self {
            id: value.id.clone(),
            mode: value.mode,
            currency: value.currency.clone(),
            price_minor: value.price_minor,
            unit_bytes: value.unit_bytes,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckoutRequest {
    pub request_id: Uuid,
    pub plan_id: String,
    pub monthly_cap_minor: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PortalRequest {
    pub request_id: Uuid,
}

#[derive(Serialize)]
pub struct HostedCheckout {
    pub url: String,
    #[serde(flatten)]
    pub checkout: CheckoutStatus,
}

#[derive(Serialize)]
pub struct CheckoutStatus {
    pub request_id: Uuid,
    pub plan_id: String,
    pub mode: BillingMode,
    pub currency: String,
    pub price_minor: u64,
    pub unit_bytes: u64,
    pub status: &'static str,
    pub expires_at: i64,
    pub monthly_cap_minor: Option<u64>,
    pub monthly_cap_bytes: Option<u64>,
}

#[derive(Serialize)]
pub struct HostedPortal {
    pub request_id: Uuid,
    pub url: String,
    pub expires_at: i64,
}

#[derive(Serialize)]
struct GatewayCheckout<'a> {
    request_id: Uuid,
    installation_id: Uuid,
    plan_id: &'a str,
    mode: BillingMode,
    currency: &'a str,
    price_minor: u64,
    unit_bytes: u64,
    monthly_cap_minor: Option<u64>,
    monthly_cap_bytes: Option<u64>,
    expires_at: i64,
    return_url: &'a str,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GatewayCheckoutResult {
    request_id: Uuid,
    installation_id: Uuid,
    provider_session_id: String,
    url: String,
    expires_at: i64,
}

#[derive(Serialize)]
struct GatewayPortal<'a> {
    request_id: Uuid,
    installation_id: Uuid,
    provider_customer_id: &'a str,
    return_url: &'a str,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GatewayPortalResult {
    request_id: Uuid,
    installation_id: Uuid,
    url: String,
    expires_at: i64,
}

#[derive(Serialize)]
struct GatewayUsageBatch {
    events: Vec<GatewayUsage>,
}

#[derive(Serialize)]
struct GatewayUsage {
    event_id: Uuid,
    installation_id: Uuid,
    provider_session_id: String,
    provider_customer_id: String,
    plan_id: String,
    mode: BillingMode,
    currency: String,
    price_minor: u64,
    unit_bytes: u64,
    month_key: i64,
    recorded_at_ms: i64,
    bytes: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GatewayUsageAck {
    accepted_event_ids: Vec<Uuid>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Callback {
    event_id: String,
    request_id: Uuid,
    installation_id: Uuid,
    provider_session_id: String,
    provider_customer_id: String,
    provider_plan_id: String,
    currency: String,
    price_minor: u64,
    unit_bytes: u64,
    monthly_cap_minor: Option<u64>,
    action: CallbackAction,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields, tag = "kind", rename_all = "snake_case")]
enum CallbackAction {
    SettledPrepaid {
        purchase_id: String,
        settled_at: i64,
    },
    PrepaidReversal {
        purchase_id: String,
        cumulative_reversed_minor: u64,
    },
    UsageAuthorization {
        revision: u64,
        authorized_until: Option<DateTime<Utc>>,
    },
    Cancelled,
}

#[derive(sqlx::FromRow)]
struct CheckoutRow {
    request_id: String,
    installation_id: String,
    plan_id: String,
    provider_plan_id: String,
    mode: String,
    currency: String,
    price_minor: i64,
    unit_bytes: i64,
    monthly_cap_minor: Option<i64>,
    monthly_cap_bytes: Option<i64>,
    created_at: i64,
    expires_at: i64,
    provider_session_id: Option<String>,
    provider_customer_id: Option<String>,
    checkout_url: Option<String>,
    status: String,
}

impl CheckoutRow {
    fn verify_request(
        self,
        installation_id: &str,
        plan_id: &str,
        requested_cap: Option<i64>,
    ) -> Result<Self> {
        if self.installation_id != installation_id {
            return Err(PaymentError::UnknownCheckout);
        }
        if self.plan_id != plan_id || self.monthly_cap_minor != requested_cap {
            return Err(PaymentError::ConflictingReplay);
        }
        Ok(self)
    }

    fn status(&self, now: i64) -> Result<CheckoutStatus> {
        let status = match self.status.as_str() {
            "pending" if self.expires_at <= now => "expired",
            "pending" => "pending",
            "complete" => "complete",
            "cancelled" => "cancelled",
            _ => return Err(PaymentError::ProviderUnavailable),
        };
        Ok(CheckoutStatus {
            request_id: Uuid::parse_str(&self.request_id)
                .map_err(|_| PaymentError::ProviderUnavailable)?,
            plan_id: self.plan_id.clone(),
            mode: read_mode(&self.mode)?,
            currency: self.currency.clone(),
            price_minor: to_unsigned(self.price_minor)?,
            unit_bytes: to_unsigned(self.unit_bytes)?,
            status,
            expires_at: self.expires_at,
            monthly_cap_minor: self.monthly_cap_minor.map(to_unsigned).transpose()?,
            monthly_cap_bytes: self.monthly_cap_bytes.map(to_unsigned).transpose()?,
        })
    }
}

pub struct Payments {
    pool: AnyPool,
    billing: Billing,
    client: Client,
    api_origin: Url,
    browser_origins: Vec<Url>,
    return_url: Url,
    api_token: Zeroizing<String>,
    webhook_key: Zeroizing<Vec<u8>>,
    plans: BTreeMap<String, ConfiguredPlan>,
}

impl Payments {
    /// Missing configuration leaves hosted checkout unavailable. A partial or
    /// malformed operator configuration never boots a working payment client.
    pub async fn from_env(pool: AnyPool, billing: Billing) -> Result<Option<Self>> {
        let config = optional_env(ENV_CONFIG)?;
        let token = optional_env(ENV_TOKEN)?.map(Zeroizing::new);
        let key = optional_env(ENV_WEBHOOK_KEY)?.map(Zeroizing::new);
        match (config, token, key) {
            (None, None, None) => Ok(None),
            (Some(config), Some(token), Some(key)) => {
                let config: Config =
                    serde_json::from_str(&config).map_err(|_| PaymentError::InvalidConfig)?;
                let key = Zeroizing::new(
                    URL_SAFE_NO_PAD
                        .decode(key.as_bytes())
                        .map_err(|_| PaymentError::InvalidConfig)?,
                );
                Ok(Some(
                    Self::initialize(pool, billing, config, token, key).await?,
                ))
            }
            _ => Err(PaymentError::InvalidConfig),
        }
    }

    async fn initialize(
        pool: AnyPool,
        billing: Billing,
        config: Config,
        api_token: Zeroizing<String>,
        webhook_key: Zeroizing<Vec<u8>>,
    ) -> Result<Self> {
        if !(16..=1024).contains(&api_token.len())
            || !api_token.bytes().all(|byte| byte.is_ascii_graphic())
            || !(32..=64).contains(&webhook_key.len())
            || config.browser_origins.is_empty()
            || config.browser_origins.len() > 16
            || config.plans.is_empty()
            || config.plans.len() > MAX_PLANS
        {
            return Err(PaymentError::InvalidConfig);
        }
        let api_origin = parse_origin(&config.api_origin)?;
        let browser_origins = config
            .browser_origins
            .iter()
            .map(|value| parse_origin(value))
            .collect::<Result<Vec<_>>>()?;
        let return_url = safe_url(&config.return_url).map_err(|_| PaymentError::InvalidConfig)?;
        let mut plans = BTreeMap::new();
        let mut provider_ids = std::collections::HashSet::new();
        for plan in config.plans {
            if !valid_reference(&plan.id)
                || !valid_reference(&plan.provider_plan_id)
                || plan.currency.len() != 3
                || !plan.currency.bytes().all(|byte| byte.is_ascii_uppercase())
                || positive_i64(plan.price_minor).is_err()
                || positive_i64(plan.unit_bytes).is_err()
                || !provider_ids.insert(plan.provider_plan_id.clone())
                || plans.insert(plan.id.clone(), plan).is_some()
            {
                return Err(PaymentError::InvalidConfig);
            }
        }
        let mut builder = Client::builder()
            .https_only(true)
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(15));
        if let Some(path) = config.api_ca_pem_file.as_deref() {
            builder = gateway_ca_roots(builder, path).await?;
        }
        let client = builder.build().map_err(|_| PaymentError::InvalidConfig)?;
        let mut tx = pool.begin().await?;
        sqlx::raw_sql(SCHEMA).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(Self {
            pool,
            billing,
            client,
            api_origin,
            browser_origins,
            return_url,
            api_token,
            webhook_key,
            plans,
        })
    }

    pub fn plans(&self) -> Vec<PlanOffer> {
        self.plans.values().map(PlanOffer::from).collect()
    }

    /// Called only after the hosting route verifies a fresh installation
    /// signature on the exact body and the home server verifies owner proof.
    pub async fn checkout(
        &self,
        installation_id: Uuid,
        request: CheckoutRequest,
    ) -> Result<HostedCheckout> {
        if installation_id.is_nil() || request.request_id.is_nil() {
            return Err(PaymentError::InvalidInput);
        }
        let now = Utc::now().timestamp();
        let row = self.begin_checkout(installation_id, &request, now).await?;
        let status = row.status(now)?;
        if status.status != "pending" {
            return Err(PaymentError::ConflictingReplay);
        }
        if let Some(url) = row.checkout_url {
            return Ok(HostedCheckout {
                url: self.browser_url(&url)?.into(),
                checkout: status,
            });
        }
        let payload = GatewayCheckout {
            request_id: status.request_id,
            installation_id,
            plan_id: &row.provider_plan_id,
            mode: status.mode,
            currency: &row.currency,
            price_minor: to_unsigned(row.price_minor)?,
            unit_bytes: to_unsigned(row.unit_bytes)?,
            monthly_cap_minor: status.monthly_cap_minor,
            monthly_cap_bytes: status.monthly_cap_bytes,
            expires_at: row.expires_at,
            return_url: self.return_url.as_str(),
        };
        let created: GatewayCheckoutResult = self
            .gateway_post(
                "/v1/checkout/sessions",
                "checkout",
                request.request_id,
                &payload,
            )
            .await?;
        if created.request_id != request.request_id
            || created.installation_id != installation_id
            || !valid_reference(&created.provider_session_id)
            || created.expires_at <= Utc::now().timestamp()
            || created.expires_at > row.expires_at
        {
            return Err(PaymentError::ProviderUnavailable);
        }
        let url = self.browser_url(&created.url)?;
        let updated = sqlx::query(
            "UPDATE hosted_relay_payment_checkouts
             SET provider_session_id=$1,checkout_url=$2,expires_at=$3
             WHERE request_id=$4 AND installation_id=$5 AND status='pending'
               AND (provider_session_id IS NULL
                    OR (provider_session_id=$1 AND checkout_url=$2 AND expires_at=$3))",
        )
        .bind(created.provider_session_id)
        .bind(url.as_str())
        .bind(created.expires_at)
        .bind(request.request_id.to_string())
        .bind(installation_id.to_string())
        .execute(&self.pool)
        .await?;
        if updated.rows_affected() != 1 {
            return Err(PaymentError::ConflictingReplay);
        }
        Ok(HostedCheckout {
            url: url.into(),
            checkout: CheckoutStatus {
                expires_at: created.expires_at,
                ..status
            },
        })
    }

    pub async fn checkout_status(
        &self,
        installation_id: Uuid,
        request_id: Uuid,
    ) -> Result<CheckoutStatus> {
        let row = read_checkout(&self.pool, request_id).await?;
        if row.installation_id != installation_id.to_string() {
            return Err(PaymentError::UnknownCheckout);
        }
        row.status(Utc::now().timestamp())
    }

    async fn begin_checkout(
        &self,
        installation_id: Uuid,
        request: &CheckoutRequest,
        now: i64,
    ) -> Result<CheckoutRow> {
        // Operator prices can change after a checkout starts. An exact retry
        // uses the original snapshot and never switches the provider plan.
        let requested_cap = request.monthly_cap_minor.map(positive_i64).transpose()?;
        let installation = installation_id.to_string();
        if let Some(row) = find_checkout(&self.pool, request.request_id).await? {
            return row.verify_request(&installation, &request.plan_id, requested_cap);
        }
        let plan = self
            .plans
            .get(&request.plan_id)
            .ok_or(PaymentError::InvalidInput)?;
        let (mode, cap_bytes) = match (plan.mode, requested_cap) {
            (BillingMode::Prepaid, None) => ("prepaid", None),
            (BillingMode::UsageBased, Some(cap)) => (
                "usage_based",
                Some(quote_limit(cap, plan.price_minor, plan.unit_bytes)?),
            ),
            _ => return Err(PaymentError::InvalidInput),
        };
        sqlx::query(
            "INSERT INTO hosted_relay_payment_checkouts
               (request_id,installation_id,plan_id,provider_plan_id,mode,currency,price_minor,
                unit_bytes,monthly_cap_minor,monthly_cap_bytes,created_at,expires_at)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
             ON CONFLICT(request_id) DO NOTHING",
        )
        .bind(request.request_id.to_string())
        .bind(&installation)
        .bind(&plan.id)
        .bind(&plan.provider_plan_id)
        .bind(mode)
        .bind(&plan.currency)
        .bind(positive_i64(plan.price_minor)?)
        .bind(positive_i64(plan.unit_bytes)?)
        .bind(requested_cap)
        .bind(cap_bytes)
        .bind(now)
        .bind(now.saturating_add(CHECKOUT_TTL))
        .execute(&self.pool)
        .await?;
        read_checkout(&self.pool, request.request_id)
            .await?
            .verify_request(&installation, &request.plan_id, requested_cap)
    }

    pub async fn portal(
        &self,
        installation_id: Uuid,
        request: PortalRequest,
    ) -> Result<HostedPortal> {
        if request.request_id.is_nil() {
            return Err(PaymentError::InvalidInput);
        }
        let customer = sqlx::query_scalar::<_, String>(
            "SELECT provider_customer_id FROM hosted_relay_payment_customers WHERE installation_id=$1",
        ).bind(installation_id.to_string()).fetch_optional(&self.pool).await?
         .ok_or(PaymentError::UnknownCheckout)?;
        let payload = GatewayPortal {
            request_id: request.request_id,
            installation_id,
            provider_customer_id: &customer,
            return_url: self.return_url.as_str(),
        };
        let created: GatewayPortalResult = self
            .gateway_post(
                "/v1/portal/sessions",
                "portal",
                request.request_id,
                &payload,
            )
            .await?;
        let now = Utc::now().timestamp();
        if created.request_id != request.request_id
            || created.installation_id != installation_id
            || created.expires_at <= now
            || created.expires_at > now.saturating_add(PORTAL_TTL)
        {
            return Err(PaymentError::ProviderUnavailable);
        }
        Ok(HostedPortal {
            request_id: request.request_id,
            url: self.browser_url(&created.url)?.into(),
            expires_at: created.expires_at,
        })
    }

    fn browser_url(&self, value: &str) -> Result<Url> {
        let url = safe_url(value).map_err(|_| PaymentError::ProviderUnavailable)?;
        if !self
            .browser_origins
            .iter()
            .any(|origin| origin.origin() == url.origin())
        {
            return Err(PaymentError::ProviderUnavailable);
        }
        Ok(url)
    }

    async fn gateway_post<T: Serialize, R: DeserializeOwned>(
        &self,
        path: &str,
        kind: &str,
        request_id: Uuid,
        payload: &T,
    ) -> Result<R> {
        let url = self
            .api_origin
            .join(path)
            .map_err(|_| PaymentError::InvalidConfig)?;
        if url.origin() != self.api_origin.origin() {
            return Err(PaymentError::InvalidConfig);
        }
        let response = self
            .client
            .post(url)
            .bearer_auth(self.api_token.as_str())
            .header(
                "Idempotency-Key",
                format!("elixir-relay-{kind}-{request_id}"),
            )
            .header(header::ACCEPT, "application/json")
            .json(payload)
            .send()
            .await
            .map_err(|_| PaymentError::ProviderUnavailable)?;
        parse_gateway_response(response).await
    }

    /// Protect the operator's settlement exposure with the durable outbox.
    /// The receipt limit represents at most 4 GiB at the relay frame limit.
    /// Short quota windows bound the data admitted before this check.
    pub(super) async fn require_usage_settlement(billing: &Billing) -> Result<()> {
        let critical_age = Utc::now()
            .timestamp_millis()
            .saturating_sub(USAGE_MAX_PENDING_AGE_MS);
        if billing
            .usage_backlog_exceeds(critical_age, USAGE_PENDING_RECEIPT_LIMIT)
            .await?
        {
            return Err(PaymentError::ProviderUnavailable);
        }
        Ok(())
    }

    /// Send one bounded batch of billable egress. Each event has a stable ID
    /// that the gateway must deduplicate even across different batches. A
    /// vanished worker or response leaves unacknowledged receipts retryable.
    pub async fn flush_usage(&self) -> Result<usize> {
        let mut pending = self.billing.claim_usage(USAGE_BATCH_SIZE).await?;
        if pending.is_empty() {
            return Ok(0);
        }
        pending.sort_unstable_by(|left, right| left.id.cmp(&right.id));
        let mut batch = GatewayUsageBatch {
            events: Vec::with_capacity(pending.len()),
        };
        for receipt in pending {
            batch.events.push(self.gateway_usage(receipt).await?);
        }
        let request_id = usage_batch_id(&batch);
        let response = self
            .gateway_post("/v1/usage", "usage", request_id, &batch)
            .await?;
        let acknowledged = acknowledged_usage_ids(&batch, response)?;
        self.billing.acknowledge_usage(&acknowledged).await?;
        Ok(acknowledged.len())
    }

    async fn gateway_usage(&self, receipt: UsageReceipt) -> Result<GatewayUsage> {
        let checkout_id =
            Uuid::parse_str(&receipt.checkout_id).map_err(|_| PaymentError::InvalidInput)?;
        let checkout = read_checkout(&self.pool, checkout_id).await?;
        let installation_id =
            Uuid::parse_str(&receipt.server_id).map_err(|_| PaymentError::InvalidInput)?;
        let mode = read_mode(&receipt.mode)?;
        if checkout.installation_id != receipt.server_id
            || checkout.mode != receipt.mode
            || mode != BillingMode::UsageBased
        {
            return Err(PaymentError::InvalidInput);
        }
        Ok(GatewayUsage {
            event_id: Uuid::parse_str(&receipt.id).map_err(|_| PaymentError::InvalidInput)?,
            installation_id,
            provider_session_id: checkout
                .provider_session_id
                .ok_or(PaymentError::UnknownCheckout)?,
            provider_customer_id: checkout
                .provider_customer_id
                .ok_or(PaymentError::UnknownCheckout)?,
            plan_id: checkout.provider_plan_id,
            mode,
            currency: checkout.currency,
            price_minor: to_unsigned(checkout.price_minor)?,
            unit_bytes: to_unsigned(checkout.unit_bytes)?,
            month_key: receipt.month_key,
            recorded_at_ms: receipt.recorded_at,
            bytes: to_unsigned(receipt.bytes)?,
        })
    }

    pub async fn require_completed_checkout(
        &self,
        installation_id: Uuid,
        checkout_id: Uuid,
        mode: BillingMode,
    ) -> Result<()> {
        let row = read_checkout(&self.pool, checkout_id).await?;
        if row.installation_id != installation_id.to_string() {
            return Err(PaymentError::UnknownCheckout);
        }
        if row.status != "complete" || read_mode(&row.mode)? != mode {
            return Err(PaymentError::FundingUnavailable);
        }
        Ok(())
    }

    #[cfg(test)]
    async fn require_usage_cap(&self, installation_id: Uuid, cap_bytes: u64) -> Result<()> {
        positive_i64(cap_bytes)?;
        let summary = match self.billing.summary(installation_id).await {
            Ok(summary) => summary,
            Err(BillingError::AccountUnavailable) => return Err(PaymentError::FundingUnavailable),
            Err(error) => return Err(error.into()),
        };
        if summary.funded_until.is_none_or(|until| until <= Utc::now())
            || summary
                .funded_monthly_cap_bytes
                .is_none_or(|limit| cap_bytes > limit)
        {
            return Err(PaymentError::FundingUnavailable);
        }
        Ok(())
    }

    /// Authenticate the raw provider event before JSON decoding. The stored
    /// checkout supplies the installation identity and all commercial terms.
    pub async fn callback(&self, headers: &HeaderMap, body: &[u8]) -> Result<()> {
        let now = Utc::now();
        verify_callback(self.webhook_key.as_slice(), headers, body, now.timestamp())?;
        let event: Callback =
            serde_json::from_slice(body).map_err(|_| PaymentError::InvalidInput)?;
        if !valid_reference(&event.event_id) || !valid_reference(&event.provider_customer_id) {
            return Err(PaymentError::InvalidInput);
        }
        let row = read_checkout(&self.pool, event.request_id).await?;
        if row.installation_id != event.installation_id.to_string() {
            return Err(PaymentError::UnknownCheckout);
        }
        let session = row
            .provider_session_id
            .as_deref()
            .ok_or(PaymentError::ProviderUnavailable)?;
        if session != event.provider_session_id
            || row.provider_plan_id != event.provider_plan_id
            || row.currency != event.currency
            || row.price_minor != positive_i64(event.price_minor)?
            || row.unit_bytes != positive_i64(event.unit_bytes)?
            || row.monthly_cap_minor != event.monthly_cap_minor.map(positive_i64).transpose()?
        {
            return Err(PaymentError::InvalidInput);
        }

        if row
            .provider_customer_id
            .as_deref()
            .is_some_and(|customer| customer != event.provider_customer_id)
        {
            return Err(PaymentError::ConflictingReplay);
        }

        let canonical = serde_json::to_vec(&event).map_err(|_| PaymentError::InvalidInput)?;
        let fingerprint = URL_SAFE_NO_PAD.encode(Sha256::digest(canonical));
        if self
            .check_callback_replay(&event, &row, &fingerprint)
            .await?
        {
            return Ok(());
        }
        let action = callback_action(&event.action, &row, now)?;
        let next_status = match action {
            Some(action) => {
                self.bind_customer(&row, &event.provider_customer_id)
                    .await?;
                let completes_checkout = matches!(
                    &action,
                    PaymentAction::PrepaidCredit { .. }
                        | PaymentAction::UsageAuthorization {
                            authorized_until: Some(_),
                            ..
                        }
                );
                let result = self
                    .billing
                    .apply_payment(VerifiedPayment {
                        event_id: format!("gateway:{}", event.event_id),
                        server_id: event.installation_id,
                        action,
                    })
                    .await?;
                (completes_checkout && result.applied).then_some("complete")
            }
            None => Some("cancelled"),
        };

        // A retry after a worker stops between transactions recovers using
        // Billing's event receipts. Replays never add credit a second time.
        let mut tx = self.pool.begin().await?;
        if let Some(status) = next_status {
            sqlx::query(
                "UPDATE hosted_relay_payment_checkouts SET status=$1
                 WHERE request_id=$2 AND (status='pending' OR $1='complete')",
            )
            .bind(status)
            .bind(&row.request_id)
            .execute(&mut *tx)
            .await?;
        }
        sqlx::query("UPDATE hosted_relay_payment_callbacks SET completed=1 WHERE event_id=$1")
            .bind(&event.event_id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn bind_customer(&self, checkout: &CheckoutRow, customer_id: &str) -> Result<()> {
        if let Some(bound) = checkout.provider_customer_id.as_deref() {
            return if bound == customer_id {
                Ok(())
            } else {
                Err(PaymentError::ConflictingReplay)
            };
        }
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "INSERT INTO hosted_relay_payment_customers(installation_id,provider_customer_id)
             VALUES ($1,$2) ON CONFLICT DO NOTHING",
        )
        .bind(&checkout.installation_id)
        .bind(customer_id)
        .execute(&mut *tx)
        .await?;
        let bound = sqlx::query_scalar::<_, String>(
            "SELECT provider_customer_id FROM hosted_relay_payment_customers WHERE installation_id=$1",
        )
        .bind(&checkout.installation_id)
        .fetch_optional(&mut *tx)
        .await?;
        if bound.as_deref() != Some(customer_id) {
            return Err(PaymentError::ConflictingReplay);
        }

        // The portal uses the installation's customer. Usage receipts always
        // resolve the original checkout's customer even if the portal changes.
        let updated = sqlx::query(
            "UPDATE hosted_relay_payment_checkouts SET provider_customer_id=$1
             WHERE request_id=$2 AND installation_id=$3
               AND (provider_customer_id IS NULL OR provider_customer_id=$1)",
        )
        .bind(customer_id)
        .bind(&checkout.request_id)
        .bind(&checkout.installation_id)
        .execute(&mut *tx)
        .await?;
        if updated.rows_affected() != 1 {
            return Err(PaymentError::ConflictingReplay);
        }
        tx.commit().await?;
        Ok(())
    }

    async fn check_callback_replay(
        &self,
        event: &Callback,
        row: &CheckoutRow,
        fingerprint: &str,
    ) -> Result<bool> {
        sqlx::query(
            "INSERT INTO hosted_relay_payment_callbacks(event_id,checkout_id,fingerprint)
             VALUES ($1,$2,$3) ON CONFLICT(event_id) DO NOTHING",
        )
        .bind(&event.event_id)
        .bind(&row.request_id)
        .bind(fingerprint)
        .execute(&self.pool)
        .await?;
        let (checkout, existing, completed): (String, String, i64) = sqlx::query_as(
            "SELECT checkout_id,fingerprint,completed FROM hosted_relay_payment_callbacks WHERE event_id=$1",
        )
        .bind(&event.event_id)
        .fetch_one(&self.pool)
        .await?;
        if checkout != row.request_id || existing != fingerprint {
            return Err(PaymentError::ConflictingReplay);
        }
        Ok(completed == 1)
    }
}

fn usage_batch_id(batch: &GatewayUsageBatch) -> Uuid {
    let mut digest = Sha256::new();
    for event in &batch.events {
        digest.update(event.event_id.as_bytes());
    }
    Uuid::new_v5(&USAGE_BATCH_NAMESPACE, &digest.finalize())
}

fn acknowledged_usage_ids(
    batch: &GatewayUsageBatch,
    response: GatewayUsageAck,
) -> Result<Vec<String>> {
    let mut sent: std::collections::HashSet<_> =
        batch.events.iter().map(|entry| entry.event_id).collect();
    if response.accepted_event_ids.is_empty() {
        return Err(PaymentError::ProviderUnavailable);
    }
    response
        .accepted_event_ids
        .into_iter()
        .map(|id| {
            if !sent.remove(&id) {
                return Err(PaymentError::ProviderUnavailable);
            }
            Ok(id.to_string())
        })
        .collect()
}

fn callback_action(
    event: &CallbackAction,
    row: &CheckoutRow,
    now: DateTime<Utc>,
) -> Result<Option<PaymentAction>> {
    match (event, read_mode(&row.mode)?) {
        (
            CallbackAction::SettledPrepaid {
                purchase_id,
                settled_at,
            },
            BillingMode::Prepaid,
        ) => {
            if !valid_reference(purchase_id)
                || *settled_at < row.created_at.saturating_sub(CALLBACK_CLOCK_WINDOW)
                || *settled_at > row.expires_at
                || *settled_at > now.timestamp().saturating_add(CALLBACK_CLOCK_WINDOW)
            {
                return Err(PaymentError::InvalidInput);
            }
            Ok(Some(PaymentAction::PrepaidCredit {
                purchase_id: format!("gateway:{purchase_id}"),
                checkout_id: Uuid::parse_str(&row.request_id)
                    .map_err(|_| PaymentError::InvalidInput)?,
                credit_bytes: to_unsigned(row.unit_bytes)?,
                price_minor: to_unsigned(row.price_minor)?,
            }))
        }
        (
            CallbackAction::PrepaidReversal {
                purchase_id,
                cumulative_reversed_minor,
            },
            BillingMode::Prepaid,
        ) => {
            if !valid_reference(purchase_id)
                || positive_i64(*cumulative_reversed_minor)? > row.price_minor
            {
                return Err(PaymentError::InvalidInput);
            }
            Ok(Some(PaymentAction::PrepaidReversal {
                purchase_id: format!("gateway:{purchase_id}"),
                checkout_id: Uuid::parse_str(&row.request_id)
                    .map_err(|_| PaymentError::InvalidInput)?,
                credit_bytes: to_unsigned(row.unit_bytes)?,
                price_minor: to_unsigned(row.price_minor)?,
                cumulative_reversed_minor: *cumulative_reversed_minor,
            }))
        }
        (
            CallbackAction::UsageAuthorization {
                revision,
                authorized_until,
            },
            BillingMode::UsageBased,
        ) => {
            positive_i64(*revision)?;
            if authorized_until.is_some_and(|until| until > now + TimeDelta::days(35)) {
                return Err(PaymentError::InvalidInput);
            }
            let cap = row.monthly_cap_bytes.ok_or(PaymentError::InvalidInput)?;
            Ok(Some(PaymentAction::UsageAuthorization {
                revision: *revision,
                authorized_until: *authorized_until,
                max_monthly_bytes: authorized_until.map(|_| to_unsigned(cap)).transpose()?,
                terms: UsageTerms {
                    checkout_id: Uuid::parse_str(&row.request_id)
                        .map_err(|_| PaymentError::InvalidInput)?,
                    rate_key: format!("{}:{}:{}", row.currency, row.price_minor, row.unit_bytes),
                },
            }))
        }
        (CallbackAction::Cancelled, _) => Ok(None),
        _ => Err(PaymentError::InvalidInput),
    }
}

fn verify_callback(key: &[u8], headers: &HeaderMap, body: &[u8], now: i64) -> Result<()> {
    if body.is_empty() || body.len() > MAX_BODY {
        return Err(PaymentError::InvalidInput);
    }
    let timestamp = single_header(headers, TIMESTAMP_HEADER)?;
    let parsed: i64 = timestamp.parse().map_err(|_| PaymentError::BadSignature)?;
    if parsed <= 0
        || timestamp != parsed.to_string()
        || now.abs_diff(parsed) > CALLBACK_CLOCK_WINDOW as u64
    {
        return Err(PaymentError::BadSignature);
    }
    let signature = single_header(headers, SIGNATURE_HEADER)?;
    if signature.len() != 43 {
        return Err(PaymentError::BadSignature);
    }
    let signature = URL_SAFE_NO_PAD
        .decode(signature)
        .map_err(|_| PaymentError::BadSignature)?;
    let mut mac = Hmac::<Sha256>::new_from_slice(key).map_err(|_| PaymentError::InvalidConfig)?;
    mac.update(CALLBACK_DOMAIN);
    mac.update(timestamp.as_bytes());
    mac.update(b"\0");
    mac.update(body);
    mac.verify_slice(&signature)
        .map_err(|_| PaymentError::BadSignature)
}

fn single_header<'a>(headers: &'a HeaderMap, name: &str) -> Result<&'a str> {
    let values = headers.get_all(name);
    let mut values = values.iter();
    let value = values.next().ok_or(PaymentError::BadSignature)?;
    if values.next().is_some() {
        return Err(PaymentError::BadSignature);
    }
    value.to_str().map_err(|_| PaymentError::BadSignature)
}

async fn read_checkout(pool: &AnyPool, request_id: Uuid) -> Result<CheckoutRow> {
    find_checkout(pool, request_id)
        .await?
        .ok_or(PaymentError::UnknownCheckout)
}

async fn find_checkout(pool: &AnyPool, request_id: Uuid) -> Result<Option<CheckoutRow>> {
    Ok(sqlx::query_as(
        "SELECT request_id,installation_id,plan_id,provider_plan_id,mode,currency,price_minor,
                unit_bytes,monthly_cap_minor,monthly_cap_bytes,created_at,expires_at,
                provider_session_id,provider_customer_id,checkout_url,status
         FROM hosted_relay_payment_checkouts WHERE request_id=$1",
    )
    .bind(request_id.to_string())
    .fetch_optional(pool)
    .await?)
}

fn optional_env(key: &str) -> Result<Option<String>> {
    match env::var(key) {
        Ok(value) => Ok(Some(value)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(_) => Err(PaymentError::InvalidConfig),
    }
}

async fn gateway_ca_roots(
    builder: reqwest::ClientBuilder,
    path: &Path,
) -> Result<reqwest::ClientBuilder> {
    let metadata = tokio::fs::metadata(path)
        .await
        .map_err(|_| PaymentError::InvalidConfig)?;
    if !metadata.is_file() || metadata.len() > MAX_CA_FILE as u64 {
        return Err(PaymentError::InvalidConfig);
    }
    let file = tokio::fs::File::open(path)
        .await
        .map_err(|_| PaymentError::InvalidConfig)?;
    let mut pem = Vec::new();
    file.take(MAX_CA_FILE as u64 + 1)
        .read_to_end(&mut pem)
        .await
        .map_err(|_| PaymentError::InvalidConfig)?;
    if pem.len() > MAX_CA_FILE {
        return Err(PaymentError::InvalidConfig);
    }
    let roots =
        reqwest::Certificate::from_pem_bundle(&pem).map_err(|_| PaymentError::InvalidConfig)?;
    if roots.is_empty() {
        return Err(PaymentError::InvalidConfig);
    }
    Ok(roots.into_iter().fold(
        builder.tls_built_in_root_certs(false),
        reqwest::ClientBuilder::add_root_certificate,
    ))
}

fn parse_origin(value: &str) -> Result<Url> {
    let url = safe_url(value).map_err(|_| PaymentError::InvalidConfig)?;
    if url.path() != "/" || url.query().is_some() {
        return Err(PaymentError::InvalidConfig);
    }
    Ok(url)
}

fn safe_url(value: &str) -> Result<Url> {
    if value.len() > 4096
        || !value.starts_with("https://")
        || value
            .bytes()
            .any(|byte| byte.is_ascii_control() || byte.is_ascii_whitespace())
        || value.contains('\\')
    {
        return Err(PaymentError::InvalidInput);
    }
    let url = Url::parse(value).map_err(|_| PaymentError::InvalidInput)?;
    if url.scheme() != "https"
        || url.domain().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(PaymentError::InvalidInput);
    }
    Ok(url)
}

fn valid_reference(value: &str) -> bool {
    (1..=120).contains(&value.len())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b':'))
}

fn quote_limit(cap_minor: i64, price_minor: u64, unit_bytes: u64) -> Result<i64> {
    let cap_minor = u128::try_from(cap_minor).map_err(|_| PaymentError::InvalidInput)?;
    let bytes = cap_minor
        .checked_mul(u128::from(unit_bytes))
        .and_then(|value| value.checked_div(u128::from(price_minor)))
        .and_then(|value| i64::try_from(value).ok())
        .filter(|value| *value > 0)
        .ok_or(PaymentError::InvalidInput)?;
    Ok(bytes)
}

fn positive_i64(value: u64) -> Result<i64> {
    i64::try_from(value)
        .ok()
        .filter(|value| *value > 0)
        .ok_or(PaymentError::InvalidInput)
}

fn to_unsigned(value: i64) -> Result<u64> {
    u64::try_from(value).map_err(|_| PaymentError::InvalidInput)
}

fn read_mode(mode: &str) -> Result<BillingMode> {
    match mode {
        "prepaid" => Ok(BillingMode::Prepaid),
        "usage_based" => Ok(BillingMode::UsageBased),
        _ => Err(PaymentError::ProviderUnavailable),
    }
}

async fn parse_gateway_response<R: DeserializeOwned>(mut response: Response) -> Result<R> {
    if !response.status().is_success()
        || response
            .content_length()
            .is_some_and(|len| len > MAX_BODY as u64)
    {
        return Err(PaymentError::ProviderUnavailable);
    }
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| PaymentError::ProviderUnavailable)?
    {
        if chunk.len() > MAX_BODY - body.len() {
            return Err(PaymentError::ProviderUnavailable);
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body).map_err(|_| PaymentError::ProviderUnavailable)
}

#[cfg(test)]
mod tests {
    mod adapter;

    use super::*;
    use axum::http::HeaderValue;
    use sqlx::any::AnyPoolOptions;

    const SIGNING_KEY: [u8; 32] = [19; 32];

    async fn fixture() -> anyhow::Result<(tempfile::TempDir, Payments)> {
        fixture_with_config(fixture_config()?).await
    }

    fn fixture_config() -> serde_json::Result<Config> {
        serde_json::from_value(serde_json::json!({
            "api_origin": "https://api.payment.example",
            "browser_origins": ["https://checkout.payment.example"],
            "return_url": "https://relay.example/checkout-return",
            "plans": [{
                "id": "prepaid",
                "provider_plan_id": "prepaid_v1",
                "mode": "prepaid",
                "currency": "USD",
                "price_minor": 600,
                "unit_bytes": 1000
            }, {
                "id": "usage",
                "provider_plan_id": "usage_v1",
                "mode": "usage_based",
                "currency": "USD",
                "price_minor": 3,
                "unit_bytes": 100
            }, {
                "id": "revised_usage",
                "provider_plan_id": "usage_v2",
                "mode": "usage_based",
                "currency": "USD",
                "price_minor": 5,
                "unit_bytes": 100
            }]
        }))
    }

    async fn fixture_with_config(config: Config) -> anyhow::Result<(tempfile::TempDir, Payments)> {
        let directory = tempfile::tempdir()?;
        sqlx::any::install_default_drivers();
        let pool = AnyPoolOptions::new()
            .max_connections(1)
            .connect(&format!(
                "sqlite://{}?mode=rwc",
                directory.path().join("hosted-payments.sqlite").display()
            ))
            .await?;
        let billing = Billing::initialize(pool.clone()).await?;
        let payments = Payments::initialize(
            pool,
            billing,
            config,
            Zeroizing::new("operator-test-bearer-credential".to_owned()),
            Zeroizing::new(SIGNING_KEY.to_vec()),
        )
        .await?;
        Ok((directory, payments))
    }

    async fn checkout(
        payments: &Payments,
        installation_id: Uuid,
        plan: &str,
        monthly_cap_minor: Option<u64>,
        action: CallbackAction,
    ) -> anyhow::Result<Callback> {
        let request_id = Uuid::new_v4();
        let request = CheckoutRequest {
            request_id,
            plan_id: plan.to_owned(),
            monthly_cap_minor,
        };
        let row = payments
            .begin_checkout(installation_id, &request, Utc::now().timestamp())
            .await?;
        let provider_session_id = format!("visit-{request_id}");
        sqlx::query(
            "UPDATE hosted_relay_payment_checkouts SET provider_session_id=$1
             WHERE request_id=$2",
        )
        .bind(&provider_session_id)
        .bind(request_id.to_string())
        .execute(&payments.pool)
        .await?;
        Ok(Callback {
            event_id: Uuid::new_v4().to_string(),
            request_id,
            installation_id,
            provider_session_id,
            provider_customer_id: format!("customer-{installation_id}"),
            provider_plan_id: row.provider_plan_id,
            currency: row.currency,
            price_minor: to_unsigned(row.price_minor)?,
            unit_bytes: to_unsigned(row.unit_bytes)?,
            monthly_cap_minor,
            action,
        })
    }

    fn sign(body: &[u8], time: i64) -> anyhow::Result<HeaderMap> {
        let time = time.to_string();
        let mut mac = Hmac::<Sha256>::new_from_slice(&SIGNING_KEY)
            .map_err(|_| anyhow::anyhow!("test key rejected"))?;
        mac.update(CALLBACK_DOMAIN);
        mac.update(time.as_bytes());
        mac.update(b"\0");
        mac.update(body);
        let mut headers = HeaderMap::new();
        headers.insert(TIMESTAMP_HEADER, HeaderValue::from_str(&time)?);
        headers.insert(
            SIGNATURE_HEADER,
            HeaderValue::from_str(&URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes()))?,
        );
        Ok(headers)
    }

    async fn deliver(payments: &Payments, event: &Callback) -> anyhow::Result<Result<()>> {
        let body = serde_json::to_vec(event)?;
        let headers = sign(&body, Utc::now().timestamp())?;
        Ok(payments.callback(&headers, &body).await)
    }

    #[tokio::test]
    async fn hosted_payment_only_credits_verified_settlement_once() -> anyhow::Result<()> {
        let (_directory, payments) = fixture().await?;
        let now = Utc::now().timestamp();
        let installation = Uuid::new_v4();
        let mut event = checkout(
            &payments,
            installation,
            "prepaid",
            None,
            CallbackAction::SettledPrepaid {
                purchase_id: "provider-purchase-1".to_owned(),
                settled_at: now,
            },
        )
        .await?;
        let body = serde_json::to_vec(&event)?;
        let stale_headers = sign(&body, now - CALLBACK_CLOCK_WINDOW - 10)?;
        assert!(matches!(
            payments.callback(&stale_headers, &body).await,
            Err(PaymentError::BadSignature)
        ));
        let headers = sign(&body, now)?;
        assert!(matches!(
            payments.callback(&headers, b"{}").await,
            Err(PaymentError::BadSignature)
        ));

        event.installation_id = Uuid::new_v4();
        assert!(matches!(
            deliver(&payments, &event).await?,
            Err(PaymentError::UnknownCheckout)
        ));
        event.installation_id = installation;
        event.price_minor += 1;
        assert!(matches!(
            deliver(&payments, &event).await?,
            Err(PaymentError::InvalidInput)
        ));
        event.price_minor -= 1;
        assert!(matches!(
            payments.billing.summary(installation).await,
            Err(BillingError::AccountUnavailable)
        ));

        let (first, second) = tokio::join!(deliver(&payments, &event), deliver(&payments, &event));
        first??;
        second??;
        assert_eq!(
            payments
                .billing
                .summary(installation)
                .await?
                .prepaid_available_bytes,
            1000
        );
        assert_eq!(
            payments
                .checkout_status(installation, event.request_id)
                .await?
                .status,
            "complete"
        );
        payments
            .billing
            .set_consent(installation, true, BillingMode::Prepaid, None)
            .await?;
        let lease = Uuid::new_v4();
        payments
            .billing
            .reserve(installation, lease, 100, Utc::now() + TimeDelta::minutes(1))
            .await?;
        payments.billing.meter(installation, lease, 1, 100).await?;
        assert!(payments.billing.claim_usage(10).await?.is_empty());
        event.action = CallbackAction::SettledPrepaid {
            purchase_id: "different-provider-purchase".to_owned(),
            settled_at: now,
        };
        assert!(matches!(
            deliver(&payments, &event).await?,
            Err(PaymentError::ConflictingReplay)
        ));
        assert!(
            payments
                .browser_url("https://checkout.payment.example/next?ref=one")
                .is_ok()
        );
        assert!(
            payments
                .browser_url("https://checkout.payment.example@example.com/next")
                .is_err()
        );
        assert!(
            payments
                .browser_url("https://checkout.payment.example.untrusted.example/next")
                .is_err()
        );
        assert!(
            payments
                .browser_url("http://checkout.payment.example/next")
                .is_err()
        );
        Ok(())
    }

    #[tokio::test]
    async fn signed_prepaid_reversal_only_debits_its_purchase_lot() -> anyhow::Result<()> {
        let (_directory, payments) = fixture().await?;
        let installation = Uuid::new_v4();
        let now = Utc::now();
        let until = now + TimeDelta::minutes(3);
        let settle = |purchase_id: &str| CallbackAction::SettledPrepaid {
            purchase_id: purchase_id.to_owned(),
            settled_at: now.timestamp(),
        };
        let reverse =
            |purchase_id: &str, cumulative_reversed_minor| CallbackAction::PrepaidReversal {
                purchase_id: purchase_id.to_owned(),
                cumulative_reversed_minor,
            };

        let mut original =
            checkout(&payments, installation, "prepaid", None, settle("original")).await?;
        deliver(&payments, &original).await??;
        payments
            .billing
            .set_consent(installation, true, BillingMode::Prepaid, None)
            .await?;
        let consumed = Uuid::new_v4();
        payments
            .billing
            .reserve(installation, consumed, 700, until)
            .await?;
        payments
            .billing
            .meter(installation, consumed, 1, 700)
            .await?;
        let later = checkout(&payments, installation, "prepaid", None, settle("later")).await?;
        deliver(&payments, &later).await??;
        let hold = Uuid::new_v4();
        payments
            .billing
            .reserve(installation, hold, 1300, until)
            .await?;

        let cross_checkout = checkout(
            &payments,
            installation,
            "prepaid",
            None,
            reverse("original", 300),
        )
        .await?;
        assert!(matches!(
            deliver(&payments, &cross_checkout).await?,
            Err(PaymentError::Billing(BillingError::ConflictingReplay))
        ));
        original.event_id = Uuid::new_v4().to_string();
        original.action = reverse("original", 300);
        deliver(&payments, &original).await??;
        deliver(&payments, &original).await??;
        assert!(matches!(
            payments.billing.meter(installation, hold, 1, 1).await,
            Err(BillingError::ReservationUnavailable)
        ));

        // A delayed partial reversal cannot restore available credit or
        // overwrite the already-consumed portion of the loss.
        original.event_id = Uuid::new_v4().to_string();
        original.action = reverse("original", 299);
        deliver(&payments, &original).await??;
        let summary = payments.billing.summary(installation).await?;
        assert_eq!(summary.prepaid_available_bytes, 1000);
        assert_eq!(summary.prepaid_reserved_bytes, 0);
        let reconciled: (i64, i64, i64, i64) = sqlx::query_as(
            "SELECT consumed_bytes,reversed_minor,reversed_bytes,reversed_consumed_bytes
             FROM hosted_relay_billing_purchases WHERE purchase_id=$1",
        )
        .bind("gateway:original")
        .fetch_one(&payments.pool)
        .await?;
        assert_eq!(reconciled, (700, 300, 500, 200));

        // A provider can deliver a reversal before the original capture.
        let mut reversed_early = checkout(
            &payments,
            installation,
            "prepaid",
            None,
            reverse("early", 1),
        )
        .await?;
        deliver(&payments, &reversed_early).await??;
        assert_eq!(
            payments
                .billing
                .summary(installation)
                .await?
                .prepaid_available_bytes,
            1000
        );
        reversed_early.event_id = Uuid::new_v4().to_string();
        reversed_early.action = settle("early");
        deliver(&payments, &reversed_early).await??;
        assert_eq!(
            payments
                .billing
                .summary(installation)
                .await?
                .prepaid_available_bytes,
            1998
        );
        Ok(())
    }

    #[tokio::test]
    async fn provider_quote_caps_usage_and_shrinking_it_ends_existing_holds() -> anyhow::Result<()>
    {
        let (_directory, payments) = fixture().await?;
        let installation = Uuid::new_v4();
        let until = Utc::now() + TimeDelta::minutes(10);
        let authorize = |revision| CallbackAction::UsageAuthorization {
            revision,
            authorized_until: Some(until),
        };
        let mut initial =
            checkout(&payments, installation, "usage", Some(10), authorize(1)).await?;
        deliver(&payments, &initial).await??;
        assert!(payments.require_usage_cap(installation, 333).await.is_ok());
        assert!(matches!(
            payments.require_usage_cap(installation, 334).await,
            Err(PaymentError::FundingUnavailable)
        ));
        payments
            .billing
            .set_consent(installation, true, BillingMode::UsageBased, Some(333))
            .await?;
        let lease = Uuid::new_v4();
        payments
            .billing
            .reserve(installation, lease, 300, until)
            .await?;
        payments.billing.meter(installation, lease, 1, 50).await?;
        assert!(
            payments
                .billing
                .meter(installation, lease, 1, 50)
                .await?
                .replayed
        );
        Payments::require_usage_settlement(&payments.billing).await?;
        let oldest_allowed = Utc::now().timestamp_millis() - USAGE_MAX_PENDING_AGE_MS;
        assert!(
            payments
                .billing
                .usage_backlog_exceeds(oldest_allowed, 1)
                .await?
        );
        sqlx::query("UPDATE hosted_relay_billing_usage_receipts SET recorded_at=$1")
            .bind(oldest_allowed)
            .execute(&payments.pool)
            .await?;
        let reopened_billing = Billing::initialize(payments.pool.clone()).await?;
        assert!(matches!(
            Payments::require_usage_settlement(&reopened_billing).await,
            Err(PaymentError::ProviderUnavailable)
        ));

        let narrower = checkout(&payments, installation, "usage", Some(3), authorize(2)).await?;
        deliver(&payments, &narrower).await??;
        assert!(matches!(
            payments.billing.meter(installation, lease, 2, 1).await,
            Err(BillingError::ReservationUnavailable)
        ));
        assert!(matches!(
            payments.billing.check_admission(installation).await,
            Err(BillingError::ConsentDisabled)
        ));
        payments
            .billing
            .set_owner_consent(
                installation,
                true,
                BillingMode::UsageBased,
                Some(100),
                Some(narrower.request_id),
            )
            .await?;
        assert!(matches!(
            payments
                .billing
                .reserve(installation, Uuid::new_v4(), 51, until)
                .await,
            Err(BillingError::MonthlyCapReached)
        ));
        payments
            .billing
            .reserve(installation, Uuid::new_v4(), 50, until)
            .await?;

        let out_of_order =
            checkout(&payments, installation, "usage", Some(30), authorize(1)).await?;
        deliver(&payments, &out_of_order).await??;
        assert!(matches!(
            payments.require_usage_cap(installation, 101).await,
            Err(PaymentError::FundingUnavailable)
        ));

        initial.event_id = Uuid::new_v4().to_string();
        initial.action = CallbackAction::UsageAuthorization {
            revision: 4,
            authorized_until: None,
        };
        deliver(&payments, &initial).await??;
        let summary = payments.billing.summary(installation).await?;
        assert!(summary.enabled);
        assert_eq!(summary.funded_checkout_id, Some(narrower.request_id));
        initial.action = authorize(1);

        let revised = checkout(
            &payments,
            installation,
            "revised_usage",
            Some(10),
            authorize(3),
        )
        .await?;
        assert!(matches!(
            deliver(&payments, &revised).await?,
            Err(PaymentError::Billing(BillingError::InvalidInput))
        ));

        let original_customer = initial.provider_customer_id.clone();
        sqlx::query(
            "UPDATE hosted_relay_payment_customers SET provider_customer_id=$1 WHERE installation_id=$2",
        )
        .bind("reassigned-portal-customer")
        .bind(installation.to_string())
        .execute(&payments.pool)
        .await?;
        initial.event_id = Uuid::new_v4().to_string();
        deliver(&payments, &initial).await??;
        initial.event_id = Uuid::new_v4().to_string();
        initial.provider_customer_id = "reassigned-portal-customer".to_owned();
        assert!(matches!(
            deliver(&payments, &initial).await?,
            Err(PaymentError::ConflictingReplay)
        ));

        // Metering replay produces one immutable event attributed to the
        // exact authorized checkout used when its egress was recorded.
        let mut pending = payments.billing.claim_usage(10).await?;
        assert_eq!(pending.len(), 1);
        let receipt = pending.remove(0);
        assert_eq!(receipt.checkout_id, initial.request_id.to_string());
        assert!(payments.billing.claim_usage(10).await?.is_empty());
        let event = payments.gateway_usage(receipt).await?;
        assert_eq!(event.bytes, 50);
        assert_eq!(event.provider_session_id, initial.provider_session_id);
        assert_eq!(event.provider_customer_id, original_customer);
        let event_id = event.event_id;
        let batch = GatewayUsageBatch {
            events: vec![event],
        };
        assert!(matches!(
            acknowledged_usage_ids(
                &batch,
                GatewayUsageAck {
                    accepted_event_ids: vec![Uuid::new_v4()]
                }
            ),
            Err(PaymentError::ProviderUnavailable)
        ));
        assert!(matches!(
            acknowledged_usage_ids(
                &batch,
                GatewayUsageAck {
                    accepted_event_ids: vec![event_id, event_id]
                }
            ),
            Err(PaymentError::ProviderUnavailable)
        ));

        // Act as the expired claim marker after a provider response was lost.
        sqlx::query("UPDATE hosted_relay_billing_usage_receipts SET available_at=0")
            .execute(&payments.pool)
            .await?;
        let mut retry = payments.billing.claim_usage(10).await?;
        assert_eq!(retry.len(), 1);
        let retried = payments.gateway_usage(retry.remove(0)).await?;
        assert_eq!(retried.event_id, event_id);
        assert_eq!(
            usage_batch_id(&batch),
            usage_batch_id(&GatewayUsageBatch {
                events: vec![retried]
            })
        );

        let acknowledged = acknowledged_usage_ids(
            &batch,
            GatewayUsageAck {
                accepted_event_ids: vec![event_id],
            },
        )?;
        payments.billing.acknowledge_usage(&acknowledged).await?;
        sqlx::query("UPDATE hosted_relay_billing_usage_receipts SET available_at=0")
            .execute(&payments.pool)
            .await?;
        assert!(payments.billing.claim_usage(10).await?.is_empty());
        Payments::require_usage_settlement(&reopened_billing).await?;
        Ok(())
    }
}
