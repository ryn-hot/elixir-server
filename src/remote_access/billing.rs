//! Durable metering for the hosted relay. The owner and billing provider are
//! authenticated by callers. This ledger owns all byte and consent decisions.

use chrono::{DateTime, Datelike, TimeZone, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{Any, AnyPool, Transaction};
use thiserror::Error;
use uuid::Uuid;

type Tx<'a> = Transaction<'a, Any>;

const USAGE_ID_NAMESPACE: Uuid = Uuid::from_u128(0x5f3a_4168_bd31_434a_b0b1_76660afe2d49);
const USAGE_RETRY_MS: i64 = 60_000;

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS hosted_relay_billing_accounts (
    server_id TEXT PRIMARY KEY,
    enabled BIGINT NOT NULL DEFAULT 0 CHECK (enabled IN (0, 1)),
    mode TEXT NOT NULL DEFAULT 'prepaid' CHECK (mode IN ('prepaid', 'usage_based')),
    monthly_cap BIGINT CHECK (monthly_cap > 0),
    prepaid_bytes BIGINT NOT NULL DEFAULT 0 CHECK (prepaid_bytes >= 0),
    prepaid_reserved BIGINT NOT NULL DEFAULT 0 CHECK (prepaid_reserved BETWEEN 0 AND prepaid_bytes),
    funding_revision BIGINT NOT NULL DEFAULT 0 CHECK (funding_revision >= 0),
    funded_until BIGINT,
    funded_cap BIGINT CHECK (funded_cap > 0),
    funded_checkout_id TEXT,
    funded_rate_key TEXT
);
CREATE TABLE IF NOT EXISTS hosted_relay_billing_months (
    server_id TEXT NOT NULL REFERENCES hosted_relay_billing_accounts(server_id),
    month_key BIGINT NOT NULL,
    reserved BIGINT NOT NULL DEFAULT 0 CHECK (reserved >= 0),
    metered BIGINT NOT NULL DEFAULT 0 CHECK (metered >= 0),
    metered_usage BIGINT NOT NULL DEFAULT 0 CHECK (metered_usage BETWEEN 0 AND metered),
    usage_rate_key TEXT,
    PRIMARY KEY (server_id, month_key)
);
CREATE TABLE IF NOT EXISTS hosted_relay_billing_reservations (
    server_id TEXT NOT NULL,
    id TEXT NOT NULL,
    month_key BIGINT NOT NULL,
    mode TEXT NOT NULL CHECK (mode IN ('prepaid', 'usage_based')),
    requested_until BIGINT NOT NULL,
    expires_at BIGINT NOT NULL,
    byte_limit BIGINT NOT NULL CHECK (byte_limit > 0),
    metered BIGINT NOT NULL DEFAULT 0 CHECK (metered BETWEEN 0 AND byte_limit),
    last_sequence BIGINT NOT NULL DEFAULT 0 CHECK (last_sequence >= 0),
    status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'released', 'expired', 'revoked')),
    PRIMARY KEY (server_id, id),
    FOREIGN KEY (server_id, month_key) REFERENCES hosted_relay_billing_months(server_id, month_key)
);
CREATE INDEX IF NOT EXISTS hosted_relay_billing_active_leases
    ON hosted_relay_billing_reservations(server_id, status, expires_at);
CREATE TABLE IF NOT EXISTS hosted_relay_billing_chunks (
    server_id TEXT NOT NULL,
    reservation_id TEXT NOT NULL,
    sequence BIGINT NOT NULL CHECK (sequence > 0),
    bytes BIGINT NOT NULL CHECK (bytes > 0),
    total_metered BIGINT NOT NULL CHECK (total_metered > 0),
    PRIMARY KEY (server_id, reservation_id, sequence),
    FOREIGN KEY (server_id, reservation_id) REFERENCES hosted_relay_billing_reservations(server_id, id)
);
CREATE TABLE IF NOT EXISTS hosted_relay_billing_usage_receipts (
    id TEXT PRIMARY KEY,
    server_id TEXT NOT NULL,
    reservation_id TEXT NOT NULL,
    sequence BIGINT NOT NULL,
    checkout_id TEXT NOT NULL,
    mode TEXT NOT NULL CHECK (mode = 'usage_based'),
    month_key BIGINT NOT NULL,
    recorded_at BIGINT NOT NULL,
    bytes BIGINT NOT NULL CHECK (bytes > 0),
    available_at BIGINT NOT NULL,
    settled_at BIGINT,
    UNIQUE (server_id, reservation_id, sequence),
    FOREIGN KEY (server_id, reservation_id, sequence)
        REFERENCES hosted_relay_billing_chunks(server_id, reservation_id, sequence)
);
CREATE INDEX IF NOT EXISTS hosted_relay_billing_usage_pending
    ON hosted_relay_billing_usage_receipts(available_at, recorded_at) WHERE settled_at IS NULL;
CREATE INDEX IF NOT EXISTS hosted_relay_billing_usage_age
    ON hosted_relay_billing_usage_receipts(recorded_at) WHERE settled_at IS NULL;
CREATE TABLE IF NOT EXISTS hosted_relay_billing_payment_events (
    event_id TEXT PRIMARY KEY,
    server_id TEXT NOT NULL REFERENCES hosted_relay_billing_accounts(server_id),
    action TEXT NOT NULL,
    applied BIGINT NOT NULL DEFAULT 0 CHECK (applied IN (0, 1))
);
CREATE TABLE IF NOT EXISTS hosted_relay_billing_usage_revocations (
    server_id TEXT NOT NULL REFERENCES hosted_relay_billing_accounts(server_id),
    checkout_id TEXT NOT NULL,
    revision BIGINT NOT NULL CHECK (revision > 0),
    PRIMARY KEY (server_id, checkout_id)
);
CREATE TABLE IF NOT EXISTS hosted_relay_billing_purchases (
    purchase_id TEXT PRIMARY KEY,
    server_id TEXT NOT NULL REFERENCES hosted_relay_billing_accounts(server_id),
    checkout_id TEXT NOT NULL UNIQUE,
    credit_bytes BIGINT NOT NULL CHECK (credit_bytes > 0),
    price_minor BIGINT NOT NULL CHECK (price_minor > 0),
    settled_at BIGINT,
    consumed_bytes BIGINT NOT NULL DEFAULT 0 CHECK (consumed_bytes BETWEEN 0 AND credit_bytes),
    reversed_minor BIGINT NOT NULL DEFAULT 0 CHECK (reversed_minor BETWEEN 0 AND price_minor),
    reversed_bytes BIGINT NOT NULL DEFAULT 0 CHECK (reversed_bytes BETWEEN 0 AND credit_bytes),
    reversed_consumed_bytes BIGINT NOT NULL DEFAULT 0
        CHECK (reversed_consumed_bytes BETWEEN 0 AND consumed_bytes)
);
CREATE INDEX IF NOT EXISTS hosted_relay_billing_prepaid_lots
    ON hosted_relay_billing_purchases(server_id,settled_at,purchase_id)
    WHERE settled_at IS NOT NULL AND consumed_bytes < credit_bytes-reversed_bytes;
";

#[derive(Debug, Error)]
pub enum BillingError {
    #[error("invalid relay billing input")]
    InvalidInput,
    #[error("relay billing account is unavailable")]
    AccountUnavailable,
    #[error("the server owner has disabled the hosted relay")]
    ConsentDisabled,
    #[error("the hosted relay billing authorization is unavailable or expired")]
    FundingUnavailable,
    #[error("the hosted relay owner cap would be exceeded")]
    MonthlyCapReached,
    #[error("the hosted relay prepaid credit is insufficient")]
    PrepaidCreditInsufficient,
    #[error("the hosted relay reservation is unavailable, closed, or expired")]
    ReservationUnavailable,
    #[error("the hosted relay reservation has insufficient byte capacity")]
    ReservationExhausted,
    #[error("the previous relay billing operation has different inputs")]
    ConflictingReplay,
    #[error("the relay metering sequence is out of order")]
    InvalidSequence,
    #[error("relay billing storage state is inconsistent")]
    InvalidState,
    #[error("relay billing storage operation failed")]
    Storage(#[from] sqlx::Error),
}

pub type Result<T> = std::result::Result<T, BillingError>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BillingMode {
    Prepaid,
    UsageBased,
}

impl BillingMode {
    fn as_str(self) -> &'static str {
        match self {
            Self::Prepaid => "prepaid",
            Self::UsageBased => "usage_based",
        }
    }

    fn parse(value: &str) -> Result<Self> {
        match value {
            "prepaid" => Ok(Self::Prepaid),
            "usage_based" => Ok(Self::UsageBased),
            _ => Err(BillingError::InvalidState),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReservationStatus {
    Active,
    Released,
    Expired,
    Revoked,
}

impl ReservationStatus {
    fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Released => "released",
            Self::Expired => "expired",
            Self::Revoked => "revoked",
        }
    }

    fn parse(value: &str) -> Result<Self> {
        match value {
            "active" => Ok(Self::Active),
            "released" => Ok(Self::Released),
            "expired" => Ok(Self::Expired),
            "revoked" => Ok(Self::Revoked),
            _ => Err(BillingError::InvalidState),
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct Summary {
    pub server_id: Uuid,
    pub enabled: bool,
    pub mode: BillingMode,
    pub monthly_cap_bytes: Option<u64>,
    pub month_key: i64,
    pub monthly_reserved_bytes: u64,
    pub monthly_metered_bytes: u64,
    pub monthly_usage_based_bytes: u64,
    pub prepaid_available_bytes: u64,
    pub prepaid_reserved_bytes: u64,
    pub funded_until: Option<DateTime<Utc>>,
    pub funded_monthly_cap_bytes: Option<u64>,
    pub prepaid_checkout_id: Option<Uuid>,
    pub funded_checkout_id: Option<Uuid>,
}

#[derive(Clone, Debug, Serialize)]
pub struct Reservation {
    pub server_id: Uuid,
    pub id: Uuid,
    pub mode: BillingMode,
    pub expires_at: DateTime<Utc>,
    pub limit_bytes: u64,
    pub metered_bytes: u64,
    pub status: ReservationStatus,
}

#[derive(Clone, Debug, Serialize)]
pub struct Receipt {
    pub recorded_bytes: u64,
    pub total_metered_bytes: u64,
    pub remaining_bytes: u64,
    /// A replay proves an earlier charge. It does not authorize sending again.
    pub replayed: bool,
}

/// Construct only from an authenticated provider event matched to the
/// enrolled server and verified funding or previously created purchase.
/// This type intentionally has no request deserializer.
#[derive(Clone, Debug)]
pub struct VerifiedPayment {
    pub event_id: String,
    pub server_id: Uuid,
    pub action: PaymentAction,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PaymentAction {
    PrepaidCredit {
        purchase_id: String,
        checkout_id: Uuid,
        credit_bytes: u64,
        price_minor: u64,
    },
    PrepaidReversal {
        purchase_id: String,
        checkout_id: Uuid,
        credit_bytes: u64,
        price_minor: u64,
        cumulative_reversed_minor: u64,
    },
    UsageAuthorization {
        revision: u64,
        authorized_until: Option<DateTime<Utc>>,
        max_monthly_bytes: Option<u64>,
        terms: UsageTerms,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct UsageTerms {
    pub checkout_id: Uuid,
    pub rate_key: String,
}

#[derive(sqlx::FromRow)]
pub(super) struct UsageReceipt {
    pub id: String,
    pub server_id: String,
    pub checkout_id: String,
    pub mode: String,
    pub month_key: i64,
    pub recorded_at: i64,
    pub bytes: i64,
}

#[derive(sqlx::FromRow)]
struct PrepaidLot {
    server_id: String,
    checkout_id: String,
    credit_bytes: i64,
    price_minor: i64,
    settled_at: Option<i64>,
    consumed_bytes: i64,
    reversed_minor: i64,
    reversed_bytes: i64,
}

#[derive(Clone, Copy, Debug, Serialize)]
pub struct PaymentResult {
    pub applied: bool,
    pub replayed: bool,
}

#[derive(Clone)]
pub struct Billing {
    pool: AnyPool,
}

#[derive(sqlx::FromRow)]
struct Account {
    enabled: i64,
    mode: String,
    monthly_cap: Option<i64>,
    prepaid_bytes: i64,
    prepaid_reserved: i64,
    funding_revision: i64,
    funded_until: Option<i64>,
    funded_cap: Option<i64>,
    funded_checkout_id: Option<String>,
    funded_rate_key: Option<String>,
}

#[derive(Default, sqlx::FromRow)]
struct Month {
    reserved: i64,
    metered: i64,
    metered_usage: i64,
    usage_rate_key: Option<String>,
}

#[derive(sqlx::FromRow)]
struct Lease {
    id: String,
    month_key: i64,
    mode: String,
    requested_until: i64,
    expires_at: i64,
    byte_limit: i64,
    metered: i64,
    last_sequence: i64,
    status: String,
}

impl Lease {
    fn unspent(&self) -> Result<i64> {
        self.byte_limit
            .checked_sub(self.metered)
            .filter(|value| *value >= 0)
            .ok_or(BillingError::InvalidState)
    }

    fn reservation(&self, server_id: Uuid) -> Result<Reservation> {
        Ok(Reservation {
            server_id,
            id: Uuid::parse_str(&self.id).map_err(|_| BillingError::InvalidState)?,
            mode: BillingMode::parse(&self.mode)?,
            expires_at: timestamp(self.expires_at)?,
            limit_bytes: unsigned(self.byte_limit)?,
            metered_bytes: unsigned(self.metered)?,
            status: ReservationStatus::parse(&self.status)?,
        })
    }
}

impl Billing {
    pub async fn initialize(pool: AnyPool) -> Result<Self> {
        let mut tx = pool.begin().await?;
        sqlx::raw_sql(SCHEMA).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(Self { pool })
    }

    /// Confirm the owner's selected checkout against current funding while
    /// holding the account lock. Disabling needs no checkout and revokes leases.
    pub(super) async fn set_owner_consent(
        &self,
        server_id: Uuid,
        enabled: bool,
        mode: BillingMode,
        monthly_cap_bytes: Option<u64>,
        confirmed_checkout: Option<Uuid>,
    ) -> Result<Summary> {
        if enabled && confirmed_checkout.is_none_or(|id| id.is_nil()) {
            return Err(BillingError::InvalidInput);
        }
        self.change_consent(
            server_id,
            enabled,
            mode,
            monthly_cap_bytes,
            confirmed_checkout,
        )
        .await
    }

    #[cfg(test)]
    pub(super) async fn set_consent(
        &self,
        server_id: Uuid,
        enabled: bool,
        mode: BillingMode,
        monthly_cap_bytes: Option<u64>,
    ) -> Result<Summary> {
        self.change_consent(server_id, enabled, mode, monthly_cap_bytes, None)
            .await
    }

    async fn change_consent(
        &self,
        server_id: Uuid,
        enabled: bool,
        mode: BillingMode,
        monthly_cap_bytes: Option<u64>,
        confirmed_checkout: Option<Uuid>,
    ) -> Result<Summary> {
        let cap = monthly_cap_bytes.map(positive).transpose()?;
        if enabled && mode == BillingMode::UsageBased && cap.is_none() {
            return Err(BillingError::InvalidInput);
        }
        let enabled = if enabled { 1 } else { 0 };
        let server = server_id.to_string();
        let mut tx = self.pool.begin().await?;
        let mut account = lock_account(&mut tx, &server, true).await?;
        let now = Utc::now();
        if let Some(checkout) = confirmed_checkout.filter(|_| enabled != 0) {
            let checkout = checkout.to_string();
            let funded = match mode {
                BillingMode::Prepaid => {
                    let settled = sqlx::query_scalar::<_, i64>(
                        "SELECT 1 FROM hosted_relay_billing_purchases
                         WHERE server_id=$1 AND checkout_id=$2 AND settled_at IS NOT NULL
                           AND reversed_bytes < credit_bytes",
                    )
                    .bind(&server)
                    .bind(checkout)
                    .fetch_optional(&mut *tx)
                    .await?;
                    settled.is_some() && account.prepaid_bytes > 0
                }
                BillingMode::UsageBased => {
                    account.funded_checkout_id.as_deref() == Some(checkout.as_str())
                        && account
                            .funded_until
                            .is_some_and(|end| end > now.timestamp_millis())
                        && account
                            .funded_cap
                            .zip(cap)
                            .is_some_and(|(funded, requested)| requested <= funded)
                }
            };
            if !funded {
                return Err(BillingError::FundingUnavailable);
            }
        }
        if account.enabled != enabled || account.mode != mode.as_str() || account.monthly_cap != cap
        {
            close_active_leases(
                &mut tx,
                &server,
                &mut account,
                LeaseSelection::All,
                ReservationStatus::Revoked,
            )
            .await?;
            account.enabled = enabled;
            account.mode = mode.as_str().to_string();
            account.monthly_cap = cap;
            sqlx::query(
                "UPDATE hosted_relay_billing_accounts SET enabled=$1, mode=$2, monthly_cap=$3
                 WHERE server_id=$4",
            )
            .bind(account.enabled)
            .bind(&account.mode)
            .bind(cap)
            .bind(&server)
            .execute(&mut *tx)
            .await?;
        } else {
            expire_leases(&mut tx, &server, &mut account, now).await?;
        }
        let summary = read_summary(&mut tx, server_id, &server, &account, now).await?;
        tx.commit().await?;
        Ok(summary)
    }

    pub async fn summary(&self, server_id: Uuid) -> Result<Summary> {
        let server = server_id.to_string();
        let mut tx = self.pool.begin().await?;
        let mut account = lock_account(&mut tx, &server, false).await?;
        let now = Utc::now();
        expire_leases(&mut tx, &server, &mut account, now).await?;
        let summary = read_summary(&mut tx, server_id, &server, &account, now).await?;
        tx.commit().await?;
        Ok(summary)
    }

    /// Check the same funding and cap rules as a new reservation, without
    /// reserving bytes or exposing an owner's balance to a paired viewer.
    pub async fn check_admission(&self, server_id: Uuid) -> Result<BillingMode> {
        let server = server_id.to_string();
        let mut tx = self.pool.begin().await?;
        let mut account = lock_account(&mut tx, &server, false).await?;
        let now = Utc::now();
        expire_leases(&mut tx, &server, &mut account, now).await?;
        let (month, month_end) = current_month(now)?;
        let month_state = read_month(&mut tx, &server, month).await?;
        let terms = admission_terms(&account, &month_state, 1, now.timestamp_millis(), month_end);
        tx.commit().await?;
        terms.map(|(mode, _)| mode)
    }

    pub async fn apply_payment(&self, payment: VerifiedPayment) -> Result<PaymentResult> {
        let VerifiedPayment {
            event_id,
            server_id,
            action,
        } = payment;
        validate_reference(&event_id)?;
        let canonical_action =
            serde_json::to_string(&action).map_err(|_| BillingError::InvalidInput)?;
        let server = server_id.to_string();
        let mut tx = self.pool.begin().await?;
        let mut account = lock_account(&mut tx, &server, true).await?;
        let inserted = sqlx::query(
            "INSERT INTO hosted_relay_billing_payment_events(event_id, server_id, action)
             VALUES ($1, $2, $3) ON CONFLICT(event_id) DO NOTHING",
        )
        .bind(&event_id)
        .bind(&server)
        .bind(&canonical_action)
        .execute(&mut *tx)
        .await?;
        if inserted.rows_affected() == 0 {
            let (old_server, old_action, applied) = sqlx::query_as::<_, (String, String, i64)>(
                "SELECT server_id, action, applied FROM hosted_relay_billing_payment_events
                 WHERE event_id=$1",
            )
            .bind(&event_id)
            .fetch_one(&mut *tx)
            .await?;
            if old_server != server || old_action != canonical_action {
                return Err(BillingError::ConflictingReplay);
            }
            tx.commit().await?;
            return Ok(PaymentResult {
                applied: applied != 0,
                replayed: true,
            });
        }

        let applied = match action {
            PaymentAction::PrepaidCredit {
                purchase_id,
                checkout_id,
                credit_bytes,
                price_minor,
            } => {
                let lot = purchase_lot(
                    &mut tx,
                    &server,
                    &purchase_id,
                    checkout_id,
                    credit_bytes,
                    price_minor,
                )
                .await?;
                settle_purchase(&mut tx, &server, &mut account, &purchase_id, lot).await?
            }
            PaymentAction::PrepaidReversal {
                purchase_id,
                checkout_id,
                credit_bytes,
                price_minor,
                cumulative_reversed_minor,
            } => {
                let lot = purchase_lot(
                    &mut tx,
                    &server,
                    &purchase_id,
                    checkout_id,
                    credit_bytes,
                    price_minor,
                )
                .await?;
                reverse_purchase(
                    &mut tx,
                    &server,
                    &mut account,
                    &purchase_id,
                    lot,
                    cumulative_reversed_minor,
                )
                .await?
            }
            PaymentAction::UsageAuthorization {
                revision,
                authorized_until,
                max_monthly_bytes,
                terms,
            } => {
                apply_funding(
                    &mut tx,
                    &server,
                    &mut account,
                    revision,
                    authorized_until,
                    max_monthly_bytes,
                    terms,
                )
                .await?
            }
        };
        if applied {
            sqlx::query(
                "UPDATE hosted_relay_billing_payment_events SET applied=1 WHERE event_id=$1",
            )
            .bind(&event_id)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(PaymentResult {
            applied,
            replayed: false,
        })
    }

    pub async fn reserve(
        &self,
        server_id: Uuid,
        reservation_id: Uuid,
        limit_bytes: u64,
        until: DateTime<Utc>,
    ) -> Result<Reservation> {
        let limit = positive(limit_bytes)?;
        let requested_until = until.timestamp_millis();
        let server = server_id.to_string();
        let id = reservation_id.to_string();
        let mut tx = self.pool.begin().await?;
        let mut account = lock_account(&mut tx, &server, false).await?;
        let now = Utc::now();
        expire_leases(&mut tx, &server, &mut account, now).await?;

        if let Some(existing) = load_lease(&mut tx, &server, &id).await? {
            if existing.byte_limit != limit || existing.requested_until != requested_until {
                return Err(BillingError::ConflictingReplay);
            }
            let reservation = existing.reservation(server_id)?;
            tx.commit().await?;
            return Ok(reservation);
        }
        let (month, month_end) = current_month(now)?;
        let month_state = read_month(&mut tx, &server, month).await?;
        let (mode, expires_at) = admission_terms(
            &account,
            &month_state,
            limit,
            now.timestamp_millis(),
            requested_until.min(month_end),
        )?;

        sqlx::query(
            "INSERT INTO hosted_relay_billing_months(server_id,month_key,reserved)
             VALUES ($1,$2,$3) ON CONFLICT(server_id,month_key) DO UPDATE
             SET reserved=hosted_relay_billing_months.reserved+excluded.reserved",
        )
        .bind(&server)
        .bind(month)
        .bind(limit)
        .execute(&mut *tx)
        .await?;
        if mode == BillingMode::Prepaid {
            change_prepaid(&mut tx, &server, &mut account, 0, limit).await?;
        }

        sqlx::query(
            "INSERT INTO hosted_relay_billing_reservations
                (server_id,id,month_key,mode,requested_until,expires_at,byte_limit)
             VALUES ($1,$2,$3,$4,$5,$6,$7)",
        )
        .bind(&server)
        .bind(&id)
        .bind(month)
        .bind(mode.as_str())
        .bind(requested_until)
        .bind(expires_at)
        .bind(limit)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(Reservation {
            server_id,
            id: reservation_id,
            mode,
            expires_at: timestamp(expires_at)?,
            limit_bytes,
            metered_bytes: 0,
            status: ReservationStatus::Active,
        })
    }

    /// A new receipt commits bytes before their delivery. A caller must abandon
    /// the data chunk when this fails or if the result is a replay.
    pub async fn meter(
        &self,
        server_id: Uuid,
        reservation_id: Uuid,
        sequence: u64,
        bytes: u64,
    ) -> Result<Receipt> {
        let sequence = positive(sequence)?;
        let bytes = positive(bytes)?;
        let server = server_id.to_string();
        let id = reservation_id.to_string();
        let mut tx = self.pool.begin().await?;
        let mut account = lock_account(&mut tx, &server, false).await?;
        let lease = load_lease(&mut tx, &server, &id)
            .await?
            .ok_or(BillingError::ReservationUnavailable)?;
        if let Some((old_bytes, total)) = sqlx::query_as::<_, (i64, i64)>(
            "SELECT bytes,total_metered FROM hosted_relay_billing_chunks
             WHERE server_id=$1 AND reservation_id=$2 AND sequence=$3",
        )
        .bind(&server)
        .bind(&id)
        .bind(sequence)
        .fetch_optional(&mut *tx)
        .await?
        {
            if old_bytes != bytes {
                return Err(BillingError::ConflictingReplay);
            }
            let receipt = make_receipt(&lease, bytes, total, true)?;
            tx.commit().await?;
            return Ok(receipt);
        }
        let now = Utc::now().timestamp_millis();
        if lease.status != "active" {
            return Err(BillingError::ReservationUnavailable);
        }
        if lease.expires_at <= now {
            close_lease(
                &mut tx,
                &server,
                &mut account,
                &lease,
                ReservationStatus::Expired,
            )
            .await?;
            tx.commit().await?;
            return Err(BillingError::ReservationUnavailable);
        }
        if account.enabled == 0 || account.mode != lease.mode {
            return Err(BillingError::ConsentDisabled);
        }
        let mode = BillingMode::parse(&lease.mode)?;
        if mode == BillingMode::UsageBased
            && account
                .funded_until
                .is_none_or(|funded_until| funded_until <= now)
        {
            return Err(BillingError::FundingUnavailable);
        }
        if lease.last_sequence.checked_add(1) != Some(sequence) {
            return Err(BillingError::InvalidSequence);
        }
        if lease.unspent()? < bytes {
            return Err(BillingError::ReservationExhausted);
        }
        let total = lease.metered + bytes;
        let mut usage = 0;
        let mut rate = None;
        if mode == BillingMode::UsageBased {
            usage = bytes;
            rate = Some(
                account
                    .funded_rate_key
                    .clone()
                    .ok_or(BillingError::FundingUnavailable)?,
            );
        }
        let month = sqlx::query(
            "UPDATE hosted_relay_billing_months
             SET reserved=reserved-$1, metered=metered+$1, metered_usage=metered_usage+$2,
                 usage_rate_key=COALESCE(usage_rate_key,$5)
             WHERE server_id=$3 AND month_key=$4 AND reserved >= $1
               AND ($5 IS NULL OR usage_rate_key IS NULL OR usage_rate_key=$5)",
        )
        .bind(bytes)
        .bind(usage)
        .bind(&server)
        .bind(lease.month_key)
        .bind(rate)
        .execute(&mut *tx)
        .await?;
        if month.rows_affected() != 1 {
            return Err(BillingError::InvalidState);
        }
        if mode == BillingMode::Prepaid {
            consume_prepaid_lots(&mut tx, &server, bytes).await?;
            change_prepaid(&mut tx, &server, &mut account, -bytes, -bytes).await?;
        }
        sqlx::query(
            "UPDATE hosted_relay_billing_reservations SET metered=$1,last_sequence=$2
             WHERE server_id=$3 AND id=$4",
        )
        .bind(total)
        .bind(sequence)
        .bind(&server)
        .bind(&id)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "INSERT INTO hosted_relay_billing_chunks
                (server_id,reservation_id,sequence,bytes,total_metered) VALUES ($1,$2,$3,$4,$5)",
        )
        .bind(&server)
        .bind(&id)
        .bind(sequence)
        .bind(bytes)
        .bind(total)
        .execute(&mut *tx)
        .await?;
        if mode == BillingMode::UsageBased {
            let checkout_id = account
                .funded_checkout_id
                .as_deref()
                .ok_or(BillingError::FundingUnavailable)?;
            let event_id = Uuid::new_v5(
                &USAGE_ID_NAMESPACE,
                format!("{server}:{id}:{sequence}").as_bytes(),
            );
            sqlx::query(
                "INSERT INTO hosted_relay_billing_usage_receipts
                    (id,server_id,reservation_id,sequence,checkout_id,mode,month_key,recorded_at,bytes,available_at)
                 VALUES ($1,$2,$3,$4,$5,'usage_based',$6,$7,$8,$7)",
            )
            .bind(event_id.to_string())
            .bind(&server)
            .bind(&id)
            .bind(sequence)
            .bind(checkout_id)
            .bind(lease.month_key)
            .bind(now)
            .bind(bytes)
            .execute(&mut *tx)
            .await?;
        }
        let receipt = make_receipt(&lease, bytes, total, false)?;
        tx.commit().await?;
        Ok(receipt)
    }

    pub(super) async fn usage_backlog_exceeds(
        &self,
        oldest_allowed_ms: i64,
        receipt_limit: i64,
    ) -> Result<bool> {
        let blocked: i64 = sqlx::query_scalar(
            "SELECT CASE WHEN EXISTS (
                 SELECT 1 FROM hosted_relay_billing_usage_receipts
                 WHERE settled_at IS NULL AND recorded_at <= $1
             ) OR EXISTS (
                 SELECT 1 FROM hosted_relay_billing_usage_receipts
                 WHERE settled_at IS NULL
                 ORDER BY recorded_at LIMIT 1 OFFSET $2
             ) THEN CAST(1 AS BIGINT) ELSE CAST(0 AS BIGINT) END",
        )
        .bind(oldest_allowed_ms)
        .bind(receipt_limit - 1)
        .fetch_one(&self.pool)
        .await?;
        Ok(blocked == 1)
    }

    pub(super) async fn claim_usage(&self, limit: i64) -> Result<Vec<UsageReceipt>> {
        let now = Utc::now().timestamp_millis();
        // The temporary claim expires if the worker stops. The provider's
        // receipt IDs still deduplicate requests when response delivery fails.
        Ok(sqlx::query_as(
            "UPDATE hosted_relay_billing_usage_receipts SET available_at=$1
             WHERE settled_at IS NULL AND available_at <= $2 AND id IN (
                 SELECT id FROM hosted_relay_billing_usage_receipts
                 WHERE settled_at IS NULL AND available_at <= $2
                 ORDER BY available_at,recorded_at,id LIMIT $3
             )
             RETURNING id,server_id,checkout_id,mode,month_key,recorded_at,bytes",
        )
        .bind(now.saturating_add(USAGE_RETRY_MS))
        .bind(now)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?)
    }

    pub(super) async fn acknowledge_usage(&self, ids: &[String]) -> Result<()> {
        let now = Utc::now().timestamp_millis();
        let mut tx = self.pool.begin().await?;
        for id in ids {
            sqlx::query(
                "UPDATE hosted_relay_billing_usage_receipts SET settled_at=$1
                 WHERE id=$2 AND settled_at IS NULL",
            )
            .bind(now)
            .bind(id)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn release(&self, server_id: Uuid, reservation_id: Uuid) -> Result<Reservation> {
        let server = server_id.to_string();
        let id = reservation_id.to_string();
        let mut tx = self.pool.begin().await?;
        let mut account = lock_account(&mut tx, &server, false).await?;
        let mut lease = load_lease(&mut tx, &server, &id)
            .await?
            .ok_or(BillingError::ReservationUnavailable)?;
        if lease.status == "active" {
            let status = if lease.expires_at <= Utc::now().timestamp_millis() {
                ReservationStatus::Expired
            } else {
                ReservationStatus::Released
            };
            close_lease(&mut tx, &server, &mut account, &lease, status).await?;
            lease.status = status.as_str().to_string();
        }
        let reservation = lease.reservation(server_id)?;
        tx.commit().await?;
        Ok(reservation)
    }
}

fn admission_terms(
    account: &Account,
    month: &Month,
    limit: i64,
    now: i64,
    expires_at: i64,
) -> Result<(BillingMode, i64)> {
    if account.enabled == 0 {
        return Err(BillingError::ConsentDisabled);
    }
    if expires_at <= now {
        return Err(BillingError::InvalidInput);
    }
    let mode = BillingMode::parse(&account.mode)?;
    let expires_at = match mode {
        BillingMode::Prepaid => {
            if account.prepaid_bytes - account.prepaid_reserved < limit {
                return Err(BillingError::PrepaidCreditInsufficient);
            }
            expires_at
        }
        BillingMode::UsageBased => {
            let funded_until = account
                .funded_until
                .filter(|until| *until > now)
                .ok_or(BillingError::FundingUnavailable)?;
            if account.monthly_cap.is_none() {
                return Err(BillingError::MonthlyCapReached);
            }
            let funded_cap = account.funded_cap.ok_or(BillingError::FundingUnavailable)?;
            if account.funded_checkout_id.is_none()
                || account.funded_rate_key.is_none()
                || month
                    .usage_rate_key
                    .as_ref()
                    .is_some_and(|rate| Some(rate) != account.funded_rate_key.as_ref())
            {
                return Err(BillingError::FundingUnavailable);
            }
            let funded_exposure = month
                .metered_usage
                .checked_add(month.reserved)
                .and_then(|value| value.checked_add(limit))
                .ok_or(BillingError::MonthlyCapReached)?;
            if funded_exposure > funded_cap {
                return Err(BillingError::MonthlyCapReached);
            }
            expires_at.min(funded_until)
        }
    };
    let exposure = month
        .metered
        .checked_add(month.reserved)
        .and_then(|value| value.checked_add(limit))
        .ok_or(BillingError::MonthlyCapReached)?;
    if account.monthly_cap.is_some_and(|cap| exposure > cap) {
        return Err(BillingError::MonthlyCapReached);
    }
    Ok((mode, expires_at))
}

async fn lock_account(tx: &mut Tx<'_>, server_id: &str, create: bool) -> Result<Account> {
    if create {
        sqlx::query(
            "INSERT INTO hosted_relay_billing_accounts(server_id)
             VALUES ($1) ON CONFLICT(server_id) DO NOTHING",
        )
        .bind(server_id)
        .execute(&mut **tx)
        .await?;
    }
    // A write first prevents a SQLite read-to-write upgrade and takes the
    // common row lock on PostgreSQL before any dependent ledger reads.
    sqlx::query_as(
        "UPDATE hosted_relay_billing_accounts SET enabled=enabled WHERE server_id=$1
         RETURNING enabled,mode,monthly_cap,prepaid_bytes,prepaid_reserved,funding_revision,
                   funded_until,funded_cap,funded_checkout_id,funded_rate_key",
    )
    .bind(server_id)
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(BillingError::AccountUnavailable)
}

async fn load_lease(tx: &mut Tx<'_>, server_id: &str, id: &str) -> Result<Option<Lease>> {
    Ok(sqlx::query_as(
        "SELECT id,month_key,mode,requested_until,expires_at,byte_limit,metered,last_sequence,status
         FROM hosted_relay_billing_reservations WHERE server_id=$1 AND id=$2",
    )
    .bind(server_id)
    .bind(id)
    .fetch_optional(&mut **tx)
    .await?)
}

async fn read_month(tx: &mut Tx<'_>, server_id: &str, month_key: i64) -> Result<Month> {
    Ok(sqlx::query_as(
        "SELECT reserved,metered,metered_usage,usage_rate_key FROM hosted_relay_billing_months
         WHERE server_id=$1 AND month_key=$2",
    )
    .bind(server_id)
    .bind(month_key)
    .fetch_optional(&mut **tx)
    .await?
    .unwrap_or_default())
}

async fn read_summary(
    tx: &mut Tx<'_>,
    server_id: Uuid,
    server: &str,
    account: &Account,
    now: DateTime<Utc>,
) -> Result<Summary> {
    let (month_key, _) = current_month(now)?;
    let month = read_month(tx, server, month_key).await?;
    let prepaid_checkout: Option<String> = if account.prepaid_bytes > 0 {
        sqlx::query_scalar(
            "SELECT checkout_id FROM hosted_relay_billing_purchases
             WHERE server_id=$1 AND settled_at IS NOT NULL
               AND consumed_bytes < credit_bytes-reversed_bytes
             ORDER BY settled_at DESC, purchase_id DESC LIMIT 1",
        )
        .bind(server)
        .fetch_optional(&mut **tx)
        .await?
    } else {
        None
    };
    Ok(Summary {
        server_id,
        enabled: account.enabled != 0,
        mode: BillingMode::parse(&account.mode)?,
        monthly_cap_bytes: account.monthly_cap.map(unsigned).transpose()?,
        month_key,
        monthly_reserved_bytes: unsigned(month.reserved)?,
        monthly_metered_bytes: unsigned(month.metered)?,
        monthly_usage_based_bytes: unsigned(month.metered_usage)?,
        prepaid_available_bytes: unsigned(account.prepaid_bytes - account.prepaid_reserved)?,
        prepaid_reserved_bytes: unsigned(account.prepaid_reserved)?,
        funded_until: account.funded_until.map(timestamp).transpose()?,
        funded_monthly_cap_bytes: account.funded_cap.map(unsigned).transpose()?,
        prepaid_checkout_id: prepaid_checkout
            .as_deref()
            .map(Uuid::parse_str)
            .transpose()
            .map_err(|_| BillingError::InvalidState)?,
        funded_checkout_id: account
            .funded_checkout_id
            .as_deref()
            .filter(|_| {
                account
                    .funded_until
                    .is_some_and(|end| end > now.timestamp_millis())
            })
            .map(Uuid::parse_str)
            .transpose()
            .map_err(|_| BillingError::InvalidState)?,
    })
}

enum LeaseSelection {
    All,
    Expired(i64),
    Prepaid,
    UsageAfter(i64),
}

async fn expire_leases(
    tx: &mut Tx<'_>,
    server: &str,
    account: &mut Account,
    now: DateTime<Utc>,
) -> Result<()> {
    close_active_leases(
        tx,
        server,
        account,
        LeaseSelection::Expired(now.timestamp_millis()),
        ReservationStatus::Expired,
    )
    .await
}

async fn close_active_leases(
    tx: &mut Tx<'_>,
    server: &str,
    account: &mut Account,
    selection: LeaseSelection,
    next_status: ReservationStatus,
) -> Result<()> {
    let (condition, time) = match selection {
        LeaseSelection::All => ("", None),
        LeaseSelection::Expired(time) => (" AND expires_at <= $2", Some(time)),
        LeaseSelection::Prepaid => (" AND mode = 'prepaid'", None),
        LeaseSelection::UsageAfter(time) => {
            (" AND mode = 'usage_based' AND expires_at > $2", Some(time))
        }
    };
    let sql = format!(
        "SELECT id,month_key,mode,requested_until,expires_at,byte_limit,metered,last_sequence,status
         FROM hosted_relay_billing_reservations WHERE server_id=$1 AND status='active'{condition}
         ORDER BY id"
    );
    let mut query = sqlx::query_as::<_, Lease>(&sql).bind(server);
    if let Some(time) = time {
        query = query.bind(time);
    }
    for lease in query.fetch_all(&mut **tx).await? {
        close_lease(tx, server, account, &lease, next_status).await?;
    }
    Ok(())
}

async fn close_lease(
    tx: &mut Tx<'_>,
    server: &str,
    account: &mut Account,
    lease: &Lease,
    status: ReservationStatus,
) -> Result<()> {
    let changed = sqlx::query(
        "UPDATE hosted_relay_billing_reservations SET status=$1
         WHERE server_id=$2 AND id=$3 AND status='active'",
    )
    .bind(status.as_str())
    .bind(server)
    .bind(&lease.id)
    .execute(&mut **tx)
    .await?;
    if changed.rows_affected() != 1 {
        return Err(BillingError::InvalidState);
    }
    let unspent = lease.unspent()?;
    if unspent == 0 {
        return Ok(());
    }
    let month = sqlx::query(
        "UPDATE hosted_relay_billing_months SET reserved=reserved-$1
         WHERE server_id=$2 AND month_key=$3 AND reserved >= $1",
    )
    .bind(unspent)
    .bind(server)
    .bind(lease.month_key)
    .execute(&mut **tx)
    .await?;
    if month.rows_affected() != 1 {
        return Err(BillingError::InvalidState);
    }
    if BillingMode::parse(&lease.mode)? == BillingMode::Prepaid {
        change_prepaid(tx, server, account, 0, -unspent).await?;
    }
    Ok(())
}

async fn change_prepaid(
    tx: &mut Tx<'_>,
    server: &str,
    account: &mut Account,
    credit_delta: i64,
    reserved_delta: i64,
) -> Result<()> {
    let balance = account
        .prepaid_bytes
        .checked_add(credit_delta)
        .ok_or(BillingError::InvalidState)?;
    let reserved = account
        .prepaid_reserved
        .checked_add(reserved_delta)
        .filter(|reserved| *reserved >= 0 && *reserved <= balance)
        .ok_or(BillingError::InvalidState)?;
    sqlx::query(
        "UPDATE hosted_relay_billing_accounts SET prepaid_bytes=$1,prepaid_reserved=$2 WHERE server_id=$3",
    )
    .bind(balance)
    .bind(reserved)
    .bind(server)
    .execute(&mut **tx)
    .await?;
    account.prepaid_bytes = balance;
    account.prepaid_reserved = reserved;
    Ok(())
}

async fn purchase_lot(
    tx: &mut Tx<'_>,
    server: &str,
    purchase_id: &str,
    checkout_id: Uuid,
    credit_bytes: u64,
    price_minor: u64,
) -> Result<PrepaidLot> {
    validate_reference(purchase_id)?;
    if checkout_id.is_nil() {
        return Err(BillingError::InvalidInput);
    }
    let checkout_id = checkout_id.to_string();
    let credit_bytes = positive(credit_bytes)?;
    let price_minor = positive(price_minor)?;
    sqlx::query(
        "INSERT INTO hosted_relay_billing_purchases(purchase_id,server_id,checkout_id,credit_bytes,price_minor)
         VALUES ($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING",
    )
    .bind(purchase_id)
    .bind(server)
    .bind(&checkout_id)
    .bind(credit_bytes)
    .bind(price_minor)
    .execute(&mut **tx)
    .await?;
    let lot: PrepaidLot = sqlx::query_as(
        "SELECT server_id,checkout_id,credit_bytes,price_minor,settled_at,
                consumed_bytes,reversed_minor,reversed_bytes
         FROM hosted_relay_billing_purchases WHERE purchase_id=$1",
    )
    .bind(purchase_id)
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(BillingError::ConflictingReplay)?;
    if lot.server_id != server
        || lot.checkout_id != checkout_id
        || lot.credit_bytes != credit_bytes
        || lot.price_minor != price_minor
    {
        return Err(BillingError::ConflictingReplay);
    }
    Ok(lot)
}

async fn settle_purchase(
    tx: &mut Tx<'_>,
    server: &str,
    account: &mut Account,
    purchase_id: &str,
    lot: PrepaidLot,
) -> Result<bool> {
    if lot.settled_at.is_some() {
        return Ok(false);
    }
    // A reversal can reach the relay before the original capture. Only the
    // non-reversed portion of that capture ever enters the spendable balance.
    let granted = lot.credit_bytes - lot.reversed_bytes;
    account
        .prepaid_bytes
        .checked_add(granted)
        .ok_or(BillingError::InvalidInput)?;
    change_prepaid(tx, server, account, granted, 0).await?;
    sqlx::query("UPDATE hosted_relay_billing_purchases SET settled_at=$1 WHERE purchase_id=$2")
        .bind(Utc::now().timestamp_millis())
        .bind(purchase_id)
        .execute(&mut **tx)
        .await?;
    Ok(true)
}

async fn reverse_purchase(
    tx: &mut Tx<'_>,
    server: &str,
    account: &mut Account,
    purchase_id: &str,
    lot: PrepaidLot,
    cumulative_reversed_minor: u64,
) -> Result<bool> {
    let reversed_minor = positive(cumulative_reversed_minor)?;
    if reversed_minor > lot.price_minor {
        return Err(BillingError::InvalidInput);
    }
    if reversed_minor <= lot.reversed_minor {
        return Ok(false);
    }
    let price = i128::from(lot.price_minor);
    let numerator = i128::from(lot.credit_bytes) * i128::from(reversed_minor);
    let reversed_bytes =
        i64::try_from((numerator + price - 1) / price).map_err(|_| BillingError::InvalidState)?;
    let loss = (lot.consumed_bytes - (lot.credit_bytes - reversed_bytes)).max(0);
    if lot.settled_at.is_some() {
        let previous = (lot.credit_bytes - lot.reversed_bytes - lot.consumed_bytes).max(0);
        let available = (lot.credit_bytes - reversed_bytes - lot.consumed_bytes).max(0);
        let removed = previous - available;
        let balance = account
            .prepaid_bytes
            .checked_sub(removed)
            .filter(|balance| *balance >= 0)
            .ok_or(BillingError::InvalidState)?;
        if account.prepaid_reserved > balance {
            close_active_leases(
                tx,
                server,
                account,
                LeaseSelection::Prepaid,
                ReservationStatus::Revoked,
            )
            .await?;
        }
        change_prepaid(tx, server, account, -removed, 0).await?;
    }
    sqlx::query(
        "UPDATE hosted_relay_billing_purchases
         SET reversed_minor=$1,reversed_bytes=$2,reversed_consumed_bytes=$3 WHERE purchase_id=$4",
    )
    .bind(reversed_minor)
    .bind(reversed_bytes)
    .bind(loss)
    .bind(purchase_id)
    .execute(&mut **tx)
    .await?;
    Ok(true)
}

async fn consume_prepaid_lots(tx: &mut Tx<'_>, server: &str, mut bytes: i64) -> Result<()> {
    let lots: Vec<(String, i64)> = sqlx::query_as(
        "SELECT purchase_id,credit_bytes-reversed_bytes-consumed_bytes
         FROM hosted_relay_billing_purchases
         WHERE server_id=$1 AND settled_at IS NOT NULL AND consumed_bytes < credit_bytes-reversed_bytes
         ORDER BY settled_at,purchase_id",
    )
    .bind(server)
    .fetch_all(&mut **tx)
    .await?;
    for (purchase_id, available) in lots {
        let charged = bytes.min(available);
        sqlx::query(
            "UPDATE hosted_relay_billing_purchases SET consumed_bytes=consumed_bytes+$1
             WHERE purchase_id=$2",
        )
        .bind(charged)
        .bind(purchase_id)
        .execute(&mut **tx)
        .await?;
        bytes -= charged;
        if bytes == 0 {
            return Ok(());
        }
    }
    Err(BillingError::InvalidState)
}

async fn apply_funding(
    tx: &mut Tx<'_>,
    server: &str,
    account: &mut Account,
    revision: u64,
    authorized_until: Option<DateTime<Utc>>,
    max_monthly_bytes: Option<u64>,
    terms: UsageTerms,
) -> Result<bool> {
    let revision = positive(revision)?;
    let funded_until = authorized_until.map(|time| time.timestamp_millis());
    let funded_cap = max_monthly_bytes.map(positive).transpose()?;
    if funded_until.is_some() != funded_cap.is_some() || terms.checkout_id.is_nil() {
        return Err(BillingError::InvalidInput);
    }
    validate_reference(&terms.rate_key)?;
    let checkout_id = terms.checkout_id.to_string();
    let revoking = funded_until.is_none();
    let active = account.funded_checkout_id.as_deref() == Some(checkout_id.as_str());
    let revoked_revision: Option<i64> = sqlx::query_scalar(
        "SELECT revision FROM hosted_relay_billing_usage_revocations
         WHERE server_id=$1 AND checkout_id=$2",
    )
    .bind(server)
    .bind(&checkout_id)
    .fetch_optional(&mut **tx)
    .await?;
    if let Some(previous) = revoked_revision
        && revision <= previous
    {
        return if !revoking && revision == previous {
            Err(BillingError::ConflictingReplay)
        } else {
            Ok(false)
        };
    }
    if !revoking || active {
        if revision < account.funding_revision {
            return Ok(false);
        }
        if revision == account.funding_revision {
            if !revoking
                && active
                && funded_until == account.funded_until
                && funded_cap == account.funded_cap
                && Some(terms.rate_key.as_str()) == account.funded_rate_key.as_deref()
            {
                return Ok(false);
            }
            return Err(BillingError::ConflictingReplay);
        }
    }
    if revoking {
        // Remember cancellation of an old or pending checkout without
        // disturbing a different mandate or its installation-wide revision.
        sqlx::query(
            "INSERT INTO hosted_relay_billing_usage_revocations(server_id,checkout_id,revision)
             VALUES ($1,$2,$3) ON CONFLICT(server_id,checkout_id)
             DO UPDATE SET revision=excluded.revision",
        )
        .bind(server)
        .bind(&checkout_id)
        .bind(revision)
        .execute(&mut **tx)
        .await?;
        if !active {
            return Ok(true);
        }
    }
    let funded_checkout_id = funded_until.map(|_| checkout_id.as_str());
    let funded_rate_key = funded_until.map(|_| terms.rate_key.as_str());
    // Use a single rate within a month so bytes already metered always count
    // accurately against the newly authorized spend limit.
    if let Some(rate) = funded_rate_key {
        let (month, _) = current_month(Utc::now())?;
        let usage = read_month(tx, server, month).await?;
        if usage
            .usage_rate_key
            .as_deref()
            .is_some_and(|original| original != rate)
        {
            return Err(BillingError::InvalidInput);
        }
    }
    // A tighter cap or a different rate invalidates the outstanding permits.
    // Duration changes otherwise affect only leases extending past the new end.
    // A replacement mandate, a revocation, or a different rate needs new consent.
    let checkout_changed = account.funded_checkout_id.is_some()
        && funded_checkout_id != account.funded_checkout_id.as_deref();
    let rate_changed =
        account.funded_rate_key.is_some() && funded_rate_key != account.funded_rate_key.as_deref();
    let needs_consent = checkout_changed || rate_changed;
    let cutoff = match (funded_until, funded_cap, account.funded_cap) {
        (Some(_), Some(cap), Some(previous_cap)) if cap < previous_cap || needs_consent => i64::MIN,
        (Some(until), _, _) => until,
        _ => i64::MIN,
    };
    close_active_leases(
        tx,
        server,
        account,
        LeaseSelection::UsageAfter(cutoff),
        ReservationStatus::Revoked,
    )
    .await?;
    let enabled = if needs_consent && account.mode == BillingMode::UsageBased.as_str() {
        0
    } else {
        account.enabled
    };
    sqlx::query(
        "UPDATE hosted_relay_billing_accounts
         SET funded_until=$1,funded_cap=$2,funding_revision=$3,funded_checkout_id=$4,funded_rate_key=$5,
             enabled=$6 WHERE server_id=$7",
    )
    .bind(funded_until)
    .bind(funded_cap)
    .bind(revision)
    .bind(funded_checkout_id)
    .bind(funded_rate_key)
    .bind(enabled)
    .bind(server)
    .execute(&mut **tx)
    .await?;
    Ok(true)
}

fn make_receipt(lease: &Lease, bytes: i64, total: i64, replayed: bool) -> Result<Receipt> {
    Ok(Receipt {
        recorded_bytes: unsigned(bytes)?,
        total_metered_bytes: unsigned(total)?,
        remaining_bytes: unsigned(
            lease
                .byte_limit
                .checked_sub(total)
                .ok_or(BillingError::InvalidState)?,
        )?,
        replayed,
    })
}

fn validate_reference(value: &str) -> Result<()> {
    if value.is_empty()
        || value.len() > 160
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b':'))
    {
        return Err(BillingError::InvalidInput);
    }
    Ok(())
}

fn current_month(now: DateTime<Utc>) -> Result<(i64, i64)> {
    let month_key = i64::from(now.year()) * 100 + i64::from(now.month());
    let (next_year, next_month) = if now.month() == 12 {
        (
            now.year()
                .checked_add(1)
                .ok_or(BillingError::InvalidState)?,
            1,
        )
    } else {
        (now.year(), now.month() + 1)
    };
    let end = Utc
        .with_ymd_and_hms(next_year, next_month, 1, 0, 0, 0)
        .single()
        .ok_or(BillingError::InvalidState)?;
    Ok((month_key, end.timestamp_millis()))
}

fn positive(value: u64) -> Result<i64> {
    i64::try_from(value)
        .ok()
        .filter(|value| *value > 0)
        .ok_or(BillingError::InvalidInput)
}

fn unsigned(value: i64) -> Result<u64> {
    u64::try_from(value).map_err(|_| BillingError::InvalidState)
}

fn timestamp(value: i64) -> Result<DateTime<Utc>> {
    Utc.timestamp_millis_opt(value)
        .single()
        .ok_or(BillingError::InvalidState)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeDelta;
    use sqlx::any::AnyPoolOptions;

    async fn fixture() -> anyhow::Result<(tempfile::TempDir, Billing)> {
        let workspace = tempfile::tempdir()?;
        let db = workspace.path().join("hosted-relay.sqlite");
        sqlx::any::install_default_drivers();
        let pool = AnyPoolOptions::new()
            .max_connections(4)
            .connect(&format!("sqlite://{}?mode=rwc", db.display()))
            .await?;
        Ok((workspace, Billing::initialize(pool).await?))
    }

    fn credit(server_id: Uuid, event: &str, purchase_id: &str, bytes: u64) -> VerifiedPayment {
        VerifiedPayment {
            server_id,
            event_id: event.to_string(),
            action: PaymentAction::PrepaidCredit {
                purchase_id: purchase_id.to_string(),
                checkout_id: Uuid::new_v5(&server_id, purchase_id.as_bytes()),
                credit_bytes: bytes,
                price_minor: 100,
            },
        }
    }

    fn funding(
        server_id: Uuid,
        event: &str,
        revision: u64,
        authorized_until: Option<DateTime<Utc>>,
    ) -> VerifiedPayment {
        checkout_funding(server_id, server_id, event, revision, authorized_until)
    }

    fn checkout_funding(
        server_id: Uuid,
        checkout_id: Uuid,
        event: &str,
        revision: u64,
        authorized_until: Option<DateTime<Utc>>,
    ) -> VerifiedPayment {
        VerifiedPayment {
            server_id,
            event_id: event.to_string(),
            action: PaymentAction::UsageAuthorization {
                revision,
                authorized_until,
                max_monthly_bytes: authorized_until.map(|_| 100),
                terms: UsageTerms {
                    checkout_id,
                    rate_key: "USD:100:100000".to_owned(),
                },
            },
        }
    }

    #[tokio::test]
    async fn prepaid_holds_and_idempotent_chunks_never_double_charge() -> anyhow::Result<()> {
        let (_workspace, billing) = fixture().await?;
        let server = Uuid::new_v4();
        let reservation = Uuid::new_v4();
        let until = Utc::now() + TimeDelta::minutes(15);
        let payment = credit(server, "event-1", "purchase-1", 100);
        assert!(billing.apply_payment(payment.clone()).await?.applied);
        assert!(billing.apply_payment(payment).await?.replayed);
        assert!(
            !billing
                .apply_payment(credit(server, "event-2", "purchase-1", 100))
                .await?
                .applied
        );
        assert!(matches!(
            billing
                .apply_payment(credit(Uuid::new_v4(), "event-3", "purchase-1", 100))
                .await,
            Err(BillingError::ConflictingReplay)
        ));

        billing
            .set_consent(server, true, BillingMode::Prepaid, Some(90))
            .await?;
        assert_eq!(
            billing
                .reserve(server, reservation, 60, until)
                .await?
                .status,
            ReservationStatus::Active
        );
        assert_eq!(
            billing
                .reserve(server, reservation, 60, until)
                .await?
                .limit_bytes,
            60
        );
        assert!(matches!(
            billing.reserve(server, Uuid::new_v4(), 35, until).await,
            Err(BillingError::MonthlyCapReached)
        ));
        let first = billing.meter(server, reservation, 1, 20).await?;
        assert!(!first.replayed);
        assert_eq!(first.remaining_bytes, 40);
        assert!(billing.meter(server, reservation, 1, 20).await?.replayed);
        assert!(matches!(
            billing.meter(server, reservation, 1, 21).await,
            Err(BillingError::ConflictingReplay)
        ));
        assert!(matches!(
            billing.meter(server, reservation, 3, 1).await,
            Err(BillingError::InvalidSequence)
        ));
        assert!(matches!(
            billing.meter(server, reservation, 2, 41).await,
            Err(BillingError::ReservationExhausted)
        ));
        assert_eq!(
            billing.release(server, reservation).await?.metered_bytes,
            20
        );
        assert_eq!(
            billing.release(server, reservation).await?.status,
            ReservationStatus::Released
        );
        assert!(billing.meter(server, reservation, 1, 20).await?.replayed);
        let summary = billing.summary(server).await?;
        assert_eq!(summary.prepaid_available_bytes, 80);
        assert_eq!(summary.monthly_metered_bytes, 20);
        assert_eq!(summary.monthly_reserved_bytes, 0);

        let next = Uuid::new_v4();
        billing.reserve(server, next, 70, until).await?;
        billing
            .set_consent(server, false, BillingMode::Prepaid, Some(90))
            .await?;
        assert!(matches!(
            billing.meter(server, next, 1, 1).await,
            Err(BillingError::ReservationUnavailable)
        ));
        billing
            .set_consent(server, true, BillingMode::Prepaid, Some(90))
            .await?;
        assert_eq!(
            billing.reserve(server, next, 70, until).await?.status,
            ReservationStatus::Revoked
        );
        assert_eq!(billing.summary(server).await?.prepaid_available_bytes, 80);
        Ok(())
    }

    #[tokio::test]
    async fn usage_funding_requires_an_owner_cap_and_rejects_stale_authorization()
    -> anyhow::Result<()> {
        let (_workspace, billing) = fixture().await?;
        let server = Uuid::new_v4();
        let lease = Uuid::new_v4();
        let until = Utc::now() + TimeDelta::hours(1);
        assert!(matches!(
            billing
                .set_consent(server, true, BillingMode::UsageBased, None)
                .await,
            Err(BillingError::InvalidInput)
        ));
        billing
            .set_consent(server, true, BillingMode::UsageBased, Some(100))
            .await?;
        assert!(matches!(
            billing.reserve(server, lease, 100, until).await,
            Err(BillingError::FundingUnavailable)
        ));
        let funded_until = until - TimeDelta::minutes(5);
        assert!(
            billing
                .apply_payment(funding(server, "auth-1", 1, Some(funded_until)))
                .await?
                .applied
        );
        let reservation = billing.reserve(server, lease, 100, until).await?;
        assert!(reservation.expires_at <= funded_until);
        assert_eq!(
            billing.meter(server, lease, 1, 13).await?.recorded_bytes,
            13
        );
        let extended = until + TimeDelta::minutes(30);
        billing
            .apply_payment(funding(server, "extend-2", 2, Some(extended)))
            .await?;
        assert_eq!(
            billing
                .meter(server, lease, 2, 1)
                .await?
                .total_metered_bytes,
            14
        );
        billing
            .apply_payment(funding(server, "revoke-3", 3, None))
            .await?;
        assert!(
            !billing
                .apply_payment(funding(server, "late-1", 1, Some(funded_until)))
                .await?
                .applied
        );
        assert!(matches!(
            billing.meter(server, lease, 3, 1).await,
            Err(BillingError::ReservationUnavailable)
        ));
        assert!(matches!(
            billing.reserve(server, Uuid::new_v4(), 1, until).await,
            Err(BillingError::ConsentDisabled)
        ));
        let summary = billing.summary(server).await?;
        assert_eq!(summary.prepaid_available_bytes, 0);
        assert_eq!(summary.monthly_usage_based_bytes, 14);
        assert_eq!(summary.monthly_metered_bytes, 14);
        assert_eq!(summary.monthly_reserved_bytes, 0);
        Ok(())
    }

    #[tokio::test]
    async fn owner_activation_pins_the_current_checkout_and_requires_reconsent_for_a_new_rate()
    -> anyhow::Result<()> {
        let (_workspace, billing) = fixture().await?;
        let server = Uuid::new_v4();
        let next_checkout = Uuid::new_v4();
        let until = Utc::now() + TimeDelta::minutes(10);
        let approve = |checkout, cap| {
            billing.set_owner_consent(
                server,
                true,
                BillingMode::UsageBased,
                Some(cap),
                Some(checkout),
            )
        };
        assert!(matches!(
            approve(server, 100).await,
            Err(BillingError::FundingUnavailable)
        ));
        billing
            .apply_payment(funding(server, "original-rate", 1, Some(until)))
            .await?;
        assert!(matches!(
            approve(next_checkout, 100).await,
            Err(BillingError::FundingUnavailable)
        ));
        assert!(matches!(
            approve(server, 101).await,
            Err(BillingError::FundingUnavailable)
        ));
        assert!(approve(server, 100).await?.enabled);
        let previous_lease = Uuid::new_v4();
        billing.reserve(server, previous_lease, 100, until).await?;

        billing
            .apply_payment(VerifiedPayment {
                server_id: server,
                event_id: "new-rate".to_owned(),
                action: PaymentAction::UsageAuthorization {
                    revision: 2,
                    authorized_until: Some(until),
                    max_monthly_bytes: Some(75),
                    terms: UsageTerms {
                        checkout_id: next_checkout,
                        rate_key: "USD:200:100000".to_owned(),
                    },
                },
            })
            .await?;
        assert!(matches!(
            billing.meter(server, previous_lease, 1, 1).await,
            Err(BillingError::ReservationUnavailable)
        ));
        assert!(matches!(
            billing.check_admission(server).await,
            Err(BillingError::ConsentDisabled)
        ));
        assert!(matches!(
            approve(server, 75).await,
            Err(BillingError::FundingUnavailable)
        ));
        let summary = approve(next_checkout, 75).await?;
        assert!(summary.enabled);
        assert_eq!(summary.funded_checkout_id, Some(next_checkout));
        Ok(())
    }

    #[tokio::test]
    async fn usage_consent_and_revocation_follow_the_checkout_identity() -> anyhow::Result<()> {
        let (_workspace, billing) = fixture().await?;
        let server = Uuid::new_v4();
        let replacement = Uuid::new_v4();
        let pending = Uuid::new_v4();
        let until = Utc::now() + TimeDelta::minutes(10);
        let event =
            |checkout, id, revision, until| checkout_funding(server, checkout, id, revision, until);
        let approve = |checkout| {
            billing.set_owner_consent(
                server,
                true,
                BillingMode::UsageBased,
                Some(100),
                Some(checkout),
            )
        };

        billing
            .apply_payment(event(server, "original", 1, Some(until)))
            .await?;
        approve(server).await?;
        let old_lease = Uuid::new_v4();
        billing.reserve(server, old_lease, 20, until).await?;

        billing
            .apply_payment(event(replacement, "replacement", 2, Some(until)))
            .await?;
        assert!(matches!(
            billing.meter(server, old_lease, 1, 1).await,
            Err(BillingError::ReservationUnavailable)
        ));
        assert!(matches!(
            billing.check_admission(server).await,
            Err(BillingError::ConsentDisabled)
        ));
        assert!(matches!(
            approve(server).await,
            Err(BillingError::FundingUnavailable)
        ));
        approve(replacement).await?;
        let lease = Uuid::new_v4();
        billing.reserve(server, lease, 20, until).await?;

        billing
            .apply_payment(event(server, "late-original-revocation", 4, None))
            .await?;
        billing
            .apply_payment(event(pending, "pending-revocation", 6, None))
            .await?;
        let delayed = billing
            .apply_payment(event(pending, "delayed-activation", 5, Some(until)))
            .await?;
        assert!(!delayed.applied);
        let summary = billing.summary(server).await?;
        assert!(summary.enabled);
        assert_eq!(summary.funded_checkout_id, Some(replacement));

        // Other checkouts' newer revocations do not block a valid renewal of
        // this checkout or disturb its already-authorized quota window.
        assert!(
            billing
                .apply_payment(event(
                    replacement,
                    "renew-current",
                    3,
                    Some(until + TimeDelta::minutes(5)),
                ))
                .await?
                .applied
        );
        assert_eq!(billing.meter(server, lease, 1, 1).await?.recorded_bytes, 1);
        billing
            .apply_payment(event(replacement, "revoke-current", 7, None))
            .await?;
        assert!(matches!(
            billing.meter(server, lease, 2, 1).await,
            Err(BillingError::ReservationUnavailable)
        ));
        assert!(matches!(
            billing.check_admission(server).await,
            Err(BillingError::ConsentDisabled)
        ));
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_reservations_serialize_prepaid_exposure() -> anyhow::Result<()> {
        let (_workspace, billing) = fixture().await?;
        let server = Uuid::new_v4();
        billing
            .apply_payment(credit(server, "payment", "purchase", 100))
            .await?;
        billing
            .set_consent(server, true, BillingMode::Prepaid, None)
            .await?;
        let until = Utc::now() + TimeDelta::minutes(10);
        let (first, second) = tokio::join!(
            billing.reserve(server, Uuid::new_v4(), 70, until),
            billing.reserve(server, Uuid::new_v4(), 70, until),
        );
        assert!(
            matches!(
                (&first, &second),
                (Ok(_), Err(BillingError::PrepaidCreditInsufficient))
                    | (Err(BillingError::PrepaidCreditInsufficient), Ok(_))
            ),
            "{first:?}, {second:?}"
        );
        let summary = billing.summary(server).await?;
        assert_eq!(summary.prepaid_reserved_bytes, 70);
        assert_eq!(summary.prepaid_available_bytes, 30);
        assert_eq!(summary.monthly_reserved_bytes, 70);
        Ok(())
    }
}
