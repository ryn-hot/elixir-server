use std::{
    collections::BTreeMap,
    io::Result as IoResult,
    path::Path,
    sync::{Arc, Mutex},
};

use anyhow::ensure;
use axum::{
    Json, Router,
    extract::{OriginalUri, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::post,
};
use chrono::{TimeDelta, Utc};
use rustls::{
    ServerConfig,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};
use serde_json::{Value, json};
use tokio::{net::TcpListener, process::Command, task::JoinHandle};
use tokio_rustls::TlsAcceptor;
use uuid::Uuid;

use super::{
    BillingError, BillingMode, Callback, CallbackAction, CheckoutRequest, PaymentError,
    PortalRequest, deliver, fixture_config, fixture_with_config,
};

const CUSTOMER: &str = "provider-customer";
const SESSION: &str = "provider-usage-session";
const CHECKOUT_URL: &str = "https://checkout.payment.example/pay/usage";
const PORTAL_URL: &str = "https://checkout.payment.example/manage";

#[derive(Default)]
struct Captured {
    checkout_calls: Vec<(String, Value)>,
    usage_calls: Vec<(String, Value)>,
    recorded_usage: BTreeMap<String, u64>,
}

#[derive(Clone)]
struct Adapter {
    installation: Uuid,
    checkout: Uuid,
    portal: Uuid,
    captured: Arc<Mutex<Captured>>,
}

async fn mock_gateway(
    State(adapter): State<Adapter>,
    OriginalUri(path): OriginalUri,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    assert_eq!(
        headers[header::AUTHORIZATION],
        "Bearer operator-test-bearer-credential"
    );
    let key = headers["idempotency-key"].to_str().unwrap();
    let mut captured = adapter.captured.lock().unwrap();
    match path.path() {
        "/v1/checkout/sessions" => {
            assert_eq!(key, format!("elixir-relay-checkout-{}", adapter.checkout));
            assert_eq!(body["request_id"], json!(adapter.checkout));
            assert_eq!(body["installation_id"], json!(adapter.installation));
            assert_eq!(body["plan_id"], "usage_v1");
            assert_eq!(body["mode"], "usage_based");
            assert_eq!(body["currency"], "USD");
            assert_eq!(body["price_minor"], 3);
            assert_eq!(body["unit_bytes"], 100);
            assert_eq!(body["monthly_cap_minor"], 10);
            assert_eq!(body["monthly_cap_bytes"], 333);
            captured.checkout_calls.push((key.to_owned(), body.clone()));
            if captured.checkout_calls.len() == 1 {
                // The adapter created the session, but the relay lost the reply.
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
            Json(json!({
                "request_id": adapter.checkout,
                "installation_id": adapter.installation,
                "provider_session_id": SESSION,
                "url": CHECKOUT_URL,
                "expires_at": body["expires_at"],
            }))
            .into_response()
        }
        "/v1/portal/sessions" => {
            assert_eq!(key, format!("elixir-relay-portal-{}", adapter.portal));
            assert_eq!(body["request_id"], json!(adapter.portal));
            assert_eq!(body["installation_id"], json!(adapter.installation));
            assert_eq!(body["provider_customer_id"], CUSTOMER);
            Json(json!({
                "request_id": adapter.portal,
                "installation_id": adapter.installation,
                "url": PORTAL_URL,
                "expires_at": Utc::now().timestamp() + 300,
            }))
            .into_response()
        }
        "/v1/usage" => {
            assert!(key.starts_with("elixir-relay-usage-"));
            captured.usage_calls.push((key.to_owned(), body.clone()));
            let events = body["events"].as_array().unwrap();
            assert_eq!(events.len(), 1);
            let event = &events[0];
            assert_eq!(event["installation_id"], json!(adapter.installation));
            assert_eq!(event["provider_customer_id"], CUSTOMER);
            assert_eq!(event["provider_session_id"], SESSION);
            assert_eq!(event["plan_id"], "usage_v1");
            assert_eq!(event["mode"], "usage_based");
            assert_eq!(event["currency"], "USD");
            assert_eq!(event["price_minor"], 3);
            assert_eq!(event["unit_bytes"], 100);
            let id = event["event_id"].as_str().unwrap();
            let bytes = event["bytes"].as_u64().unwrap();
            assert_eq!(bytes, 50);
            let deduplicated = captured
                .recorded_usage
                .entry(id.to_owned())
                .or_insert(bytes);
            assert_eq!(*deduplicated, bytes);
            if captured.usage_calls.len() == 1 {
                // The adapter saved the usage event, then lost its acknowledgement.
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
            Json(json!({"accepted_event_ids": [id]})).into_response()
        }
        _ => StatusCode::NOT_FOUND.into_response(),
    }
}

struct LoopbackAdapter {
    origin: String,
    certificates: tempfile::TempDir,
    http: JoinHandle<IoResult<()>>,
    tls: JoinHandle<()>,
}

impl LoopbackAdapter {
    async fn start(adapter: Adapter) -> anyhow::Result<Self> {
        let certificates = tempfile::tempdir()?;
        let generator = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../fixtures/live/origin-suite/scripts/generate_test_certificates.sh");
        let status = Command::new("sh")
            .arg(generator)
            .arg(certificates.path())
            .status()
            .await?;
        ensure!(
            status.success(),
            "could not generate loopback TLS test certificates"
        );
        let cert = CertificateDer::from_pem_file(certificates.path().join("valid.crt"))?;
        let key = PrivateKeyDer::from_pem_file(certificates.path().join("valid.key"))?;
        let tls_config =
            ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
                .with_safe_default_protocol_versions()?
                .with_no_client_auth()
                .with_single_cert(vec![cert], key)?;

        let http_listener = TcpListener::bind("127.0.0.1:0").await?;
        let http_address = http_listener.local_addr()?;
        let tls_listener = TcpListener::bind("127.0.0.1:0").await?;
        let tls_address = tls_listener.local_addr()?;
        let origin = format!("https://localhost:{}", tls_address.port());
        let app = Router::new()
            .route("/v1/checkout/sessions", post(mock_gateway))
            .route("/v1/portal/sessions", post(mock_gateway))
            .route("/v1/usage", post(mock_gateway))
            .with_state(adapter);
        let http = tokio::spawn(async move { axum::serve(http_listener, app).await });
        let acceptor = TlsAcceptor::from(Arc::new(tls_config));
        let tls = tokio::spawn(async move {
            while let Ok((stream, _)) = tls_listener.accept().await {
                let acceptor = acceptor.clone();
                tokio::spawn(async move {
                    if let Ok(mut tls) = acceptor.accept(stream).await
                        && let Ok(mut http) = tokio::net::TcpStream::connect(http_address).await
                    {
                        let _ = tokio::io::copy_bidirectional(&mut tls, &mut http).await;
                    }
                });
            }
        });
        Ok(Self {
            origin,
            certificates,
            http,
            tls,
        })
    }
}

impl Drop for LoopbackAdapter {
    fn drop(&mut self) {
        self.http.abort();
        self.tls.abort();
    }
}

#[tokio::test]
async fn gateway_contract_checkout_activation_portal_and_usage_retry() -> anyhow::Result<()> {
    let adapter = Adapter {
        installation: Uuid::new_v4(),
        checkout: Uuid::new_v4(),
        portal: Uuid::new_v4(),
        captured: Arc::new(Mutex::new(Captured::default())),
    };
    let loopback = LoopbackAdapter::start(adapter.clone()).await?;
    let installation = adapter.installation;
    let checkout_id = adapter.checkout;
    let request = || CheckoutRequest {
        request_id: checkout_id,
        plan_id: "usage".to_owned(),
        monthly_cap_minor: Some(10),
    };

    let mut config = fixture_config()?;
    config.api_origin = loopback.origin.clone();
    let (_untrusted_database, untrusted) = fixture_with_config(config).await?;
    assert!(matches!(
        untrusted.checkout(installation, request()).await,
        Err(PaymentError::ProviderUnavailable)
    ));
    assert!(adapter.captured.lock().unwrap().checkout_calls.is_empty());

    let mut config = fixture_config()?;
    config.api_origin = loopback.origin.clone();
    config.api_ca_pem_file = Some(loopback.certificates.path().join("ca.crt"));
    let (_directory, mut payments) = fixture_with_config(config).await?;
    assert!(matches!(
        payments.checkout(installation, request()).await,
        Err(PaymentError::ProviderUnavailable)
    ));
    // Retiring the configured offer must not invalidate its stored checkout.
    payments.plans.remove("usage");
    let checkout = payments.checkout(installation, request()).await?;
    assert_eq!(checkout.url, CHECKOUT_URL);
    assert_eq!(checkout.checkout.status, "pending");
    assert_eq!(checkout.checkout.monthly_cap_bytes, Some(333));
    assert_eq!(checkout.checkout.currency, "USD");
    assert_eq!(checkout.checkout.price_minor, 3);
    assert_eq!(checkout.checkout.unit_bytes, 100);
    assert!(matches!(
        payments
            .require_completed_checkout(installation, checkout_id, BillingMode::UsageBased)
            .await,
        Err(PaymentError::FundingUnavailable)
    ));
    assert!(
        payments
            .billing
            .set_owner_consent(
                installation,
                true,
                BillingMode::UsageBased,
                Some(333),
                Some(checkout_id)
            )
            .await
            .is_err()
    );

    let now = Utc::now();
    let authorization = Callback {
        event_id: "mock-authorization-1".to_owned(),
        request_id: checkout_id,
        installation_id: installation,
        provider_session_id: SESSION.to_owned(),
        provider_customer_id: CUSTOMER.to_owned(),
        provider_plan_id: "usage_v1".to_owned(),
        currency: "USD".to_owned(),
        price_minor: 3,
        unit_bytes: 100,
        monthly_cap_minor: Some(10),
        action: CallbackAction::UsageAuthorization {
            revision: 1,
            authorized_until: Some(now + TimeDelta::hours(1)),
        },
    };
    deliver(&payments, &authorization).await??;
    payments
        .require_completed_checkout(installation, checkout_id, BillingMode::UsageBased)
        .await?;
    assert!(matches!(
        payments.billing.check_admission(installation).await,
        Err(BillingError::ConsentDisabled)
    ));
    assert!(
        payments
            .billing
            .set_owner_consent(
                installation,
                true,
                BillingMode::UsageBased,
                Some(334),
                Some(checkout_id)
            )
            .await
            .is_err()
    );
    let activated = payments
        .billing
        .set_owner_consent(
            installation,
            true,
            BillingMode::UsageBased,
            Some(333),
            Some(checkout_id),
        )
        .await?;
    assert!(activated.enabled);

    let portal = payments
        .portal(
            installation,
            PortalRequest {
                request_id: adapter.portal,
            },
        )
        .await?;
    assert_eq!(portal.url, PORTAL_URL);

    let lease = Uuid::new_v4();
    payments
        .billing
        .reserve(installation, lease, 50, now + TimeDelta::minutes(5))
        .await?;
    payments.billing.meter(installation, lease, 1, 50).await?;
    assert!(matches!(
        payments.flush_usage().await,
        Err(PaymentError::ProviderUnavailable)
    ));
    sqlx::query("UPDATE hosted_relay_billing_usage_receipts SET available_at=0")
        .execute(&payments.pool)
        .await?;
    assert_eq!(payments.flush_usage().await?, 1);
    assert_eq!(payments.flush_usage().await?, 0);

    let captured = adapter.captured.lock().unwrap();
    assert_eq!(captured.checkout_calls.len(), 2);
    assert_eq!(captured.checkout_calls[0], captured.checkout_calls[1]);
    assert_eq!(captured.usage_calls.len(), 2);
    assert_eq!(captured.usage_calls[0], captured.usage_calls[1]);
    assert_eq!(captured.recorded_usage.values().copied().sum::<u64>(), 50);
    Ok(())
}
