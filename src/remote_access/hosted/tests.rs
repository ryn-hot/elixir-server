use super::*;
use axum::{
    body::{Body, to_bytes},
    http::Request,
};
use ed25519_dalek::{Signer, SigningKey};
use futures_util::{StreamExt, stream};
use tower::ServiceExt;

use crate::remote_access::{
    billing::{PaymentAction, VerifiedPayment},
    identity::InstallationIdentity,
    wire::Lane,
};

fn signed(
    path: &str,
    bytes: Bytes,
    nonce: Uuid,
    seconds: i64,
    mime: &str,
    sign: impl FnOnce(&[u8]) -> String,
    streaming: bool,
) -> Request<Body> {
    let proof = request_signature_payload(
        "POST",
        path,
        seconds,
        nonce,
        if streaming { &[] } else { &bytes },
    );
    Request::post(path)
        .header(REMOTE_TIME, seconds.to_string())
        .header(REMOTE_NONCE, nonce.to_string())
        .header(REMOTE_SIGNATURE, sign(&proof))
        .header(header::CONTENT_TYPE, mime)
        .body(Body::from(bytes))
        .unwrap()
}

#[tokio::test]
async fn opaque_paid_response_renews_quota_and_cannot_reuse_admission() -> Result<()> {
    sqlx::any::install_default_drivers();
    let pool = sqlx::any::AnyPoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    let provisioning_key = "isolated-provisioning-key-test-fixture";
    let state = Hosted::initialize(
        pool,
        HostedConfig {
            provisioning_key: provisioning_key.into(),
            paid_enabled: true,
            max_active: 2,
            max_active_per_home: 2,
            relay_bitrate_bps: 100_000_000,
            trusted_proxy_ip: None,
        },
    )
    .await?;
    let app = state.clone().router();
    let scratch = tempfile::tempdir()?;
    let home = InstallationIdentity::load_or_create(scratch.path())?;
    let public = home.public();
    let id = Uuid::parse_str(&public.installation_id)?;
    let route = |name: &str| format!("/v1/installations/{id}/{name}");
    assert_eq!(
        relay_availability(&state, id, false).await,
        RelayAvailability::HomeOffline
    );
    let enroll = Request::post(route("enroll"))
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, format!("Bearer {provisioning_key}"))
        .body(Body::from(
            serde_json::json!({"public_key": public.public_key}).to_string(),
        ))?;
    assert_eq!(
        app.clone().oneshot(enroll).await?.status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        relay_availability(&state, id, true).await,
        RelayAvailability::OwnerSetupRequired
    );

    state
        .inner
        .billing
        .set_consent(id, true, BillingMode::Prepaid, None)
        .await?;
    assert_eq!(
        relay_availability(&state, id, true).await,
        RelayAvailability::AllowanceExhausted
    );
    let credit = 3 * 1024 * 1024;
    state
        .inner
        .billing
        .apply_payment(VerifiedPayment {
            event_id: "test-topup".into(),
            server_id: id,
            action: PaymentAction::PrepaidCredit {
                purchase_id: "test-purchase".into(),
                checkout_id: id,
                price_minor: 100,
                credit_bytes: credit,
            },
        })
        .await?;
    assert_eq!(
        relay_availability(&state, id, true).await,
        RelayAvailability::Ready
    );
    let before = state.inner.billing.summary(id).await?;
    assert_eq!(before.prepaid_available_bytes, credit);
    assert_eq!(before.monthly_reserved_bytes, 0);
    assert_eq!(before.monthly_metered_bytes, 0);

    let device = SigningKey::from_bytes(&[51; 32]);
    let sign_device = |message: &[u8]| URL_SAFE_NO_PAD.encode(device.sign(message).to_bytes());
    let now = Utc::now().timestamp();
    let grant = home.issue_lookup_grant(
        &URL_SAFE_NO_PAD.encode(device.verifying_key().as_bytes()),
        now,
    )?;
    let admission = RelayAdmission {
        installation_id: id,
        device_id: grant.payload.grant_id,
        session: RelaySessionBinding {
            account_session_id: Uuid::new_v4(),
            profile_id: Uuid::new_v4(),
            capability_revision: 4,
            profile_selection_revision: 6,
        },
        nonce: Uuid::new_v4(),
        issued_at: now,
        expires_at: now + 60,
        allowance_bytes: credit,
    };
    let token = sign_admission(&admission, |bytes| home.sign_bytes(bytes))?;
    let request_bytes = Bytes::from(
        serde_json::json!({
            "device_grant": serde_json::to_string(&grant)?,
            "lane": "paid",
            "opaque_request": "YWJj",
            "admission": token,
        })
        .to_string(),
    );
    let poll = signed(
        &route("poll"),
        Bytes::new(),
        Uuid::new_v4(),
        now,
        "application/json",
        |bytes| home.sign_bytes(bytes),
        false,
    );
    let poll = tokio::spawn(app.clone().oneshot(poll));
    tokio::time::timeout(Duration::from_secs(5), async {
        while !state.inner.runtime.online(id) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await?;

    let request_nonce = Uuid::new_v4();
    let viewer = signed(
        &route("relay"),
        request_bytes.clone(),
        request_nonce,
        now,
        "application/json",
        sign_device,
        false,
    );
    let viewer = app.clone().oneshot(viewer).await?;
    assert_eq!(viewer.status(), StatusCode::OK);
    let poll = poll.await??;
    assert_eq!(poll.status(), StatusCode::OK);
    let dispatch: Dispatch = serde_json::from_slice(&to_bytes(poll.into_body(), 96_000).await?)?;
    assert_eq!(dispatch.device_id, admission.device_id);
    assert_eq!(dispatch.session, Some(admission.session));
    assert_eq!(dispatch.lane, Lane::Paid);
    assert_eq!(dispatch.opaque_request, "YWJj");

    let reply = Bytes::from(vec![0xBE; 2 * 1024 * 1024 + 123]);
    let respond = signed(
        &route(&format!("responses/{}", dispatch.request_id)),
        reply.clone(),
        Uuid::new_v4(),
        now,
        "application/octet-stream",
        |bytes| home.sign_bytes(bytes),
        true,
    );
    let consume = tokio::spawn(to_bytes(viewer.into_body(), reply.len()));
    assert_eq!(
        app.clone().oneshot(respond).await?.status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(consume.await??, reply);
    let after = state.inner.billing.summary(id).await?;
    assert_eq!(after.monthly_metered_bytes, reply.len() as u64);
    assert_eq!(
        after.prepaid_available_bytes + after.prepaid_reserved_bytes + reply.len() as u64,
        credit
    );

    let replay = signed(
        &route("relay"),
        request_bytes.clone(),
        request_nonce,
        now,
        "application/json",
        sign_device,
        false,
    );
    assert_eq!(
        app.clone().oneshot(replay).await?.status(),
        StatusCode::CONFLICT
    );
    let stale = signed(
        &route("relay"),
        request_bytes,
        Uuid::new_v4(),
        now,
        "application/json",
        sign_device,
        false,
    );
    assert_eq!(
        app.clone().oneshot(stale).await?.status(),
        StatusCode::CONFLICT
    );

    // Revoke a paid stream after one chunk while the home still has its
    // response upload open. No further bytes may reach the viewer or ledger.
    let admission = RelayAdmission {
        nonce: Uuid::new_v4(),
        ..admission
    };
    let token = sign_admission(&admission, |bytes| home.sign_bytes(bytes))?;
    let request = Bytes::from(
        serde_json::json!({
            "device_grant": serde_json::to_string(&grant)?,
            "lane": "paid",
            "opaque_request": "YWJj",
            "admission": token,
        })
        .to_string(),
    );
    let viewer = signed(
        &route("relay"),
        request,
        Uuid::new_v4(),
        now,
        "application/json",
        sign_device,
        false,
    );
    let viewer = app.clone().oneshot(viewer).await?;
    assert_eq!(viewer.status(), StatusCode::OK);
    let poll = signed(
        &route("poll"),
        Bytes::new(),
        Uuid::new_v4(),
        now,
        "application/json",
        |bytes| home.sign_bytes(bytes),
        false,
    );
    let poll = app.clone().oneshot(poll).await?;
    assert_eq!(poll.status(), StatusCode::OK);
    let dispatch: Dispatch = serde_json::from_slice(&to_bytes(poll.into_body(), 96_000).await?)?;
    let chunk = Bytes::from_static(b"synthetic relay frame before revocation");
    let upload = signed(
        &route(&format!("responses/{}", dispatch.request_id)),
        Bytes::new(),
        Uuid::new_v4(),
        now,
        "application/octet-stream",
        |bytes| home.sign_bytes(bytes),
        true,
    )
    .map(|_| {
        Body::from_stream(
            stream::iter([Ok::<_, std::io::Error>(chunk.clone())]).chain(stream::pending()),
        )
    });
    let upload = tokio::spawn(app.clone().oneshot(upload));
    let mut reader = viewer.into_body().into_data_stream();
    let first = tokio::time::timeout(Duration::from_secs(5), reader.next())
        .await?
        .context("expected first relay frame")??;
    assert_eq!(first, chunk);
    let revoke = signed(
        &route("revocations"),
        Bytes::from(serde_json::json!({ "device_id": grant.payload.grant_id }).to_string()),
        Uuid::new_v4(),
        now,
        "application/json",
        |bytes| home.sign_bytes(bytes),
        false,
    );
    assert_eq!(app.oneshot(revoke).await?.status(), StatusCode::NO_CONTENT);
    let terminal = tokio::time::timeout(Duration::from_secs(5), reader.next()).await?;
    assert!(matches!(terminal, Some(Err(_))));
    let response = tokio::time::timeout(Duration::from_secs(5), upload).await???;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let metered = state.inner.billing.summary(id).await?;
    assert_eq!(
        metered.monthly_metered_bytes,
        (reply.len() + chunk.len()) as u64
    );
    Ok(())
}
