use std::time::{Duration, UNIX_EPOCH};

use anyhow::{Context, Result, ensure};
use axum::{
    Router,
    body::{self, Body},
    http::{Method, Request, Response, StatusCode, header},
};
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use chrono::Utc;
use ed25519_dalek::{Signer, SigningKey};
use serde_json::{Value, json};
use tempfile::TempDir;
use tower::ServiceExt;
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::{
    artwork::ArtworkService,
    auth::AuthService,
    config::{DatabaseConfig, Settings, SignupMode},
    db::Database,
    extensions::ExtensionManager,
    http::router,
    library::LinkerService,
    media::ffprobe::{Format, MediaMetadata, Stream},
    metadata::MetadataService,
    playback::{
        plan::{Delivery, PlaybackMode},
        probe::normalize_ffprobe_metadata,
    },
    secrets::SecretsManager,
    state::AppState,
};

use super::{
    billing::{Billing, BillingMode, PaymentAction, VerifiedPayment},
    home::process_dispatch,
    hosted::{
        Dispatch, Hosted, HostedConfig, REMOTE_NONCE, REMOTE_SIGNATURE, REMOTE_TIME,
        request_signature_payload,
    },
    identity::{InstallationPublic, SignedLookupGrant, verify_device_signature},
    wire::{
        Lane, RelayRequest, RelayResponseHead, ResponseFrames, create_exchange, exchange_key,
        pairing_transcript, seal_request,
    },
};

const SERVICE: &str = "https://relay.example.test/";
const STEP_TIMEOUT: Duration = Duration::from_secs(8);
const CONTROL_BODY_LIMIT: usize = 96 * 1024;
const CREDIT_BYTES: u64 = 2 * 1024 * 1024;
const MOVIE_BYTES: &[u8] = b"0123456789";

struct RoundTrip {
    _temporary: TempDir,
    state: AppState,
    home: Router,
    relay: Router,
    billing: Billing,
    installation: Uuid,
    grant: SignedLookupGrant,
    device: SigningKey,
    exchange: Zeroizing<[u8; 32]>,
    bearer: String,
}

impl RoundTrip {
    async fn new() -> Result<Self> {
        let temporary = tempfile::tempdir()?;
        let root = temporary.path();
        let database = DatabaseConfig {
            url: "sqlite::memory:".into(),
            max_connections: 1,
            connect_timeout_seconds: 5,
        };
        let mut settings = Settings::default();
        settings.database = database.clone();
        settings.library.local_root = root.join("media").display().to_string();
        settings.library.artwork_cache_dir = root.join("artwork").display().to_string();
        settings.extensions.storage_root = root.join("extension-storage").display().to_string();
        settings.auth.signup = SignupMode::Open;
        settings.auth.access_token_secret =
            format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
        settings.secrets.master_key = Some(STANDARD.encode([21_u8; 32]));
        settings.playback.hardware_acceleration_enabled = false;
        settings.playback.performance_benchmark_enabled = false;
        settings.playback.allow_direct_stream = false;
        settings.playback.allow_audio_transcode = false;
        settings.playback.allow_video_transcode = false;
        settings.remote_access.enabled = true;
        settings.remote_access.service_url = Some(SERVICE.to_owned());

        let home_database = Database::connect(&database).await?;
        home_database.run_migrations().await?;
        let auth = AuthService::new(settings.auth.clone())?;
        let metadata = MetadataService::new(settings.metadata.clone())?;
        let linkers = LinkerService::new(settings.classifier.clone())?;
        let artwork = ArtworkService::new(
            settings.library.artwork_cache_dir.clone(),
            settings.metadata.request_timeout_seconds,
        )?;
        let secrets = SecretsManager::from_settings(&settings)?;
        let state = AppState::new(
            settings,
            home_database,
            auth,
            ExtensionManager::new(),
            metadata,
            linkers,
            artwork,
            secrets,
        );
        *state.playback_host_fingerprint.write().await = Some("relay-roundtrip-fixture".to_owned());
        let home = router(state.clone());

        let signed_up = call(&home, home_json(Method::POST, "/api/v1/auth/signup", None, json!({
            "email": "relay-roundtrip-owner@example.test", "password": "fixture-remote-roundtrip-password",
        }))?).await?;
        ensure!(signed_up.status().is_success(), "fixture signup failed");
        let bearer = read_json(signed_up).await?["access_token"]
            .as_str()
            .context("fixture bearer")?
            .to_owned();
        let session = call(
            &home,
            Request::get("/api/v1/auth/session")
                .header(header::AUTHORIZATION, format!("Bearer {bearer}"))
                .body(Body::empty())?,
        )
        .await?;
        assert_eq!(session.status(), StatusCode::OK);
        let session = read_json(session).await?;
        let home_id = session["home_id"].as_str().context("fixture home")?;
        let public = state.remote_access.identity()?.public();
        let installation = Uuid::parse_str(&public.installation_id)?;

        let hosted_database = Database::connect(&database).await?;
        let provisioning_key = format!("isolated-fixture-provisioning-{}", Uuid::new_v4());
        let hosted = Hosted::initialize(
            hosted_database.pool.clone(),
            HostedConfig {
                provisioning_key: provisioning_key.clone(),
                paid_enabled: true,
                max_active: 4,
                max_active_per_home: 4,
                relay_bitrate_bps: 10_000_000,
                trusted_proxy_ip: None,
            },
        )
        .await?;
        let relay = hosted.router();
        let enrolled = call(
            &relay,
            home_json(
                Method::POST,
                &route(installation, "enroll"),
                Some(&provisioning_key),
                json!({"public_key": public.public_key}),
            )?,
        )
        .await?;
        assert_eq!(enrolled.status(), StatusCode::NO_CONTENT);
        // The in-process relay router accepted enrollment. Record its result
        // locally rather than dialing the fixture's service URL.
        sqlx::query("INSERT INTO remote_access_enrollment(singleton,home_id,service_origin) VALUES (1,$1,$2)")
            .bind(home_id).bind(SERVICE).execute(&state.db_pool).await?;

        let device = SigningKey::from_bytes(&[18_u8; 32]);
        let (private, device_exchange) = create_exchange()?;
        let paired = call(
            &home,
            home_json(
                Method::POST,
                "/api/v1/remote-access/pair",
                Some(&bearer),
                json!({
                    "label": "Isolated desktop",
                    "device_public_key": URL_SAFE_NO_PAD.encode(device.verifying_key().to_bytes()),
                    "device_exchange_key": device_exchange,
                }),
            )?,
        )
        .await?;
        assert_eq!(paired.status(), StatusCode::OK);
        let paired = read_json(paired).await?;
        let identity: InstallationPublic = serde_json::from_value(paired["identity"].clone())?;
        assert_eq!(identity, public);
        let grant: SignedLookupGrant = serde_json::from_value(paired["grant"].clone())?;
        identity.verify_lookup_grant(&grant, Utc::now().timestamp())?;
        let home_exchange = paired["home_exchange_key"]
            .as_str()
            .context("fixture exchange key")?;
        verify_device_signature(
            &identity.public_key,
            &pairing_transcript(
                installation,
                grant.payload.grant_id,
                &device_exchange,
                home_exchange,
            ),
            paired["exchange_signature"]
                .as_str()
                .context("fixture exchange signature")?,
        )?;
        let exchange = exchange_key(private, home_exchange, installation, grant.payload.grant_id)?;

        let billing = Billing::initialize(hosted_database.pool).await?;
        billing
            .set_consent(installation, true, BillingMode::Prepaid, None)
            .await?;
        billing
            .apply_payment(VerifiedPayment {
                server_id: installation,
                event_id: "isolated-prepaid-event".to_owned(),
                action: PaymentAction::PrepaidCredit {
                    purchase_id: "isolated-prepaid-purchase".to_owned(),
                    credit_bytes: CREDIT_BYTES,
                    checkout_id: installation,
                    price_minor: 100,
                },
            })
            .await?;

        Ok(Self {
            _temporary: temporary,
            state,
            home,
            relay,
            billing,
            installation,
            grant,
            device,
            exchange,
            bearer,
        })
    }

    fn request(
        &self,
        method: &str,
        uri: &str,
        authenticated: bool,
        json: Option<Value>,
    ) -> Result<RelayRequest> {
        let mut headers = Vec::new();
        if authenticated {
            headers.push((
                "authorization".to_owned(),
                format!("Bearer {}", self.bearer),
            ));
        }
        let body = if let Some(json) = json {
            headers.push(("content-type".to_owned(), "application/json".to_owned()));
            URL_SAFE_NO_PAD.encode(serde_json::to_vec(&json)?)
        } else {
            String::new()
        };
        Ok(RelayRequest {
            id: Uuid::new_v4(),
            issued_at: Utc::now().timestamp(),
            method: method.to_owned(),
            path: uri.to_owned(),
            headers,
            body,
        })
    }

    fn viewer_request(&self, suffix: &str, request: Value) -> Result<Request<Body>> {
        let mut request = request;
        request["device_grant"] = serde_json::to_string(&self.grant)?.into();
        let path = route(self.installation, suffix);
        let body = serde_json::to_vec(&request)?;
        signed_post(
            &path,
            &body,
            Body::from(body.clone()),
            "application/json",
            |bytes| URL_SAFE_NO_PAD.encode(self.device.sign(bytes).to_bytes()),
        )
    }

    fn home_post(
        &self,
        suffix: &str,
        signed_body: &[u8],
        body: Body,
        content_type: &str,
    ) -> Result<Request<Body>> {
        let identity = self.state.remote_access.identity()?;
        signed_post(
            &route(self.installation, suffix),
            signed_body,
            body,
            content_type,
            |bytes| identity.sign_bytes(bytes),
        )
    }

    async fn wait_for_poll(&self) -> Result<()> {
        // Poll renewal is signed and asynchronous. Observe readiness through
        // the real paired lookup rather than a fixed sleep or runtime internals.
        for _ in 0..40 {
            let response = call(&self.relay, self.viewer_request("lookup", json!({}))?).await?;
            assert_eq!(response.status(), StatusCode::OK);
            if read_json(response).await?["home_online"] == true {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        anyhow::bail!("fixture home did not start polling")
    }

    async fn exchange(
        &self,
        lane: Lane,
        request: RelayRequest,
        admission: Option<&str>,
    ) -> Result<(u16, Value, usize)> {
        let (head, plaintext, wire_size) = self.exchange_bytes(lane, request, admission).await?;
        Ok((head.status, serde_json::from_slice(&plaintext)?, wire_size))
    }

    async fn exchange_bytes(
        &self,
        lane: Lane,
        request: RelayRequest,
        admission: Option<&str>,
    ) -> Result<(RelayResponseHead, Vec<u8>, usize)> {
        let poll = self.home_post("poll", &[], Body::empty(), "application/json")?;
        let relay = self.relay.clone();
        let polling = tokio::spawn(async move { call(&relay, poll).await });
        self.wait_for_poll().await?;
        let ciphertext = seal_request(
            &self.exchange,
            self.installation,
            self.grant.payload.grant_id,
            lane,
            &request,
        )?;
        let viewer = call(
            &self.relay,
            self.viewer_request(
                "relay",
                json!({
                    "lane": lane, "opaque_request": ciphertext, "admission": admission,
                }),
            )?,
        )
        .await?;
        assert_eq!(viewer.status(), StatusCode::OK);
        assert_eq!(
            viewer.headers()[header::CONTENT_TYPE],
            "application/octet-stream"
        );
        let dispatch = tokio::time::timeout(STEP_TIMEOUT, polling).await???;
        assert_eq!(dispatch.status(), StatusCode::OK);
        let dispatch: Dispatch = serde_json::from_value(read_json(dispatch).await?)?;
        assert_eq!(dispatch.device_id, self.grant.payload.grant_id);
        assert_eq!(dispatch.lane, lane);

        let response_id = dispatch.request_id;
        let identity = self.state.remote_access.identity()?;
        let outgoing = process_dispatch(&self.state, &self.home, identity, dispatch).await?;
        let upload = self.home_post(
            &format!("responses/{response_id}"),
            &[],
            Body::new(outgoing),
            "application/octet-stream",
        )?;
        // The hosted relay has a two-frame buffer. Read the viewer body while
        // uploading the home response, just as the independent peers do.
        let (ack, encrypted) = tokio::time::timeout(STEP_TIMEOUT, async {
            let (ack, encrypted) = tokio::join!(
                call(&self.relay, upload),
                body::to_bytes(viewer.into_body(), CONTROL_BODY_LIMIT),
            );
            Ok::<_, anyhow::Error>((ack?, encrypted?))
        })
        .await??;
        assert_eq!(ack.status(), StatusCode::NO_CONTENT);
        let (head, plaintext) = decrypt_reply(
            ResponseFrames::new(
                self.exchange.clone(),
                self.installation,
                self.grant.payload.grant_id,
                lane,
                request.id,
            ),
            &encrypted,
        )?;
        Ok((head, plaintext, encrypted.len()))
    }

    async fn admit_playback(&self, movie: Uuid) -> Result<String> {
        let (status, checked, _) = self
            .exchange(
                Lane::Control,
                self.request("POST", "/api/v1/remote-access/path-check", false, None)?,
                None,
            )
            .await?;
        assert_eq!(status, 200);
        let (status, admitted, _) = self
            .exchange(
                Lane::Control,
                self.request(
                    "POST",
                    "/api/v1/remote-access/admit",
                    true,
                    Some(json!({
                        "challenge": checked["challenge"], "item": {"kind":"movie", "id":movie},
                    })),
                )?,
                None,
            )
            .await?;
        assert_eq!(status, 200);
        Ok(admitted["admission"]
            .as_str()
            .context("paid playback admission")?
            .to_owned())
    }

    async fn verify_hls_delivery(&self, movie: Uuid, session: Uuid) -> Result<usize> {
        // Reuse the authenticated relay session with the artifacts a remux job would produce.
        let token: String = sqlx::query_scalar(
            "UPDATE playback_sessions SET mode = 'direct_stream', playback_plan_json = $1
             WHERE id = $2 AND relay_grant_id = $3 AND mode = 'direct_play' AND state = 'active'
             RETURNING token",
        )
        .bind(json!({"delivery": "hls_fmp4"}).to_string())
        .bind(session.to_string())
        .bind(self.grant.payload.grant_id.to_string())
        .fetch_one(&self.state.db_pool)
        .await?;
        let dir = self._temporary.path().join("relay-hls");
        tokio::fs::create_dir(&dir).await?;
        let artifacts: [(&str, &str, &[u8]); 4] = [
            (
                "master.m3u8",
                "application/vnd.apple.mpegurl",
                b"#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1000000\nmedia.m3u8\n",
            ),
            (
                "media.m3u8",
                "application/vnd.apple.mpegurl",
                b"#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-MAP:URI=\"init.mp4\"\n#EXTINF:4,\nsegment_00000.m4s\n#EXT-X-ENDLIST\n",
            ),
            ("init.mp4", "video/mp4", b"fixture-hls-init"),
            (
                "segment_00000.m4s",
                "video/iso.segment",
                b"fixture-hls-segment",
            ),
        ];
        for (name, _, bytes) in artifacts {
            tokio::fs::write(dir.join(name), bytes).await?;
        }
        self.state
            .transcodes
            .insert_test_job_for_plan(
                session,
                dir,
                PlaybackMode::DirectStream,
                Delivery::HlsFmp4,
                0,
            )
            .await;

        let mut wire_bytes = 0;
        for (name, content_type, fixture_bytes) in artifacts {
            let path = format!("/sessions/{session}/{name}?session={token}");
            let admission = self.admit_playback(movie).await?;
            let (head, body, bytes) = self
                .exchange_bytes(
                    Lane::Paid,
                    self.request("GET", &path, true, None)?,
                    Some(&admission),
                )
                .await?;
            assert_eq!(head.status, 200, "relay HLS response for {name}");
            assert!(
                head.headers
                    .iter()
                    .any(|(name, value)| name == "content-type" && value == content_type),
                "relay HLS content type for {name}",
            );
            match name {
                "master.m3u8" => {
                    let expected = format!("media.m3u8?session={token}");
                    assert!(
                        std::str::from_utf8(&body)?
                            .lines()
                            .any(|line| line == expected),
                        "master manifest must carry the session token on the media route",
                    );
                }
                "media.m3u8" => {
                    let playlist = std::str::from_utf8(&body)?;
                    let map = format!("#EXT-X-MAP:URI=\"init.mp4?session={token}\"");
                    let segment = format!("segment_00000.m4s?session={token}");
                    assert!(
                        playlist.lines().any(|line| line == map),
                        "tokenized HLS map"
                    );
                    assert!(
                        playlist.lines().any(|line| line == segment),
                        "tokenized HLS segment",
                    );
                }
                _ => assert_eq!(body.as_slice(), fixture_bytes, "relay HLS body for {name}"),
            }
            wire_bytes += bytes;
        }
        Ok(wire_bytes)
    }

    async fn seed_playback(&self, movie: Uuid) -> Result<Uuid> {
        let file = Uuid::new_v4();
        let file_path = self._temporary.path().join("relay-fixture.mp4");
        tokio::fs::write(&file_path, MOVIE_BYTES).await?;
        let path = file_path.to_str().context("fixture media path")?;
        let mtime = tokio::fs::metadata(&file_path)
            .await?
            .modified()?
            .duration_since(UNIX_EPOCH)?
            .as_millis();
        // Pin a normal H.264/AAC capability probe for the known range bytes.
        // The playback route's best-effort duration lookup uses the stored
        // catalog runtime when these fixture bytes do not yield a duration.
        let capabilities = normalize_ffprobe_metadata(
            &MediaMetadata {
                container: Some("mp4".to_owned()),
                duration_seconds: Some(60),
                bitrate_bps: Some(1_000_000),
                streams: vec![
                    Stream {
                        index: Some(0),
                        codec_type: Some("video".to_owned()),
                        codec_name: Some("h264".to_owned()),
                        pix_fmt: Some("yuv420p".to_owned()),
                        profile: Some("High".to_owned()),
                        level: Some(41),
                        width: Some(1280),
                        height: Some(720),
                        avg_frame_rate: Some("24/1".to_owned()),
                        bit_rate: Some("800000".to_owned()),
                        ..Default::default()
                    },
                    Stream {
                        index: Some(1),
                        codec_type: Some("audio".to_owned()),
                        codec_name: Some("aac".to_owned()),
                        channels: Some(2),
                        channel_layout: Some("stereo".to_owned()),
                        sample_rate: Some("48000".to_owned()),
                        bit_rate: Some("192000".to_owned()),
                        ..Default::default()
                    },
                ],
                format: Some(Format {
                    size: Some(MOVIE_BYTES.len().to_string()),
                    ..Default::default()
                }),
                ..Default::default()
            },
            Some("relay-roundtrip-fixture".to_owned()),
            Some(path.to_owned()),
        );
        let movie_id = movie.to_string();
        let file_id = file.to_string();
        let mut tx = self.state.db_pool.begin().await?;
        sqlx::query(
            "INSERT INTO media_items (id,type,title,runtime_seconds)
             VALUES ($1,'movie','Isolated relay film',60)",
        )
        .bind(&movie_id)
        .execute(&mut *tx)
        .await?;
        sqlx::query("INSERT INTO media_files
            (id,media_item_id,path,size_bytes,container,video_codec,audio_codec,width,height,bitrate_bps)
            VALUES ($1,$2,$3,$4,'mp4','h264','aac',1280,720,1000000)")
            .bind(&file_id).bind(&movie_id).bind(path).bind(MOVIE_BYTES.len() as i64)
            .execute(&mut *tx).await?;
        sqlx::query("INSERT INTO movie_files (movie_id,media_file_id) VALUES ($1,$2)")
            .bind(&movie_id)
            .bind(&file_id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("INSERT INTO media_file_probes
            (media_file_id,probe_version,ffprobe_version,probe_status,source_mtime_ms,source_size_bytes,normalized_json)
            VALUES ($1,$2,$3,'ok',$4,$5,$6)")
            .bind(&file_id).bind(capabilities.probe_version).bind(capabilities.ffprobe_version.as_deref())
            .bind(i64::try_from(mtime)?).bind(MOVIE_BYTES.len() as i64).bind(serde_json::to_string(&capabilities)?)
            .execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(file)
    }
}

fn route(installation: Uuid, suffix: &str) -> String {
    format!("/v1/installations/{installation}/{suffix}")
}

async fn call(app: &Router, request: Request<Body>) -> Result<Response<Body>> {
    Ok(tokio::time::timeout(STEP_TIMEOUT, app.clone().oneshot(request)).await??)
}

fn home_json(
    method: Method,
    path: &str,
    token: Option<&str>,
    payload: Value,
) -> Result<Request<Body>> {
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(token) = token {
        request = request.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    Ok(request.body(Body::from(serde_json::to_vec(&payload)?))?)
}

fn signed_post(
    path: &str,
    signed_body: &[u8],
    body: Body,
    content_type: &str,
    sign: impl FnOnce(&[u8]) -> String,
) -> Result<Request<Body>> {
    let time = Utc::now().timestamp();
    let nonce = Uuid::new_v4();
    let signature = sign(&request_signature_payload(
        "POST",
        path,
        time,
        nonce,
        signed_body,
    ));
    Ok(Request::post(path)
        .header(REMOTE_TIME, time.to_string())
        .header(REMOTE_NONCE, nonce.to_string())
        .header(REMOTE_SIGNATURE, signature)
        .header(header::CONTENT_TYPE, content_type)
        .body(body)?)
}

async fn read_json(response: Response<Body>) -> Result<Value> {
    Ok(serde_json::from_slice(
        &body::to_bytes(response.into_body(), CONTROL_BODY_LIMIT).await?,
    )?)
}

fn decrypt_reply(
    mut frames: ResponseFrames,
    mut encrypted: &[u8],
) -> Result<(RelayResponseHead, Vec<u8>)> {
    let mut head = None;
    let mut output = Vec::new();
    loop {
        let prefix: [u8; 4] = encrypted
            .get(..4)
            .context("missing authenticated end frame")?
            .try_into()?;
        let frame_len = 4 + u32::from_be_bytes(prefix) as usize;
        let frame = encrypted
            .get(..frame_len)
            .context("truncated encrypted frame")?;
        encrypted = &encrypted[frame_len..];
        let plaintext = frames.open_frame(frame)?;
        if plaintext.is_empty() {
            ensure!(
                encrypted.is_empty(),
                "relay delivered data after the authenticated end"
            );
            return Ok((head.context("missing authenticated response head")?, output));
        }
        if head.is_none() {
            head = Some(serde_json::from_slice(&plaintext)?);
        } else {
            output.extend_from_slice(&plaintext);
        }
    }
}

#[tokio::test]
async fn relay_pairs_checks_admits_browses_meters_and_revokes_in_process() -> Result<()> {
    let fixture = RoundTrip::new().await?;
    let movie = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO movies(id,title,runtime_seconds) VALUES ($1,'Isolated relay film',60)",
    )
    .bind(movie.to_string())
    .execute(&fixture.state.db_pool)
    .await?;

    let (status, checked, _) = fixture
        .exchange(
            Lane::Control,
            fixture.request("POST", "/api/v1/remote-access/path-check", false, None)?,
            None,
        )
        .await?;
    assert_eq!(status, 200);
    assert_eq!(
        checked["identity"]["installation_id"],
        fixture.installation.to_string()
    );
    let challenge = checked["challenge"].as_str().context("path challenge")?;

    let (status, unauthorized, _) = fixture
        .exchange(
            Lane::Control,
            fixture.request("GET", "/api/v1/auth/session", false, None)?,
            None,
        )
        .await?;
    assert_eq!(status, 401);
    assert!(unauthorized.get("home_id").is_none());

    let (status, admitted, _) = fixture
        .exchange(
            Lane::Control,
            fixture.request(
                "POST",
                "/api/v1/remote-access/admit",
                true,
                Some(json!({
                    "challenge": challenge, "item": {"kind":"movie", "id":movie},
                })),
            )?,
            None,
        )
        .await?;
    assert_eq!(status, 200);
    let admission = admitted["admission"].as_str().context("paid admission")?;
    let before = fixture.billing.summary(fixture.installation).await?;
    assert_eq!(before.monthly_metered_bytes, 0);
    assert_eq!(before.prepaid_available_bytes, CREDIT_BYTES);

    let (status, browse, bytes) = fixture
        .exchange(
            Lane::Paid,
            fixture.request(
                "GET",
                "/api/v1/library/browse?include_total=true",
                true,
                None,
            )?,
            Some(admission),
        )
        .await?;
    assert_eq!(status, 200);
    assert_eq!(browse["total"], 1);
    assert_eq!(browse["items"][0]["title"], "Isolated relay film");
    let metered = fixture.billing.summary(fixture.installation).await?;
    assert_eq!(metered.monthly_metered_bytes, bytes as u64);

    let media_file = fixture.seed_playback(movie).await?;
    let play = json!({
        "media_item_id": movie,
        "preferred_file_id": media_file,
        "network_type": "lan",
        "client_capabilities": {
            "profile_id": "native_mpv_desktop", "profile_version": 5, "quality_mode": "original",
        },
    });
    let admission = fixture.admit_playback(movie).await?;
    let (status, relayed_play, play_wire) = fixture
        .exchange(
            Lane::Paid,
            fixture.request("POST", "/api/v1/play", true, Some(play.clone()))?,
            Some(&admission),
        )
        .await?;
    assert_eq!(
        status, 200,
        "relay negotiation response code: {}",
        relayed_play["code"]
    );
    assert_eq!(relayed_play["mode"], "direct_play");
    assert_eq!(relayed_play["duration_seconds"], 60);
    assert_eq!(
        relayed_play["remote_access"]["request_transport"],
        "verified_relay_https"
    );
    let relay_session = Uuid::parse_str(
        relayed_play["session_id"]
            .as_str()
            .context("relay playback ID")?,
    )?;
    let scope: (Option<String>, Option<String>) =
        sqlx::query_as("SELECT network_type,relay_grant_id FROM playback_sessions WHERE id = $1")
            .bind(relay_session.to_string())
            .fetch_one(&fixture.state.db_pool)
            .await?;
    assert_eq!(scope.0.as_deref(), Some("wan"));
    assert_eq!(scope.1, Some(fixture.grant.payload.grant_id.to_string()));

    let stream = relayed_play["stream_url"]
        .as_str()
        .context("relay stream URI")?;
    let mut range = fixture.request("GET", stream, true, None)?;
    range
        .headers
        .push(("range".to_owned(), "bytes=2-5".to_owned()));
    let admission = fixture.admit_playback(movie).await?;
    let (head, partial, range_wire) = fixture
        .exchange_bytes(Lane::Paid, range, Some(&admission))
        .await?;
    assert_eq!(head.status, 206);
    assert!(
        head.headers
            .iter()
            .any(|(name, value)| name == "content-range" && value == "bytes 2-5/10")
    );
    assert_eq!(partial.as_slice(), &MOVIE_BYTES[2..6]);

    // Establish a separately negotiated direct URI and exercise it at the origin.
    let direct = call(
        &fixture.home,
        home_json(Method::POST, "/api/v1/play", Some(&fixture.bearer), play)?,
    )
    .await?;
    assert_eq!(direct.status(), StatusCode::OK);
    let direct = read_json(direct).await?;
    let stream = direct["stream_url"].as_str().context("direct stream URI")?;
    let partial = call(
        &fixture.home,
        Request::get(stream)
            .header(header::AUTHORIZATION, format!("Bearer {}", fixture.bearer))
            .header(header::RANGE, "bytes=2-5")
            .body(Body::empty())?,
    )
    .await?;
    assert_eq!(partial.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        body::to_bytes(partial.into_body(), MOVIE_BYTES.len())
            .await?
            .as_ref(),
        &MOVIE_BYTES[2..6]
    );

    let mut range = fixture.request("GET", stream, true, None)?;
    range
        .headers
        .push(("range".to_owned(), "bytes=2-5".to_owned()));
    let admission = fixture.admit_playback(movie).await?;
    let (status, denied, denied_wire) = fixture
        .exchange(Lane::Paid, range, Some(&admission))
        .await?;
    assert_eq!(status, 403);
    assert_eq!(denied["message"], "start a new playback session for relay");
    let hls_wire = fixture.verify_hls_delivery(movie, relay_session).await?;
    let metered = fixture.billing.summary(fixture.installation).await?;
    assert_eq!(
        metered.monthly_metered_bytes,
        (bytes + play_wire + range_wire + denied_wire + hls_wire) as u64
    );

    let revocation = serde_json::to_vec(&json!({"device_id": fixture.grant.payload.grant_id}))?;
    let revoke = fixture.home_post(
        "revocations",
        &revocation,
        Body::from(revocation.clone()),
        "application/json",
    )?;
    assert_eq!(
        call(&fixture.relay, revoke).await?.status(),
        StatusCode::NO_CONTENT
    );
    let lookup = call(&fixture.relay, fixture.viewer_request("lookup", json!({}))?).await?;
    assert_eq!(lookup.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(read_json(lookup).await?["code"], "relay_identity_denied");
    assert_eq!(
        fixture
            .billing
            .summary(fixture.installation)
            .await?
            .monthly_metered_bytes,
        metered.monthly_metered_bytes
    );
    Ok(())
}

#[tokio::test]
async fn relay_playback_requires_its_original_account_session_and_profile_without_family_enforcement()
-> Result<()> {
    let mut fixture = RoundTrip::new().await?;
    let pool = &fixture.state.db_pool;
    let movie = Uuid::new_v4();
    sqlx::query("INSERT INTO movies(id,title,runtime_seconds) VALUES ($1,'Bound relay film',60)")
        .bind(movie.to_string())
        .execute(pool)
        .await?;
    let media_file = fixture.seed_playback(movie).await?;
    let play = json!({
        "media_item_id": movie,
        "preferred_file_id": media_file,
        "client_capabilities": {
            "profile_id": "native_mpv_desktop", "profile_version": 5, "quality_mode": "original",
        },
    });

    let original_session = call(
        &fixture.home,
        Request::get("/api/v1/auth/session")
            .header(header::AUTHORIZATION, format!("Bearer {}", fixture.bearer))
            .body(Body::empty())?,
    )
    .await?;
    assert_eq!(original_session.status(), StatusCode::OK);
    let original_session = read_json(original_session).await?;
    assert!(original_session.get("family_access").is_none());

    let admission = fixture.admit_playback(movie).await?;
    let (status, played, _) = fixture
        .exchange(
            Lane::Paid,
            fixture.request("POST", "/api/v1/play", true, Some(play.clone()))?,
            Some(&admission),
        )
        .await?;
    assert_eq!(status, 200);
    let stream = played["stream_url"].as_str().context("relay media URL")?;
    let resume = format!(
        "/api/v1/sessions/{}/resume",
        played["session_id"].as_str().context("relay playback ID")?
    );

    let admission = fixture.admit_playback(movie).await?;
    let (status, _, _) = fixture
        .exchange(
            Lane::Paid,
            fixture.request("GET", &resume, true, None)?,
            Some(&admission),
        )
        .await?;
    assert_eq!(status, 200);

    // A second login keeps the account, home, device, and selected profile but
    // issues a different account session. A fresh admission cannot claim the
    // first account session's media or its playback-control endpoint.
    let login = call(
        &fixture.home,
        home_json(
            Method::POST,
            "/api/v1/auth/login",
            None,
            json!({
                "email": "relay-roundtrip-owner@example.test",
                "password": "fixture-remote-roundtrip-password",
            }),
        )?,
    )
    .await?;
    assert_eq!(login.status(), StatusCode::OK);
    let login = read_json(login).await?;
    assert_eq!(login["home_id"], original_session["home_id"]);
    assert_eq!(login["profile_id"], original_session["active_profile_id"]);
    assert_ne!(login["session_id"], original_session["session_id"]);
    let new_bearer = login["access_token"]
        .as_str()
        .context("second login bearer")?;
    let original_bearer = std::mem::replace(&mut fixture.bearer, new_bearer.to_owned());
    let admission = fixture.admit_playback(movie).await?;
    let (head, _, _) = fixture
        .exchange_bytes(
            Lane::Paid,
            fixture.request("GET", stream, true, None)?,
            Some(&admission),
        )
        .await?;
    assert_eq!(head.status, 401);
    let admission = fixture.admit_playback(movie).await?;
    let (status, _, _) = fixture
        .exchange(
            Lane::Paid,
            fixture.request("GET", &resume, true, None)?,
            Some(&admission),
        )
        .await?;
    assert_eq!(status, 401);
    fixture.bearer = original_bearer;

    // A preexisting profile remains selectable even if family catalog
    // enforcement has never been enabled for the home.
    let managed = Uuid::new_v4();
    let home = original_session["home_id"]
        .as_str()
        .context("fixture home ID")?;
    sqlx::query(
        "INSERT INTO profiles (id,home_id,profile_type,display_name)
         VALUES ($1,$2,'managed','Legacy managed profile')",
    )
    .bind(managed.to_string())
    .bind(home)
    .execute(pool)
    .await?;
    sqlx::query("INSERT INTO profile_authorization_revisions (profile_id,home_id) VALUES ($1,$2)")
        .bind(managed.to_string())
        .bind(home)
        .execute(pool)
        .await?;
    let admission = fixture.admit_playback(movie).await?;
    let (status, selected, _) = fixture
        .exchange(
            Lane::Paid,
            fixture.request(
                "POST",
                &format!("/api/v1/profiles/{managed}/select"),
                true,
                Some(json!({})),
            )?,
            Some(&admission),
        )
        .await?;
    assert_eq!(status, 200);
    assert_eq!(selected["active_profile_id"], managed.to_string());
    assert_eq!(selected["session_id"], original_session["session_id"]);
    assert!(selected.get("family_access").is_none());
    let admission = fixture.admit_playback(movie).await?;
    let (head, _, _) = fixture
        .exchange_bytes(
            Lane::Paid,
            fixture.request("GET", stream, true, None)?,
            Some(&admission),
        )
        .await?;
    assert_eq!(head.status, 401);
    let admission = fixture.admit_playback(movie).await?;
    let (status, _, _) = fixture
        .exchange(
            Lane::Paid,
            fixture.request("POST", "/api/v1/play", true, Some(play))?,
            Some(&admission),
        )
        .await?;
    assert_eq!(status, 200);
    Ok(())
}
