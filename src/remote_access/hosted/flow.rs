use std::{
    collections::{HashMap, VecDeque},
    future::Future,
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use axum::{
    Json,
    body::{Body, Bytes},
    extract::{OriginalUri, Path, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use chrono::{TimeDelta, Utc};
use futures_util::{StreamExt, stream};
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, mpsc};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
    CONTROL_LIMIT, Hosted, RelayError, RelayResult, RelaySessionBinding, parse, verify_admission,
};
use crate::remote_access::{
    billing::{Billing, BillingError, BillingMode, ReservationStatus},
    payments::Payments,
    wire::Lane,
};

const POLL_WAIT: Duration = Duration::from_secs(20);
const LIVE_POLL: Duration = Duration::from_secs(40);
const FRAME_LIMIT: usize = 64 * 1024;
const QUEUE_FRAMES: usize = 2;
const STALL_LIMIT: Duration = Duration::from_secs(35);
const CONTROL_DEADLINE: Duration = Duration::from_secs(30);
const CONTROL_GLOBAL_LIMIT: usize = 64;
const CONTROL_HOME_LIMIT: usize = 2;
pub(super) const MAX_PAID_PER_HOME: usize = 6;
const PAID_DEADLINE: Duration = Duration::from_secs(60 * 120);
const RESERVATION_WINDOW: u64 = 1024 * 1024;
const RESERVATION_SECS: i64 = 30;

#[derive(Serialize, Deserialize)]
pub struct Dispatch {
    pub request_id: Uuid,
    pub device_id: Uuid,
    pub lane: Lane,
    pub opaque_request: String,
    pub maximum_response_bytes: u64,
    pub session: Option<RelaySessionBinding>,
    pub relay_bitrate_bps: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RelayRequest {
    device_grant: String,
    lane: Lane,
    opaque_request: String,
    admission: Option<String>,
}

pub(super) struct Runtime {
    state: Mutex<RuntimeState>,
    stopping: AtomicBool,
    ready: Notify,
    max_active: usize,
    max_active_per_home: usize,
    bitrate_bps: u64,
}

#[derive(Default)]
struct RuntimeState {
    installations: HashMap<Uuid, Home>,
    work: HashMap<Uuid, Work>,
}

struct Home {
    seen: Instant,
    polling: bool,
    control: VecDeque<Uuid>,
    paid: VecDeque<Uuid>,
}

struct Work {
    installation: Uuid,
    device: Uuid,
    lane: Lane,
    dispatch: Option<Dispatch>,
    sender: Option<mpsc::Sender<Frame>>,
    cancel: CancellationToken,
    expires: Instant,
}

enum Frame {
    Bytes(Bytes),
    End,
}

impl Runtime {
    pub(super) fn new(max_active: usize, max_active_per_home: usize, bitrate_bps: u64) -> Self {
        Self {
            state: Mutex::new(RuntimeState::default()),
            stopping: AtomicBool::new(false),
            ready: Notify::new(),
            max_active,
            max_active_per_home,
            bitrate_bps,
        }
    }

    pub(super) fn online(&self, installation: Uuid) -> bool {
        if self.stopping.load(Ordering::Acquire) {
            return false;
        }
        self.state.lock().ok().is_some_and(|state| {
            state
                .installations
                .get(&installation)
                .is_some_and(|home| home.seen.elapsed() <= LIVE_POLL)
        })
    }

    fn begin_poll(&self, installation: Uuid) -> RelayResult<PollGuard<'_>> {
        let mut state = self.state.lock().map_err(|_| RelayError::unavailable())?;
        if self.stopping.load(Ordering::Acquire) {
            return Err(RelayError::unavailable());
        }
        let home = state
            .installations
            .entry(installation)
            .or_insert_with(|| Home {
                seen: Instant::now(),
                polling: false,
                control: VecDeque::new(),
                paid: VecDeque::new(),
            });
        if home.polling {
            return Err(RelayError::busy());
        }
        home.seen = Instant::now();
        home.polling = true;
        Ok(PollGuard {
            runtime: self,
            installation,
        })
    }

    fn next(&self, installation: Uuid) -> RelayResult<Option<Dispatch>> {
        let mut state = self.state.lock().map_err(|_| RelayError::unavailable())?;
        if self.stopping.load(Ordering::Acquire) {
            return Err(RelayError::unavailable());
        }
        while let Some(id) = state
            .installations
            .get_mut(&installation)
            .and_then(|home| home.control.pop_front().or_else(|| home.paid.pop_front()))
        {
            if let Some(work) = state.work.get_mut(&id)
                && work.expires > Instant::now()
                && !work.cancel.is_cancelled()
                && let Some(dispatch) = work.dispatch.take()
            {
                return Ok(Some(dispatch));
            }
        }
        Ok(None)
    }

    fn enqueue(
        &self,
        installation: Uuid,
        dispatch: Dispatch,
        sender: mpsc::Sender<Frame>,
        cancel: CancellationToken,
        expires: Instant,
    ) -> RelayResult<()> {
        let mut state = self.state.lock().map_err(|_| RelayError::unavailable())?;
        self.check_capacity(&state, installation, dispatch.lane)?;
        let home = state
            .installations
            .get_mut(&installation)
            .ok_or_else(RelayError::home_offline)?;
        let id = dispatch.request_id;
        match dispatch.lane {
            Lane::Control => home.control.push_back(id),
            Lane::Paid => home.paid.push_back(id),
        }
        state.work.insert(
            id,
            Work {
                installation,
                device: dispatch.device_id,
                lane: dispatch.lane,
                dispatch: Some(dispatch),
                sender: Some(sender),
                cancel,
                expires,
            },
        );
        self.ready.notify_waiters();
        Ok(())
    }

    fn check_capacity(
        &self,
        state: &RuntimeState,
        installation: Uuid,
        lane: Lane,
    ) -> RelayResult<()> {
        if self.stopping.load(Ordering::Acquire) {
            return Err(RelayError::unavailable());
        }
        if !state
            .installations
            .get(&installation)
            .is_some_and(|home| home.seen.elapsed() <= LIVE_POLL)
        {
            return Err(RelayError::home_offline());
        }
        let (max_total, max_home) = match lane {
            Lane::Control => (CONTROL_GLOBAL_LIMIT, CONTROL_HOME_LIMIT),
            Lane::Paid => (self.max_active, self.max_active_per_home),
        };
        let mut total = 0;
        let mut home = 0;
        for work in state.work.values().filter(|work| work.lane == lane) {
            total += 1;
            home += usize::from(work.installation == installation);
        }
        if total >= max_total || home >= max_home {
            return Err(RelayError::busy());
        }
        Ok(())
    }

    fn precheck_capacity(&self, installation: Uuid, lane: Lane) -> RelayResult<()> {
        let state = self.state.lock().map_err(|_| RelayError::unavailable())?;
        self.check_capacity(&state, installation, lane)
    }

    fn response(
        &self,
        installation: Uuid,
        id: Uuid,
    ) -> RelayResult<(mpsc::Sender<Frame>, CancellationToken, Instant)> {
        let mut state = self.state.lock().map_err(|_| RelayError::unavailable())?;
        let work = state
            .work
            .get_mut(&id)
            .filter(|work| {
                work.installation == installation
                    && work.dispatch.is_none()
                    && !work.cancel.is_cancelled()
                    && work.expires > Instant::now()
            })
            .ok_or_else(RelayError::denied)?;
        let sender = work.sender.take().ok_or_else(RelayError::denied)?;
        Ok((sender, work.cancel.clone(), work.expires))
    }

    fn finish(&self, installation: Uuid, id: Uuid) {
        if let Ok(mut state) = self.state.lock() {
            state.work.remove(&id);
            if let Some(home) = state.installations.get_mut(&installation) {
                home.control.retain(|request| *request != id);
                home.paid.retain(|request| *request != id);
            }
        }
    }

    pub(super) fn cancel_device(&self, installation: Uuid, device: Uuid) {
        if let Ok(state) = self.state.lock() {
            for work in state
                .work
                .values()
                .filter(|work| work.installation == installation && work.device == device)
            {
                work.cancel.cancel();
            }
        }
        self.ready.notify_waiters();
    }

    pub(super) fn cancel_paid(&self, installation: Uuid) {
        if let Ok(state) = self.state.lock() {
            for work in state
                .work
                .values()
                .filter(|work| work.installation == installation && work.lane == Lane::Paid)
            {
                work.cancel.cancel();
            }
            self.ready.notify_waiters();
        }
    }

    pub(super) fn shutdown(&self) {
        self.stopping.store(true, Ordering::Release);
        if let Ok(state) = self.state.lock() {
            for work in state.work.values() {
                work.cancel.cancel();
            }
        }
        self.ready.notify_waiters();
    }
}

struct PollGuard<'a> {
    runtime: &'a Runtime,
    installation: Uuid,
}

impl Drop for PollGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut state) = self.runtime.state.lock()
            && let Some(home) = state.installations.get_mut(&self.installation)
        {
            home.polling = false;
            home.seen = Instant::now();
        }
    }
}

pub(super) async fn poll(
    State(state): State<Hosted>,
    Path(installation_id): Path<Uuid>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> RelayResult<Response> {
    if !body.is_empty() {
        return Err(RelayError::invalid());
    }
    state
        .home_request(installation_id, &uri, &headers, &[])
        .await?;
    let runtime = &state.inner.runtime;
    let _guard = runtime.begin_poll(installation_id)?;
    let dispatched = tokio::time::timeout(POLL_WAIT, async {
        loop {
            let notified = runtime.ready.notified();
            if let Some(work) = runtime.next(installation_id)? {
                return Ok::<_, RelayError>(work);
            }
            notified.await;
        }
    })
    .await;
    match dispatched {
        Ok(Ok(work)) => Ok(Json(work).into_response()),
        Ok(Err(error)) => Err(error),
        Err(_) => Ok(StatusCode::NO_CONTENT.into_response()),
    }
}

pub(super) async fn relay(
    State(state): State<Hosted>,
    Path(installation_id): Path<Uuid>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> RelayResult<Response> {
    let started = Instant::now();
    let request: RelayRequest = parse(&body)?;
    if request.opaque_request.is_empty()
        || request.opaque_request.len() > 48 * 1024
        || request
            .opaque_request
            .bytes()
            .any(|byte| !byte.is_ascii_alphanumeric() && !matches!(byte, b'_' | b'-'))
    {
        return Err(RelayError::invalid());
    }
    let viewer = state
        .viewer_request(
            installation_id,
            &uri,
            &headers,
            &body,
            &request.device_grant,
        )
        .await?;
    state
        .inner
        .runtime
        .precheck_capacity(installation_id, request.lane)?;
    let id = Uuid::new_v4();
    let now = Instant::now();
    let remaining_grant_secs = viewer.expires_at.saturating_sub(Utc::now().timestamp());
    if remaining_grant_secs <= 0 {
        return Err(RelayError::denied());
    }
    let grant_lifetime = Duration::from_secs(remaining_grant_secs as u64);
    let (limit, session, duration, quota) = match request.lane {
        Lane::Control => {
            if request.admission.is_some() {
                return Err(RelayError::invalid());
            }
            (CONTROL_LIMIT, None, CONTROL_DEADLINE, None)
        }
        Lane::Paid => {
            if !state.inner.paid_enabled {
                return Err(RelayError::limited());
            }
            let token = request
                .admission
                .as_deref()
                .ok_or_else(RelayError::denied)?;
            let admission = verify_admission(&state, installation_id, &viewer, token).await?;
            let mut quota = Quota::new(
                state.inner.billing.clone(),
                installation_id,
                admission.allowance_bytes,
                state.inner.payments.is_some(),
            );
            // Check consent and funding before creating a live exchange.
            tokio::time::timeout(STALL_LIMIT, quota.reserve(1))
                .await
                .map_err(|_| RelayError::unavailable())??;
            (
                admission.allowance_bytes,
                Some(admission.session),
                PAID_DEADLINE,
                Some(quota),
            )
        }
    };
    let expires = now + duration.min(grant_lifetime);
    let (sender, receiver) = mpsc::channel(QUEUE_FRAMES);
    let cancel = CancellationToken::new();
    let dispatch = Dispatch {
        request_id: id,
        device_id: viewer.device,
        lane: request.lane,
        opaque_request: request.opaque_request,
        maximum_response_bytes: limit,
        session,
        relay_bitrate_bps: (request.lane == Lane::Paid).then_some(state.inner.runtime.bitrate_bps),
    };
    let mut pump = Pump {
        state: state.clone(),
        installation: installation_id,
        id,
        receiver,
        cancel: cancel.clone(),
        expires,
        quota,
        remaining: limit,
        after: Instant::now(),
        ended: false,
        started,
        lane: request.lane,
        outcome: "dispatch_rejected",
        first_frame_ms: None,
        forwarded_bytes: 0,
    };
    state
        .inner
        .runtime
        .enqueue(installation_id, dispatch, sender, cancel, expires)?;
    // A revocation can race between viewer authentication and joining the queue.
    if state.device_revoked(installation_id, viewer.device).await? {
        return Err(RelayError::denied());
    }

    pump.outcome = "viewer_disconnected";
    let stream = stream::unfold(pump, |mut pump| async move {
        if pump.ended {
            return None;
        }
        match pump.next().await {
            Ok(Some(bytes)) => {
                if pump.first_frame_ms.is_none() {
                    pump.first_frame_ms = Some(pump.started.elapsed().as_millis() as u64);
                }
                pump.forwarded_bytes += bytes.len() as u64;
                Some((Ok(bytes), pump))
            }
            Ok(None) => {
                pump.outcome = "completed";
                drop(pump);
                None
            }
            Err(error) => {
                pump.ended = true;
                pump.outcome = error.code;
                Some((Err(error), pump))
            }
        }
    });
    Ok((
        [
            (header::CONTENT_TYPE, "application/octet-stream"),
            (header::HeaderName::from_static("x-accel-buffering"), "no"),
        ],
        Body::from_stream(stream),
    )
        .into_response())
}

pub(super) async fn respond(
    State(state): State<Hosted>,
    Path((installation_id, request_id)): Path<(Uuid, Uuid)>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Body,
) -> RelayResult<StatusCode> {
    state
        .home_request(installation_id, &uri, &headers, &[])
        .await?;
    if headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        != Some("application/octet-stream")
    {
        return Err(RelayError::invalid());
    }
    let (sender, cancel, expires) = state.inner.runtime.response(installation_id, request_id)?;
    let mut stream = body.into_data_stream();
    loop {
        let data = stopped(&cancel, expires, stream.next()).await?;
        match data {
            Some(Ok(bytes)) => {
                for offset in (0..bytes.len()).step_by(FRAME_LIMIT) {
                    let frame = bytes.slice(offset..(offset + FRAME_LIMIT).min(bytes.len()));
                    stopped(&cancel, expires, sender.send(Frame::Bytes(frame)))
                        .await?
                        .map_err(|_| RelayError::unavailable())?;
                }
            }
            Some(Err(_)) => return Err(RelayError::unavailable()),
            None => {
                stopped(&cancel, expires, sender.send(Frame::End))
                    .await?
                    .map_err(|_| RelayError::unavailable())?;
                return Ok(StatusCode::NO_CONTENT);
            }
        }
    }
}

async fn stopped<T>(
    cancel: &CancellationToken,
    expires: Instant,
    operation: impl Future<Output = T>,
) -> RelayResult<T> {
    let until = expires
        .saturating_duration_since(Instant::now())
        .min(STALL_LIMIT);
    if until.is_zero() {
        return Err(RelayError::unavailable());
    }
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(RelayError::denied()),
        value = tokio::time::timeout(until, operation) => value.map_err(|_| RelayError::unavailable()),
    }
}

struct Pump {
    state: Hosted,
    installation: Uuid,
    id: Uuid,
    receiver: mpsc::Receiver<Frame>,
    cancel: CancellationToken,
    expires: Instant,
    quota: Option<Quota>,
    remaining: u64,
    after: Instant,
    ended: bool,
    started: Instant,
    lane: Lane,
    outcome: &'static str,
    first_frame_ms: Option<u64>,
    forwarded_bytes: u64,
}

impl Pump {
    async fn next(&mut self) -> RelayResult<Option<Bytes>> {
        let frame = stopped(&self.cancel, self.expires, self.receiver.recv())
            .await?
            .ok_or_else(RelayError::unavailable)?;
        let Frame::Bytes(bytes) = frame else {
            return Ok(None);
        };
        self.remaining = self
            .remaining
            .checked_sub(bytes.len() as u64)
            .ok_or_else(RelayError::limited)?;
        if let Some(quota) = &mut self.quota {
            let bps = self.state.inner.runtime.bitrate_bps;
            let delay = Duration::from_secs_f64(bytes.len() as f64 * 8.0 / bps as f64);
            let send_at = self.after.max(Instant::now());
            self.after = send_at + delay;
            stopped(
                &self.cancel,
                self.expires,
                tokio::time::sleep_until(send_at.into()),
            )
            .await?;
            // Never retry this metering operation after a timeout. The transaction
            // may have committed, so end the stream without issuing the frame.
            stopped(&self.cancel, self.expires, quota.meter(bytes.len() as u64)).await??;
            if self.cancel.is_cancelled() {
                return Err(RelayError::denied());
            }
            if Instant::now() >= self.expires {
                return Err(RelayError::unavailable());
            }
        }
        Ok(Some(bytes))
    }
}

impl Drop for Pump {
    fn drop(&mut self) {
        self.cancel.cancel();
        self.state.inner.runtime.finish(self.installation, self.id);
        tracing::debug!(
            lane = ?self.lane,
            outcome = self.outcome,
            first_frame_ms = ?self.first_frame_ms,
            elapsed_ms = self.started.elapsed().as_millis() as u64,
            forwarded_bytes = self.forwarded_bytes,
            "relay exchange ended"
        );
    }
}

struct Window {
    id: Uuid,
    remaining: u64,
    sequence: u64,
    expires_at: chrono::DateTime<Utc>,
}

struct Quota {
    billing: Billing,
    installation: Uuid,
    remaining: u64,
    window: Option<Window>,
    check_usage_settlement: bool,
}

impl Quota {
    fn new(
        billing: Billing,
        installation: Uuid,
        allowance: u64,
        check_usage_settlement: bool,
    ) -> Self {
        Self {
            billing,
            installation,
            remaining: allowance,
            window: None,
            check_usage_settlement,
        }
    }

    async fn reserve(&mut self, required: u64) -> RelayResult<()> {
        if self
            .window
            .as_ref()
            .is_some_and(|window| window.remaining >= required && window.expires_at > Utc::now())
        {
            return Ok(());
        }
        if let Some(window) = self.window.take() {
            self.billing
                .release(self.installation, window.id)
                .await
                .map_err(|_| RelayError::unavailable())?;
        }
        let id = Uuid::new_v4();
        let bytes = self.remaining.min(RESERVATION_WINDOW);
        if bytes < required {
            return Err(RelayError::limited());
        }
        let until = Utc::now() + TimeDelta::seconds(RESERVATION_SECS);
        let reservation = match self
            .billing
            .reserve(self.installation, id, bytes, until)
            .await
        {
            Err(BillingError::PrepaidCreditInsufficient | BillingError::MonthlyCapReached)
                if bytes > required =>
            {
                self.billing
                    .reserve(self.installation, id, required, until)
                    .await
            }
            result => result,
        }
        .map_err(|error| match error {
            BillingError::Storage(_) | BillingError::InvalidState => RelayError::unavailable(),
            _ => RelayError::limited(),
        })?;
        if reservation.status != ReservationStatus::Active {
            return Err(RelayError::limited());
        }
        self.window = Some(Window {
            id,
            remaining: reservation.limit_bytes,
            sequence: 1,
            expires_at: reservation.expires_at,
        });
        if reservation.mode == BillingMode::UsageBased && self.check_usage_settlement {
            Payments::require_usage_settlement(&self.billing)
                .await
                .map_err(|_| RelayError::unavailable())?;
        }
        Ok(())
    }

    async fn meter(&mut self, bytes: u64) -> RelayResult<()> {
        self.reserve(bytes).await?;
        let window = self.window.as_mut().ok_or_else(RelayError::unavailable)?;
        let receipt = self
            .billing
            .meter(self.installation, window.id, window.sequence, bytes)
            .await
            .map_err(|error| match error {
                BillingError::Storage(_) | BillingError::InvalidState => RelayError::unavailable(),
                _ => RelayError::limited(),
            })?;
        if receipt.replayed || receipt.recorded_bytes != bytes {
            return Err(RelayError::unavailable());
        }
        window.sequence += 1;
        window.remaining = receipt.remaining_bytes;
        self.remaining -= bytes;
        Ok(())
    }
}

impl Drop for Quota {
    fn drop(&mut self) {
        if let Some(window) = self.window.take() {
            let billing = self.billing.clone();
            let installation = self.installation;
            tokio::spawn(async move {
                if billing.release(installation, window.id).await.is_err() {
                    tracing::warn!(
                        "remote relay reservation will expire without an explicit release"
                    );
                }
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paid_saturation_keeps_two_control_slots_and_dispatches_control_first() {
        let runtime = Runtime::new(MAX_PAID_PER_HOME, MAX_PAID_PER_HOME, 12_000_000);
        let home = Uuid::new_v4();
        let other = Uuid::new_v4();
        drop(runtime.begin_poll(home).unwrap());
        drop(runtime.begin_poll(other).unwrap());

        let add = |installation, lane| {
            let id = Uuid::new_v4();
            let (send, _) = mpsc::channel(1);
            runtime
                .enqueue(
                    installation,
                    Dispatch {
                        request_id: id,
                        device_id: Uuid::new_v4(),
                        lane,
                        opaque_request: "YWJj".into(),
                        maximum_response_bytes: CONTROL_LIMIT,
                        session: None,
                        relay_bitrate_bps: None,
                    },
                    send,
                    CancellationToken::new(),
                    Instant::now() + POLL_WAIT,
                )
                .map(|()| id)
        };

        let paid = (0..MAX_PAID_PER_HOME)
            .map(|_| add(home, Lane::Paid).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            add(home, Lane::Paid).unwrap_err().status,
            StatusCode::TOO_MANY_REQUESTS
        );
        assert_eq!(
            add(other, Lane::Paid).unwrap_err().status,
            StatusCode::TOO_MANY_REQUESTS
        );
        let control = (0..CONTROL_HOME_LIMIT)
            .map(|_| add(home, Lane::Control).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            add(home, Lane::Control).unwrap_err().status,
            StatusCode::TOO_MANY_REQUESTS
        );
        assert_eq!(runtime.next(home).unwrap().unwrap().request_id, control[0]);
        assert_eq!(runtime.next(home).unwrap().unwrap().request_id, control[1]);
        assert_eq!(runtime.next(home).unwrap().unwrap().request_id, paid[0]);

        for _ in CONTROL_HOME_LIMIT..CONTROL_GLOBAL_LIMIT {
            let installation = Uuid::new_v4();
            drop(runtime.begin_poll(installation).unwrap());
            add(installation, Lane::Control).unwrap();
        }
        assert_eq!(
            add(other, Lane::Control).unwrap_err().status,
            StatusCode::TOO_MANY_REQUESTS
        );
    }
}
