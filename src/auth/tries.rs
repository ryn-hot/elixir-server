//! Tries are counted and slowed: wrong passwords per email, wrong reset codes
//! and wrong set-up codes for the whole server. Five failures in a row start
//! a wait of 30 seconds; each further failure after a wait has run out starts
//! a wait twice as long as the one before, to at most 15 minutes. A right
//! answer clears the count. Kept in memory only, one table per sign-in
//! service (so two servers in one process count apart), bounded in size,
//! with entries that lapse.
use std::{
    collections::HashMap,
    sync::{Mutex, MutexGuard},
    time::{Duration, Instant},
};

use sha2::{Digest, Sha256};

/// Failures in a row before the first wait.
pub(crate) const FAILURES_BEFORE_WAIT: u32 = 5;
pub(crate) const FIRST_WAIT: Duration = Duration::from_secs(30);
pub(crate) const LONGEST_WAIT: Duration = Duration::from_secs(15 * 60);
/// An entry whose wait is over and that has had no failure for this long is
/// forgotten.
pub(crate) const LAPSE_AFTER: Duration = Duration::from_secs(15 * 60);
/// The most emails the sign-in table keeps.
pub(crate) const MAX_EMAILS: usize = 10_000;

const EMAIL_KEY_DOMAIN: &[u8] = b"elixir.auth.sign-in-tries.v1";

/// The count of one kind of try.
#[derive(Debug, Clone, Default)]
struct TryCount {
    failures: u32,
    last_failure: Duration,
    /// The length of the latest wait, once one has started.
    last_wait: Option<Duration>,
    wait_until: Duration,
}

impl TryCount {
    fn remaining_wait(&self, now: Duration) -> Option<Duration> {
        (now < self.wait_until).then(|| self.wait_until - now)
    }

    fn lapsed(&self, now: Duration) -> bool {
        now >= self.wait_until && now.saturating_sub(self.last_failure) >= LAPSE_AFTER
    }

    fn record_failure(&mut self, now: Duration) {
        self.failures = self.failures.saturating_add(1);
        self.last_failure = now;
        let wait = match self.last_wait {
            Some(before) => Some((before * 2).min(LONGEST_WAIT)),
            None if self.failures >= FAILURES_BEFORE_WAIT => Some(FIRST_WAIT),
            None => None,
        };
        if let Some(wait) = wait {
            self.last_wait = Some(wait);
            self.wait_until = now + wait;
        }
    }

    /// Refused while a wait runs; otherwise the try is counted as a failure
    /// at once (so tries sent side by side cannot all slip in before the
    /// first is counted) and the caller clears the count if it was right.
    fn admit(&mut self, now: Duration) -> Result<(), Duration> {
        if self.lapsed(now) {
            *self = TryCount::default();
        }
        if let Some(remaining) = self.remaining_wait(now) {
            return Err(remaining);
        }
        self.record_failure(now);
        Ok(())
    }
}

/// The clock the counts read. It follows real time until a test moves it;
/// from then on it stands still but for the test's moves.
struct TryClock {
    start: Instant,
    held: Mutex<Option<Duration>>,
}

impl TryClock {
    fn new() -> Self {
        Self {
            start: Instant::now(),
            held: Mutex::new(None),
        }
    }

    fn now(&self) -> Duration {
        lock(&self.held).unwrap_or_else(|| self.start.elapsed())
    }

    fn move_by(&self, by: Duration) {
        let mut held = lock(&self.held);
        let now = held.unwrap_or_else(|| self.start.elapsed());
        *held = Some(now + by);
    }
}

#[derive(Default)]
struct SignInTable {
    /// Keyed by a digest of the email, so a long email costs no more memory
    /// than a short one and no email is kept in memory.
    by_email: HashMap<[u8; 32], TryCount>,
    /// Shared by every email that finds the table full with nothing lapsed.
    overflow: TryCount,
}

pub(crate) struct TryLimiter {
    clock: TryClock,
    sign_in: Mutex<SignInTable>,
    reset_codes: Mutex<TryCount>,
    setup_codes: Mutex<TryCount>,
}

/// A try refused: the time still to wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WaitFirst(pub Duration);

impl WaitFirst {
    /// Whole seconds still to wait, rounded up, at least 1.
    pub(crate) fn retry_after_seconds(&self) -> u64 {
        let whole = self.0.as_secs() + u64::from(self.0.subsec_nanos() > 0);
        whole.max(1)
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn email_key(email: &str) -> [u8; 32] {
    let email = email.trim().to_lowercase();
    let mut digest = Sha256::new();
    digest.update(EMAIL_KEY_DOMAIN);
    digest.update(email.as_bytes());
    digest.finalize().into()
}

impl TryLimiter {
    pub(crate) fn new() -> Self {
        Self {
            clock: TryClock::new(),
            sign_in: Mutex::new(SignInTable::default()),
            reset_codes: Mutex::new(TryCount::default()),
            setup_codes: Mutex::new(TryCount::default()),
        }
    }

    pub(crate) fn move_clock(&self, by: Duration) {
        self.clock.move_by(by);
    }

    /// Asked before the password is looked at.
    pub(crate) fn admit_sign_in(&self, email: &str) -> Result<(), WaitFirst> {
        let now = self.clock.now();
        let key = email_key(email);
        let mut table = lock(&self.sign_in);
        if let Some(count) = table.by_email.get_mut(&key) {
            return count.admit(now).map_err(WaitFirst);
        }
        if table.by_email.len() >= MAX_EMAILS {
            table.by_email.retain(|_, count| !count.lapsed(now));
        }
        if table.by_email.len() < MAX_EMAILS {
            let mut count = TryCount::default();
            count.record_failure(now);
            table.by_email.insert(key, count);
            return Ok(());
        }
        table.overflow.admit(now).map_err(WaitFirst)
    }

    /// A sign-in that succeeded clears that email's count (never the shared
    /// overflow count).
    pub(crate) fn sign_in_succeeded(&self, email: &str) {
        lock(&self.sign_in).by_email.remove(&email_key(email));
    }

    pub(crate) fn admit_reset_code(&self) -> Result<(), WaitFirst> {
        let now = self.clock.now();
        lock(&self.reset_codes).admit(now).map_err(WaitFirst)
    }

    pub(crate) fn reset_code_succeeded(&self) {
        *lock(&self.reset_codes) = TryCount::default();
    }

    pub(crate) fn admit_setup_code(&self) -> Result<(), WaitFirst> {
        let now = self.clock.now();
        lock(&self.setup_codes).admit(now).map_err(WaitFirst)
    }

    pub(crate) fn setup_code_succeeded(&self) {
        *lock(&self.setup_codes) = TryCount::default();
    }
}
