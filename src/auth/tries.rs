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
/// An entry is forgotten this long after its wait is over (or after its last
/// failure, where no wait has started), with no failure since. Someone who
/// keeps guessing stays at one try per longest wait; a person left alone
/// starts from nothing a quarter of an hour after the wait ended.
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
        // The quiet is counted from the later of the wait's end and the last failure.
        now.saturating_sub(self.wait_until.max(self.last_failure)) >= LAPSE_AFTER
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
    family_proofs: Mutex<SignInTable>,
    invite_codes: Mutex<TryCount>,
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
            family_proofs: Mutex::new(SignInTable::default()),
            invite_codes: Mutex::new(TryCount::default()),
        }
    }

    pub(crate) fn move_clock(&self, by: Duration) {
        self.clock.move_by(by);
    }

    /// Asked before the password is looked at.
    pub(crate) fn admit_sign_in(&self, email: &str) -> Result<(), WaitFirst> {
        Self::admit_key(&self.sign_in, email_key(email), self.clock.now())
    }

    fn admit_key(
        table: &Mutex<SignInTable>,
        key: [u8; 32],
        now: Duration,
    ) -> Result<(), WaitFirst> {
        let mut table = lock(table);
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

    pub(crate) fn admit_family_proof(&self, scope: &str) -> Result<(), WaitFirst> {
        Self::admit_key(&self.family_proofs, email_key(scope), self.clock.now())
    }

    pub(crate) fn family_proof_succeeded(&self, scope: &str) {
        lock(&self.family_proofs).by_email.remove(&email_key(scope));
    }

    pub(crate) fn admit_invite_code(&self) -> Result<(), WaitFirst> {
        lock(&self.invite_codes)
            .admit(self.clock.now())
            .map_err(WaitFirst)
    }

    pub(crate) fn invite_code_succeeded(&self) {
        *lock(&self.invite_codes) = TryCount::default();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secs(seconds: u64) -> Duration {
        Duration::from_secs(seconds)
    }

    /// A count driven up to its longest wait, and the moment that wait is over.
    fn at_the_longest_wait() -> (TryCount, Duration) {
        let mut count = TryCount::default();
        let mut now = Duration::ZERO;
        for _ in 0..FAILURES_BEFORE_WAIT {
            assert_eq!(count.admit(now), Ok(()));
        }
        let mut wait = FIRST_WAIT;
        while wait < LONGEST_WAIT {
            now += wait;
            assert_eq!(count.admit(now), Ok(()));
            wait = (wait * 2).min(LONGEST_WAIT);
            assert_eq!(count.admit(now), Err(wait));
        }
        (count, now + LONGEST_WAIT)
    }

    #[test]
    fn tries_five_failures_start_a_wait_and_each_wait_after_doubles_to_fifteen_minutes() {
        let mut count = TryCount::default();
        let mut now = secs(1000);
        for _ in 0..FAILURES_BEFORE_WAIT {
            assert_eq!(count.admit(now), Ok(()));
        }
        assert_eq!(count.admit(now), Err(FIRST_WAIT));
        let mut wait = FIRST_WAIT;
        for next in [60, 120, 240, 480, 900, 900, 900] {
            now += wait;
            assert_eq!(
                count.admit(now - secs(1)),
                Err(secs(1)),
                "a second before the end"
            );
            assert_eq!(count.admit(now), Ok(()), "the wait is over");
            wait = secs(next);
            assert_eq!(count.admit(now), Err(wait), "the next wait");
        }
    }

    #[test]
    fn tries_a_count_lapses_a_quarter_of_an_hour_after_its_wait_is_over_and_not_before() {
        let (count, wait_over) = at_the_longest_wait();
        assert!(!count.lapsed(wait_over));
        assert!(!count.lapsed(wait_over + LAPSE_AFTER - secs(1)));
        assert!(count.lapsed(wait_over + LAPSE_AFTER));

        // Guessing on as the wait ends: one try, then another longest wait.
        let mut guessing = count.clone();
        assert_eq!(guessing.admit(wait_over), Ok(()));
        assert_eq!(guessing.admit(wait_over), Err(LONGEST_WAIT));

        // A second short of a quiet quarter of an hour: still kept.
        let mut almost = count.clone();
        let then = wait_over + LAPSE_AFTER - secs(1);
        assert_eq!(almost.admit(then), Ok(()));
        assert_eq!(almost.admit(then), Err(LONGEST_WAIT));

        // A quiet quarter of an hour after the wait: from nothing, five tries again.
        let mut rested = count.clone();
        let then = wait_over + LAPSE_AFTER;
        for _ in 0..FAILURES_BEFORE_WAIT {
            assert_eq!(rested.admit(then), Ok(()));
        }
        assert_eq!(rested.admit(then), Err(FIRST_WAIT));

        // A count that never waited lapses a quarter of an hour after its last failure.
        let mut few = TryCount::default();
        let start = secs(100);
        for _ in 1..FAILURES_BEFORE_WAIT {
            assert_eq!(few.admit(start), Ok(()));
        }
        assert!(!few.lapsed(start + LAPSE_AFTER - secs(1)));
        assert!(few.lapsed(start + LAPSE_AFTER));
        let mut kept = few.clone();
        let then = start + LAPSE_AFTER - secs(1);
        assert_eq!(kept.admit(then), Ok(()), "the fifth failure");
        assert_eq!(kept.admit(then), Err(FIRST_WAIT));
    }

    #[test]
    fn tries_a_full_table_keeps_waiting_entries_drops_lapsed_ones_first_and_shares_one_count() {
        let limiter = TryLimiter::new();
        limiter.move_clock(Duration::ZERO);
        let table_len = || lock(&limiter.sign_in).by_email.len();
        let in_table = |email: &str| {
            lock(&limiter.sign_in)
                .by_email
                .contains_key(&email_key(email))
        };

        let waiting = "waiting@example.test";
        for _ in 0..FAILURES_BEFORE_WAIT {
            assert_eq!(limiter.admit_sign_in(waiting), Ok(()));
        }
        assert_eq!(limiter.admit_sign_in(waiting), Err(WaitFirst(FIRST_WAIT)));
        for n in 1..MAX_EMAILS {
            assert_eq!(
                limiter.admit_sign_in(&format!("filler-{n}@example.test")),
                Ok(())
            );
        }
        assert_eq!(table_len(), MAX_EMAILS);

        // Full, and nothing has lapsed: nothing is thrown out, and every email not in the table
        // shares one count.
        for _ in 0..FAILURES_BEFORE_WAIT {
            assert_eq!(limiter.admit_sign_in("stranger-a@example.test"), Ok(()));
        }
        assert_eq!(
            limiter.admit_sign_in("stranger-b@example.test"),
            Err(WaitFirst(FIRST_WAIT))
        );
        assert_eq!(table_len(), MAX_EMAILS);
        assert!(in_table(waiting));
        assert!(!in_table("stranger-a@example.test"));
        // A right password for one of them does not clear the shared count.
        limiter.sign_in_succeeded("stranger-a@example.test");
        assert_eq!(
            limiter.admit_sign_in("stranger-b@example.test"),
            Err(WaitFirst(FIRST_WAIT))
        );
        // An email in the table keeps its own count.
        assert_eq!(limiter.admit_sign_in("filler-1@example.test"), Ok(()));

        // The waiting email guesses on: its wait reaches 480 seconds, from 450 to 930.
        for wait in [30, 60, 120, 240] {
            limiter.move_clock(secs(wait));
            assert_eq!(limiter.admit_sign_in(waiting), Ok(()));
        }
        assert_eq!(limiter.admit_sign_in(waiting), Err(WaitFirst(secs(480))));

        // At 900 the fillers have lapsed; the waiting email has not. A new email finds the table
        // full: the lapsed entries go first, and the waiting one stays with its wait.
        limiter.move_clock(secs(450));
        assert_eq!(limiter.admit_sign_in("late@example.test"), Ok(()));
        assert_eq!(table_len(), 2);
        assert!(in_table(waiting));
        assert!(in_table("late@example.test"));
        assert_eq!(limiter.admit_sign_in(waiting), Err(WaitFirst(secs(30))));
    }
}
