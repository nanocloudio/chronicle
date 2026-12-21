// A module's next wake, gathered over one step. `include!`d at each module's
// CRATE ROOT, after the SDK `runtime.rs`, so `dev_wake_self`/`dev_wake_in`/
// `dev_wake_at` are in scope.
//
// A module is stepped when a write reaches one of its inputs, an output it found
// full drains, a provider it waits on completes, or the one window it armed comes
// due. Bytes left unread on an input do not step it again, so a step that moved a
// record reports it (`Wake::again`): the next pass looks for the next one, and a
// pass that finds nothing waits. A deadline (`Wake::at`) is reported only while the
// check that reads it would act when it passes. `arm` hands the result to the
// kernel once, before the step returns `Continue`.

/// The longest window armed at once, in ms. A later deadline is re-armed from
/// the step this window brings.
const WAKE_MAX_WAIT_MS: u64 = 600_000;

/// The earliest deadline and whether work is owed the next pass.
struct Wake {
    now: u64,
    at: u64,
    again: bool,
}

#[allow(
    dead_code,
    reason = "each module mounts the whole helper and uses the reports it has"
)]
impl Wake {
    /// Nothing pending, measured from `now_ms` (`dev_millis`).
    const fn new(now_ms: u64) -> Self {
        Self {
            now: now_ms,
            at: u64::MAX,
            again: false,
        }
    }

    /// The clock this wake measures from.
    const fn now(&self) -> u64 {
        self.now
    }

    /// Step the module by `at_ms` on its millisecond clock.
    fn at(&mut self, at_ms: u64) {
        if at_ms < self.at {
            self.at = at_ms;
        }
    }

    /// Step the module again in the next pass.
    fn again(&mut self) {
        self.again = true;
    }

    /// Step the module again in the next pass when `cond` holds.
    fn again_if(&mut self, cond: bool) {
        self.again |= cond;
    }

    /// Arm the kernel wake: the next pass when work is owed or a deadline has
    /// passed, else the window for the earliest deadline, else cancel any window
    /// armed before.
    ///
    /// # Safety
    /// `sys` must be the live `SyscallTable` the kernel gave this module.
    unsafe fn arm(&self, sys: &SyscallTable) {
        if self.again || self.at <= self.now {
            dev_wake_self(sys);
        } else if self.at == u64::MAX {
            dev_wake_at(sys, 0, 0);
        } else {
            let ms = (self.at - self.now).min(WAKE_MAX_WAIT_MS);
            dev_wake_in(sys, (ms as u32).saturating_mul(1000));
        }
    }
}
