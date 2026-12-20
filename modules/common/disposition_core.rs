// Bounded, no_std, no-alloc record-outcome vocabulary, `include!`d by every
// `.fmod` and by the test harness so the modules and their tests name outcomes
// identically: the closed `Reason` a step result carries (`io_core::StepResult`)
// and the `Mode` a module publishes as its `module_mode` gauge. Each is a closed
// `#[repr(u8)]` enum and carries no text.

/// The closed reason enum. No open-ended text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Reason {
    /// Well-formed framing, ill-formed content.
    Malformed = 0,
    /// Exceeds a declared size/count bound; rejected rather than truncated.
    TooLarge = 1,
    /// A recognised-but-unimplemented opcode/suite/profile.
    Unsupported = 2,
    /// The evaluator's fuel ceiling was reached.
    CostExceeded = 3,
    /// A fixed capacity (lanes, panes, versions, ring) is full.
    Capacity = 4,
    /// A required item is absent (fault or expected, per operation).
    NotFound = 5,
    /// The channel could not accept the write yet (`RETRY`); retain and retry.
    WouldBlock = 6,
    /// A lower-level I/O error.
    Io = 7,
    /// An unmapped internal condition — should be unreachable in shipping code.
    Internal = 8,
}

/// The current operating mode a module advertises as a gauge. A blocked
/// module retains its work and names the blocking phase; `AwaitingConfig` is NOT
/// `Faulted`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Mode {
    AwaitingConfig = 0,
    Ready = 1,
    OutputBlocked = 2,
    BarrierWait = 3,
    Faulted = 4,
}

impl Mode {
    #[inline]
    pub const fn as_u8(self) -> u8 {
        self as u8
    }
}
