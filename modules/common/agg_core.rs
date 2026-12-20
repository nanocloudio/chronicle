// Bounded, no_std, no-alloc AGGREGATION core. Like `core.rs` and
// `pipeline_core.rs` it carries NO inner attributes and NO test module, so it is
// `include!`d verbatim by both this crate (`lib.rs`) and the on-device Fluxor
// module (`modules/app/aggregation/mod.rs`) — one source of truth, host and
// device.
//
// This is the on-device aggregation engine, reduced to what a bounded,
// allocation-free runtime can hold:
//   * event-time TUMBLING and SLIDING windows (pane-aligned: size + step) with a
//     guard watermark (max_event_time - lateness) and on-watermark finalization;
//   * MULTIPLE concurrent open panes per lane (a fixed pane array), so
//     out-of-order events land in the correct window rather than eagerly rolling;
//   * KEYED lanes with bounded cardinality (a fixed lane array; a new key past
//     the ceiling is answered absent + audited);
//   * the fixed-size monoid operators COUNT/SUM/MIN/MAX/AVG
//     (each a couple of i64s), plus ONE COLLECTION operator (DISTINCT/TOPK/
//     QUANTILE) over a bounded sorted multiset (`Coll`). A late correction
//     folds into every operator alike: a finalized pane keeps its cell, so the
//     corrected answer is the one the whole window gives.
//   * EXACT or ABSENT: arithmetic is checked, never wrapped or saturated. A value
//     that overflowed, and a collection answer from a cell that could not keep
//     every value it needed, is emitted ABSENT (its `state` field left null) and
//     counted (`arith_overflows`, `coll_overflows`) — never as a wrong number.
//   * RETRACTABLE CORRECTIONS: a late event within `correction_horizon` of the
//     watermark re-folds into its finalized (still-retained) pane and re-emits;
//     beyond the horizon (or once the pane is reclaimed) it is dropped + audited.
//   * a typed EMIT: the finished state is projected through checked-CEL bytecode
//     over a synthesized `ctx = {key, state, window, event}` message. A field
//     it cannot compute is left absent, and an answer that still does not
//     encode goes out with its state absent; neither stops the engine or
//     holds an event back (`emit_failures`).
//
// Bounded-state contract (deterministic): each lane holds at most `MAX_PANES`
// live panes (open or finalized-within-horizon); a finalized pane is reclaimed
// once its end falls below `watermark - correction_horizon` and can receive no
// more corrections. A window is closed for every key once its end is at or
// below the watermark, so a late event for a reclaimed window is dropped, never
// reopened. Panes the new watermark closes are finalized and reclaimed BEFORE
// the event is routed, so a definition whose `(size + lateness + horizon) /
// step` fits `MAX_PANES` (checked at load) never runs out of panes. A lane
// whose panes are all reclaimed is released for another key; a key that finds
// no lane is answered with its windows' state absent, never silently; and a
// lane the key takes later answers absent for each window that may hold the
// event it never folded (the refusal record, `REFUSED_BUCKETS`).
// `windows_for` matches the host pane assignment exactly.

// ── Capacities, supplied by the mounting site ───────────────────────────────
//
// The six `AGG_CAP_*` constants below are DECLARED BY WHOEVER MOUNTS THIS CORE,
// before the `include!`. Nothing here chooses them.
//
// They are the dominant term in the mounting module's state, not a detail: the
// emission queue and the collection cells are `MAX_LANES x MAX_PANES` products,
// so they scale as the product of two of these, and with the checkpoint buffer
// they outweigh every other buffer the engine holds. What a target
// can afford for them is a property of that target's state arena, which this core
// cannot see.
//
// Nor does it read `abi::config` to find out. This core is mounted by the host
// test harness as well as by the engine, and the harness is an ordinary std crate
// with no SDK in scope — a reference to `abi::` here would make the core
// untestable, and capacity arithmetic is the last thing that should be untested.
//
// So each mounting site declares them from what it knows: the engine derives them
// from `abi::config::TARGET_CLASS`, and the harness states the
// capacities its boundary assertions are written against. The names are
// deliberately prefixed and deliberately unlike the public aliases below, so a
// mount that omits one gets an unresolved-name error rather than a silent
// fallback to a default that fits nothing.

/// Maximum distinct keys (lanes) held at once — the bounded-cardinality ceiling.
pub const MAX_LANES: usize = AGG_CAP_LANES;
/// Maximum operators in one aggregation.
pub const MAX_OPS: usize = AGG_CAP_OPS;
/// Maximum live panes (open + finalized-within-horizon windows) per lane.
pub const MAX_PANES: usize = AGG_CAP_PANES;
/// Maximum windows one event can belong to (sliding-window overlap bound).
///
/// Cannot exceed the panes a lane holds: an event matching more windows than the
/// lane can keep would fold into panes that are immediately evicted, which reads
/// as silently dropped aggregation rather than as the capacity limit it is.
pub const MAX_WIN_PER_EVENT: usize = AGG_CAP_PANES;
/// The largest checkpoint the mount stages and resumes from.
pub const MAX_SNAPSHOT: usize = AGG_CAP_CKPT;
/// The largest frame one answer encodes to. A larger answer goes out with its
/// state absent instead, and one whose key alone is past it is not delivered;
/// either is counted (`AggState::emit_failures`).
pub const EMIT_FRAME_CAP: usize = AGG_CAP_FRAME;
/// Strings a `key`, an `event_time`, a selector or a filter may build, and
/// those `emit` may.
const EVENT_SCRATCH: usize = AGG_EVENT_SCRATCH;
/// — as much as an answer holds, and twice that where the stack is not an RP
/// core's, so a nested message may hold strings built for it.
const EMIT_SCRATCH: usize = if cfg!(target_pointer_width = "64") {
    2 * AGG_CAP_FRAME
} else {
    AGG_CAP_FRAME
};
/// Maximum length of a byte-string partition key.
///
/// NOT scaled with the others. A key is an identity, not a quantity: truncating
/// it would merge two distinct keys into one lane and silently aggregate across
/// them, and 48 bytes is what a routing key needs regardless of how many of them
/// a die can hold. A key too long is refused (`AggError::KeyTooLong`).
pub const KEY_CAP: usize = AGG_KEY_CAP;

// The capacities must be coherent, and a reduced class is where an incoherent set
// would first appear. Asserted here so a mount that halves one and forgets
// another fails the build rather than the aggregation.
const _: () = assert!(MAX_LANES >= 1 && MAX_PANES >= 1 && MAX_OPS >= 1);
const _: () = assert!(MAX_WIN_PER_EVENT <= MAX_PANES);
const _: () = assert!(COLL_CAP >= 1);
// The checkpoint writes the lane, pane and operator counts as bytes, and a
// cell's length below its saturation bit.
const _: () = assert!(MAX_LANES <= 255 && MAX_PANES <= 255 && MAX_OPS <= 255);
const _: () = assert!(COLL_CAP < COLL_SATURATED as usize);

/// An aggregation operator.
///
/// The first five are fixed-size monoids: their whole accumulator is two `i64`s,
/// so they cost nothing beyond `Acc`. The last three are COLLECTION operators —
/// they are defined over the multiset of selected values, not a running scalar,
/// and so need per-pane storage. On device that storage is bounded (`COLL_CAP`
/// values per pane) and drawn from a fixed pool; see `Coll`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggOp {
    Count,
    Sum,
    Min,
    Max,
    Avg,
    /// Cardinality of the distinct selected values.
    Distinct,
    /// Sum of the `k` largest selected values.
    TopK(u16),
    /// Nearest-rank quantile at `permille`/1000 over the selected values.
    Quantile(u16),
}

impl AggOp {
    /// Whether this operator accumulates a multiset rather than a scalar, and so
    /// needs a `Coll` cell.
    pub fn is_collection(&self) -> bool {
        matches!(self, AggOp::Distinct | AggOp::TopK(_) | AggOp::Quantile(_))
    }
}

/// The checkpoint format version. Exactly one is written and exactly one is
/// accepted — a snapshot that is not this version is refused, not half-understood.
///
/// There is one format, and it is the current one. The version increments on
/// every layout change and only the current version is accepted, so a
/// checkpoint written under another layout is refused rather than misread. The
/// capacities the layout is sized by (`MAX_OPS`, `MAX_PANES`) are recorded in
/// the header and must match, as must the definition (`AggState::bind`); a
/// class with the same ones resumes it if its keys fit that class's lanes. A
/// checkpoint with bytes past its end is refused, not partly read.
pub const CKPT_VER: u8 = 7;

/// Buckets of the refusal record: a key refused a lane marks its bucket with
/// the event's time, so a lane the key takes later knows which of its windows
/// may hold an event it never folded. Keys sharing a bucket share the mark,
/// which only ever makes an answer absent, never wrong.
pub const REFUSED_BUCKETS: usize = AGG_REFUSED_BUCKETS;
const _: () = assert!(REFUSED_BUCKETS.is_power_of_two());

/// The refusal-record bucket of a key: FNV-1a over a type tag and its bytes.
fn refused_bucket(is_int: bool, int: i64, bytes: &[u8]) -> usize {
    let mut h = Fnv::new();
    h.bytes(&[is_int as u8]);
    if is_int {
        h.int(int);
    } else {
        h.bytes(bytes);
    }
    (h.0 & (REFUSED_BUCKETS as u64 - 1)) as usize
}

/// The bit of a checkpointed cell's length byte that marks the cell saturated.
const COLL_SATURATED: u8 = 0x80;

/// How many selected values one collection cell retains.
///
/// This is the device's bounded-state ceiling for Distinct/TopK/Quantile, which
/// are mathematically unbounded. It is deliberately small: the pool is a fixed
/// `MAX_LANES × MAX_PANES` array, so every value here costs 1 KiB of module
/// state. Saturation is COUNTED (`coll_overflows`) and the saturated cell's
/// answer is emitted ABSENT — an operator whose result stopped being exact
/// gives no number rather than a wrong one.
pub const COLL_CAP: usize = AGG_CAP_COLL;

/// A bounded, sorted-ascending multiset of `i64` — the single structure behind
/// all three collection operators. Distinct inserts uniquely and reports its
/// length; TopK keeps the `k` largest and reports their sum; Quantile keeps the
/// sample and reports a nearest-rank pick. Kept sorted on insert so every read
/// is a direct index and no operator needs a second pass.
#[derive(Debug, Clone, Copy)]
struct Coll {
    vals: [i64; COLL_CAP],
    len: u8,
    /// A value the operator needed could not be kept: the answer is not exact.
    saturated: bool,
}

impl Coll {
    fn empty() -> Self {
        Coll {
            vals: [0; COLL_CAP],
            len: 0,
            saturated: false,
        }
    }

    /// Index of the first element `>= v` (lower bound) in `vals[..len]`.
    fn lower_bound(&self, v: i64) -> usize {
        let (mut lo, mut hi) = (0usize, self.len as usize);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.vals[mid] < v {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    }

    /// Insert `v` at `at`, shifting the tail right. Caller guarantees room.
    fn insert_at(&mut self, at: usize, v: i64) {
        let mut i = self.len as usize;
        while i > at {
            self.vals[i] = self.vals[i - 1];
            i -= 1;
        }
        self.vals[at] = v;
        self.len += 1;
    }

    /// Fold one selected value. Returns `false` when the value could not be
    /// retained exactly (the caller counts it); the cell is then saturated and
    /// answers absent.
    fn fold(&mut self, kind: AggOp, v: i64) -> bool {
        let exact = self.fold_exact(kind, v);
        if !exact {
            self.saturated = true;
        }
        exact
    }

    fn fold_exact(&mut self, kind: AggOp, v: i64) -> bool {
        let at = self.lower_bound(v);
        match kind {
            AggOp::Distinct => {
                // Already present: idempotent, and never an overflow.
                if at < self.len as usize && self.vals[at] == v {
                    return true;
                }
                if self.len as usize == COLL_CAP {
                    return false;
                }
                self.insert_at(at, v);
                true
            }
            AggOp::TopK(k) => {
                // Only the k largest matter, so a full cell can still accept a
                // value exactly — by evicting the smallest, which TopK would
                // have discarded anyway. Exact whenever k <= COLL_CAP; past it,
                // exact until a value has to be let go.
                let cap = if (k as usize) < COLL_CAP {
                    k as usize
                } else {
                    COLL_CAP
                };
                if cap == 0 {
                    return true;
                }
                if self.len as usize == cap {
                    if v <= self.vals[0] {
                        return k as usize <= COLL_CAP;
                    }
                    // Drop the smallest, then insert into the vacated order.
                    let mut i = 0;
                    while i + 1 < self.len as usize {
                        self.vals[i] = self.vals[i + 1];
                        i += 1;
                    }
                    self.len -= 1;
                    let at = self.lower_bound(v);
                    self.insert_at(at, v);
                    return k as usize <= COLL_CAP;
                }
                self.insert_at(at, v);
                true
            }
            AggOp::Quantile(_) => {
                if self.len as usize == COLL_CAP {
                    return false;
                }
                self.insert_at(at, v);
                true
            }
            _ => true,
        }
    }

    /// The cell's answer, or `None` when there is no exact one: the cell
    /// saturated, a TopK sum overflowed i64, or a quantile has no values.
    fn value(&self, kind: AggOp) -> Option<i64> {
        if self.saturated {
            return None;
        }
        let n = self.len as usize;
        match kind {
            AggOp::Distinct => Some(n as i64),
            AggOp::TopK(_) => {
                // `vals` is ascending and already truncated to k, so this is the
                // sum of the k largest — checked, never saturated.
                let mut s: i64 = 0;
                let mut i = 0;
                while i < n {
                    s = s.checked_add(self.vals[i])?;
                    i += 1;
                }
                Some(s)
            }
            AggOp::Quantile(permille) => {
                if n == 0 {
                    return None;
                }
                // Nearest-rank: rank = ceil(p/1000 * n), 1-based, clamped to n.
                let nn = n as u64;
                let p = permille as u64;
                let scaled = p.saturating_mul(nn);
                // Nearest-rank: round UP, so p100 lands on the maximum rather
                // than one short of it.
                let mut rank = scaled / 1000;
                if !scaled.is_multiple_of(1000) {
                    rank += 1;
                }
                if rank < 1 {
                    rank = 1;
                }
                if rank > nn {
                    rank = nn;
                }
                Some(self.vals[(rank - 1) as usize])
            }
            _ => Some(0),
        }
    }
}

/// When a window emits. `OnClose` (the default) fires once, when the event-time
/// watermark closes the window — the low-volume, exactly-final policy. `Continuous`
/// ALSO fires the pane's current partial state after every event folded into it
/// (early firing) — low-latency incremental results, a per-event firing policy;
/// the on-close final still fires. An explicit trigger model, not a hardcoded
/// policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EmitTrigger {
    OnClose,
    Continuous,
    /// Fire a pane's running partial every `n` events folded into it since its
    /// last emit (count-based / processing-position firing). `n` is at least 1.
    OnCount(u32),
    /// Flush ALL live panes every `period` events ingested by the operator — a
    /// deterministic logical processing-time timer (one tick per event, not
    /// wall-clock), bounding emit latency regardless of key distribution.
    /// `period` is at least 1.
    OnProcessing(u32),
    /// A ROLLING window: each event is answered once, over the key's events
    /// in the `window_size` up to and including it. The count is how many of a
    /// key's latest events are kept to answer from, at least 1.
    Rolling(u32),
}

impl EmitTrigger {
    /// Decode the definition container's trailing trigger bytes, which end the
    /// container. Empty is `OnClose`; otherwise a kind byte — `0` OnClose,
    /// `1` Continuous, `2` OnCount, `3` OnProcessing, `4` Rolling — and for the
    /// last three a `[count:u32 LE]` of at least 1. `None` for anything else: an unknown
    /// kind, a missing or zero count, or bytes past the trigger. A definition
    /// whose emit policy cannot be read is refused, never run with another.
    pub fn decode(tail: &[u8]) -> Option<Self> {
        let count = |b: &[u8]| -> Option<u32> {
            let n = u32::from_le_bytes(b.try_into().ok()?);
            (n >= 1).then_some(n)
        };
        match tail {
            [] | [0] => Some(EmitTrigger::OnClose),
            [1] => Some(EmitTrigger::Continuous),
            [2, n @ ..] => count(n).map(EmitTrigger::OnCount),
            [3, n @ ..] => count(n).map(EmitTrigger::OnProcessing),
            [4, n @ ..] => count(n).map(EmitTrigger::Rolling),
            _ => None,
        }
    }
}

/// One operator's definition: its kind, the value-selector bytecode (evaluated
/// over the event; COUNT ignores it) and an optional filter.
#[derive(Debug, Clone, Copy)]
pub struct OpSpec<'a> {
    pub kind: AggOp,
    pub selector: &'a [u8],
    pub sel_cost: u64,
    /// A Bool program over the event; the operator folds only events for which
    /// it is true. False, or unknown (it read an absent field), skips the event
    /// for this operator alone. Empty folds every event.
    pub predicate: &'a [u8],
    pub pred_cost: u64,
}

/// A complete aggregation definition. `key`/`time`/operator selectors are checked
/// CEL over the event; `emit` is checked CEL constructing the output over `ctx`.
pub struct AggSpec<'a> {
    pub window_size: i64,
    /// Pane stride for sliding windows; `0` (or `== window_size`) is tumbling.
    pub window_step: i64,
    pub lateness: i64,
    /// Allowed lateness for corrections after a window finalizes: a
    /// late event whose time is `>= watermark - correction_horizon` re-folds into
    /// the finalized window and re-emits. `0` disables corrections (late = drop).
    pub correction_horizon: i64,
    pub key_code: &'a [u8],
    pub key_cost: u64,
    pub time_code: &'a [u8],
    pub time_cost: u64,
    pub ops: &'a [OpSpec<'a>],
    pub emit_code: &'a [u8],
    pub emit_cost: u64,
    /// Bounded-cardinality ceiling; the effective lane cap is
    /// `min(MAX_LANES, max_lanes)`.
    pub max_lanes: u32,
    /// When windows emit (default `OnClose`). `Continuous` adds early per-event
    /// firing of the touched panes' partial state.
    pub emit_trigger: EmitTrigger,
}

impl AggSpec<'_> {
    /// The pane stride: `window_step` when sliding, else the window size.
    fn step(&self) -> i64 {
        if self.window_step > 0 {
            self.window_step
        } else {
            self.window_size
        }
    }

    /// Whether this target can run the definition: its operators fit, its
    /// trigger can fire, and its window fits the memory a lane holds. The
    /// module asks at load and [`ingest`] on every event, so a definition that
    /// passes never leaves a window short for want of room.
    pub fn check(&self) -> Result<(), AggError> {
        if self.ops.len() > MAX_OPS {
            return Err(AggError::TooManyOps);
        }
        let collections = self.ops.iter().filter(|o| o.kind.is_collection()).count();
        if collections > 1 {
            return Err(AggError::TooManyCollections);
        }
        if self.window_size <= 0 || self.lateness < 0 || self.correction_horizon < 0 {
            return Err(AggError::PaneBudget);
        }
        let lanes = (self.max_lanes as usize).min(MAX_LANES);
        let checkpoints = |lane: usize| {
            if agg_ckpt_bytes(lanes, lane) > MAX_SNAPSHOT {
                Err(AggError::CheckpointBudget)
            } else {
                Ok(())
            }
        };
        if let EmitTrigger::Rolling(events) = self.emit_trigger {
            let words = u64::from(events).saturating_mul(self.rolling_entry_words() as u64);
            return if events == 0 {
                Err(AggError::BadTrigger)
            } else if collections > 0
                || self.window_step != 0
                || self.correction_horizon != 0
                || words > ROLLING_WORDS as u64
            {
                Err(AggError::PaneBudget)
            } else {
                checkpoints(agg_ckpt_rolling_lane(words as usize, MAX_OPS, COLL_CAP))
            };
        }
        if matches!(
            self.emit_trigger,
            EmitTrigger::OnCount(0) | EmitTrigger::OnProcessing(0)
        ) {
            return Err(AggError::BadTrigger);
        }
        let panes = agg_panes_needed(
            self.window_size,
            self.step(),
            self.lateness,
            self.correction_horizon,
        );
        if self.window_step < 0 || self.window_step > self.window_size || panes > MAX_PANES as i64 {
            return Err(AggError::PaneBudget);
        }
        checkpoints(agg_ckpt_window_lane(
            panes as usize,
            self.ops.len(),
            if collections > 0 { COLL_CAP } else { 0 },
        ))
    }

    /// Words one kept event takes in a rolling lane.
    fn rolling_entry_words(&self) -> usize {
        agg_rolling_entry_words(self.ops.iter().filter(|o| o.kind != AggOp::Count).count())
    }

    /// Refuse a definition one of whose programs this build cannot run: an
    /// opcode or a builtin it does not have. [`check`](Self::check) is the
    /// per-event half; this is asked once, at load.
    pub fn scan(&self) -> Result<(), AggError> {
        for code in [self.key_code, self.time_code, self.emit_code] {
            scan_code(code).map_err(AggError::Eval)?;
        }
        for op in self.ops {
            scan_code(op.selector).map_err(AggError::Eval)?;
            scan_code(op.predicate).map_err(AggError::Eval)?;
        }
        Ok(())
    }

    /// A fingerprint of what the state is made of: the window, the lateness,
    /// the key and time programs, and each operator with its selector and
    /// filter, the correction horizon and the trigger. A checkpoint carries
    /// it, so state built by one definition is never read as another's, and a
    /// resumed instance answers as the uninterrupted one would. The lateness
    /// says which windows have closed, the horizon which closed panes are
    /// kept, and the trigger what a pane's count since its last answer means.
    /// `emit` and the lane ceiling are not part of it: `emit` reads the state
    /// without changing it, and `bind` checks the lanes held against the
    /// ceiling.
    pub fn fingerprint(&self) -> u64 {
        let mut h = Fnv::new();
        h.int(self.window_size);
        h.int(self.step());
        h.int(self.lateness);
        h.int(self.correction_horizon);
        let (trigger, count) = match self.emit_trigger {
            EmitTrigger::OnClose => (0, 0),
            EmitTrigger::Continuous => (1, 0),
            EmitTrigger::OnCount(n) => (2, n),
            EmitTrigger::OnProcessing(n) => (3, n),
            EmitTrigger::Rolling(n) => (4, n),
        };
        h.int(trigger);
        h.int(i64::from(count));
        h.program(self.key_code);
        h.program(self.time_code);
        for op in self.ops {
            let (kind, param) = match op.kind {
                AggOp::Count => (0, 0),
                AggOp::Sum => (1, 0),
                AggOp::Min => (2, 0),
                AggOp::Max => (3, 0),
                AggOp::Avg => (4, 0),
                AggOp::Distinct => (5, 0),
                AggOp::TopK(k) => (6, k),
                AggOp::Quantile(q) => (7, q),
            };
            h.int(kind);
            h.int(i64::from(param));
            h.program(op.selector);
            h.program(op.predicate);
        }
        h.0
    }
}

/// What a checkpoint ends in: FNV-1a over the bytes before it.
fn ckpt_checksum(bytes: &[u8]) -> u64 {
    let mut h = Fnv::new();
    h.bytes(bytes);
    h.0
}

/// FNV-1a, 64-bit.
struct Fnv(u64);

impl Fnv {
    const fn new() -> Self {
        Fnv(0xcbf2_9ce4_8422_2325)
    }
    fn bytes(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 ^= u64::from(b);
            self.0 = self.0.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
    fn int(&mut self, v: i64) {
        self.bytes(&v.to_le_bytes());
    }
    /// Length first, so no two lists of programs run together.
    fn program(&mut self, code: &[u8]) {
        self.int(code.len() as i64);
        self.bytes(code);
    }
}

/// Deterministic aggregation failures. Never panics on malformed input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggError {
    Eval(EvalError),
    BadFrame,
    /// The `key` or a selector produced a value of the wrong type.
    BadType,
    /// More operators than `MAX_OPS`.
    TooManyOps,
    /// A byte/string key longer than `KEY_CAP`. Rejected rather than truncated:
    /// two distinct keys sharing their first `KEY_CAP` bytes must never alias into
    /// one lane and combine their aggregates.
    KeyTooLong,
    /// More than one collection operator (Distinct/TopK/Quantile): the pane
    /// holds one collection cell, so a second could only report a wrong answer.
    TooManyCollections,
    /// An event time no window holds: negative, since windows start at 0, or
    /// so late that the window it starts would end past the last time there
    /// is. Refused rather than folded into nothing.
    BadTime,
    /// An `OnCount` or `OnProcessing` trigger with a count of 0, which would
    /// never fire.
    BadTrigger,
    /// A window shape a lane cannot hold: a step past the size, or more panes
    /// a key than `MAX_PANES` ([`agg_panes_needed`]), so some window would
    /// find no pane and be left short. For a rolling window: more events kept
    /// than a lane has room for, a step, a horizon, or a collection operator.
    PaneBudget,
    /// The lanes it asks for could hold more than one checkpoint carries
    /// ([`MAX_SNAPSHOT`]), so some state could not be saved.
    CheckpointBudget,
}

/// One monoid accumulator cell; interpreted by the operator's kind.
#[derive(Debug, Clone, Copy)]
struct Acc {
    a: i64, // Count/Sum/Min/Max value; Avg sum
    b: i64, // Avg count; Min/Max 1 once a value is taken; `ACC_OVERFLOWED` once Count/Sum/Avg overflowed
}

/// `Acc::b` of a Count/Sum/Avg that overflowed i64: its value is absent from
/// then on. No count is negative, so the mark cannot be a real one, and it rides
/// in the checkpoint with the accumulator.
const ACC_OVERFLOWED: i64 = -1;

impl Acc {
    fn init(kind: AggOp) -> Self {
        match kind {
            AggOp::Min => Acc { a: i64::MAX, b: 0 },
            AggOp::Max => Acc { a: i64::MIN, b: 0 },
            // Collection operators keep no scalar; their state is a `Coll`.
            _ => Acc { a: 0, b: 0 },
        }
    }
    fn fold(&mut self, kind: AggOp, v: i64) {
        if self.b == ACC_OVERFLOWED {
            return;
        }
        match kind {
            AggOp::Count => match self.a.checked_add(1) {
                Some(a) => self.a = a,
                None => self.b = ACC_OVERFLOWED,
            },
            AggOp::Sum => match self.a.checked_add(v) {
                Some(a) => self.a = a,
                None => self.b = ACC_OVERFLOWED,
            },
            AggOp::Min => {
                if v < self.a {
                    self.a = v;
                }
                self.b = 1;
            }
            AggOp::Max => {
                if v > self.a {
                    self.a = v;
                }
                self.b = 1;
            }
            AggOp::Avg => match (self.a.checked_add(v), self.b.checked_add(1)) {
                (Some(a), Some(b)) => {
                    self.a = a;
                    self.b = b;
                }
                _ => self.b = ACC_OVERFLOWED,
            },
            // Handled by the pane's `Coll` cell, not here.
            AggOp::Distinct | AggOp::TopK(_) | AggOp::Quantile(_) => {}
        }
    }
    /// The accumulator's answer, or `None` when it overflowed, or when an
    /// average, a minimum or a maximum has taken no value (a `where` filter
    /// can skip every event of a window).
    fn value(&self, kind: AggOp) -> Option<i64> {
        match kind {
            AggOp::Count | AggOp::Sum | AggOp::Avg if self.b == ACC_OVERFLOWED => None,
            AggOp::Min | AggOp::Max if self.b == 0 => None,
            // `checked_div` (not `/`) so a freestanding module links no
            // panic-on-overflow path; `b` is a positive count here.
            AggOp::Avg => self.a.checked_div(self.b),
            _ => Some(self.a),
        }
    }
}

/// One window's accumulators for a lane. `used` distinguishes a live slot;
/// `finalized` marks a window that emitted and is retained only for corrections.
#[derive(Debug, Clone, Copy)]
struct Pane {
    used: bool,
    finalized: bool,
    window_start: i64,
    accs: [Acc; MAX_OPS],
    /// Events folded since this pane last emitted — drives the `OnCount` trigger.
    /// Reset to 0 on every emit; serialized so count-firing survives checkpoints.
    since_emit: u32,
}

impl Pane {
    fn empty() -> Self {
        Pane {
            used: false,
            finalized: false,
            window_start: 0,
            accs: [Acc { a: 0, b: 0 }; MAX_OPS],
            since_emit: 0,
        }
    }
    fn end(&self, spec: &AggSpec) -> i64 {
        self.window_start.saturating_add(spec.window_size)
    }
}

/// One keyed lane: its partition key plus a bounded set of live panes (open
/// windows and finalized-within-horizon windows). `Copy` so the whole state
/// serializes trivially.
#[derive(Debug, Clone, Copy)]
struct Lane {
    active: bool,
    key_is_int: bool,
    key_int: i64,
    key: [u8; KEY_CAP],
    key_len: usize,
    /// The refusal mark of the key's bucket when it took this lane: a window
    /// starting at or before it may hold an event of the key that found no
    /// lane, so it answers absent. `i64::MIN` when nothing was refused.
    refused_at: i64,
    panes: [Pane; MAX_PANES],
}

impl Lane {
    fn empty() -> Self {
        Lane {
            active: false,
            key_is_int: false,
            key_int: 0,
            key: [0u8; KEY_CAP],
            key_len: 0,
            refused_at: i64::MIN,
            panes: [Pane::empty(); MAX_PANES],
        }
    }
    fn key_matches(&self, is_int: bool, int: i64, bytes: &[u8]) -> bool {
        if self.key_is_int != is_int {
            return false;
        }
        if is_int {
            self.key_int == int
        } else {
            self.key_len == bytes.len() && self.key[..self.key_len] == *bytes
        }
    }
    fn find_pane(&self, w: i64) -> Option<usize> {
        let mut pi = 0;
        while pi < MAX_PANES {
            if self.panes[pi].used && self.panes[pi].window_start == w {
                return Some(pi);
            }
            pi += 1;
        }
        None
    }
    /// Claim a free pane slot for window `w`, initializing accumulators. `None`
    /// when all `MAX_PANES` slots are live (bounded-state overflow).
    fn open_pane(&mut self, w: i64, spec: &AggSpec) -> Option<usize> {
        let mut pi = 0;
        while pi < MAX_PANES {
            if !self.panes[pi].used {
                let mut accs = [Acc { a: 0, b: 0 }; MAX_OPS];
                let mut k = 0;
                while k < spec.ops.len() {
                    accs[k] = Acc::init(spec.ops[k].kind);
                    k += 1;
                }
                self.panes[pi] = Pane {
                    used: true,
                    finalized: false,
                    window_start: w,
                    accs,
                    since_emit: 0,
                };
                return Some(pi);
            }
            pi += 1;
        }
        None
    }
}

/// The bounded aggregation engine state. Lives in module state on device.
pub struct AggState {
    lanes: [Lane; MAX_LANES],
    lane_count: usize,
    max_event_time: i64,
    lane_overflows: u32,
    late_drops: u32,
    corrections: u32,
    pane_overflows: u32,
    /// Monotonic logical processing clock: one tick per event ingested. Drives
    /// the `OnProcessing` trigger deterministically (independent of wall-clock,
    /// so it replays identically). Serialized so periodic firing stays aligned
    /// across a checkpoint/restart.
    processing_clock: u64,
    /// Backing store for the collection operators (Distinct/TopK/Quantile).
    ///
    /// Indexed by `lane_idx * MAX_PANES + pane_idx` — DERIVED, never allocated,
    /// so there is no free list to keep consistent. Slots are stable while the
    /// engine runs, because neither lanes nor panes are compacted; a checkpoint
    /// carries each cell with its pane, so a restore — which packs a lane's
    /// panes into its first slots — lands every cell under the pane it left.
    ///
    /// One collection operator per aggregation; a second is rejected at ingest
    /// (`AggError::TooManyCollections`) rather than silently mis-scored. Keeping the
    /// pool off `Acc` is what stops Distinct/TopK/Quantile from charging their
    /// storage to every Sum-only deployment.
    colls: [Coll; MAX_LANES * MAX_PANES],
    /// Values a full `Coll` could not retain exactly.
    coll_overflows: u32,
    /// Answers some part of which `emit` could not give.
    emit_failures: u32,
    /// Answers not delivered at all. Counted for the running module alone, so
    /// not checkpointed.
    answers_lost: u32,
    /// Emitted values withheld (absent) because their arithmetic overflowed.
    arith_overflows: u32,
    /// The watermark at which the next pane is to be finalized or reclaimed, so
    /// an event that closes nothing looks at no other lane. Never late;
    /// `i64::MIN`, as after a restore, means it is not known.
    due: i64,
    /// The [`AggSpec::fingerprint`] of the definition this state belongs to
    /// ([`AggState::bind`]); 0 for a state no definition was bound to.
    definition: u64,
    /// Per bucket, the latest event time of a key refused a lane (`i64::MIN`
    /// for none). See [`REFUSED_BUCKETS`].
    refused: [i64; REFUSED_BUCKETS],
}

/// Words one pane lends a rolling window: its accumulators and its collection
/// cell.
const PANE_WORDS: usize = agg_rolling_words(1, MAX_OPS, COLL_CAP);
/// Words a rolling lane keeps its events in: all of its panes' memory. A
/// rolling window has no panes, so a lane lends it theirs — the state is no
/// larger for it, and the checkpoint, which writes what its panes hold,
/// carries the events with no layout of its own.
const ROLLING_WORDS: usize = agg_rolling_words(MAX_PANES, MAX_OPS, COLL_CAP);

// A rolling lane's events: entry `i` is `[time][mask][value…]` — the event's
// time, a bit per operator that folds it, and one value per operator that
// selects one — at word `i * entry words`. Pane 0 says how many are held
// (`since_emit`) and the newest one's time (`window_start`).
impl AggState {
    fn rolling_word(&self, li: usize, w: usize) -> i64 {
        let (pi, r) = (w / PANE_WORDS, w % PANE_WORDS);
        if r < 2 * MAX_OPS {
            let acc = &self.lanes[li].panes[pi].accs[r / 2];
            if r.is_multiple_of(2) {
                acc.a
            } else {
                acc.b
            }
        } else {
            self.colls[li * MAX_PANES + pi].vals[r - 2 * MAX_OPS]
        }
    }

    fn set_rolling_word(&mut self, li: usize, w: usize, v: i64) {
        let (pi, r) = (w / PANE_WORDS, w % PANE_WORDS);
        if !self.lanes[li].panes[pi].used {
            self.lanes[li].panes[pi] = Pane::empty();
            self.lanes[li].panes[pi].used = true;
            self.colls[li * MAX_PANES + pi] = Coll::empty();
        }
        if r < 2 * MAX_OPS {
            let acc = &mut self.lanes[li].panes[pi].accs[r / 2];
            if r.is_multiple_of(2) {
                acc.a = v;
            } else {
                acc.b = v;
            }
        } else {
            let cell = &mut self.colls[li * MAX_PANES + pi];
            cell.vals[r - 2 * MAX_OPS] = v;
            // As many values as are in use: what a checkpoint writes.
            cell.len = cell.len.max((r - 2 * MAX_OPS + 1) as u8);
        }
    }
}

/// Index of the single collection operator in `spec.ops`, if any.
fn coll_op_index(spec: &AggSpec) -> Option<usize> {
    let mut k = 0;
    while k < spec.ops.len() {
        if spec.ops[k].kind.is_collection() {
            return Some(k);
        }
        k += 1;
    }
    None
}

impl Default for AggState {
    fn default() -> Self {
        Self::new()
    }
}

impl AggState {
    /// Return to the empty state in place. On a small part the state is a
    /// large fraction of RAM, so a module initialises it where it lives rather
    /// than building one on the stack and copying it in.
    pub fn reset(&mut self) {
        for lane in self.lanes.iter_mut() {
            *lane = Lane::empty();
        }
        for coll in self.colls.iter_mut() {
            *coll = Coll::empty();
        }
        self.lane_count = 0;
        self.max_event_time = i64::MIN;
        self.lane_overflows = 0;
        self.late_drops = 0;
        self.corrections = 0;
        self.pane_overflows = 0;
        self.processing_clock = 0;
        self.coll_overflows = 0;
        self.emit_failures = 0;
        self.answers_lost = 0;
        self.arith_overflows = 0;
        self.due = i64::MIN;
        self.definition = 0;
        self.refused = [i64::MIN; REFUSED_BUCKETS];
    }

    /// Say which definition this state belongs to. `false`, and the state
    /// unchanged, when a checkpoint restored it and `spec` cannot go on from
    /// it: it is another definition's, or names none; it holds more lanes than
    /// `spec` allows; or it holds a collection cell longer than the operator
    /// keeps.
    pub fn bind(&mut self, spec: &AggSpec) -> bool {
        let fingerprint = spec.fingerprint();
        if self.definition != fingerprint && (self.definition != 0 || self.lane_count != 0) {
            return false;
        }
        let held = self.lanes.iter().filter(|l| l.active).count();
        if held as u64 > u64::from(spec.max_lanes) {
            return false;
        }
        if !matches!(spec.emit_trigger, EmitTrigger::Rolling(_)) {
            let mut most = 0usize;
            for op in spec.ops {
                match op.kind {
                    AggOp::TopK(k) => most = (k as usize).min(COLL_CAP),
                    AggOp::Distinct | AggOp::Quantile(_) => most = COLL_CAP,
                    _ => {}
                }
            }
            if self.colls.iter().any(|c| c.len as usize > most) {
                return false;
            }
        }
        self.definition = fingerprint;
        true
    }

    pub fn new() -> Self {
        AggState {
            lanes: [Lane::empty(); MAX_LANES],
            lane_count: 0,
            max_event_time: i64::MIN,
            lane_overflows: 0,
            late_drops: 0,
            corrections: 0,
            pane_overflows: 0,
            processing_clock: 0,
            colls: [Coll::empty(); MAX_LANES * MAX_PANES],
            coll_overflows: 0,
            emit_failures: 0,
            answers_lost: 0,
            arith_overflows: 0,
            due: i64::MIN,
            definition: 0,
            refused: [i64::MIN; REFUSED_BUCKETS],
        }
    }
    /// Selected values a collection operator could not retain exactly because
    /// its bounded cell was full. The saturated cell's answer is emitted absent
    /// from then on — surfaced, not hidden.
    pub fn coll_overflows(&self) -> u32 {
        self.coll_overflows
    }
    /// Emitted values withheld (emitted absent) because a Count/Sum/Avg or a
    /// TopK sum overflowed i64 — counted once per emission that withheld one.
    pub fn arith_overflows(&self) -> u32 {
        self.arith_overflows
    }
    /// Answers `emit` could not give whole: a field it could not compute went
    /// out absent, or the answer did not encode and went out with its state
    /// absent, or not at all ([`answers_lost`](Self::answers_lost)).
    pub fn emit_failures(&self) -> u32 {
        self.emit_failures
    }
    /// Answers that could not be delivered even with their state absent.
    pub fn answers_lost(&self) -> u32 {
        self.answers_lost
    }
    /// Account for one answer.
    fn answered(&mut self, a: Answer) {
        if a != Answer::Whole {
            self.emit_failures = self.emit_failures.saturating_add(1);
        }
        if a == Answer::Lost {
            self.answers_lost = self.answers_lost.saturating_add(1);
        }
    }
    pub fn lane_overflows(&self) -> u32 {
        self.lane_overflows
    }
    pub fn late_drops(&self) -> u32 {
        self.late_drops
    }
    /// Retractable corrections applied to already-finalized windows.
    pub fn corrections(&self) -> u32 {
        self.corrections
    }
    /// Events dropped because a lane's live-pane set was full (bounded state).
    pub fn pane_overflows(&self) -> u32 {
        self.pane_overflows
    }

    fn find_lane(&self, is_int: bool, int: i64, bytes: &[u8]) -> Option<usize> {
        let mut i = 0;
        while i < self.lane_count {
            if self.lanes[i].active && self.lanes[i].key_matches(is_int, int, bytes) {
                return Some(i);
            }
            i += 1;
        }
        None
    }

    /// Serialize the full aggregation state into `out` deterministically — a
    /// CHECKPOINT for replay/recovery (the durable-state capability).
    /// Layout, all little-endian:
    ///   [ver][max_ops:u8][max_panes:u8][definition:u64][max_event_time:i64]
    ///   [lane_overflows:u32][late_drops:u32][corrections:u32][pane_overflows:u32]
    ///   [coll_overflows:u32][emit_failures:u32][arith_overflows:u32]
    ///   [refused:i64 × REFUSED_BUCKETS]
    ///   [nlanes:u8]
    ///   per active lane: [slot:u8][key_is_int:u8] then (int) [key_int:i64] or (bytes)
    ///     [key_len:u16][key…]; [refused_at:i64][npanes:u8]
    ///   per used pane: [finalized:u8][window_start:i64]
    ///     [naccs:u8] [a:i64][b:i64]×naccs [since_emit:u32][coll_len:u8, 0x80 set when saturated]
    ///     [coll value:i64 × coll_len]
    ///   [processing_clock:u64][checksum:u64 over every byte before it]
    /// and nothing after it. The checksum finds damage, not forgery: whoever
    /// stores a checkpoint answers for who may write it.
    /// A pane's accumulators are written up to the last one that is not zero,
    /// and the rest restore as the zeros they are, so snapshot/restore need no
    /// `AggSpec` and an operator the definition does not have costs nothing.
    /// The collection cell rides with its pane, length-prefixed. Returns the
    /// byte length, or `None` if `out` is too small. Deterministic:
    /// lanes/panes are emitted in slot order and each cell is already sorted.
    pub fn snapshot(&self, out: &mut [u8]) -> Option<usize> {
        let mut p = 0usize;
        ckpt_put(out, &mut p, &[CKPT_VER, MAX_OPS as u8, MAX_PANES as u8])?;
        ckpt_put(out, &mut p, &self.definition.to_le_bytes())?;
        ckpt_put(out, &mut p, &self.max_event_time.to_le_bytes())?;
        ckpt_put(out, &mut p, &self.lane_overflows.to_le_bytes())?;
        ckpt_put(out, &mut p, &self.late_drops.to_le_bytes())?;
        ckpt_put(out, &mut p, &self.corrections.to_le_bytes())?;
        ckpt_put(out, &mut p, &self.pane_overflows.to_le_bytes())?;
        ckpt_put(out, &mut p, &self.coll_overflows.to_le_bytes())?;
        ckpt_put(out, &mut p, &self.emit_failures.to_le_bytes())?;
        ckpt_put(out, &mut p, &self.arith_overflows.to_le_bytes())?;
        for r in &self.refused {
            ckpt_put(out, &mut p, &r.to_le_bytes())?;
        }
        let mut nlanes = 0u8;
        let mut li = 0;
        while li < self.lane_count {
            if self.lanes[li].active {
                nlanes += 1;
            }
            li += 1;
        }
        ckpt_put(out, &mut p, &[nlanes])?;
        let mut li = 0;
        while li < self.lane_count {
            let lane = &self.lanes[li];
            if !lane.active {
                li += 1;
                continue;
            }
            // Its slot, so a restore keeps the layout a released lane leaves:
            // finalize order and slot reuse both follow it.
            ckpt_put(out, &mut p, &[li as u8, lane.key_is_int as u8])?;
            if lane.key_is_int {
                ckpt_put(out, &mut p, &lane.key_int.to_le_bytes())?;
            } else {
                ckpt_put(out, &mut p, &(lane.key_len as u16).to_le_bytes())?;
                ckpt_put(out, &mut p, &lane.key[..lane.key_len])?;
            }
            ckpt_put(out, &mut p, &lane.refused_at.to_le_bytes())?;
            let mut npanes = 0u8;
            let mut pi = 0;
            while pi < MAX_PANES {
                if lane.panes[pi].used {
                    npanes += 1;
                }
                pi += 1;
            }
            ckpt_put(out, &mut p, &[npanes])?;
            let mut pi = 0;
            while pi < MAX_PANES {
                let pane = &lane.panes[pi];
                if pane.used {
                    // Its slot, so a resumed lane lays its panes out as this
                    // one does: a flush answers panes in slot order.
                    ckpt_put(out, &mut p, &[pi as u8, pane.finalized as u8])?;
                    ckpt_put(out, &mut p, &pane.window_start.to_le_bytes())?;
                    let mut naccs = MAX_OPS;
                    while naccs > 0 && pane.accs[naccs - 1].a == 0 && pane.accs[naccs - 1].b == 0 {
                        naccs -= 1;
                    }
                    ckpt_put(out, &mut p, &[naccs as u8])?;
                    let mut k = 0;
                    while k < naccs {
                        ckpt_put(out, &mut p, &pane.accs[k].a.to_le_bytes())?;
                        ckpt_put(out, &mut p, &pane.accs[k].b.to_le_bytes())?;
                        k += 1;
                    }
                    ckpt_put(out, &mut p, &pane.since_emit.to_le_bytes())?;
                    let cell = &self.colls[li * MAX_PANES + pi];
                    let mark = if cell.saturated { COLL_SATURATED } else { 0 };
                    ckpt_put(out, &mut p, &[cell.len | mark])?;
                    let mut c = 0;
                    while c < cell.len as usize {
                        ckpt_put(out, &mut p, &cell.vals[c].to_le_bytes())?;
                        c += 1;
                    }
                }
                pi += 1;
            }
            li += 1;
        }
        ckpt_put(out, &mut p, &self.processing_clock.to_le_bytes())?;
        let sum = ckpt_checksum(&out[..p]);
        ckpt_put(out, &mut p, &sum.to_le_bytes())?;
        Some(p)
    }

    /// Reconstruct an `AggState` from a [`snapshot`](Self::snapshot). `None` on a
    /// damaged or malformed checkpoint (its checksum, another version, another class's
    /// `MAX_OPS`/`MAX_PANES`, over-cap counts, bytes past its end) —
    /// fail-closed, never a half-built state. Every count is range-checked
    /// against MAX_LANES / MAX_PANES / KEY_CAP / COLL_CAP before use.
    pub fn restore(bytes: &[u8]) -> Option<AggState> {
        let mut st = AggState::new();
        st.restore_into(bytes)?;
        Some(st)
    }

    /// [`restore`](Self::restore) in place, for a state too large to build on
    /// the stack. On `None` the state is left empty, never half-built.
    pub fn restore_into(&mut self, bytes: &[u8]) -> Option<()> {
        self.reset();
        let r = self.fill_from(bytes);
        if r.is_none() {
            self.reset();
        }
        r
    }

    fn fill_from(&mut self, bytes: &[u8]) -> Option<()> {
        let (bytes, sum) = bytes.split_at_checked(bytes.len().checked_sub(8)?)?;
        if ckpt_checksum(bytes) != u64::from_le_bytes(sum.try_into().ok()?) {
            return None;
        }
        let mut p = 0usize;
        let hdr = ckpt_get(bytes, &mut p, 3)?;
        if hdr[0] != CKPT_VER || hdr[1] as usize != MAX_OPS || hdr[2] as usize != MAX_PANES {
            return None;
        }
        let st = self;
        st.definition = u64::from_le_bytes(ckpt_get(bytes, &mut p, 8)?.try_into().ok()?);
        st.max_event_time = i64::from_le_bytes(ckpt_get(bytes, &mut p, 8)?.try_into().ok()?);
        st.lane_overflows = u32::from_le_bytes(ckpt_get(bytes, &mut p, 4)?.try_into().ok()?);
        st.late_drops = u32::from_le_bytes(ckpt_get(bytes, &mut p, 4)?.try_into().ok()?);
        st.corrections = u32::from_le_bytes(ckpt_get(bytes, &mut p, 4)?.try_into().ok()?);
        st.pane_overflows = u32::from_le_bytes(ckpt_get(bytes, &mut p, 4)?.try_into().ok()?);
        st.coll_overflows = u32::from_le_bytes(ckpt_get(bytes, &mut p, 4)?.try_into().ok()?);
        st.emit_failures = u32::from_le_bytes(ckpt_get(bytes, &mut p, 4)?.try_into().ok()?);
        st.arith_overflows = u32::from_le_bytes(ckpt_get(bytes, &mut p, 4)?.try_into().ok()?);
        let mut b = 0;
        while b < REFUSED_BUCKETS {
            st.refused[b] = i64::from_le_bytes(ckpt_get(bytes, &mut p, 8)?.try_into().ok()?);
            b += 1;
        }
        let nlanes = ckpt_get(bytes, &mut p, 1)?[0] as usize;
        if nlanes > MAX_LANES {
            return None;
        }
        let mut n = 0;
        while n < nlanes {
            let li = ckpt_get(bytes, &mut p, 1)?[0] as usize;
            if li >= MAX_LANES || st.lanes[li].active {
                return None;
            }
            let mut lane = Lane::empty();
            lane.active = true;
            lane.key_is_int = ckpt_get(bytes, &mut p, 1)?[0] != 0;
            if lane.key_is_int {
                lane.key_int = i64::from_le_bytes(ckpt_get(bytes, &mut p, 8)?.try_into().ok()?);
            } else {
                let kl = u16::from_le_bytes(ckpt_get(bytes, &mut p, 2)?.try_into().ok()?) as usize;
                if kl > KEY_CAP {
                    return None;
                }
                lane.key[..kl].copy_from_slice(ckpt_get(bytes, &mut p, kl)?);
                lane.key_len = kl;
            }
            lane.refused_at = i64::from_le_bytes(ckpt_get(bytes, &mut p, 8)?.try_into().ok()?);
            let npanes = ckpt_get(bytes, &mut p, 1)?[0] as usize;
            if npanes > MAX_PANES {
                return None;
            }
            let mut n_read = 0;
            while n_read < npanes {
                let pi = ckpt_get(bytes, &mut p, 1)?[0] as usize;
                if pi >= MAX_PANES || lane.panes[pi].used {
                    return None;
                }
                let mut pane = Pane::empty();
                pane.used = true;
                pane.finalized = ckpt_get(bytes, &mut p, 1)?[0] != 0;
                pane.window_start =
                    i64::from_le_bytes(ckpt_get(bytes, &mut p, 8)?.try_into().ok()?);
                let naccs = ckpt_get(bytes, &mut p, 1)?[0] as usize;
                if naccs > MAX_OPS {
                    return None;
                }
                let mut k = 0;
                while k < naccs {
                    pane.accs[k].a =
                        i64::from_le_bytes(ckpt_get(bytes, &mut p, 8)?.try_into().ok()?);
                    pane.accs[k].b =
                        i64::from_le_bytes(ckpt_get(bytes, &mut p, 8)?.try_into().ok()?);
                    k += 1;
                }
                pane.since_emit = u32::from_le_bytes(ckpt_get(bytes, &mut p, 4)?.try_into().ok()?);
                // The pane's collection cell rides with it, under the same slot.
                let craw = ckpt_get(bytes, &mut p, 1)?[0];
                let clen = (craw & !COLL_SATURATED) as usize;
                if clen > COLL_CAP {
                    return None;
                }
                let mut cell = Coll::empty();
                cell.saturated = craw & COLL_SATURATED != 0;
                let mut c = 0;
                while c < clen {
                    cell.vals[c] = i64::from_le_bytes(ckpt_get(bytes, &mut p, 8)?.try_into().ok()?);
                    c += 1;
                }
                cell.len = clen as u8;
                st.colls[li * MAX_PANES + pi] = cell;
                lane.panes[pi] = pane;
                n_read += 1;
            }
            st.lanes[li] = lane;
            if li >= st.lane_count {
                st.lane_count = li + 1;
            }
            n += 1;
        }
        st.processing_clock = u64::from_le_bytes(ckpt_get(bytes, &mut p, 8)?.try_into().ok()?);
        // Bytes past the end are not this layout: refused, not ignored.
        if p != bytes.len() {
            return None;
        }
        Some(())
    }
}

/// Outcome of feeding a replicated-log commit horizon to the [`BarrierGate`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Durability {
    /// No checkpoint is awaiting durability, or the horizon has not yet reached
    /// the pending checkpoint's append index.
    Pending,
    /// The pending checkpoint is now durably committed at `(term, index)` — the
    /// commit horizon reached its append index *under the same term* it was
    /// appended at. Safe to treat the replicated state as recoverable.
    Durable { term: u64, index: u64 },
    /// The horizon reached the append index but under a NEWER term than the
    /// checkpoint was appended at: a leader change may have overwritten the entry
    /// before it committed. Fail-closed — the checkpoint must be re-appended.
    Superseded {
        appended_term: u64,
        committed_term: u64,
    },
}

/// Term-fenced log-index activation barrier (the Clustor
/// `state.distributed.raft.v1` binding). A checkpoint whose snapshot was
/// appended to the replicated log at `(append_term, append_index)` is durable
/// once the raft commit horizon `(committed_term, committed_index)` satisfies
///
///   committed_index >= append_index  AND  committed_term == append_term
///
/// The term equality is the fence: raft only commits an entry indirectly once a
/// later-term entry commits above it, so a horizon that crossed the append index
/// under a *different* term gives no proof our specific entry survived a leader
/// change — treated as `Superseded`, never `Durable`. Deterministic, no clocks,
/// bounded (one checkpoint in flight); the horizon is monotone.
///
/// An index means something only within its partition: consensus runs several
/// logs and commits all of them on one stream. The gate follows one partition's
/// horizon at a time, the pending checkpoint's while there is one.
#[derive(Debug, Clone, Copy)]
pub struct BarrierGate {
    partition: u16,
    committed_term: u64,
    committed_index: u64,
    /// `(append_term, append_index)` of the checkpoint awaiting durability.
    pending: Option<(u64, u64)>,
}

impl Default for BarrierGate {
    fn default() -> Self {
        Self::new()
    }
}

impl BarrierGate {
    pub const fn new() -> Self {
        BarrierGate {
            partition: 0,
            committed_term: 0,
            committed_index: 0,
            pending: None,
        }
    }

    fn follow(&mut self, partition: u16) {
        if partition != self.partition {
            self.partition = partition;
            self.committed_term = 0;
            self.committed_index = 0;
        }
    }

    /// Record that a checkpoint's snapshot was appended to `partition`'s log at
    /// `(term, index)`. At most one checkpoint is tracked at a time; a new append
    /// replaces any still-pending one (the newer snapshot supersedes the older).
    /// The verdict is of the horizon already seen: the commit may arrive before
    /// the word of where the entry went.
    pub fn appended(&mut self, partition: u16, term: u64, index: u64) -> Durability {
        self.follow(partition);
        self.pending = Some((term, index));
        self.judge()
    }

    /// Whether a checkpoint is currently awaiting durability.
    pub fn is_pending(&self) -> bool {
        self.pending.is_some()
    }

    pub fn committed_index(&self) -> u64 {
        self.committed_index
    }

    pub fn committed_term(&self) -> u64 {
        self.committed_term
    }

    /// Feed a commit horizon `(term, index)` of `partition` from
    /// `consensus.committed_entries`. Advances the (monotone) horizon and
    /// returns the durability verdict for the pending checkpoint. On `Durable`
    /// the pending slot is cleared; on `Superseded` it is retained so the caller
    /// can re-append and try again.
    pub fn horizon(&mut self, partition: u16, term: u64, index: u64) -> Durability {
        if self.pending.is_some() && partition != self.partition {
            return Durability::Pending;
        }
        self.follow(partition);
        if index > self.committed_index {
            self.committed_index = index;
        }
        if term > self.committed_term {
            self.committed_term = term;
        }
        self.judge()
    }

    fn judge(&mut self) -> Durability {
        match self.pending {
            None => Durability::Pending,
            Some((at, ai)) => {
                if self.committed_index < ai {
                    Durability::Pending
                } else if self.committed_term == at {
                    self.pending = None;
                    Durability::Durable {
                        term: at,
                        index: ai,
                    }
                } else {
                    Durability::Superseded {
                        appended_term: at,
                        committed_term: self.committed_term,
                    }
                }
            }
        }
    }
}

/// One committed entry on `consensus.committed_entries`, whose payload opens
/// `[partition:u16 LE][term:u64 LE][index:u64 LE]` before the entry's bytes.
pub const MSG_COMMITTED_ENTRY: u8 = 0x24;
/// Bytes of that payload a horizon is read from.
pub const COMMITTED_ENTRY_HDR: usize = 18;

/// `(partition, term, index)` of a `MSG_COMMITTED_ENTRY` payload; `None` when
/// it is too short to name them.
pub fn decode_committed_entry(payload: &[u8]) -> Option<(u16, u64, u64)> {
    let b = payload.get(..COMMITTED_ENTRY_HDR)?;
    Some((
        u16::from_le_bytes([b[0], b[1]]),
        u64::from_le_bytes([b[2], b[3], b[4], b[5], b[6], b[7], b[8], b[9]]),
        u64::from_le_bytes([b[10], b[11], b[12], b[13], b[14], b[15], b[16], b[17]]),
    ))
}

/// One tagged proposal on `consensus.proposals_tagged`, whose payload is
/// `[corr:u64 LE][body]`.
pub const MSG_CLIENT_PROPOSAL: u8 = 0x10;

/// Who leads, on `consensus.leader_state`: `[leader:u8][term:u64 LE]`, `leader`
/// `LEADER_UNKNOWN` while nobody does. The port carries other messages too,
/// which a reader skips.
pub const MSG_LEADER_HINT: u8 = 0x09;
pub const LEADER_UNKNOWN: u8 = 0xFF;

/// The term a framed message on `consensus.leader_state` names a leader for;
/// `None` for any other message, and while no leader is known.
pub fn decode_leader_term(buf: &[u8]) -> Option<u64> {
    match buf.first_chunk::<12>()? {
        [MSG_LEADER_HINT, _, _, leader, term @ ..] if *leader != LEADER_UNKNOWN => {
            Some(u64::from_le_bytes(*term))
        }
        _ => None,
    }
}

/// Framed `MSG_PROPOSAL_ASSIGNED` on `consensus.proposal_assigned`:
/// `[0x14][len:u16][corr:u64 LE][pid:u16][index:u64 LE][term:u64 LE]` — the
/// term the entry was appended in, since an index names an entry only with its
/// partition and term.
pub const MSG_PROPOSAL_ASSIGNED: u8 = 0x14;
/// Framed `MSG_PROPOSAL_REFUSED` on the same port:
/// `[0x27][len:u16][corr:u64 LE][status:u8][leader:u8]` — the tagged proposal
/// `corr` was refused and is in no log (or, for `REFUSED_OUTCOME_UNKNOWN`, may
/// be in one): no assignment for it will ever follow. `leader` 0xFF = none
/// known.
pub const MSG_PROPOSAL_REFUSED: u8 = 0x27;
/// Refusal statuses (Clustor's `CLIENT_REJECT_*`). All but
/// `REFUSED_OUTCOME_UNKNOWN` are "not appended anywhere".
pub const REFUSED_THROTTLED: u8 = 0x01;
pub const REFUSED_NOT_LEADER: u8 = 0x02;
pub const REFUSED_FALLBACK: u8 = 0x04;
pub const REFUSED_TOO_LARGE: u8 = 0x06;
/// The forward reached a leader that may have appended it and none could say:
/// it may or may not commit.
pub const REFUSED_OUTCOME_UNKNOWN: u8 = 0x07;

/// One message on `consensus.proposal_assigned`, decoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProposalReply {
    /// Proposal `corr` was appended to `partition`'s log at `index`, in `term`.
    Assigned {
        corr: u64,
        partition: u16,
        index: u64,
        term: u64,
    },
    /// Proposal `corr` was refused with `status` (`REFUSED_*`); `leader` is the
    /// leader the refusing node knows (0xFF none).
    Refused { corr: u64, status: u8, leader: u8 },
    /// Anything else (another message, or one too short to be either).
    Other,
}

/// Decode one framed message from `consensus.proposal_assigned`.
pub fn decode_proposal_reply(buf: &[u8]) -> ProposalReply {
    let u64_at = |at: usize| -> Option<u64> {
        let b = buf.get(at..at + 8)?;
        Some(u64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    };
    match buf.first() {
        Some(&MSG_PROPOSAL_ASSIGNED) if buf.len() >= 29 => {
            match (u64_at(3), u64_at(13), u64_at(21)) {
                (Some(corr), Some(index), Some(term)) => ProposalReply::Assigned {
                    corr,
                    partition: u16::from_le_bytes([buf[11], buf[12]]),
                    index,
                    term,
                },
                _ => ProposalReply::Other,
            }
        }
        Some(&MSG_PROPOSAL_REFUSED) if buf.len() >= 13 => match u64_at(3) {
            Some(corr) => ProposalReply::Refused {
                corr,
                status: buf[11],
                leader: buf[12],
            },
            None => ProposalReply::Other,
        },
        _ => ProposalReply::Other,
    }
}

/// How long a refused checkpoint proposal waits before it is proposed again
/// under a fresh correlation. A refusal is the leader saying "not now"
/// (backpressure, no leader yet, frozen); answering it on the very next step
/// would only draw the same answer at step rate.
pub const REFUSED_RETRY_MS: u64 = 250;

/// What a checkpoint producer does with one reply on `proposal_assigned`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplyAction {
    /// Its in-flight proposal was appended here while it is staged: hand it to
    /// the barrier gate.
    Append {
        partition: u16,
        term: u64,
        index: u64,
    },
    /// Its in-flight proposal was refused: the correlation is spent (nothing
    /// will ever answer it), so it proposes again under a fresh one, no sooner
    /// than `retry_at_ms` (never 0).
    Retry { retry_at_ms: u64 },
    /// Its in-flight proposal was refused as `TOO_LARGE`, which the same state
    /// would draw again: the proposal fails for good.
    Fail,
    /// Not about its in-flight proposal (another correlation, an assignment
    /// after activation, or another message).
    Ignore,
}

/// Judge one reply for a producer whose in-flight proposal is `corr`
/// (`proposed`: one is in flight), `staged` until the barrier crosses, at
/// `now_ms`. Any refusal of `corr` — every status, `OUTCOME_UNKNOWN` included,
/// since a checkpoint is the whole state and proposing it again is harmless —
/// ends the wait for an assignment at once.
pub fn proposal_reply_action(
    buf: &[u8],
    corr: u64,
    proposed: bool,
    staged: bool,
    now_ms: u64,
) -> ReplyAction {
    match decode_proposal_reply(buf) {
        ProposalReply::Assigned {
            corr: c,
            partition,
            index,
            term,
        } if c == corr && proposed && staged => ReplyAction::Append {
            partition,
            term,
            index,
        },
        ProposalReply::Refused {
            corr: c, status, ..
        } if c == corr && proposed => {
            if status == REFUSED_TOO_LARGE {
                ReplyAction::Fail
            } else {
                ReplyAction::Retry {
                    retry_at_ms: now_ms.wrapping_add(REFUSED_RETRY_MS).max(1),
                }
            }
        }
        _ => ReplyAction::Ignore,
    }
}

/// Bounded LE write into `out` at `*p`; advances `*p`. `None` on overflow.
fn ckpt_put(out: &mut [u8], p: &mut usize, b: &[u8]) -> Option<()> {
    let end = p.checked_add(b.len())?;
    if end > out.len() {
        return None;
    }
    out[*p..end].copy_from_slice(b);
    *p = end;
    Some(())
}

/// Bounded read of `n` bytes from `buf` at `*p`; advances `*p`. `None` if short.
fn ckpt_get<'a>(buf: &'a [u8], p: &mut usize, n: usize) -> Option<&'a [u8]> {
    let end = p.checked_add(n)?;
    let s = buf.get(*p..end)?;
    *p = end;
    Some(s)
}

/// Window starts whose `[start, start+size)` interval contains `t`, written into
/// `out` (bounded to `MAX_WIN_PER_EVENT`). Mirrors the host `windows_for`: for a
/// tumbling window this is a single start; for a sliding window every overlapping
/// pane. `checked_*` so a freestanding module links no panic-on-overflow path.
fn windows_for(spec: &AggSpec, t: i64, out: &mut [i64; MAX_WIN_PER_EVENT]) -> usize {
    let size = spec.window_size;
    let step = spec.step();
    if size <= 0 || step <= 0 {
        return 0;
    }
    let mut n = 0;
    let mut k = t.checked_div_euclid(step).unwrap_or(0);
    // Bound the walk to MAX_WIN_PER_EVENT iterations: the overlapping windows for a
    // point are the contiguous top-most `ceil(size/step)` starts, within the
    // pane budget `ingest` holds every spec to (`PaneBudget`). Capping the loop
    // keeps the walk bounded all the same.
    let mut iters = 0;
    while k >= 0 && iters < MAX_WIN_PER_EVENT {
        let w = k.wrapping_mul(step);
        if w <= t && w.wrapping_add(size) > t && n < MAX_WIN_PER_EVENT {
            out[n] = w;
            n += 1;
        }
        if w.wrapping_add(size) <= t {
            break;
        }
        k -= 1;
        iters += 1;
    }
    n
}

/// Read a `[max_cost:u32 LE][code_len:u16 LE][code bytes]` program at `off` in a
/// param-driven aggregation container; returns `(max_cost, code, next_off)`.
/// Shared with the on-device module so a config can carry a whole Aggregation.
pub fn read_prog(buf: &[u8], off: usize) -> Option<(u64, &[u8], usize)> {
    if off + 6 > buf.len() {
        return None;
    }
    let cost = u32::from_le_bytes([buf[off], buf[off + 1], buf[off + 2], buf[off + 3]]) as u64;
    let len = u16::from_le_bytes([buf[off + 4], buf[off + 5]]) as usize;
    let start = off + 6;
    if start + len > buf.len() {
        return None;
    }
    Some((cost, &buf[start..start + len], start + len))
}

/// Read one operator from a definition container at `off`: its kind byte (0=Count,
/// 1=Sum, 2=Min, 3=Max, 4=Avg, 5=Distinct, 6=TopK, 7=Quantile — the `AggOp`
/// declaration order) and, for TopK and Quantile, the `u16` LE parameter after
/// it ([`def_op_param_len`]). Returns the operator and the offset past it.
///
/// `None` for an unknown kind, a truncated parameter, or a parameter the
/// authoring grammar would not have produced: TopK's `k` is at least 1 and
/// Quantile's permille at most 1000.
///
/// NOTE these bytes are the EXECUTION container's vocabulary and are NOT the
/// `OperatorKind` proto values in `artefact_core` (`OP_SUM = 1`, `OP_COUNT = 2`,
/// … `OP_TOPK = 7`, `OP_DISTINCT = 8`). The two overlap without agreeing — the
/// container's 7 is Quantile where the proto's 7 is TopK — because one encodes
/// artefact IDENTITY and the other encodes a runtime program. Translate
/// deliberately; never pass a value from one into the other.
pub fn agg_op_read(c: &[u8], off: usize) -> Option<(AggOp, usize)> {
    let kind = *c.get(off)?;
    let n = def_op_param_len(kind);
    let p = c.get(off + 1..off + 1 + n)?;
    let param = if n == 2 {
        u16::from_le_bytes([p[0], p[1]])
    } else {
        0
    };
    let op = match kind {
        0 => AggOp::Count,
        1 => AggOp::Sum,
        2 => AggOp::Min,
        3 => AggOp::Max,
        4 => AggOp::Avg,
        5 => AggOp::Distinct,
        6 if param >= 1 => AggOp::TopK(param),
        7 if param <= 1000 => AggOp::Quantile(param),
        _ => return None,
    };
    Some((op, off + 1 + n))
}

fn agg_as_int(v: Value) -> Result<i64, AggError> {
    match v {
        Value::Int(i) => Ok(i),
        // Past i64 an unsigned value has no exact i64: refused, never wrapped.
        Value::Uint(u) => i64::try_from(u).map_err(|_| AggError::BadType),
        _ => Err(AggError::BadType),
    }
}

/// Run one of the event's programs, resolving a string it builds in `arena`.
fn eval_event<'v>(
    code: &'v [u8],
    ev: &'v [Message<'v>],
    cost: u64,
    arena: &'v mut [u8; EVENT_SCRATCH],
) -> Result<Value<'v>, AggError> {
    let mut scratch = Scratch::new(arena);
    let (off, len, framed) = match eval_scratch(code, ev, &mut scratch, cost) {
        Ok(Value::Scratch { off, len }) => (off, len, false),
        Ok(Value::ScratchFrame { off, len }) => (off, len, true),
        Ok(v) => return Ok(v),
        Err(e) => return Err(AggError::Eval(e)),
    };
    let Scratch { buf, .. } = scratch;
    let buf: &'v [u8] = buf;
    let b = buf
        .get(off as usize..off as usize + len as usize)
        .ok_or(AggError::Eval(EvalError::ScratchOverflow))?;
    Ok(if framed {
        Value::Frame(b)
    } else {
        Value::Bytes(b)
    })
}

/// Ingest one event frame; every answer it causes is delivered to `emit` as an
/// encoded output frame. An `Err` refuses the event: it moved no state, and
/// nothing was delivered. Once the event is folded nothing fails: an answer
/// that cannot be given whole is counted ([`AggState::emit_failures`]).
pub fn ingest<F: FnMut(&[u8])>(
    state: &mut AggState,
    spec: &AggSpec,
    event_frame: &[u8],
    mut emit: F,
) -> Result<(), AggError> {
    spec.check()?;

    // Decode the event.
    let mut fields = [Field {
        number: 0,
        value: Value::Null,
    }; MAX_PIPE_FIELDS];
    let nf = decode_frame(event_frame, &mut fields).map_err(|_| AggError::BadFrame)?;
    // One params array, living for the whole ingest, so evaluated values (which
    // borrow the event fields) outlive each `eval` call.
    let ev = [Message {
        fields: &fields[..nf],
    }];

    // Everything the event is judged by — key, time, every operator's value —
    // is evaluated BEFORE any state moves: an event refused here leaves the
    // clock, the watermark and the lane table exactly as they were.
    let mut arena = [0u8; EVENT_SCRATCH];
    let mut key_buf = [0u8; KEY_CAP];
    let (key_is_int, key_int, key_len) =
        match eval_event(spec.key_code, &ev, spec.key_cost, &mut arena)? {
            Value::Int(i) => (true, i, 0),
            Value::Uint(u) => (true, i64::try_from(u).map_err(|_| AggError::BadType)?, 0),
            v => {
                let b = match v {
                    Value::Bytes(b) => b,
                    Value::Str(s) => s.as_bytes(),
                    _ => return Err(AggError::BadType),
                };
                // Reject an over-long key — never prefix-truncate it into an
                // alias of another key.
                key_buf
                    .get_mut(..b.len())
                    .ok_or(AggError::KeyTooLong)?
                    .copy_from_slice(b);
                (false, 0, b.len())
            }
        };
    let key_bytes = &key_buf[..key_len];
    let t = agg_as_int(eval_event(spec.time_code, &ev, spec.time_cost, &mut arena)?)?;
    if t < 0 || t.checked_add(spec.window_size).is_none() {
        return Err(AggError::BadTime);
    }
    // Per-operator: whether its filter takes this event, and if so the value it
    // selects (Count ignores the value). A skipped operator's selector is not
    // run, so it may read fields only the events it takes carry.
    let mut take = [false; MAX_OPS];
    let mut vals = [0i64; MAX_OPS];
    let mut k = 0;
    while k < spec.ops.len() {
        let op = spec.ops[k];
        take[k] = op.predicate.is_empty()
            || match eval_event(op.predicate, &ev, op.pred_cost, &mut arena)? {
                Value::Bool(b) => b,
                Value::Null => false,
                _ => return Err(AggError::BadType),
            };
        if take[k] {
            vals[k] = match op.kind {
                AggOp::Count => 0,
                _ => agg_as_int(eval_event(op.selector, &ev, op.sel_cost, &mut arena)?)?,
            };
        }
        k += 1;
    }

    // Advance the logical processing clock — one tick per ingested event. Drives
    // the deterministic OnProcessing flush after this event's windows are folded.
    state.processing_clock = state.processing_clock.wrapping_add(1);
    if t > state.max_event_time {
        state.max_event_time = t;
    }
    let watermark = state.max_event_time.saturating_sub(spec.lateness);
    let rolling = match spec.emit_trigger {
        EmitTrigger::Rolling(events) => Some(events as usize),
        _ => None,
    };
    let event = event_frame;

    // Close what the new watermark closes BEFORE routing: the event belongs
    // only to windows ending after it, so this changes no pane's contents, and
    // the panes and lanes it frees are free for this event's windows.
    if rolling.is_some() {
        release_rolling(state, spec, watermark);
    } else {
        finalize_and_gc(state, spec, watermark, &mut emit);
    }

    // Resolve (or open) the lane for this key: a released slot first, then a
    // new one, while fewer than the ceiling are held.
    let lane_idx = match state.find_lane(key_is_int, key_int, key_bytes) {
        Some(i) => Some(i),
        None => {
            let held = state.lanes[..state.lane_count]
                .iter()
                .filter(|l| l.active)
                .count();
            let free = state.lanes[..state.lane_count]
                .iter()
                .position(|l| !l.active);
            let slot = match free {
                Some(i) => Some(i),
                None if state.lane_count < MAX_LANES => Some(state.lane_count),
                None => None,
            };
            match slot {
                Some(i) if (held as u32) < spec.max_lanes => {
                    let lane = &mut state.lanes[i];
                    *lane = Lane::empty();
                    lane.active = true;
                    lane.key_is_int = key_is_int;
                    lane.key_int = key_int;
                    if !key_is_int {
                        // Length was checked <= KEY_CAP above, so this copies the
                        // whole key — never a truncating prefix.
                        let n = key_bytes.len();
                        lane.key[..n].copy_from_slice(&key_bytes[..n]);
                        lane.key_len = n;
                    }
                    lane.refused_at = state.refused[refused_bucket(key_is_int, key_int, key_bytes)];
                    if rolling.is_some() {
                        // The key may have held a lane before, released once
                        // its events were this old (`release_rolling`).
                        lane.refused_at = lane
                            .refused_at
                            .max(watermark.saturating_sub(spec.window_size));
                    }
                    if i == state.lane_count {
                        state.lane_count += 1;
                    }
                    Some(i)
                }
                _ => {
                    state.lane_overflows = state.lane_overflows.saturating_add(1);
                    // Remember the refusal: a lane this key takes later must
                    // not answer a window holding this event as if it were
                    // all there.
                    let b = refused_bucket(key_is_int, key_int, key_bytes);
                    state.refused[b] = state.refused[b].max(t);
                    None
                }
            }
        }
    };

    let key_val = if key_is_int {
        Value::Int(key_int)
    } else {
        Value::Bytes(key_bytes)
    };
    if let Some(events) = rolling {
        let held = match lane_idx {
            Some(li) => keep_rolling(state, spec, events, li, t, &take, &vals),
            None => None,
        };
        emit_rolling(state, spec, held, key_val, t, event, &mut emit);
        return Ok(());
    }

    // No lane: the key is answered all the same, each of its open windows
    // with its state absent, so a consumer can tell an aggregate that was
    // not kept from one that was.
    if lane_idx.is_none() {
        let mut wins = [0i64; MAX_WIN_PER_EVENT];
        let nw = windows_for(spec, t, &mut wins);
        for &w in &wins[..nw] {
            if w.saturating_add(spec.window_size) > watermark {
                let a = emit_absent(spec, key_val, w, Cause::partial(event), &mut emit);
                state.answered(a);
            }
        }
    }

    if let Some(i) = lane_idx {
        // Route the event into every window it belongs to (one for tumbling,
        // several for sliding).
        let mut wins = [0i64; MAX_WIN_PER_EVENT];
        let nw = windows_for(spec, t, &mut wins);
        let mut wi = 0;
        while wi < nw {
            let w = wins[wi];
            wi += 1;
            // Closed for every key once the watermark reaches its end.
            let closed = w.saturating_add(spec.window_size) <= watermark;
            if closed {
                // Late data on a finalized window: fold a correction
                // and re-emit if the pane is still retained and within horizon;
                // otherwise drop + audit.
                let within = t >= watermark.saturating_sub(spec.correction_horizon);
                match state.lanes[i].find_pane(w) {
                    Some(pi) if within => {
                        fold_pane(state, spec, i, pi, &take, &vals);
                        state.corrections = state.corrections.saturating_add(1);
                        emit_pane(state, spec, i, pi, Cause::correction(event), &mut emit);
                    }
                    _ => state.late_drops = state.late_drops.saturating_add(1),
                }
            } else {
                let pane = match state.lanes[i].find_pane(w) {
                    Some(pi) => Some(pi),
                    None => match state.lanes[i].open_pane(w, spec) {
                        // A freshly claimed slot may be reusing a reclaimed
                        // pane's cell, so reset it with the accumulators.
                        Some(pi) => {
                            state.due = state.due.min(w.saturating_add(spec.window_size));
                            state.colls[i * MAX_PANES + pi] = Coll::empty();
                            Some(pi)
                        }
                        None => None,
                    },
                };
                match pane {
                    Some(pi) => {
                        fold_pane(state, spec, i, pi, &take, &vals);
                        // Explicit trigger: `Continuous` early-fires the pane's
                        // running partial every event; `OnCount(n)` fires every
                        // `n` events (resetting the pane counter). The on-close
                        // final still fires later via finalize_and_gc.
                        match spec.emit_trigger {
                            EmitTrigger::Continuous => {
                                emit_pane(state, spec, i, pi, Cause::partial(event), &mut emit);
                            }
                            EmitTrigger::OnCount(n) => {
                                if state.lanes[i].panes[pi].since_emit >= n {
                                    emit_pane(state, spec, i, pi, Cause::partial(event), &mut emit);
                                    state.lanes[i].panes[pi].since_emit = 0;
                                }
                            }
                            // OnProcessing flushes all panes together after the
                            // event, below — nothing per-pane here. A rolling
                            // window has no panes and was answered above.
                            EmitTrigger::OnProcessing(_)
                            | EmitTrigger::OnClose
                            | EmitTrigger::Rolling(_) => {}
                        }
                    }
                    None => state.pane_overflows = state.pane_overflows.saturating_add(1),
                }
            }
        }
        // Every window it fell in had closed: the lane holds nothing.
        if !state.lanes[i].panes.iter().any(|p| p.used) {
            state.lanes[i] = Lane::empty();
        }
    }

    // OnProcessing: every `period` ingested events, flush every live pane's
    // running partial (deterministic processing-time timer). Runs after this
    // event is folded so the flush includes it.
    if let EmitTrigger::OnProcessing(period) = spec.emit_trigger {
        // `period` is at least 1 (refused above otherwise); `checked_rem`
        // keeps the remainder free of a panic path all the same.
        if state.processing_clock.checked_rem(u64::from(period)) == Some(0) {
            flush_live_panes(state, spec, &mut emit);
        }
    }

    Ok(())
}

/// Release every rolling lane whose events have all left the window of any
/// event at or after the watermark. An event older than that finds them gone,
/// so the lane it takes answers it absent (`Lane::refused_at`).
fn release_rolling(state: &mut AggState, spec: &AggSpec, watermark: i64) {
    let cutoff = watermark.saturating_sub(spec.window_size);
    let n = state.lane_count;
    for lane in state.lanes[..n].iter_mut() {
        if lane.active && lane.panes[0].window_start <= cutoff {
            *lane = Lane::empty();
        }
    }
}

/// Keep this event in its key's rolling lane `li`, in place of the oldest one
/// when the lane already holds `events`. Letting one go marks its time
/// (`Lane::refused_at`), so a window that may have held it answers absent.
/// Returns the lane, or `None` when the event itself is the one let go.
fn keep_rolling(
    state: &mut AggState,
    spec: &AggSpec,
    events: usize,
    li: usize,
    t: i64,
    take: &[bool; MAX_OPS],
    vals: &[i64; MAX_OPS],
) -> Option<usize> {
    let width = spec.rolling_entry_words();
    let head = &state.lanes[li].panes[0];
    let (held, newest) = if head.used {
        ((head.since_emit as usize).min(events), head.window_start)
    } else {
        (0, t)
    };
    let mut slot = held;
    if held == events {
        slot = 0;
        let mut i = 1;
        while i < held {
            if state.rolling_word(li, i * width) < state.rolling_word(li, slot * width) {
                slot = i;
            }
            i += 1;
        }
        let gone = state.rolling_word(li, slot * width).min(t);
        // Still in this event's window: an answer lost to the bound.
        if gone > t.saturating_sub(spec.window_size) {
            state.coll_overflows = state.coll_overflows.saturating_add(1);
        }
        let lane = &mut state.lanes[li];
        lane.refused_at = lane.refused_at.max(gone);
        if gone == t {
            return None;
        }
    }
    let at = slot * width;
    let mut mask = 0i64;
    let mut v = 2;
    for (k, op) in spec.ops.iter().enumerate() {
        if take[k] {
            mask |= 1 << k;
        }
        if op.kind != AggOp::Count {
            state.set_rolling_word(li, at + v, if take[k] { vals[k] } else { 0 });
            v += 1;
        }
    }
    state.set_rolling_word(li, at, t);
    state.set_rolling_word(li, at + 1, mask);
    let head = &mut state.lanes[li].panes[0];
    head.since_emit = held.max(slot + 1) as u32;
    head.window_start = newest.max(t);
    Some(li)
}

/// Answer an event of a rolling window, over the events lane `li` keeps whose
/// time is in `(t - window_size, t]`. Absent when the event was not kept, or
/// when its window may have held one that was not.
fn emit_rolling<F: FnMut(&[u8])>(
    state: &mut AggState,
    spec: &AggSpec,
    li: Option<usize>,
    key: Value,
    t: i64,
    event: &[u8],
    cb: &mut F,
) {
    let cause = Cause {
        phase: WindowPhase::Final,
        event: Some(event),
    };
    let start = t.saturating_add(1).saturating_sub(spec.window_size);
    let li = match li {
        Some(li) if start > state.lanes[li].refused_at => li,
        _ => {
            let a = emit_absent(spec, key, start, cause, cb);
            state.answered(a);
            return;
        }
    };
    let width = spec.rolling_entry_words();
    let held = state.lanes[li].panes[0].since_emit as usize;
    let mut fields = [Field {
        number: 0,
        value: Value::Null,
    }; MAX_OPS];
    let mut withheld = 0u32;
    let mut v = 2;
    for (k, op) in spec.ops.iter().enumerate() {
        let mut acc = Acc::init(op.kind);
        let mut i = 0;
        while i < held {
            let at = i * width;
            let et = state.rolling_word(li, at);
            if et >= start && et <= t && state.rolling_word(li, at + 1) & (1 << k) != 0 {
                let x = match op.kind {
                    AggOp::Count => 0,
                    _ => state.rolling_word(li, at + v),
                };
                acc.fold(op.kind, x);
            }
            i += 1;
        }
        if op.kind != AggOp::Count {
            v += 1;
        }
        let value = acc.value(op.kind);
        if value.is_none() && acc.b == ACC_OVERFLOWED {
            withheld += 1;
        }
        fields[k] = Field {
            number: (k + 1) as u32,
            value: match value {
                Some(x) => Value::Int(x),
                None => Value::Null,
            },
        };
    }
    let state_msg = Message {
        fields: &fields[..spec.ops.len()],
    };
    let a = emit_answer(spec, key, start, &state_msg, cause, cb);
    state.answered(a);
    state.arith_overflows = state.arith_overflows.saturating_add(withheld);
}

/// Emit every live (used, not-yet-finalized) pane's running partial, in stable
/// `(lane, pane)` slot order. The deterministic OnProcessing flush; leaves pane
/// state intact (panes still finalize on close as usual).
fn flush_live_panes<F: FnMut(&[u8])>(state: &mut AggState, spec: &AggSpec, emit: &mut F) {
    let mut li = 0;
    while li < state.lane_count {
        let mut pi = 0;
        while pi < MAX_PANES {
            let p = &state.lanes[li].panes[pi];
            if p.used && !p.finalized {
                emit_pane(state, spec, li, pi, Cause::FLUSH, emit);
            }
            pi += 1;
        }
        li += 1;
    }
}

/// Fold this event's per-operator values into a lane's pane. A late correction
/// folds like any other event: a finalized pane keeps its accumulators and its
/// collection cell until it is reclaimed, so what it answers next is what the
/// whole window gives, or absent when a cell could not keep every value.
fn fold_pane(
    state: &mut AggState,
    spec: &AggSpec,
    li: usize,
    pi: usize,
    take: &[bool; MAX_OPS],
    vals: &[i64; MAX_OPS],
) {
    let ck = coll_op_index(spec);
    let mut k = 0;
    while k < spec.ops.len() {
        if !take[k] {
            // Its filter skipped this event: nothing to fold.
        } else if Some(k) == ck {
            if !state.colls[li * MAX_PANES + pi].fold(spec.ops[k].kind, vals[k]) {
                state.coll_overflows = state.coll_overflows.saturating_add(1);
            }
        } else {
            state.lanes[li].panes[pi].accs[k].fold(spec.ops[k].kind, vals[k]);
        }
        k += 1;
    }
    let se = &mut state.lanes[li].panes[pi].since_emit;
    *se = se.saturating_add(1);
}

/// Finalize every open pane whose window closed under the watermark — in stable
/// `(window_start, lane)` order — then reclaim finalized panes past the
/// correction horizon so the live-pane set stays bounded.
fn finalize_and_gc<F: FnMut(&[u8])>(
    state: &mut AggState,
    spec: &AggSpec,
    watermark: i64,
    emit: &mut F,
) {
    if watermark < state.due {
        return;
    }
    loop {
        // The earliest window still to finalize, then that window in every
        // lane, in lane order: a lane holds it in one pane at most.
        let n = state.lane_count;
        let Some(w) = state.lanes[..n]
            .iter()
            .flat_map(|l| l.panes.iter())
            .filter(|p| p.used && !p.finalized && p.end(spec) <= watermark)
            .map(|p| p.window_start)
            .min()
        else {
            break;
        };
        let mut li = 0;
        while li < n {
            if let Some(pi) = state.lanes[li].find_pane(w) {
                if !state.lanes[li].panes[pi].finalized {
                    emit_pane(state, spec, li, pi, Cause::FINAL, emit);
                    state.lanes[li].panes[pi].finalized = true;
                }
            }
            li += 1;
        }
    }

    // Reclaim finalized panes that can receive no further corrections.
    let cutoff = watermark.saturating_sub(spec.correction_horizon);
    let mut due = i64::MAX;
    let mut li = 0;
    while li < state.lane_count {
        let mut pi = 0;
        while pi < MAX_PANES {
            let p = &state.lanes[li].panes[pi];
            if p.used && p.finalized && p.end(spec) <= cutoff {
                state.lanes[li].panes[pi] = Pane::empty();
            } else if p.used {
                let kept = if p.finalized {
                    spec.correction_horizon
                } else {
                    0
                };
                due = due.min(p.end(spec).saturating_add(kept));
            }
            pi += 1;
        }
        // A lane with no pane left holds nothing a later event needs: every
        // window it had is closed for every key. Release it for another key.
        let lane = &state.lanes[li];
        if lane.active && !lane.panes.iter().any(|p| p.used) {
            state.lanes[li] = Lane::empty();
        }
        li += 1;
    }
    state.due = due;
}

/// What an answer says about its window, read as `ctx.window.phase`.
#[derive(Clone, Copy)]
enum WindowPhase {
    /// `partial`: the window is still open, and may answer again.
    Partial,
    /// `final`: the watermark closed it, or it is a rolling window's one answer.
    Final,
    /// `correction`: a late event changed an answer already given.
    Correction,
}

impl WindowPhase {
    /// The phase's name and its length. By value: a table of names would hold
    /// pointers, which a position-independent module cannot carry.
    fn name(self) -> ([u8; 10], usize) {
        match self {
            WindowPhase::Partial => (*b"partial\0\0\0", 7),
            WindowPhase::Final => (*b"final\0\0\0\0\0", 5),
            WindowPhase::Correction => (*b"correction", 10),
        }
    }
}

/// Why an answer is emitted.
#[derive(Clone, Copy)]
struct Cause<'a> {
    phase: WindowPhase,
    /// The frame of the event this answers, read as `ctx.event`; none when the
    /// watermark closed the window, or a periodic flush emitted it.
    event: Option<&'a [u8]>,
}

impl<'a> Cause<'a> {
    const FINAL: Cause<'static> = Cause {
        phase: WindowPhase::Final,
        event: None,
    };
    const FLUSH: Cause<'static> = Cause {
        phase: WindowPhase::Partial,
        event: None,
    };
    fn partial(event: &'a [u8]) -> Self {
        Cause {
            phase: WindowPhase::Partial,
            event: Some(event),
        }
    }
    fn correction(event: &'a [u8]) -> Self {
        Cause {
            phase: WindowPhase::Correction,
            event: Some(event),
        }
    }
}

/// Project a lane pane's window through the emit bytecode and deliver the encoded
/// output frame to `cb`. Used for both on-time finalization and corrections.
///
/// An operator with no exact answer (overflowed, saturated, or no values) is
/// left null in `state` — absent, never a wrong number; an overflow withheld
/// this way is counted in `arith_overflows`.
fn emit_pane<F: FnMut(&[u8])>(
    state: &mut AggState,
    spec: &AggSpec,
    lane_idx: usize,
    pane_idx: usize,
    cause: Cause,
    cb: &mut F,
) {
    let lane = &state.lanes[lane_idx];
    let pane = &lane.panes[pane_idx];
    let window_start = pane.window_start;
    let key_val = if lane.key_is_int {
        Value::Int(lane.key_int)
    } else {
        Value::Bytes(&lane.key[..lane.key_len])
    };
    // The window may hold an event of this key that found no lane: absent,
    // never a short count.
    if window_start <= lane.refused_at {
        let a = emit_absent(spec, key_val, window_start, cause, cb);
        state.answered(a);
        return;
    }

    // state message: op i -> field (i+1) = Int(value).
    let mut state_fields = [Field {
        number: 0,
        value: Value::Null,
    }; MAX_OPS];
    let ck = coll_op_index(spec);
    let mut withheld = 0u32;
    let mut k = 0;
    while k < spec.ops.len() {
        let kind = spec.ops[k].kind;
        let v = if Some(k) == ck {
            let cell = &state.colls[lane_idx * MAX_PANES + pane_idx];
            let v = cell.value(kind);
            // Absent for a reason other than saturation (counted at fold):
            // a TopK sum past i64.
            if v.is_none() && !cell.saturated && matches!(kind, AggOp::TopK(_)) {
                withheld += 1;
            }
            v
        } else {
            let v = pane.accs[k].value(kind);
            if v.is_none() && pane.accs[k].b == ACC_OVERFLOWED {
                withheld += 1;
            }
            v
        };
        state_fields[k] = Field {
            number: (k + 1) as u32,
            value: match v {
                Some(v) => Value::Int(v),
                None => Value::Null,
            },
        };
        k += 1;
    }
    let state_msg = Message {
        fields: &state_fields[..spec.ops.len()],
    };
    let a = emit_answer(spec, key_val, window_start, &state_msg, cause, cb);
    state.answered(a);
    state.arith_overflows = state.arith_overflows.saturating_add(withheld);
}

/// How one answer went out.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Answer {
    /// Every field `emit` sets was computed, or absent because it copies
    /// something absent.
    Whole,
    /// A field could not be computed and is absent, or the state is.
    Short,
    /// Nothing that encodes: not delivered.
    Lost,
}

/// Give one answer, and say how it went: as `emit` constructs it, or with its
/// state absent when that does not encode.
fn emit_answer<F: FnMut(&[u8])>(
    spec: &AggSpec,
    key: Value,
    window_start: i64,
    state_msg: &Message,
    cause: Cause,
    cb: &mut F,
) -> Answer {
    match emit_ctx(spec, key, window_start, state_msg, cause, cb) {
        Some(0) => Answer::Whole,
        Some(_) => Answer::Short,
        None => match emit_absent(spec, key, window_start, cause, cb) {
            Answer::Lost => Answer::Lost,
            _ => Answer::Short,
        },
    }
}

/// Answer key `key`'s window `window_start` with every operator absent: the
/// key found no lane, or the window may hold an event of it that did, so
/// what was kept is not the whole window. Delivered so the absence is
/// seen, never mistaken for an aggregate that was not there to emit.
fn emit_absent<F: FnMut(&[u8])>(
    spec: &AggSpec,
    key: Value,
    window_start: i64,
    cause: Cause,
    cb: &mut F,
) -> Answer {
    let mut state_fields = [Field {
        number: 0,
        value: Value::Null,
    }; MAX_OPS];
    let mut k = 0;
    while k < spec.ops.len() {
        state_fields[k].number = (k + 1) as u32;
        k += 1;
    }
    let state_msg = Message {
        fields: &state_fields[..spec.ops.len()],
    };
    match emit_ctx(spec, key, window_start, &state_msg, cause, cb) {
        Some(0) => Answer::Whole,
        Some(_) => Answer::Short,
        None => Answer::Lost,
    }
}

/// Project `ctx = {key, state, window, event}` through the emit bytecode and deliver
/// the encoded frame to `cb`. Returns how many fields could not be computed and
/// were left absent, or `None`, with nothing delivered, when no frame came of it.
fn emit_ctx<F: FnMut(&[u8])>(
    spec: &AggSpec,
    key: Value,
    window_start: i64,
    state_msg: &Message,
    cause: Cause,
    cb: &mut F,
) -> Option<u32> {
    // window message: start=1, end=2, phase=3.
    let (phase, phase_len) = cause.phase.name();
    let window_fields = [
        Field {
            number: 1,
            value: Value::Int(window_start),
        },
        Field {
            number: 2,
            value: Value::Int(window_start.saturating_add(spec.window_size)),
        },
        Field {
            number: 3,
            value: Value::Bytes(&phase[..phase_len]),
        },
    ];
    let window_msg = Message {
        fields: &window_fields,
    };

    // ctx = {1: key, 2: state, 3: window, 4: event}.
    let ctx_fields = [
        Field {
            number: 1,
            value: key,
        },
        Field {
            number: 2,
            value: Value::Msg(state_msg),
        },
        Field {
            number: 3,
            value: Value::Msg(&window_msg),
        },
        Field {
            number: 4,
            value: match cause.event {
                Some(e) => Value::Frame(e),
                None => Value::Null,
            },
        },
    ];
    let ctx = Message {
        fields: &ctx_fields,
    };

    let params = [ctx];
    let mut builder = Builder::new();
    let mut arena = [0u8; EMIT_SCRATCH];
    let mut scratch = Scratch::new(&mut arena);
    let unset = eval_fields(
        spec.emit_code,
        &params,
        &mut builder,
        &mut scratch,
        spec.emit_cost,
    )
    .ok()?;
    let mut frame = [0u8; EMIT_FRAME_CAP];
    let n = encode_frame_scratch(&builder.message(), &scratch, &mut frame).ok()?;
    cb(&frame[..n]);
    Some(unset)
}
