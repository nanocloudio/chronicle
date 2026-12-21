//! Decision executor — a Fluxor `.fmod` app module.
//!
//! PARAM-DRIVEN: the decision table is NOT baked — it arrives as a `decision`
//! module param (a `blob`: the serialized container `[nrules][when,result]…[default]`,
//! see `decision_core.rs`). So one decision binary runs ANY Decision: the compiler
//! emits each predicate/result program, a config packs the container, and this
//! module runs first-hit rules over an input record, emitting the selected
//! result as the next record frame.
//!
//! A decision is not a single VM program, because the VM has no branching
//! opcode — a program constructs one message and cannot select among several.
//! It is a first-hit driver over several programs, run either as this instance or
//! inline as a `STAGE_KIND_DECISION` pipeline stage. The driver lives in
//! `decision_core.rs`, which this module and the test harness both `include!`,
//! so the tests run the code that ships.
//!
//! A run that decides nothing — a predicate reads a field the record does not
//! carry, or a program fails to evaluate — sends nothing on. It is counted in
//! `inputs_failed` (`errors_absent` for the absent-field case) and logged at
//! error level on the 1st, 2nd, 4th, … occurrence with the branch it stopped at
//! and the reason, so a graph that stalls on a missing field says why.

#![no_std]

use core::ffi::c_void;

use abi::SyscallTable;
use fluxor_abi as abi;

use fluxor_rt::*;

pub mod dec {
    use super::abi::SyscallTable;
    include!("../../common/vm_core.rs");
    include!("../../common/pipeline_core.rs");
    include!("../../common/decision_core.rs");
    include!("../../common/blob_core.rs");
    include!("../../common/plan_stamp_core.rs");
    include!("../../common/disposition_core.rs");
    include!("../../common/io_core.rs");
    include!("../../common/accounting_core.rs");
    include!("../../common/syschan_core.rs");
    include!("../../common/decision_step_core.rs");
}
use dec::{
    decision_step, describe_decision_error, scan_decision_container, Accounting, BlobIn, Branch,
    DecisionError, Mode, Pending, PlanStamp, Ran, Reason, Stamp, StepResult, SysChan, Undecided,
    ACCT_IS_GAUGE, ACCT_METRIC_COUNT, PLAN_LOG_CAP,
};

// Telemetry emit helpers — crate root, after the SDK runtime so its primitives are in scope.
include!("../../common/telemetry_core.rs");
// The step's next wake, armed once before it returns.
include!("../../common/wake_core.rs");

/// One typed record frame, in and out.
///
/// The same bound `expression` and `pipeline` carry, and it has to be: the three
/// sit on one channel family carrying the same typed records, so a `decision`
/// holding less than the instance feeding it would drop exactly the records that instance
/// had gone to the trouble of carrying. That is a GRAPH-wide constraint, not a
/// per-module choice — `limit-register.md` records it and the gate holds the three
/// to one derivation.
///
/// DERIVED from the state arena the target has, not from a die name. Where the
/// whole arena is 64 KiB, two 4 KiB record buffers are an eighth of it, spent on
/// records a graph that size does not carry: such a node is fed by a sensor
/// driver, and a reading is tens of bytes. The manifest declares the matching
/// `max_record` per target, so the advertised ceiling and the buffer behind it are
/// one number.
///
/// Keyed on the target's memory class (`abi::config::TARGET_CLASS`, the SDK's
/// coarse view of the arena) rather than on `fluxor_abi` for two reasons. It says the
/// REASON — this is about how much memory there is, not which part — so a target
/// added later inherits it without an edit. And it compiles under any toolchain: a
/// `cfg` the build does not declare trips `unexpected_cfgs` under `-D warnings`,
/// whereas `abi::config` is in scope in every module.
const TINY: bool = abi::config::TARGET_CLASS == abi::config::target_class::TINY;
const REC_BUF: usize = if TINY { 512 } else { 4096 };

/// The `program` param: the decision container itself, a `blob` written straight into
/// this buffer as it arrives (hex once doubled every program in a graph's
/// config, and this instance's state with it).
///
/// `CONT_BUF` carries the largest table the authoring path can produce — a
/// full `author_core::MAX_RULE` decision — so a container this instance is handed
/// is refused for its arm count at authoring rather than truncated here. A
/// param that does overrun is a FAULT: the instance names it and refuses input,
/// because a truncated container decodes to a different policy.
///
/// TAKEN from `pipeline_core` rather than restated, and keyed on the target class like
/// `REC_BUF` above. A bound chosen here independently of the authoring path
/// drifts from it in one of two directions, and both are wrong: too large, and
/// the buffer holds a container no author can produce; too small — the tiny
/// class's floor applied everywhere — and it refuses tables this target has the arena to
/// hold, at LOAD, where the only evidence is a policy that decides something else.
///
/// On a full-arena target the bound is `author_core::BIN_BUF`, so the engine
/// loads anything the authoring path can assemble. The buffer lives in module
/// STATE, so it costs state and not a PIC frame: 16 KiB an instance above
/// `TINY` — negligible against a host's arena.
const CONT_BUF: usize = dec::decision_cont_buf_for(abi::config::TARGET_CLASS);
const _: () = assert!(
    abi::config::target_class::TINY == dec::CLASS_TINY
        && abi::config::target_class::SMALL == dec::CLASS_SMALL
        && abi::config::target_class::HOST == dec::CLASS_HOST
);

#[repr(C)]
struct ModuleState {
    syscalls: *const SyscallTable,
    in_chan: i32,
    out_chan: i32,
    // See `REC_BUF`: matched to `pipeline`'s on targets where the two can be
    // wired, cut where the arena is too small for a record that size to arrive.
    in_buf: [u8; REC_BUF],
    out_buf: [u8; REC_BUF],
    /// One retained output frame, drained before any new input is admitted.
    pending: Pending,
    /// The `decision` blob's arrival into `cont`.
    prog: BlobIn,
    /// The Plan this instance's program came from (`plan` param).
    plan: PlanStamp,
    cont: [u8; CONT_BUF],
    cont_len: u16,
    /// The common accounting taxonomy: a delivered non-empty result is
    /// `inputs_succeeded`, an empty-result filter `inputs_policy_dropped`, an
    /// admission refusal `inputs_rejected`, and any terminal processing failure
    /// `inputs_failed`. The reason splits below (frame, encode, absent) refine
    /// `inputs_failed`.
    acct: Accounting,
    /// Frame-decode failures, split from eval errors so a miswired channel
    /// (malformed frames) is distinguishable from a broken program. A refinement of
    /// `inputs_failed`, not an addition to it.
    errors_frame: u32,
    /// Output-frame encode failures (oversized result).
    errors_encode: u32,
    /// Records whose predicate read an absent field that nothing absorbed —
    /// the decision failed closed (`DecisionError::Absent`). Named apart from
    /// a broken program: this is usually an upstream stage not carrying a
    /// field, and it is the count that says so.
    errors_absent: u32,
    /// Runs that decided nothing (absent field or evaluation error), and the
    /// count at which the next one is logged: 1, 2, 4, … — the first is always
    /// seen and a steady failure cannot flood the log.
    failed_closed: u32,
    failed_log_at: u32,
    /// 1 = configuration fault at init: the instance refuses input (declared
    /// metric; the named reason was logged once at error level).
    faulted: u32,
    /// Current operating mode (`Mode` as u8), published as `module_mode`.
    mode: u8,
    /// Wall-clock ms of the last telemetry publish (throttle state).
    tlm_last_ms: u64,
    /// Records that matched no rule and took the DEFAULT result.
    no_match: u32,
    /// The rule index that produced the most recent result (`0xFFFF` = the default,
    /// or none yet) — the `Fired` audit, published as a gauge.
    last_rule: u16,
}

fluxor_rt::define_params! {
    ModuleState;

    // `blob`: the container's own bytes, in chunks of at most 255, the first
    // led by its whole length (blob_core).
    1, program, blob, 0 => |s, d, len| {
        s.prog.take(&mut s.cont, core::slice::from_raw_parts(d, len));
    };
    // The sealed Plan's digest (`plan_stamp_core`).
    2, plan, blob, 0 => |s, d, len| {
        s.plan.take(core::slice::from_raw_parts(d, len));
    };
}

fluxor_rt::module_facts! { state: ModuleState }

// The same figure as data, so `pack` records this engine's resident footprint
// in its manifest and a graph's state-arena demand is summable at compose time
// rather than discovered when the device fails to load it.

#[no_mangle]
#[link_section = ".text.module_new"]
#[allow(
    clippy::not_unsafe_ptr_arg_deref,
    reason = "the fluxor module ABI entry point: the runtime owns these pointers and \
              their validity is the ABI's contract, and the signature is fixed by that \
              contract rather than chosen here (`decision::module_new`)"
)]
pub extern "C" fn module_new(
    in_chan: i32,
    out_chan: i32,
    _ctrl_chan: i32,
    params: *const u8,
    params_len: usize,
    state: *mut u8,
    state_size: usize,
    syscalls: *const c_void,
) -> i32 {
    unsafe {
        if syscalls.is_null() || state.is_null() {
            return -1;
        }
        if state_size < core::mem::size_of::<ModuleState>() {
            return -2;
        }
        let s = &mut *(state as *mut ModuleState);
        let sys = &*(syscalls as *const SyscallTable);
        s.syscalls = sys;
        s.in_chan = in_chan;
        s.out_chan = out_chan;
        s.pending = Pending { off: 0, len: 0 };
        s.prog = BlobIn::new();
        s.plan = PlanStamp::new();
        s.cont_len = 0;
        s.acct = Accounting::default();
        s.mode = Mode::AwaitingConfig.as_u8();
        // Backdate so the FIRST telemetry publish fires promptly (dev_millis is
        // uptime, near 0 at startup), not only after one full interval.
        s.tlm_last_ms = dev_millis(sys).wrapping_sub(TLM_INTERVAL_MS);
        s.no_match = 0;
        s.last_rule = 0xFFFF;
        s.errors_frame = 0;
        s.errors_encode = 0;
        s.errors_absent = 0;
        s.faulted = 0;

        // FAULT DISCIPLINE: a `program` param that was PROVIDED but is
        // broken — a truncated container, a program this build
        // cannot run — is a configuration fault, named once at error level;
        // the instance then refuses input (visible backpressure) rather than
        // sitting inert while records vanish. "No param" stays distinct.
        parse_tlv(s, params, params_len);
        let mut fault: &'static [u8] = b"";
        if s.prog.given() {
            match s.prog.whole() {
                Some(n) => s.cont_len = n as u16,
                None => fault = b"[decision] FAULT: program param cut short or past its buffer",
            }
        }
        if s.cont_len > 0 {
            // Load-time scan of every rule's when/result and the default:
            // unknown opcodes, truncation, builtins not in this variant.
            match scan_decision_container(&s.cont[..s.cont_len as usize]) {
                Ok(()) => {}
                // A branch whose literals alone pass the stage scratch: it
                // could never complete here, whatever record arrives.
                Err(DecisionError::Eval(dec::EvalError::ScratchOverflow)) => {
                    fault = b"[decision] FAULT: a branch builds more strings than STAGE_SCRATCH_CAP on any record";
                }
                Err(_) => {
                    fault =
                        b"[decision] FAULT: container invalid or needs a builtin not in this build";
                }
            }
        }
        if s.plan.check() == Stamp::Malformed {
            fault = b"[decision] FAULT: plan param is not a 32-byte digest";
        }
        if !fault.is_empty() {
            s.cont_len = 0;
            s.faulted = 1;
            dev_log(sys, 1, fault.as_ptr(), fault.len());
        } else if s.cont_len == 0 {
            dev_log(sys, 3, b"[decision] no program param".as_ptr(), 27);
        } else if s.plan.check() == Stamp::Held {
            let mut line = [0u8; PLAN_LOG_CAP];
            let n = s.plan.log_line(b"[decision] init", &mut line);
            dev_log(sys, 3, line.as_ptr(), n);
        } else {
            dev_log(sys, 3, b"[decision] init".as_ptr(), 15);
        }
        0
    }
}

#[no_mangle]
#[link_section = ".text.module_step"]
pub extern "C" fn module_step(state: *mut u8) -> StepReturn {
    unsafe {
        let s = &mut *(state as *mut ModuleState);
        let sys = &*s.syscalls;
        // Nothing wired in: no record can ever arrive.
        if s.in_chan < 0 {
            return StepReturn::Done;
        }
        let mut w = Wake::new(dev_millis(sys));
        // One record a step. A step that admitted or delivered one looks for the
        // next in the next pass; one that moved nothing waits for a write to
        // `record_in` or the drain of `result_out`.
        let moved = (
            s.acct.inputs_observed,
            s.acct.outputs_delivered,
            s.acct.outputs_failed,
        );
        let r = step(s, sys);
        w.again_if(
            moved
                != (
                    s.acct.inputs_observed,
                    s.acct.outputs_delivered,
                    s.acct.outputs_failed,
                ),
        );
        if let Some(at) = tlm_next_ms(sys, s.tlm_last_ms) {
            w.at(at);
        }
        w.arm(sys);
        r
    }
}

unsafe fn step(s: &mut ModuleState, sys: &SyscallTable) -> StepReturn {
    s.mode = if s.faulted != 0 {
        Mode::Faulted.as_u8()
    } else if s.cont_len == 0 {
        Mode::AwaitingConfig.as_u8()
    } else if !s.pending.is_empty() {
        Mode::OutputBlocked.as_u8()
    } else {
        Mode::Ready.as_u8()
    };
    if let Some((midx, t)) = tlm_tick(sys, &mut s.tlm_last_ms) {
        // ids 0..13: the baseline accounting block.
        acct_emit(sys, midx, t, 0, &s.acct);
        // ids 14..: decision's own instruments. module_mode, the init
        // fault flag, the failure-reason splits (frame, encode, and absent
        // at the end, as ids are wire positions), and the `Fired` audit —
        // no_match count and the last rule index (0xFFFF = default).
        let b = ACCT_METRIC_COUNT as u16;
        tlm_gauge(sys, midx, t, b, s.mode as u64);
        tlm_gauge(sys, midx, t, b + 1, s.faulted as u64);
        tlm_counter(sys, midx, t, b + 2, s.errors_frame as u64);
        tlm_counter(sys, midx, t, b + 3, s.errors_encode as u64);
        tlm_counter(sys, midx, t, b + 4, s.no_match as u64);
        tlm_gauge(sys, midx, t, b + 5, s.last_rule as u64);
        // work units — VM instructions across predicates + the chosen result.
        tlm_counter(sys, midx, t, b + 6, s.acct.work_units);
        tlm_counter(sys, midx, t, b + 7, s.errors_absent as u64);
    }

    if s.in_chan < 0 || s.cont_len == 0 || s.faulted != 0 {
        return StepReturn::Continue;
    }
    let inch = SysChan::new(sys, s.in_chan);
    let outch = SysChan::new(sys, s.out_chan);
    let cont_len = s.cont_len as usize;
    // The whole record lifecycle lives in `decision_step` over the io_core seam;
    // the shell only adapts the ABI and maps the disposition to counters.
    let mut ran = Ran::Nothing;
    let r = decision_step(
        &inch,
        &outch,
        &mut s.in_buf,
        &mut s.out_buf,
        &mut s.pending,
        &s.cont[..cont_len],
        &mut ran,
        &mut s.acct,
    );
    // The audit: which branch produced the result, or where a run that
    // decided nothing stopped.
    match ran {
        Ran::Fired(Branch::Rule(i)) => s.last_rule = u16::from(i),
        Ran::Fired(Branch::Default) => {
            s.last_rule = 0xFFFF;
            s.no_match = s.no_match.wrapping_add(1);
        }
        Ran::Undecided(u) => {
            if u.error == DecisionError::Absent {
                s.errors_absent = s.errors_absent.wrapping_add(1);
            }
            failed_closed(s, sys, u);
        }
        Ran::Nothing => {}
    }
    // The step core has already recorded every disposition into `acct`. The
    // wrapper adds the failure-reason SPLITS that refine `inputs_failed`: a
    // frame-decode failure (a miswired channel) and an oversized-result
    // encode failure; `errors_absent` is counted from the audit above.
    match r {
        StepResult::Failed(Reason::Malformed) => s.errors_frame = s.errors_frame.wrapping_add(1),
        StepResult::Failed(Reason::TooLarge) => s.errors_encode = s.errors_encode.wrapping_add(1),
        _ => {}
    }
    StepReturn::Continue
}

/// A run that decided nothing: no rule and no default fired, and nothing was
/// sent on. Logged at error level on the 1st, 2nd, 4th, … occurrence, naming
/// the branch it stopped at and why. The count saturates, and logging stops
/// once the next power of two would pass `u32::MAX`.
unsafe fn failed_closed(s: &mut ModuleState, sys: &SyscallTable, u: Undecided) {
    s.failed_closed = s.failed_closed.saturating_add(1);
    if s.failed_closed != s.failed_log_at.max(1) {
        return;
    }
    s.failed_log_at = s.failed_closed.checked_mul(2).unwrap_or(0);
    let mut m = [0u8; 160];
    let mut n = 0usize;
    let mut put = |b: &[u8]| {
        let k = b.len().min(m.len() - n);
        m[n..n + k].copy_from_slice(&b[..k]);
        n += k;
    };
    // One call per arm: a value-yielding branch over the messages could lower
    // to a table of absolute pointers, which a PIC module cannot hold.
    match u.at {
        Branch::Rule(i) => {
            put(b"[decision] failed closed at rule ");
            put(dec_str(u32::from(i), &mut [0u8; 10]));
        }
        Branch::Default => put(b"[decision] failed closed at the default"),
    }
    put(b": ");
    describe_decision_error(u.error, &mut put);
    put(b" (");
    put(dec_str(s.failed_closed, &mut [0u8; 10]));
    put(b" so far; decision of ");
    put(dec_str(u32::from(s.cont_len), &mut [0u8; 10]));
    put(b" bytes)");
    dev_log(sys, 1, m.as_ptr(), n);
}

/// `v` in decimal, written into the end of `buf`.
fn dec_str(mut v: u32, buf: &mut [u8; 10]) -> &[u8] {
    let mut i = buf.len();
    loop {
        i -= 1;
        buf[i] = b'0' + (v % 10) as u8;
        v /= 10;
        if v == 0 {
            break;
        }
    }
    &buf[i..]
}
