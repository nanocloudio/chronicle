//! Aggregation engine — Fluxor `.fmod` app module.
//!
//! PARAM-DRIVEN: the aggregation definition is NOT baked — it arrives as the
//! `program` param (a `blob`), a serialised container:
//!   [window_size:i64][lateness:i64][max_lanes:u32][window_step:i64]
//!   [correction_horizon:i64]
//!   [key prog][time prog][emit prog]           (prog = [cost:u32][len:u16][code])
//!   [nops:u8] then per op
//!     [kind:u8][param:u16, TopK and Quantile only][selector prog][filter prog]
//!   [trigger: none | 0 | 1 | 2 count:u32 | 3 count:u32 | 4 count:u32]
//! or the same definition as the `ir` param, its programs as flat checked IR,
//! which this module lowers at load (`lower_core::lower_def`).
//! So one aggregation binary runs ANY Aggregation: the compiler emits the
//! bytecode, a config packs the container, this module runs the event-time
//! engine over it. The bounded, no-alloc engine + container readers live in
//! `agg_core.rs`, `include!`d verbatim from `modules/common/`.

#![no_std]

use core::ffi::c_void;

use abi::SyscallTable;
use fluxor_abi as abi;

use fluxor_rt::*;

// Evaluator + frame codec + aggregation engine + hex codec — identical source to
// the host harness (tests/harness), all in ONE module so cross-references resolve.
pub mod agg {
    use super::abi::SyscallTable;

    // The aggregation core's capacities, which this mount supplies (see the
    // `AGG_CAP_*` note at the top of `agg_core.rs` for why the core does not
    // choose them itself).
    //
    // Keyed on the target class, for the same reason this module's own buffers are: it
    // states why the number differs rather than which die it is for, so a target
    // added later inherits the right class without an edit. They are the dominant
    // term in the module's state, because the emission queue and the snapshot
    // buffer are lane×pane products.
    //
    // Four keys with four live panes each is a REAL reduction in what a node
    // holds, not a packing trick. A graph needing more partitions on a 64 KiB die
    // partitions the keyspace across nodes, which is the answer the limit register
    // gives for every other capacity here. Overflow is counted and never silent at
    // either size: `lane_overflows` and `pane_overflows` mean the same thing on a
    // tiny target as on a host.
    //
    // What each class holds is defined once, in `pipeline_core`, where
    // `chronicle graph` reads it for the target it lowers for.
    use super::CLASS;
    const AGG_CAP_LANES: usize = agg_lanes_for(CLASS);
    const AGG_CAP_PANES: usize = agg_panes_for(CLASS);
    const AGG_CAP_OPS: usize = agg_ops_for(CLASS);
    const AGG_CAP_COLL: usize = agg_coll_for(CLASS);
    const AGG_CAP_CKPT: usize = agg_ckpt_max_for(CLASS);
    const AGG_CAP_FRAME: usize = agg_frame_max_for(CLASS);

    include!("../../common/vm_core.rs");
    include!("../../common/pipeline_core.rs");
    include!("../../common/agg_core.rs");
    include!("../../common/hex_core.rs");
    include!("../../common/blob_core.rs");
    include!("../../common/plan_stamp_core.rs");
    // Lower a shipped checked aggregation IR at load (the `ir` param), transcoding
    // it to the bytecode definition `build_spec` consumes. `op::`/`ir::` resolve here
    // because vm_core.rs is include!'d into this same block. Same self-validation
    // as the expression/pipeline modules: "it lowered" == "it can run it".
    include!("../../common/lower_core.rs");
    include!("../../common/disposition_core.rs");
    include!("../../common/io_core.rs");
    include!("../../common/accounting_core.rs");
    include!("../../common/syschan_core.rs");
}
use agg::{
    admit_frame, agg_op_read, drain_all, frame_len, ingest, lower_def, read_prog, Accounting,
    Admit, AggSpec, AggState, BarrierGate, BlobIn, Durability, EmitTrigger, Mode, OpSpec, Pending,
    PlanStamp, Staged, Stamp, SysChan, ACCT_IS_GAUGE, ACCT_METRIC_COUNT, MAX_LANES, MAX_OPS,
    MAX_PANES, MAX_SNAPSHOT, PLAN_LOG_CAP,
};
use agg::{proposal_reply_action, ReplyAction};

// Telemetry emit helpers — crate root, after the SDK runtime so its primitives are in scope.
include!("../../common/telemetry_core.rs");
// The step's next wake, armed once before it returns.
include!("../../common/wake_core.rs");

/// Capacity class, from the SDK's coarse memory class of the target rather than
/// from a die name — the same derivation `decision` and `pipeline` use. The
/// kernel's arena size is kernel capacity, not ABI, so modules key on
/// `abi::config::TARGET_CLASS`: TINY is a state arena of 64 KiB or less, SMALL
/// one of 512 KiB or less.
///
/// Three classes rather than two, because this module's buffers span two orders of
/// magnitude and the middle one carries its own answer: at the full capacities the
/// engine asks more than a small target's arena as well as a tiny one's. A single
/// MCU class would therefore have to be the smallest one, and a small target
/// would hold a fraction of what its arena can afford.
///
/// Tiny class: the whole arena is 64 KiB or less.
const TINY: bool = abi::config::TARGET_CLASS == abi::config::target_class::TINY;
/// This target's class, as `pipeline_core` numbers the classes it sizes by.
const CLASS: u8 = abi::config::TARGET_CLASS;
const _: () = assert!(
    abi::config::target_class::TINY == agg::CLASS_TINY
        && abi::config::target_class::SMALL == agg::CLASS_SMALL
        && abi::config::target_class::HOST == agg::CLASS_HOST
);
/// Small class or below: an MCU of either size.
const SMALL: bool = abi::config::TARGET_CLASS <= abi::config::target_class::SMALL;

/// Pick a capacity for this target's class.
///
/// A named function rather than an `if`-chain per constant: rustfmt expands an
/// `if / else if / else` across seven lines, and the limit register reads a
/// constant's right-hand side one line at a time, so every such constant would
/// register as empty. One call per constant keeps both readable — and says
/// "this varies by class" once instead of three times.
const fn by_arena(tiny: usize, small: usize, host: usize) -> usize {
    if TINY {
        tiny
    } else if SMALL {
        small
    } else {
        host
    }
}

const CONT_BUF: usize = agg::agg_cont_buf_for(CLASS);
/// Input event buffer, sized to the port max_record so a whole typed event frame
/// from an upstream pipeline/decision module is admitted — never a partial.
const REC_BUF: usize = by_arena(512, 1024, 4096);
/// Largest answer the engine gives, so the largest the queue holds.
///
/// It is the dominant term in the emission queue, which holds a whole event's
/// fan-out, so every byte here costs `EMIT_FRAMES_PER_EVENT` bytes of state — 256
/// of them on a small target and 2,048 on a host. That leverage is why the MCU classes
/// take 128 (`agg_frame_max_for`): an aggregation result is a key plus a handful
/// of operator values.
const EMIT_FRAME_MAX: usize = agg::EMIT_FRAME_CAP;
/// Frames one event can emit: every live pane on an `OnProcessing` trigger, then
/// again on finalization. DERIVED from the lane/pane capacities rather than
/// written as a number — the queue's contract is that it holds a *whole event's*
/// fan-out, so a literal here can be cut below the fan-out it is supposed to
/// bound, silently turning a proven no-drop invariant into a live
/// `emit_overflow` path. Deriving it means a change to `MAX_LANES` or `MAX_PANES`
/// carries the queue with it.
const EMIT_FRAMES_PER_EVENT: usize = MAX_LANES * MAX_PANES * 2;
/// The emission queue holds a whole event's output so a full output ring (RETRY)
/// never forces a drop: emissions are captured here during `ingest`, then drained
/// one frame per step, and the next event is not admitted until the queue empties.
const EMIT_Q_CAP: usize = EMIT_FRAMES_PER_EVENT * (2 + EMIT_FRAME_MAX);

/// `Pending` addresses the retained checkpoint record with a `u16` cursor, and
/// the `state` param that resumes from it carries a `u16` length. Every
/// definition is held to the bound at load (`AggSpec::check`), so every state an
/// instance reaches is checkpointable.
const _: () = assert!(MAX_SNAPSHOT <= u16::MAX as usize);

/// The largest proposal consensus takes: its 3-byte envelope and an entry body
/// of 2,048 bytes (clustor's `MAX_ENTRY_BODY`), the correlation included.
const PROPOSAL_MAX: usize = 3 + 2048;
const _: () = assert!(PROPOSAL_MAX <= MAX_SNAPSHOT);

#[repr(C)]
struct ModuleState {
    syscalls: *const SyscallTable,
    in_chan: i32,
    out_chan: i32,
    /// The Plan this instance's definition came from (`plan` param).
    plan: PlanStamp,
    in_buf: [u8; REC_BUF],
    // Emission queue: one event's window emissions, length-prefixed
    // (`[len:u16][frame]`…), captured during `ingest` and drained one frame per
    // step so a full output ring never loses an emission. `emit_head`/`emit_tail`
    // are byte cursors (u32 — the queue exceeds 64 KiB).
    emit_q: [u8; EMIT_Q_CAP],
    emit_head: u32,
    emit_tail: u32,
    /// Emissions dropped because a single event exceeded the queue's proven bound
    /// (a bounded-state overflow, counted like lane/pane overflow — never silent).
    emit_overflow: u32,
    /// The common accounting taxonomy. An admitted EVENT is one input; its
    /// window emissions are its fan-out outputs (staged into the queue, drained one
    /// per step). `emit_overflow` and the saturation counters refine
    /// `outputs_failed`.
    acct: Accounting,
    /// The `program` blob's arrival into `cont`.
    prog_in: BlobIn,
    cont: [u8; CONT_BUF],
    cont_len: u16,
    // A flat checked aggregation IR (`ir` param), arrived into `ir_scratch` and
    // lowered into `cont` at load, rather than a pre-lowered `program`.
    ir_in: BlobIn,
    ir_scratch: [u8; CONT_BUF],
    // A CHECKPOINT to resume from (`state` param): an AggState::snapshot,
    // arrived into `ckpt_stage`. Given ⇒ restore the windowed state at load
    // instead of starting fresh — durable deterministic state / replay-recovery.
    state_in: BlobIn,
    // A full-snapshot staging buffer, reused for the checkpoint EMIT (snapshot →
    // stage) and, at load, for decoding a supplied restore checkpoint. Sized to the
    // proven maximum snapshot so every admitted state is checkpointable/restorable.
    ckpt_stage: [u8; MAX_SNAPSHOT],
    // One retained checkpoint record, drained across steps so a full ring never
    // drops a checkpoint.
    ckpt_pending: Pending,
    // Checkpoint EMIT: out[1], and emit a snapshot every `ckpt_every` events
    // (0 = disabled). `events_since_ckpt` counts events since the last emit.
    ckpt_chan: i32,
    ckpt_every: u32,
    events_since_ckpt: u32,
    /// The same interval for proposals, which go out beside `checkpoint_out`.
    events_since_prop: u32,
    // Distributed activation barrier (Clustor state.distributed.raft.v1). When a
    // `barrier` param gives the (term, index) the restored `state` checkpoint was
    // committed at, the module STAGES that state — it processes no events and
    // emits nothing — until a commit horizon (barrier_in, in[1]) proves
    // the replicated log durable past that index AT THE MATCHING TERM (log-index,
    // term-fenced; BarrierGate). No barrier param ⇒ active immediately.
    barrier_in: BlobIn,
    barrier_chan: i32,
    barrier_buf: [u8; 64],
    gate: BarrierGate,
    active: bool,
    // Producer half (raft-propose mode): when proposal_out (out[2]) is wired the
    // module submits its checkpoint snapshot to consensus as a TAGGED proposal,
    // learns the assigned log index via assigned_in (in[2]) and the current term
    // via leader_in (in[3]), records it in the gate, and stages itself until the
    // commit horizon (barrier_in) crosses that index. TWO lifecycles, kept
    // distinct: (1) STARTUP FENCING — the boot generation stages the
    // restored state until it is proven committed, then activates; (2) ONGOING
    // GENERATIONS — after activation the module periodically re-proposes the
    // current state under a FRESH `corr` and re-proposes on a term change, so state
    // is replicated over time, not only fenced once at boot. Commit-acknowledged
    // retry-until-durable is clustor-coordinated and out of a single module's
    // scope. A state larger than one log entry is not replicated, and says so.
    raft_mode: bool,
    proposal_chan: i32,
    assigned_chan: i32,
    leader_chan: i32,
    current_term: u64,
    corr: u64,
    proposed: bool,
    /// The correlation whose append the gate holds (0: none yet) — so a
    /// `Superseded` verdict re-proposes once, not on every horizon.
    awaiting: u64,
    /// Proposals consensus refused (`MSG_PROPOSAL_REFUSED`), every status, and
    /// checkpoints too large to propose.
    refused: u32,
    /// No proposal before this `dev_millis` — set by a refusal.
    retry_at_ms: u64,
    /// A post-activation proposal was refused: propose again without waiting
    /// for the next `checkpoint_every` events.
    repropose: bool,
    /// 1 = a present-but-invalid supplied checkpoint. Distinct from "no checkpoint"
    /// (absent state starts fresh); a malformed/oversized one is a terminal
    /// activation fault — the module refuses to process rather than silently
    /// erasing history and continuing from a fresh state.
    faulted: bool,
    /// A string param overflowed its buffer during parsing (truncated) — a fault,
    /// since a truncated definition could decode to a different aggregation.
    param_overflow: bool,
    /// Current operating mode (`Mode` as u8), published as `module_mode`.
    mode: u8,
    /// Wall-clock ms of the last telemetry publish (throttle state).
    tlm_last_ms: u64,
    agg: AggState,
}

fluxor_rt::define_params! {
    ModuleState;

    // Every program param is a `blob`: its own bytes, in chunks of at most
    // 255 written straight into the buffer it is used from, the first led by
    // its whole length (blob_core). An absent param runs no handler; an
    // empty one hands it zero bytes, which a `BlobIn` takes as no chunk.
    //
    // An aggregation definition already lowered to bytecode.
    1, program, blob, 0 => |s, d, len| {
        s.prog_in.take(&mut s.cont, core::slice::from_raw_parts(d, len));
    };
    // An aggregation definition in checked IR, lowered to bytecode at load.
    2, ir, blob, 0 => |s, d, len| {
        s.ir_in.take(&mut s.ir_scratch, core::slice::from_raw_parts(d, len));
    };
    // A checkpoint (an AggState::snapshot) to resume from.
    3, state, blob, 0 => |s, d, len| {
        s.state_in.take(&mut s.ckpt_stage, core::slice::from_raw_parts(d, len));
    };
    // Emit a checkpoint on out[1] every N events (0 = disabled).
    4, checkpoint_every, u32, 0 => |s, d, len| {
        s.ckpt_every = p_u32(d, len, 0, 0);
    };
    // Distributed activation barrier: [term:u64 LE][index:u64 LE] — the
    // replicated-log commit coordinates the loaded `state` checkpoint was made
    // durable at. Absent ⇒ no barrier, module active immediately. index 0 ⇒ no
    // barrier too (see new()).
    5, barrier, blob, 0 => |s, d, len| {
        s.barrier_in.take(&mut s.barrier_buf, core::slice::from_raw_parts(d, len));
    };
    // The sealed Plan's digest (`plan_stamp_core`).
    6, plan, blob, 0 => |s, d, len| {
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
              contract rather than chosen here (`aggregation::module_new`)"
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
        s.in_buf = [0u8; REC_BUF];
        s.emit_head = 0;
        s.emit_tail = 0;
        s.emit_overflow = 0;
        s.acct = Accounting::default();
        s.ckpt_pending = Pending { off: 0, len: 0 };
        s.param_overflow = false;
        s.mode = Mode::AwaitingConfig.as_u8();
        // Backdate so the FIRST telemetry publish fires promptly (dev_millis is
        // uptime, near 0 at startup), not only after one full interval.
        s.tlm_last_ms = dev_millis(sys).wrapping_sub(TLM_INTERVAL_MS);
        s.prog_in = BlobIn::new();
        s.cont_len = 0;
        s.ir_in = BlobIn::new();
        s.state_in = BlobIn::new();
        s.ckpt_chan = dev_channel_port(sys, 1, 1); // out[1]: checkpoint stream
        s.ckpt_every = 0;
        s.events_since_ckpt = 0;
        s.events_since_prop = 0;
        s.barrier_in = BlobIn::new();
        s.barrier_chan = dev_channel_port(sys, 0, 1); // input[1]: commit horizon
        s.gate = BarrierGate::new();
        s.active = true; // no barrier ⇒ active; may be staged below
        s.proposal_chan = dev_channel_port(sys, 1, 2); // output[2]: raft proposal
        s.assigned_chan = dev_channel_port(sys, 0, 2); // input[2]: proposal_assigned
        s.leader_chan = dev_channel_port(sys, 0, 3); // input[3]: leader_state
        s.raft_mode = s.proposal_chan >= 0;
        s.current_term = 0;
        s.corr = 1;
        s.proposed = false;
        s.awaiting = 0;
        s.refused = 0;
        s.retry_at_ms = 0;
        s.repropose = false;
        s.faulted = false;
        s.agg.reset();
        s.plan = PlanStamp::new();

        parse_tlv(s, params, params_len);
        // A param truncated at its buffer is a terminal fault — a truncated definition could
        // decode to a different aggregation.
        if s.param_overflow {
            s.faulted = true;
            let m: &'static [u8] =
                b"[aggregation] FAULT: a param exceeded its buffer and was truncated";
            dev_log(sys, 1, m.as_ptr(), m.len());
        }
        // A program param given but cut short or past its buffer is a terminal
        // fault, like an overflowing one: a truncated definition is a different definition.
        let cut = (s.prog_in.given() && s.prog_in.whole().is_none())
            || (s.ir_in.given() && s.ir_in.whole().is_none());
        if cut {
            s.faulted = true;
            let m: &'static [u8] =
                b"[aggregation] FAULT: a program param was cut short or exceeded its buffer";
            dev_log(sys, 1, m.as_ptr(), m.len());
        }
        if s.plan.check() == Stamp::Malformed {
            s.faulted = true;
            let m: &'static [u8] = b"[aggregation] FAULT: plan param is not a 32-byte digest";
            dev_log(sys, 1, m.as_ptr(), m.len());
        }
        if let Some(n) = s.ir_in.whole() {
            // `ir` param: lower the flat aggregation IR HERE into the bytecode
            // definition. A program that won't lower fails closed (cont_len=0) at
            // LOAD, not a runtime BadOpcode — and the cost bound is re-derived
            // from the IR, never trusted from a param.
            s.cont_len = match lower_def(&s.ir_scratch[..n], &mut s.cont) {
                Ok(m) => m as u16,
                Err(_) => 0,
            };
        } else if let Some(n) = s.prog_in.whole() {
            s.cont_len = n as u16;
        }
        // A definition that was given but does not lower or read as a spec
        // (a window shape this target cannot fold, more operators than it
        // holds, a trigger it cannot read) is a terminal fault, named here,
        // not an instance that silently takes no events.
        let mut definition = None;
        if !cut && (s.ir_in.given() || s.prog_in.given()) {
            let mut ops = [OpSpec {
                kind: agg::AggOp::Count,
                selector: &[],
                sel_cost: 0,
                predicate: &[],
                pred_cost: 0,
            }; MAX_OPS];
            definition =
                build_spec(&s.cont[..s.cont_len as usize], &mut ops).map(|(d, _)| d.scan().is_ok());
            if definition != Some(true) {
                s.faulted = true;
                let m: &'static [u8] =
                    b"[aggregation] FAULT: the definition does not load on this target";
                dev_log(sys, 1, m.as_ptr(), m.len());
            }
        }
        // Resume from a checkpoint if one was supplied — durable deterministic
        // state, restored in place from the checkpoint stage over the fresh
        // AggState. A malformed or oversized checkpoint leaves
        // the state empty, never half-built, and is a terminal fault.
        if s.state_in.given() {
            // A checkpoint was SUPPLIED. It restores, or it is a terminal fault —
            // never a silent fall-back to a fresh state, which would erase the very
            // history the checkpoint exists to preserve. Absent state (the
            // ungiven case) is what legitimately starts fresh.
            let restored = s
                .state_in
                .whole()
                .and_then(|n| s.agg.restore_into(&s.ckpt_stage[..n]));
            match restored {
                Some(()) => {
                    dev_log(
                        sys,
                        3,
                        b"[aggregation] resumed from checkpoint".as_ptr(),
                        37,
                    );
                }
                None => {
                    s.faulted = true;
                    let m: &'static [u8] =
                        b"[aggregation] FAULT: supplied checkpoint is invalid; refusing to start with erased state";
                    dev_log(sys, 1, m.as_ptr(), m.len());
                }
            }
        }
        // The checkpoints this instance writes name its definition, and it
        // resumes only from one that does: accumulators read as another
        // definition's would be wrong numbers, not an error.
        if definition == Some(true) {
            let mut ops = [OpSpec {
                kind: agg::AggOp::Count,
                selector: &[],
                sel_cost: 0,
                predicate: &[],
                pred_cost: 0,
            }; MAX_OPS];
            let bound = match build_spec(&s.cont[..s.cont_len as usize], &mut ops) {
                Some((spec, _)) => s.agg.bind(&spec),
                None => false,
            };
            if !bound {
                s.faulted = true;
                let m: &'static [u8] =
                    b"[aggregation] FAULT: supplied checkpoint is not one this definition resumes";
                dev_log(sys, 1, m.as_ptr(), m.len());
            }
        }
        // Distributed activation barrier: if a `barrier` param gives the (term,
        // index) the restored checkpoint was committed at, STAGE the state — hold
        // it inactive until the commit horizon proves it durable past that
        // index at the matching term. A malformed/short barrier fails closed
        // (stays staged, never activates without proof). index 0 = no barrier.
        if s.barrier_in.given() {
            match s.barrier_in.whole() {
                Some(n) if n >= 16 => {
                    let term = u64::from_le_bytes([
                        s.barrier_buf[0],
                        s.barrier_buf[1],
                        s.barrier_buf[2],
                        s.barrier_buf[3],
                        s.barrier_buf[4],
                        s.barrier_buf[5],
                        s.barrier_buf[6],
                        s.barrier_buf[7],
                    ]);
                    let index = u64::from_le_bytes([
                        s.barrier_buf[8],
                        s.barrier_buf[9],
                        s.barrier_buf[10],
                        s.barrier_buf[11],
                        s.barrier_buf[12],
                        s.barrier_buf[13],
                        s.barrier_buf[14],
                        s.barrier_buf[15],
                    ]);
                    if index > 0 {
                        // The param names no partition: it is the first one.
                        let _ = s.gate.appended(0, term, index);
                        s.active = false; // staged until the barrier is crossed
                        dev_log(sys, 3, b"[aggregation] staged behind barrier".as_ptr(), 35);
                    }
                }
                _ => {
                    s.active = false; // fail closed: bad barrier ⇒ never activate
                    dev_log(sys, 3, b"[aggregation] bad barrier".as_ptr(), 25);
                }
            }
        }
        // Raft-propose mode (proposal_out wired): stage until OUR checkpoint is
        // proposed, assigned a log index, and committed — the barrier index is
        // learned dynamically from proposal_assigned rather than a static param.
        if s.raft_mode {
            s.active = false;
            dev_log(
                sys,
                3,
                b"[aggregation] staged behind raft commit".as_ptr(),
                39,
            );
        }
        if s.cont_len < 20 {
            dev_log(sys, 3, b"[aggregation] no program param".as_ptr(), 30);
        } else if s.plan.check() == Stamp::Held {
            let mut line = [0u8; PLAN_LOG_CAP];
            let n = s.plan.log_line(b"[aggregation] init", &mut line);
            dev_log(sys, 3, line.as_ptr(), n);
        } else {
            dev_log(sys, 3, b"[aggregation] init".as_ptr(), 18);
        }
        0
    }
}

/// Drain leader_state (in[3]): track the current raft term from MSG_LEADER_HINT,
/// so that nothing is proposed before there is a leader to take it. One message
/// a step; true when one was read, so the next pass reads the next. Bounded /
/// panic-free.
unsafe fn drain_leader(s: &mut ModuleState, sys: &SyscallTable) -> bool {
    if s.leader_chan < 0 {
        return false;
    }
    let (msg, got, _) = net_read_frame_sized(
        sys,
        s.leader_chan,
        s.barrier_buf.as_mut_ptr(),
        s.barrier_buf.len(),
    );
    if msg == 0 {
        return false;
    }
    let buf = &s.barrier_buf[..3 + got];
    if let Some(term) = agg::decode_leader_term(buf) {
        s.current_term = s.current_term.max(term);
    }
    true
}

/// Once a leader term is known, submit the current snapshot to raft_engine as a
/// TAGGED proposal `[0x10][len:u16][corr:u64 LE][snapshot]` (exactly once). The
/// assigned log index comes back on assigned_in; the gate is appended there.
unsafe fn try_propose(s: &mut ModuleState, sys: &SyscallTable) {
    if s.proposed || s.proposal_chan < 0 || s.current_term == 0 {
        return;
    }
    if s.retry_at_ms != 0 && dev_millis(sys) < s.retry_at_ms {
        return;
    }
    // Built where a checkpoint is staged, when none is waiting there to go out.
    if !s.ckpt_pending.is_empty() {
        return;
    }
    const HEAD: usize = 3 + 8; // the envelope, then the correlation
    let pf = core::slice::from_raw_parts_mut(s.ckpt_stage.as_mut_ptr(), PROPOSAL_MAX);
    let Some(sn) = s.agg.snapshot(&mut pf[HEAD..]) else {
        // More state than consensus takes in one entry. The same state would
        // not fit later either: staged, it can never be fenced; running, this
        // generation is dropped, counted, and the next interval tries again.
        s.refused = s.refused.wrapping_add(1);
        if s.active {
            s.events_since_prop = 0;
            s.repropose = false;
            let m: &'static [u8] =
                b"[aggregation] checkpoint is larger than one log entry: not replicated";
            dev_log(sys, 2, m.as_ptr(), m.len());
        } else {
            s.faulted = true;
            let m: &'static [u8] = b"[aggregation] FAULT: checkpoint is larger than one log entry";
            dev_log(sys, 1, m.as_ptr(), m.len());
        }
        return;
    };
    let plen = 8 + sn; // corr + body
    pf[0] = agg::MSG_CLIENT_PROPOSAL;
    pf[1] = (plen & 0xff) as u8;
    pf[2] = (plen >> 8) as u8;
    pf[3..HEAD].copy_from_slice(&s.corr.to_le_bytes());
    let total = 3 + plen;
    let poll = (sys.channel_poll)(s.proposal_chan, 0x02);
    if poll > 0 && (poll as u32 & 0x02) != 0 {
        // Mark proposed ONLY on a fully-accepted write; a full ring leaves
        // `proposed` false so the one-shot proposal is retried when the ring
        // drains rather than being silently lost.
        let w = (sys.channel_write)(s.proposal_chan, pf.as_ptr(), total);
        if w == total as i32 {
            s.proposed = true;
            dev_log(
                sys,
                3,
                b"[aggregation] checkpoint proposed to raft".as_ptr(),
                41,
            );
        }
    }
}

/// Drain assigned_in (in[2]), one message a step, before and after activation.
///
/// MSG_PROPOSAL_ASSIGNED for OUR correlation id, while staged: record the
/// assigned (partition, term, index) in the barrier gate so the commit horizon
/// on barrier_in can rule it durable.
///
/// MSG_PROPOSAL_REFUSED for OUR correlation id: consensus will never assign it,
/// so the correlation is freed at once rather than waited on, the refusal is
/// counted (`proposals_refused`), and the checkpoint is proposed again under a
/// fresh correlation after `REFUSED_RETRY_MS` — before activation by the staged
/// loop, after it by the ongoing one. `TOO_LARGE` the same state would draw
/// again: while staged that is a terminal fault (the boot state can never be
/// fenced), after activation the proposal is dropped and the next interval
/// proposes a newer snapshot. True when a message was read, so the next pass
/// reads the next. Bounded / panic-free.
unsafe fn drain_assigned(s: &mut ModuleState, sys: &SyscallTable) -> bool {
    if s.assigned_chan < 0 {
        return false;
    }
    let (msg, got, _) = net_read_frame_sized(
        sys,
        s.assigned_chan,
        s.barrier_buf.as_mut_ptr(),
        s.barrier_buf.len(),
    );
    if msg == 0 {
        return false;
    }
    let buf = &s.barrier_buf[..3 + got];
    match proposal_reply_action(buf, s.corr, s.proposed, !s.active, dev_millis(sys)) {
        ReplyAction::Append {
            partition,
            term,
            index,
        } => {
            let verdict = s.gate.appended(partition, term, index);
            s.awaiting = s.corr;
            dev_log(
                sys,
                3,
                b"[aggregation] checkpoint assigned a log index".as_ptr(),
                46,
            );
            on_verdict(s, sys, verdict);
        }
        ReplyAction::Retry { retry_at_ms } => {
            s.refused = s.refused.wrapping_add(1);
            s.corr = s.corr.wrapping_add(1);
            s.proposed = false;
            s.retry_at_ms = retry_at_ms;
            s.repropose = s.active;
            let m: &'static [u8] = b"[aggregation] checkpoint proposal refused: retrying";
            dev_log(sys, 2, m.as_ptr(), m.len());
        }
        ReplyAction::Fail => {
            s.refused = s.refused.wrapping_add(1);
            s.corr = s.corr.wrapping_add(1);
            s.proposed = false;
            if s.active {
                let m: &'static [u8] =
                    b"[aggregation] checkpoint proposal refused as too large: dropped";
                dev_log(sys, 2, m.as_ptr(), m.len());
            } else {
                s.faulted = true;
                let m: &'static [u8] =
                    b"[aggregation] FAULT: checkpoint proposal refused as too large";
                dev_log(sys, 1, m.as_ptr(), m.len());
            }
        }
        ReplyAction::Ignore => {}
    }
    true
}

/// Drain the commit-horizon channel (barrier_in / consensus.committed_entries)
/// and feed each horizon to the barrier gate. When the pending checkpoint
/// crosses the term-fenced log-index barrier, activate the module.
///
/// The frame is `[0x24][len:u16]` and a payload that opens with the partition,
/// term and index; the entry behind them, which may be a whole checkpoint, is
/// dropped with the frame. Consensus holds back for a reader that does not read,
/// so this goes on reading once the module is active. True when an entry was
/// read, so the next pass reads on. Panic-free / bounded.
unsafe fn drain_barrier(s: &mut ModuleState, sys: &SyscallTable) -> bool {
    let mut left = BARRIER_READS;
    let mut read = false;
    while left > 0 {
        left -= 1;
        let (msg, got, _) = net_read_frame_sized(
            sys,
            s.barrier_chan,
            s.barrier_buf.as_mut_ptr(),
            s.barrier_buf.len(),
        );
        if msg == 0 {
            return read;
        }
        read = true;
        if s.active || msg != agg::MSG_COMMITTED_ENTRY {
            continue;
        }
        let payload = &s.barrier_buf[3..3 + got];
        if let Some((partition, term, index)) = agg::decode_committed_entry(payload) {
            let verdict = s.gate.horizon(partition, term, index);
            on_verdict(s, sys, verdict);
        }
    }
    read
}

/// Committed entries read in one step.
const BARRIER_READS: usize = 8;

unsafe fn on_verdict(s: &mut ModuleState, sys: &SyscallTable, verdict: Durability) {
    match verdict {
        Durability::Durable { .. } => {
            s.active = true;
            let m: &'static [u8] = b"[aggregation] barrier crossed: activated";
            dev_log(sys, 3, m.as_ptr(), m.len());
        }
        // A newer term committed past our append: the entry may be gone. The
        // gate keeps it pending for a re-append, so propose the state again
        // under a fresh correlation — once per append, not once per horizon.
        Durability::Superseded { .. } if s.proposed && s.awaiting == s.corr => {
            s.corr = s.corr.wrapping_add(1);
            s.proposed = false;
        }
        _ => {}
    }
}

/// Build an `AggSpec` borrowing the container, plus the op array (also borrowing
/// it). Returns `None` on a malformed container.
fn build_spec<'a>(
    cont: &'a [u8],
    ops: &'a mut [OpSpec<'a>; MAX_OPS],
) -> Option<(AggSpec<'a>, usize)> {
    if cont.len() < 36 {
        return None;
    }
    let window_size = i64::from_le_bytes([
        cont[0], cont[1], cont[2], cont[3], cont[4], cont[5], cont[6], cont[7],
    ]);
    let lateness = i64::from_le_bytes([
        cont[8], cont[9], cont[10], cont[11], cont[12], cont[13], cont[14], cont[15],
    ]);
    let max_lanes = u32::from_le_bytes([cont[16], cont[17], cont[18], cont[19]]);
    let window_step = i64::from_le_bytes([
        cont[20], cont[21], cont[22], cont[23], cont[24], cont[25], cont[26], cont[27],
    ]);
    let correction_horizon = i64::from_le_bytes([
        cont[28], cont[29], cont[30], cont[31], cont[32], cont[33], cont[34], cont[35],
    ]);
    let (key_cost, key_code, o1) = read_prog(cont, 36)?;
    let (time_cost, time_code, o2) = read_prog(cont, o1)?;
    let (emit_cost, emit_code, o3) = read_prog(cont, o2)?;
    if o3 >= cont.len() {
        return None;
    }
    // Reject a definition declaring more operators than MAX_OPS rather than silently
    // truncating to MAX_OPS (which would drop authored operators).
    if cont[o3] as usize > MAX_OPS {
        return None;
    }
    let nops = cont[o3] as usize;
    let mut off = o3 + 1;
    let mut i = 0usize;
    while i < nops {
        let (kind, after) = agg_op_read(cont, off)?;
        let (sel_cost, selector, after_sel) = read_prog(cont, after)?;
        let (pred_cost, predicate, next) = read_prog(cont, after_sel)?;
        off = next;
        ops[i] = OpSpec {
            kind,
            selector,
            sel_cost,
            predicate,
            pred_cost,
        };
        i += 1;
    }
    // The trailing emit trigger (`EmitTrigger::decode`): none is OnClose, and
    // one that does not read is refused with the rest of the definition.
    let emit_trigger = EmitTrigger::decode(cont.get(off..).unwrap_or(&[]))?;
    let spec = AggSpec {
        window_size,
        window_step,
        lateness,
        correction_horizon,
        key_code,
        key_cost,
        time_code,
        time_cost,
        ops: &ops[..nops],
        emit_code,
        emit_cost,
        max_lanes,
        emit_trigger,
    };
    // A window or operator set this target cannot fold is refused here, at
    // load, rather than on every event.
    spec.check().ok()?;
    Some((spec, nops))
}

/// Emit a checkpoint on out[1] when the event interval has elapsed and the
/// channel accepts it. A full channel retains the record, and its drain steps
/// the module again, so a transient full/not-yet-ready channel never drops the
/// checkpoint. Snapshots into `ckpt_stage`.
unsafe fn try_checkpoint(s: &mut ModuleState, sys: &SyscallTable) {
    if s.ckpt_chan < 0 {
        return;
    }
    let ckpt = SysChan::new(sys, s.ckpt_chan);
    // Drain a retained checkpoint first — a full ring never drops it. One
    // whole snapshot travels as a single max_record-sized record.
    if !s.ckpt_pending.is_empty() {
        match s.ckpt_pending.drain(&ckpt, &s.ckpt_stage) {
            Staged::Pending => {}
            _ => s.ckpt_pending = Pending { off: 0, len: 0 },
        }
        return;
    }
    if s.ckpt_every == 0 || s.events_since_ckpt < s.ckpt_every {
        return;
    }
    // Snapshot the FULL state into the max-sized buffer — every admitted state
    // fits — then stage it. `snapshot` returns None only if the state exceeded
    // MAX_SNAPSHOT, which the capacities make impossible; leave the interval to
    // retry if it somehow does.
    let snap = core::slice::from_raw_parts_mut(s.ckpt_stage.as_mut_ptr(), MAX_SNAPSHOT);
    if let Some(sn) = s.agg.snapshot(snap) {
        // The interval resets when the snapshot is TAKEN, so a blocked delivery does
        // not re-snapshot; the retained record drains on later steps.
        s.events_since_ckpt = 0;
        match s.ckpt_pending.stage(&ckpt, &s.ckpt_stage, sn) {
            Staged::Pending => {}
            _ => s.ckpt_pending = Pending { off: 0, len: 0 },
        }
    }
}

#[no_mangle]
#[link_section = ".text.module_step"]
pub extern "C" fn module_step(state: *mut u8) -> StepReturn {
    unsafe {
        let s = &mut *(state as *mut ModuleState);
        let sys = &*s.syscalls;
        // Nothing wired in: no event, horizon or reply can ever arrive.
        if s.in_chan < 0 && s.barrier_chan < 0 && s.assigned_chan < 0 && s.leader_chan < 0 {
            return StepReturn::Done;
        }
        let mut w = Wake::new(dev_millis(sys));
        let r = agg_step(s, sys, &mut w);
        // A refused proposal waits out its gate on the clock.
        if s.raft_mode && !s.proposed && s.retry_at_ms > w.now() {
            w.at(s.retry_at_ms);
        }
        if let Some(at) = tlm_next_ms(sys, s.tlm_last_ms) {
            w.at(at);
        }
        w.arm(sys);
        r
    }
}

/// One step. Every record it moves reports `w.again()`, so the next pass looks
/// for the next one; a step that moves nothing waits on its inputs, the drain of
/// an output it found full, or the deadlines `module_step` arms.
unsafe fn agg_step(s: &mut ModuleState, sys: &SyscallTable, w: &mut Wake) -> StepReturn {
    // Publish telemetry (throttled; zero-cost when no consumer). A stateful
    // operator exports its saturation/late/correction and checkpoint/barrier
    // state. Emitted before the early returns so a faulted / barrier-staged
    // module still reports.
    s.mode = if s.faulted {
        Mode::Faulted.as_u8()
    } else if !s.active {
        Mode::BarrierWait.as_u8()
    } else if s.cont_len < 36 {
        Mode::AwaitingConfig.as_u8()
    } else if s.emit_head < s.emit_tail || !s.ckpt_pending.is_empty() {
        Mode::OutputBlocked.as_u8()
    } else {
        Mode::Ready.as_u8()
    };
    if let Some((midx, t)) = tlm_tick(sys, &mut s.tlm_last_ms) {
        // ids 0..13: the baseline accounting block (events as inputs, window
        // emissions as fan-out outputs).
        acct_emit(sys, midx, t, 0, &s.acct);
        // ids 14..: aggregation's own instruments. module_mode, then the
        // saturation / late / correction counters and checkpoint/term health that
        // an edge counter cannot express — each a refinement of the baseline, not
        // a replacement. `emit_overflow` refines `outputs_failed`.
        let b = ACCT_METRIC_COUNT as u16;
        tlm_gauge(sys, midx, t, b, s.mode as u64);
        tlm_counter(sys, midx, t, b + 1, s.emit_overflow as u64);
        tlm_counter(sys, midx, t, b + 2, s.agg.lane_overflows() as u64);
        tlm_counter(sys, midx, t, b + 3, s.agg.late_drops() as u64);
        tlm_counter(sys, midx, t, b + 4, s.agg.corrections() as u64);
        tlm_counter(sys, midx, t, b + 5, s.agg.pane_overflows() as u64);
        tlm_counter(sys, midx, t, b + 6, s.agg.coll_overflows() as u64);
        tlm_counter(sys, midx, t, b + 7, s.agg.emit_failures() as u64);
        let since = if s.ckpt_chan >= 0 {
            s.events_since_ckpt
        } else {
            s.events_since_prop
        };
        tlm_gauge(sys, midx, t, b + 8, since as u64);
        tlm_gauge(sys, midx, t, b + 9, s.current_term);
        // work units — window emissions produced (fold/finalize work).
        tlm_counter(sys, midx, t, b + 10, s.acct.work_units);
        // Emissions that withheld a value because a Count/Sum/Avg or a
        // TopK sum overflowed i64.
        tlm_counter(sys, midx, t, b + 11, s.agg.arith_overflows() as u64);
        // Checkpoint proposals consensus refused (MSG_PROPOSAL_REFUSED).
        tlm_counter(sys, midx, t, b + 12, s.refused as u64);
    }

    // A present-but-invalid supplied checkpoint is a terminal fault: refuse
    // input rather than run with silently-erased history.
    if s.faulted {
        return StepReturn::Continue;
    }

    // Distributed activation barrier: while staged behind an unmet barrier,
    // drain commit horizons and process NO events (upstream back-pressures on
    // record_in). In raft-propose mode also drive the producer loop: learn
    // the term, propose our checkpoint, learn its index, then wait for the
    // commit horizon to cross it. Once crossed the module activates and runs.
    if !s.active {
        if s.raft_mode {
            w.again_if(drain_leader(s, sys));
            try_propose(s, sys);
            w.again_if(drain_assigned(s, sys));
        }
        w.again_if(drain_barrier(s, sys));
        if !s.active {
            return StepReturn::Continue;
        }
    } else {
        w.again_if(drain_barrier(s, sys));
        if s.raft_mode {
            w.again_if(drain_leader(s, sys));
        }
    }

    // Drain any retained window emissions before admitting the next event. One
    // frame per step, all-or-nothing: a full output ring leaves the frame in the
    // queue (head not advanced) until the ring drains, and the next event is not
    // admitted until the queue empties — so a fan-out event never loses an
    // emission under RETRY. Byte cursors are u32 because the queue exceeds 64 KiB.
    if s.emit_head < s.emit_tail {
        let head = s.emit_head as usize;
        let flen = u16::from_le_bytes([s.emit_q[head], s.emit_q[head + 1]]) as usize;
        let poll_out = (sys.channel_poll)(s.out_chan, 0x02);
        if poll_out > 0 && (poll_out as u32 & 0x02) != 0 {
            let n = (sys.channel_write)(s.out_chan, s.emit_q.as_ptr().add(head + 2), flen);
            if n == flen as i32 {
                w.again();
                s.emit_head += (2 + flen) as u32;
                s.acct.output_drained(flen as u32);
                if s.emit_head >= s.emit_tail {
                    s.emit_head = 0;
                    s.emit_tail = 0;
                    // The whole queue drained: this event's every emission is
                    // delivered, so the in-flight event is now resolved.
                    s.acct.input_succeeded();
                }
            }
        }
        return StepReturn::Continue;
    }

    // Checkpoint only when no emissions are pending — a checkpoint must not get
    // ahead of undelivered output. Retried until accepted: a full ring steps
    // the module again when it drains.
    try_checkpoint(s, sys);

    // ONGOING replicated checkpoint (raft-propose mode, post-activation): every
    // `checkpoint_every` events, propose the current state as a NEW generation
    // with a fresh correlation id — so state is periodically replicated, not
    // only fenced once at boot. A term change re-proposes under the new
    // term (drain_leader keeps `current_term` current). Delivery is checked in
    // `try_propose`; the boot gate is not re-driven here — commit-acknowledged
    // retry-until-durable is clustor-coordinated.
    if s.raft_mode {
        // Refusals of an ongoing proposal, so its correlation is freed and
        // it is proposed again (`repropose`) rather than lost.
        w.again_if(drain_assigned(s, sys));
    }
    if s.raft_mode && s.ckpt_every > 0 && (s.events_since_prop >= s.ckpt_every || s.repropose) {
        if s.proposed {
            s.corr = s.corr.wrapping_add(1);
            s.proposed = false;
        }
        try_propose(s, sys);
        if s.proposed {
            s.events_since_prop = 0;
            s.repropose = false;
        }
    }

    if s.in_chan < 0 || s.cont_len < 36 {
        return StepReturn::Continue;
    }
    let cont_len = s.cont_len as usize;

    // Parse the param container into an AggSpec (borrows a raw view of s.cont,
    // so it does not tie up a borrow of `s`).
    let mut ops = [OpSpec {
        kind: agg::AggOp::Count,
        selector: &[],
        sel_cost: 0,
        predicate: &[],
        pred_cost: 0,
    }; MAX_OPS];
    let cont = core::slice::from_raw_parts(s.cont.as_ptr(), cont_len);
    let Some((spec, _nops)) = build_spec(cont, &mut ops) else {
        return StepReturn::Continue;
    };

    // Admit exactly one whole typed event frame (peek-confirmed, never partial).
    let inch = SysChan::new(sys, s.in_chan);
    let read = match admit_frame(&inch, &mut s.in_buf, frame_len) {
        Admit::Complete(nn) => {
            s.acct.admit_input(nn as u64);
            w.again();
            nn
        }
        Admit::Empty | Admit::NeedMore => return StepReturn::Continue,
        Admit::BoundaryLost => {
            // An event frame beyond max_record: observed and rejected.
            let _ = drain_all(&inch, &mut s.in_buf);
            s.acct.reject_input(0);
            w.again();
            return StepReturn::Continue;
        }
        // A channel fault before an event is framed is a dependency error.
        Admit::ChanError(_) => return StepReturn::Continue,
    };
    let frame = core::slice::from_raw_parts(s.in_buf.as_ptr(), read);

    // Ingest the event, CAPTURING every window emission into the queue instead of
    // writing inline. `ingest` commits its state; the captured emissions are then
    // drained over the following steps. Raw pointers into the queue fields so the
    // emit closure does not borrow `s` while `ingest` holds `&mut s.agg`.
    let eq_ptr = s.emit_q.as_mut_ptr();
    let tail_ptr = &mut s.emit_tail as *mut u32;
    let mut overflow = false;
    // Fan-out accounting: how many emissions this event captured (and their total
    // bytes) versus how many the bounded queue could not hold.
    let mut captured: u32 = 0;
    let mut captured_bytes: u32 = 0;
    let mut dropped: u32 = 0;
    let lost = s.agg.answers_lost();
    let folded = ingest(&mut s.agg, &spec, frame, |out_frame| {
        let flen = out_frame.len();
        let t = *tail_ptr as usize;
        if flen > EMIT_FRAME_MAX || t + 2 + flen > EMIT_Q_CAP {
            // A single event exceeded the queue's proven bound — a bounded-state
            // overflow, counted like lane/pane overflow, never a silent loss.
            overflow = true;
            dropped += 1;
            return;
        }
        *eq_ptr.add(t) = (flen & 0xff) as u8;
        *eq_ptr.add(t + 1) = ((flen >> 8) & 0xff) as u8;
        core::ptr::copy_nonoverlapping(out_frame.as_ptr(), eq_ptr.add(t + 2), flen);
        *tail_ptr = (t + 2 + flen) as u32;
        captured += 1;
        captured_bytes += flen as u32;
    });
    if overflow {
        s.emit_overflow = s.emit_overflow.wrapping_add(1);
    }
    // Account the event's fan-out: captured emissions are generated+pending (they
    // drain over the following steps); dropped emissions are generated+failed. An
    // event that produced NO retained emission has met its output obligation now
    // and is resolved immediately; otherwise it resolves when the queue drains.
    if captured > 0 {
        s.acct.outputs_staged_bulk(captured, captured_bytes);
    }
    // An answer the engine could not give at all failed too.
    dropped += s.agg.answers_lost().saturating_sub(lost);
    if dropped > 0 {
        s.acct.outputs_failed_bulk(dropped);
    }
    if captured == 0 {
        if folded.is_ok() {
            s.acct.input_succeeded();
        } else {
            // Refused: a key, time or value the engine cannot read. It
            // moved no state.
            s.acct.input_failed();
        }
    }
    // work units: this event's window emissions are its fold/finalize work.
    s.acct.add_work(captured as u64);
    s.events_since_ckpt = s.events_since_ckpt.wrapping_add(1);
    s.events_since_prop = s.events_since_prop.wrapping_add(1);
    StepReturn::Continue
}
