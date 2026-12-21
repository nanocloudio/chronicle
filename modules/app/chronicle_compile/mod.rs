//! chronicle_compile: a `.plan` in, one compiled program out.
//!
//! The build step behind the `@plan_compiler` bound name, whose stack
//! (`packaging/stack/chronicle_compile.yaml`) meets fluxor's build-step
//! interface. A graph gives a module's blob param its program with it:
//!
//! ```yaml
//! - name: decision
//!   program:
//!     build: "@plan_compiler"
//!     from: ../plans/node_lease.plan
//!     params: { pipeline: renew, stage: decide }
//! ```
//!
//! It reads the plan named by `input` through the FS contract, compiles
//! pipeline `pipeline` with `author_core::compile_program`, and writes the
//! program `stage` and `param` name to `output`: the bytes `chronicle graph`
//! writes into that param, from the same cores. A refusal goes to
//! `diagnostics` as `<input>: error: …`, and the exit code to `exit`; then it
//! finishes.

#![no_std]

use core::ffi::c_void;
use core::ptr;

use abi::SyscallTable;
use fluxor_abi as abi;

use fluxor_rt::*;

use abi::contracts::storage::fs;

// The cores the applet composes, in its order: one compiler.
pub mod tc {
    use super::abi::SyscallTable;

    include!("../../common/vm_core.rs");
    include!("../../common/pipeline_core.rs");
    include!("../../common/decision_core.rs");
    include!("../../common/hex_core.rs");
    include!("../../common/lower_core.rs");
    include!("../../common/celc_core.rs");
    include!("../../common/pb_core.rs");
    include!("../../common/artefact_core.rs");
    include!("../../common/blobstore_core.rs");
    include!("../../common/oci_core.rs");
    include!("../../common/ckptstore_core.rs");
    include!("../../common/plan_core.rs");
    include!("../../common/plan_lower_core.rs");
    include!("../../common/plansig_core.rs");
    include!("../../common/activation_core.rs");
    include!("../../common/barrier_core.rs");
    include!("../../common/pack_core.rs");
    include!("../../common/graph_core.rs");
    include!("../../common/graph_lower_core.rs");
    include!("../../common/registry_core.rs");
    include!("../../common/version_core.rs");
    include!("../../common/release_core.rs");
    include!("../../common/slot_core.rs");
    // fluxor SDK crypto. Include ORDER is load-bearing: ed25519 needs the
    // SHA-512 that lives in sha384.rs.
    pub use fluxor_sdk::crypto::ed25519::*;
    pub use fluxor_sdk::crypto::sha256::*;
    include!("../../common/author_core.rs");
}
use tc::{append, compile_program, plan_digest_document, BIN_BUF, SEAL_BUF};

/// The largest `.plan` this step reads: the applet's bound, so a document one
/// compiles the other compiles.
const PLAN_BUF: usize = 65536;
/// A program, or a refusal.
const OUT_BUF: usize = BIN_BUF + 4096;
/// A path: one TLV entry, at most 255 bytes.
const MAX_PATH: usize = 255;
const MAX_NAME: usize = 64;
const MAX_WORD: usize = 16;
const READ_CHUNK: usize = 4096;
/// A channel write is whole or nothing, so it must fit the channel.
const WRITE_CHUNK: usize = 4096;

const PH_READ: u8 = 0;
const PH_COMPILE: u8 = 1;
const PH_WRITE: u8 = 2;
const PH_EXIT: u8 = 3;
const PH_DONE: u8 = 4;

#[repr(C)]
struct State {
    syscalls: *const SyscallTable,
    output: i32,
    diagnostics: i32,
    exit: i32,
    file: i32,
    phase: u8,
    /// The tag of the first string param longer than its buffer; 0 for none.
    overlong: u8,
    code: i32,
    sent: usize,
    exit_sent: usize,
    input: [u8; MAX_PATH],
    input_len: usize,
    pipeline: [u8; MAX_NAME],
    pipeline_len: usize,
    stage: [u8; MAX_NAME],
    stage_len: usize,
    param: [u8; MAX_WORD],
    param_len: usize,
    target: [u8; MAX_WORD],
    target_len: usize,
    src_len: usize,
    /// What `PH_WRITE` sends: the program (`code` 0) from `out`, or the
    /// refusal from `diag`.
    send_len: usize,
    w: Work,
}

/// The compile buffers, the applet's own sizes.
#[repr(C)]
struct Work {
    src: [u8; PLAN_BUF],
    prog: [u8; PLAN_BUF],
    cont: [u8; SEAL_BUF],
    code: [u8; BIN_BUF],
    scratch: [u8; SEAL_BUF],
    out: [u8; OUT_BUF],
    /// `<input>: ` and the refusal.
    diag: [u8; MAX_PATH + 2 + OUT_BUF],
    tables: tc::PlanTables,
    /// Where sealing compiles each declaration's programs (`param: plan`).
    pool: tc::CodePool,
}

fluxor_rt::module_facts! { state: State, stack: tc::CELC_MAX_DEPTH * 1024 + 16 * 1024 }
// The stack is the applet's figure: its deepest paths are the same cores'
// (`compile_ir` and `lower_chain` under `plan_graph_stages`), and every buffer
// is in state.

/// Copy a string param into its buffer; one longer than the buffer is
/// refused, recorded in `overlong` by `tag` (the first such wins).
fn copy_param(s: &mut State, tag: u8, d: *const u8, n: usize) {
    let (dst, len): (&mut [u8], &mut usize) = match tag {
        1 => (&mut s.input, &mut s.input_len),
        2 => (&mut s.pipeline, &mut s.pipeline_len),
        3 => (&mut s.stage, &mut s.stage_len),
        4 => (&mut s.param, &mut s.param_len),
        5 => (&mut s.target, &mut s.target_len),
        _ => return,
    };
    if n > dst.len() {
        if s.overlong == 0 {
            s.overlong = tag;
        }
        return;
    }
    for (i, b) in dst.iter_mut().enumerate().take(n) {
        *b = unsafe { *d.add(i) };
    }
    *len = n;
}

mod params_def {
    use super::*;

    fluxor_rt::define_params! {
        State;

        1, input, str, 0, max MAX_PATH
            => |s, d, len| { copy_param(s, 1, d, len); };
        2, pipeline, str, 0, max MAX_NAME
            => |s, d, len| { copy_param(s, 2, d, len); };
        3, stage, str, 0, max MAX_NAME
            => |s, d, len| { copy_param(s, 3, d, len); };
        4, param, str, 0, max MAX_WORD
            => |s, d, len| { copy_param(s, 4, d, len); };
        5, target, str, 0, max MAX_WORD
            => |s, d, len| { copy_param(s, 5, d, len); };
    }
}

/// Write `msg` as the refusal, and go on to send it.
fn refuse(s: &mut State, msg: &[u8]) {
    let n = append(&mut s.w.out, 0, msg);
    finish(s, n, 1);
}

/// Hold the outcome: `n` bytes of `out`, a program when `code` is 0 or a
/// refusal, which is sent as `<input>: <refusal>`.
fn finish(s: &mut State, n: usize, code: i32) {
    s.code = code;
    if code == 0 {
        s.send_len = n;
    } else {
        let input = s.input;
        let mut p = append(&mut s.w.diag, 0, &input[..s.input_len]);
        p = append(&mut s.w.diag, p, b": ");
        let out = &s.w.out[..n];
        let end = (p + out.len()).min(s.w.diag.len());
        s.w.diag[p..end].copy_from_slice(&out[..end - p]);
        s.send_len = end;
    }
    s.sent = 0;
    s.phase = PH_WRITE;
}

/// The refusal of a string param past its buffer, naming it.
fn refuse_overlong(s: &mut State) {
    let mut p = append(&mut s.w.out, 0, b"error: `");
    p = match s.overlong {
        1 => append(&mut s.w.out, p, b"input"),
        2 => append(&mut s.w.out, p, b"pipeline"),
        3 => append(&mut s.w.out, p, b"stage"),
        4 => append(&mut s.w.out, p, b"param"),
        _ => append(&mut s.w.out, p, b"target"),
    };
    p = append(&mut s.w.out, p, b"` is longer than the step takes\n");
    finish(s, p, 1);
}

/// The FS contract's "not decided yet": the provider steps this module again
/// once it can answer, so the step waits rather than failing.
const fn fs_pending(n: i32) -> bool {
    n == abi::kernel_abi::answer::RETRY || n == abi::kernel_abi::answer::IN_PROGRESS
}

/// What a step of the applet left: more to do in the next pass, or a wait on
/// the FS provider or a full output, whose answer steps it again.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Next {
    Again,
    Wait,
}

/// One step of reading the plan into `src`.
fn step_read(s: &mut State) -> Next {
    let sys = unsafe { &*s.syscalls };
    if s.file < 0 {
        if s.overlong != 0 {
            refuse_overlong(s);
            return Next::Again;
        }
        if s.input_len == 0 {
            refuse(s, b"error: no input plan\n");
            return Next::Again;
        }
        let mut path = [0u8; MAX_PATH + 1];
        path[..s.input_len].copy_from_slice(&s.input[..s.input_len]);
        let file = unsafe {
            (sys.provider_call)(
                -1,
                fs::OPEN,
                path.as_mut_ptr(),
                s.input_len,
                ptr::null_mut(),
                0,
            )
        };
        if fs_pending(file) {
            return Next::Wait;
        }
        if file < 0 {
            refuse(s, b"error: cannot open the plan\n");
            return Next::Again;
        }
        s.file = file;
        return Next::Again;
    }
    if s.src_len == PLAN_BUF {
        // Full: one byte more says the plan is past the bound.
        let mut one = [0u8; 1];
        let n = unsafe {
            (sys.provider_call)(s.file, fs::READ, ptr::null_mut(), 0, one.as_mut_ptr(), 1)
        };
        if n > 0 {
            close(s);
            let mut p = append(&mut s.w.out, 0, b"error: the plan is larger than the ");
            p = tc::append_u32(&mut s.w.out, p, PLAN_BUF as u32);
            p = append(&mut s.w.out, p, b" bytes the step reads\n");
            finish(s, p, 1);
            return Next::Again;
        }
        if fs_pending(n) {
            return Next::Wait;
        }
        close(s);
        if n < 0 {
            refuse(s, b"error: cannot read the plan\n");
        } else {
            s.phase = PH_COMPILE;
        }
        return Next::Again;
    }
    let room = (PLAN_BUF - s.src_len).min(READ_CHUNK);
    let n = unsafe {
        (sys.provider_call)(
            s.file,
            fs::READ,
            ptr::null_mut(),
            0,
            s.w.src.as_mut_ptr().add(s.src_len),
            room,
        )
    };
    if n > 0 {
        s.src_len += n as usize;
    } else if n == 0 {
        close(s);
        s.phase = PH_COMPILE;
    } else if fs_pending(n) {
        return Next::Wait;
    } else {
        close(s);
        refuse(s, b"error: cannot read the plan\n");
    }
    Next::Again
}

fn close(s: &mut State) {
    let sys = unsafe { &*s.syscalls };
    unsafe {
        (sys.provider_call)(s.file, fs::CLOSE, ptr::null_mut(), 0, ptr::null_mut(), 0);
    }
    s.file = -1;
}

fn step_compile(s: &mut State) {
    // The stack fills it with the graph's runtime and holds it to the targets
    // Chronicle builds for.
    let target: &[u8] = &s.target[..s.target_len];
    let w = &mut s.w;
    let mut arena = w.tables.arena();
    // `plan`: the digest of the Plan the whole document seals, for an
    // engine's `plan` param.
    if &s.param[..s.param_len] == b"plan" {
        let (n, code) = plan_digest_document(
            &w.src[..s.src_len],
            &mut arena,
            &mut w.prog,
            &mut w.code,
            &mut w.cont,
            &mut w.scratch,
            &mut w.pool,
            &mut w.out,
            &s.pipeline[..s.pipeline_len],
        );
        finish(s, n, code);
        return;
    }
    let (n, code) = compile_program(
        &w.src[..s.src_len],
        &mut arena,
        &mut w.prog,
        &mut w.code,
        // The applet's bound for `graph`, so the two refuse the same plans.
        &mut w.cont[..BIN_BUF],
        &mut w.scratch,
        &mut w.out,
        &s.pipeline[..s.pipeline_len],
        &s.stage[..s.stage_len],
        &s.param[..s.param_len],
        target,
    );
    finish(s, n, code);
}

/// How far a send got.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Sent {
    /// Every byte is on the channel.
    All,
    /// The ring is full: its drain steps the module again.
    Full,
    /// The channel refused the write outright: nothing more will cross it.
    Refused,
}

fn send(sys: &SyscallTable, chan: i32, buf: &[u8], sent: &mut usize) -> Sent {
    while *sent < buf.len() {
        let w = unsafe {
            (sys.channel_write)(
                chan,
                buf.as_ptr().add(*sent),
                (buf.len() - *sent).min(WRITE_CHUNK),
            )
        };
        if w == abi::kernel_abi::answer::RETRY {
            return Sent::Full;
        }
        if w <= 0 {
            return Sent::Refused;
        }
        *sent += w as usize;
    }
    Sent::All
}

// --- Module ABI ----------------------------------------------------------

/// # Safety
/// Kernel module-ABI entry point: `state` is the loader-owned instance block
/// of `state_size` bytes and `syscalls` the kernel's syscall table.
#[no_mangle]
#[link_section = ".text.module_new"]
pub unsafe extern "C" fn module_new(
    _in_chan: i32,
    out_chan: i32,
    _ctrl_chan: i32,
    params: *const u8,
    params_len: usize,
    state: *mut u8,
    state_size: usize,
    syscalls: *const c_void,
) -> i32 {
    if syscalls.is_null() || state.is_null() || state_size < core::mem::size_of::<State>() {
        return abi::kernel_abi::answer::INVALID;
    }
    // Only the header: the work buffers are written before they are read,
    // and the tables as the parser fills them.
    ptr::write_bytes(state, 0, core::mem::offset_of!(State, w));
    let s = &mut *(state as *mut State);
    s.syscalls = syscalls as *const SyscallTable;
    s.output = out_chan;
    s.diagnostics = dev_channel_port(&*s.syscalls, 1, 1);
    s.exit = dev_channel_port(&*s.syscalls, 1, 2);
    s.file = -1;
    if !params.is_null() && params_len >= 4 && *params == 0xFE && *params.add(1) == 0x01 {
        params_def::parse_tlv(s, params, params_len);
    } else {
        params_def::set_defaults(s);
    }
    s.phase = PH_READ;
    0
}

/// # Safety
/// `state` is the block `module_new` initialised.
#[no_mangle]
#[link_section = ".text.module_step"]
pub unsafe extern "C" fn module_step(state: *mut c_void) -> StepReturn {
    if state.is_null() {
        return StepReturn::Done;
    }
    let s = &mut *(state as *mut State);
    let sys = &*s.syscalls;
    // A source: nothing writes to it, so a phase that has more to do steps
    // again itself, and one that waits is stepped by the FS provider's answer
    // or by an output's drain. Finished, it is `Done`.
    let next = match s.phase {
        PH_READ => step_read(s),
        PH_COMPILE => {
            step_compile(s);
            Next::Again
        }
        PH_WRITE => {
            let sent = if s.code == 0 {
                if s.output < 0 {
                    Sent::All
                } else {
                    send(sys, s.output, &s.w.out[..s.send_len], &mut s.sent)
                }
            } else if s.diagnostics >= 0 {
                send(sys, s.diagnostics, &s.w.diag[..s.send_len], &mut s.sent)
            } else {
                dev_log(sys, 1, s.w.diag.as_ptr(), s.send_len);
                Sent::All
            };
            match sent {
                Sent::All => {
                    s.phase = PH_EXIT;
                    Next::Again
                }
                Sent::Full => Next::Wait,
                Sent::Refused => {
                    let m: &'static [u8] =
                        b"[chronicle_compile] the output channel refused the result";
                    dev_log(sys, 1, m.as_ptr(), m.len());
                    if s.code == 0 {
                        s.code = 1;
                    }
                    s.phase = PH_EXIT;
                    Next::Again
                }
            }
        }
        PH_EXIT => {
            let code = s.code.to_le_bytes();
            if s.exit < 0 || send(sys, s.exit, &code, &mut s.exit_sent) != Sent::Full {
                s.phase = PH_DONE;
                return StepReturn::Done;
            }
            Next::Wait
        }
        _ => return StepReturn::Done,
    };
    if next == Next::Again {
        dev_wake_self(sys);
    }
    StepReturn::Continue
}

fluxor_rt::wasm_entry!();
