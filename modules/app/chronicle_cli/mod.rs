//! The chronicle toolchain CLI as a fluxor cli-applet fmod: ONE PIC module
//! dispatches chronicle subcommands over
//! the cli host surface. The `cli` stack injects cli_in/cli_out; this module
//! reads argv (NUL-separated, from `args`), routes on the subcommand, writes
//! output to `stdout` (→ cli_out.bytes_in), latches an exit code on `exit`
//! (→ cli_out.exit_in), and returns Done so the run-to-completion CLI exits.
//!
//!   chronicle compile <schema> <params> <src>  CEL → checked-IR hex (no-alloc front end)
//!   chronicle stages <ir_hex>...            wrap stage IRs into a stage IR container
//!   chronicle decision <when> <out>… <default>  first-hit Decision container
//!   chronicle agg <win> <late> <lanes> <step> <horizon> <trigger> <key> <time> <emit> [k:sel[:filter]]…
//!   chronicle check <ir_hex>                validate + lower a stage IR container
//!   chronicle eval <ir_hex> <record_hex>    dry-run a record through the stages
//!   chronicle decide <dec_hex> <record_hex> dry-run a record through a decision
//!   chronicle seal <schema> <params> <src> …   seal an Expression artefact
//!   chronicle seal-tf …                     seal a Transformation artefact
//!   chronicle seal-plan <pkg> <sym> …     seal a Plan (the deployment unit)
//!   chronicle digest <hex>                  sha256 content digest (version identity)
//!   chronicle help
//!
//! The `seal*` commands close the self-hosting loop: an artefact's identity is
//! the sha256 of its canonical protobuf encoding, and `modules/common/
//! {pb_core,artefact_core}.rs` produce that with no allocator and no `prost`,
//! pinned by the baked digests in `tests/harness/tests/chronicle_cli_suites/`,
//! so a device can author and publish artefacts without a Linux build host.
//!
//! With `compile` the ENTIRE authoring loop runs on device — compile → stages →
//! check → eval — via `modules/common/celc_core.rs`. Schemas arrive as text
//! (`Name{f:ty@N,...};ENUM=n`), params as `name:Type,...` (order = index).
//!
//! `check` and `eval` run the IDENTICAL include!'d cores the pipeline .fmod runs
//! at load (`lower_stages` re-deriving each stage's cost, `run_stages` executing
//! them) — so a green `check` here is exactly the proof a device performs before
//! accepting a param, and `eval`'s output frame is byte-for-byte what the
//! deployed engine would emit. `digest` is the sha256 whose prefix identifies a
//! version in release tables (`version_digest`).

#![no_std]

use core::ffi::c_void;

use abi::SyscallTable;
use fluxor_abi as abi;

use fluxor_rt::*;

// Evaluator + staged executor + hex codec + IR lowerer — identical source to
// the on-device engines, all in ONE module so cross-references resolve.
pub mod tc {
    // `blobstore_core` talks to a provider, so unlike the pure-compute cores it
    // needs the ABI surface.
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
    include!("../../common/compat_core.rs");
    include!("../../common/barrier_core.rs");
    // The deployment half of authoring: pack a compiled artefact into the param
    // container a module loads, resolve a document's pipeline into graph stages,
    // and lower those to the graph YAML a runtime boots. With these the whole
    // chain — source to runnable graph — happens inside fluxor.
    include!("../../common/pack_core.rs");
    include!("../../common/graph_core.rs");
    include!("../../common/graph_lower_core.rs");
    include!("../../common/registry_core.rs");
    // The release control plane: author a versions param and the hot-reload
    // messages that converge a running fleet onto it.
    include!("../../common/version_core.rs");
    include!("../../common/release_core.rs");
    // OTA slot images: a node must be able to check one BEFORE writing it over
    // a working slot. Building images stays fluxor's job.
    include!("../../common/slot_core.rs");
    // fluxor SDK crypto — the repo set's single crypto owner. Include ORDER is
    // load-bearing: ed25519 needs the SHA-512 that lives in sha384.rs.

    pub use fluxor_sdk::crypto::sha256::*;

    // p256 carries the shared U256 arithmetic ed25519 builds on — the SDK's
    // documented include set, not an unused import.
    pub use fluxor_sdk::crypto::ed25519::*;

    // Authoring orchestration + shared CLI helpers, mounted last so it
    // sees every core it composes (celc/lower/plan/artefact).
    include!("../../common/author_core.rs");
}
use tc::{
    add_version_msg,
    agg_from_argv,
    append,
    append_celc_fault,
    append_hex,
    append_plan_reason,
    append_reg_why,
    append_release_reason,
    append_slot_reason,
    append_u32,
    author_document,
    author_document_sealed,
    blob_get,
    blob_put,
    blob_range,
    capability_for_kind,
    celc_compile_auto,
    ckpt_load_latest,
    ckpt_save,
    compile_ir,
    // The dynamic ("POST source") compile path.
    compile_pipeline_ir,
    compile_to_code_buf,
    decode_frame,
    emit_hex_buf,
    emit_sealed_buf,
    encode_frame_scratch,
    graph_document_sealed,
    hex_decode,
    hex_encode,
    kind_from_name,
    lower_arg_buf,
    lower_stages,
    oci_fetch,
    oci_init,
    oci_push,
    oci_resolve_tag,
    parse_bindings,
    plan_compatibility,
    plan_line_col,
    plan_parse,
    plan_schema_closure,
    plan_verify,
    print_digest,
    put_prog,
    release_from_argv,
    remove_version_msg,
    resolve_activation,
    run_decision_metered,
    run_stages,
    scan_decision_container,
    schema_compatibility,
    scratch_over,
    scratch_refused,
    seal_expression,
    seal_plan,
    seal_transformation,
    set_default_msg,
    sha256,
    split_argv,
    split_csv,
    split_digests,
    split_qualified,
    stage_at,
    stage_count,
    version_digest,
    ActivationError,
    BindingParamStore,
    BlobError,
    Branch,
    Builder,
    CTy,
    CkptError,
    CkptLoad,
    Connector,
    ExpressionSpec,
    Field,
    HeaderSpec,
    Layer,
    Message,
    NodeState,
    OciError,
    OciFetch,
    PlanEntry,
    PlanSpec,
    PushBufs,
    ReadHold,
    RegError,
    ResourceBinding,
    Scratch,
    SlotVerifier,
    Stage,
    StageSource,
    TargetProfile,
    TransformationSpec,
    Value,
    VerifyError,
    Want,
    BIN_BUF,
    COMPAT_BREAKING,
    COMPAT_COMPATIBLE,
    COMPAT_IDENTICAL,
    KIND_EXPRESSION,
    KIND_PLAN,
    KIND_TRANSFORMATION,
    MAX_ARGV,
    MAX_BINDINGS,
    MAX_BINDING_PARAMS,
    MAX_INSTANCE_STAGES,
    MAX_ITEMS,
    MAX_PIPE_FIELDS,
    MAX_SET,
    MEDIA_TYPE_PLAN,
    ROUTE_NONE,
    SEAL_BUF,
    STAGE_KIND_COMPUTE,
    STAGE_SCRATCH_CAP,
};

const PORT_OUTPUT: u8 = 1;

// Sized as 2 x PLAN_BUF: a `.plan` travels as ONE hex argument, so the
// argv record is twice the document plus the subcommand. The two constants
// move TOGETHER or an over-bound document stops being a compile error and
// becomes an argv record the channel never delivers.
const ARGV_BUF: usize = 2 * PLAN_BUF;
/// Largest `.plan` document this CLI will author, in bytes of source.
///
/// Sized for a whole protocol surface rather than a single operation: the
/// reference identity provider carries introspect, token, authorization-code
/// and exchange in one document, and every junction it adds is another
/// message set, decision and pipeline. `ARGV_BUF` is twice this, because the
/// argv record is the document as hex.
///
/// Splitting a document is the alternative and it is worse: an application's
/// whole dispatch stops reading as one document. Moving configuration
/// into referenced params helps but does not reach far enough on its own,
/// since a dispatch-only document still needs a decision per junction —
/// authorize, redeem, token, refresh, revoke, introspect, userinfo, logout,
/// consent. The cost is module state in this applet alone, which runs only
/// where there is plenty (host targets only, as its manifest declares); the
/// engines it authors for carry the compiled programs, never the document.
///
/// The sizing case is one request path carrying discovery, authn, mTLS,
/// authz, admission and CRUD — an API plane's whole protocol surface in a
/// single document, which measures ~33 KB. [`ARGV_BUF`] is DERIVED from this
/// rather than restated, because the two drifting apart is the failure this
/// bound exists to prevent: a document that clears the compile check but
/// becomes an argv record the channel never delivers, leaving the applet to
/// print its help and exit 0.
const PLAN_BUF: usize = 65536;
/// One typed record frame: what `eval` and `decide` admit and emit.
///
/// The SAME derivation as the `decision`, `pipeline` and `expression`
/// engines' `REC_BUF` (the `limit-register` gate couples them), because these
/// commands are the diagnosis path for those engines: a dry run holding less
/// than the instance refuses records and results the instance carries, and one
/// holding more passes what the instance refuses. The stage scratch the run
/// builds strings in is `STAGE_SCRATCH_CAP`, the engines' own constant.
const TINY: bool = abi::config::TARGET_CLASS == abi::config::target_class::TINY;
const REC_BUF: usize = if TINY { 512 } else { 4096 };
// A record and its result print as hex into stdout.
const _: () = assert!(2 * REC_BUF + 64 <= OUT_BUF);
/// The CLI's stdout buffer, in module state.
///
/// Every artefact prints as HEX — twice its bytes — and `graph` wraps its
/// output in YAML besides, so this tracks `BIN_BUF` at 2x with room for the
/// wrapper. Sizing it independently would put a second, lower ceiling on
/// artefacts that compiled perfectly well, reported as an output error rather
/// than as the bound it actually is.
const OUT_BUF: usize = 2 * tc::BIN_BUF + 4096;
// `State::res_olen`/`out_off` count delivered stdout in a u16.
const _: () = assert!(OUT_BUF <= u16::MAX as usize);
/// The exit code a command returns when a store read answered "not yet". Not
/// an exit status: the command is HELD — its argv kept, its progress in `Work`
/// — and asked again when the store steps it, so nothing is printed and nothing
/// after the waiting read is written. No real exit status is negative.
const WAIT: i32 = i32::MIN;

/// Module state: the step's delivery bookkeeping, the argv record, and the
/// command [`Work`] area. The argv record sits BESIDE `Work` rather than in
/// it so a command can borrow its arguments out of `arec` while it writes
/// `Work` — without copying a 128 KiB record onto the PIC stack.
#[repr(C)]
struct State {
    /// argv channel (input port 0 ← cli_in.args_out).
    args_chan: i32,
    /// stdout channel (output port 0 → cli_out.bytes_in).
    out_chan: i32,
    /// exit-code channel (output port 1 → cli_out.exit_in).
    exit_chan: i32,
    done: u8,
    /// 1 once the command has run and produced (`out`, exit code). The command is
    /// side-effecting (`put`/`get`, OCI writes), so it runs EXACTLY once; delivery
    /// of its output and exit status then retries across steps without re-running it.
    /// A command held on a read (`held`) has produced nothing yet: it is asked
    /// again, and it does every read before its first write, so nothing repeats.
    result_ready: u8,
    /// The produced stdout length and how much of it has been delivered.
    res_olen: u16,
    out_off: u16,
    /// The produced exit code and whether it has been delivered.
    res_code: i32,
    exit_done: u8,
    /// 1 while a command is held on a store read that answered "not yet":
    /// its argv record (`arec[..held_alen]`) is kept and the command is asked
    /// again next step instead of reading a new record.
    held: u8,
    held_alen: u32,
    arec: [u8; ARGV_BUF],
    w: Work,
}

/// Everything a command reads and writes. Work buffers live in module state,
/// not the PIC stack: a command's frame holds only scalars, slices and small
/// fixed tables, which is what keeps the declared stack depth honest.
#[repr(C)]
struct Work {
    syscalls: *const SyscallTable,
    /// The store read a held command is parked on (`get`, `oci-init`,
    /// `oci-push`, `oci-resolve`, `slot-verify`).
    hold: ReadHold,
    /// `ckpt-load`'s progress across a held read.
    ckload: CkptLoad,
    /// `oci-fetch`'s progress across a held read, and the stdout it has
    /// written so far (layers already printed are not fetched again).
    fetch: OciFetch,
    fetch_p: usize,
    fetch_overflowed: bool,
    /// `slot-verify`'s verifier once the header is read: a held window read
    /// resumes the stream where it stopped rather than rereading the image.
    slot_v: Option<SlotVerifier>,
    /// Hex-decoded input: a `.plan` document for `author`/`parse`, or a
    /// smaller artefact for the other subcommands.
    ir: [u8; PLAN_BUF],
    /// Compiled program, or the schema text `author` generates from a
    /// document — which scales with the document.
    prog: [u8; PLAN_BUF],
    /// A record to dry-run, and the stage ping-pong and output frame — each one
    /// `REC_BUF`, the bound the engines it dry-runs for hold a record to.
    record: [u8; REC_BUF],
    buf_a: [u8; REC_BUF],
    buf_b: [u8; REC_BUF],
    /// Container assembly + per-program lowering scratch (`decision`/`agg`).
    /// `author` seals in `cont` and `scratch`, so they are the larger
    /// `SEAL_BUF`; what a command prints is held to `BIN_BUF`.
    cont: [u8; SEAL_BUF],
    code: [u8; BIN_BUF],
    /// Digest-free artefact encoding, for the two-pass seal.
    scratch: [u8; SEAL_BUF],
    frame: [u8; REC_BUF],
    out: [u8; OUT_BUF],
    /// The `.plan` declaration tables, in module state: they total several
    /// KiB, which a PIC frame cannot hold beside the compile buffers.
    tables: tc::PlanTables,
    /// Where `author` compiles a declaration's programs. In state, not on the
    /// stack — see `author_core::CodePool`.
    u_codepool: tc::CodePool,
}

fn cmd_help(out: &mut [u8]) -> usize {
    append(
        out,
        0,
        b"chronicle - the deterministic-processing toolchain applet\n\
          \x20 chronicle compile <schema> <params> <source>   CEL -> checked-IR hex\n\
          \x20 chronicle stages <ir_hex>...           wrap stage IRs into a stage IR container\n\
          \x20 chronicle decision <when_ir> <out_ir>... <default_ir>   first-hit decision container\n\
          \x20 chronicle agg <win> <late> <lanes> <step> <horizon> <trigger> <key_ir> <time_ir> <emit_ir> [<kind>[/<param>]:<sel_ir>[:<filter_ir>]]...\n\
          \x20 chronicle check <ir_hex>               validate + lower a stage IR container\n\
          \x20 chronicle eval <ir_hex> <record_hex>   dry-run a record through the stages\n\
          \x20 chronicle decide <dec_hex> <record_hex>  dry-run a record through a decision\n\
          \x20 chronicle seal <schema> <params> <src> <pkg> <sym> <param> <param_msg> <result_ty>\n\
          \x20                                        -> content digest + sealed Expression artefact\n\
          \x20 chronicle seal-tf <schema> <params> <src> <pkg> <sym> <in_ty> <out_ty>\n\
          \x20                                        -> a sealed Transformation artefact\n\
          \x20 chronicle seal-plan <pkg> <sym> <rev> <toolchain> [<kind> <pkg.sym> <digest>]...\n\
          \x20                                        -> a sealed Plan (the deployment unit)\n\
          \x20 chronicle put <hex>                    store a blob under its own sha256\n\
          \x20 chronicle get <digest_hex>             read it back, verifying the content address\n\
          \x20 chronicle digest <hex>                 sha256 content digest (version identity)\n\
          \x20 chronicle author <plan_hex>            compile a .plan document to sealed artefacts\n\
          \x20 chronicle parse <plan_hex>             parse a .plan document\n\
          \x20 chronicle graph <plan_hex> <pipeline> <target> [bindings] [--stdio]\n\
          \x20                                        lower a pipeline to graph YAML; --stdio wires\n\
          \x20                                        its ends to standard input and output\n\
          \x20 chronicle compile-source <schema> <param> <type> <source>\n\
          \x20                                        type-check source at runtime -> ir hex\n\
          \x20 chronicle compile-stages <schema> <param> <type> <source>...\n\
          \x20                                        ...as a chain -> stage IR hex\n\
          \x20 chronicle release <default_tag> <tag>:<prog_hex>...\n\
          \x20                                        build the multi-version `versions` param\n\
          \x20 chronicle release-ctl add|default|remove <tag> [prog_hex]\n\
          \x20                                        hot-reload control message for a live instance\n\
          \x20 chronicle slot-verify <image_digest_hex> [abi_hex]\n\
          \x20                                        stream-check a stored OTA slot image\n\
          \x20 chronicle ckpt-save <hex>              persist a checkpoint, move `latest` to it\n\
          \x20 chronicle ckpt-load                    read back the latest checkpoint (recovery)\n\
          \x20 chronicle activate <plan_hex> <key_hex> <caps> <artefacts> <plans> <bindings>\n\
          \x20                                        full activation sequence ('-' for an empty list)\n\
          \x20 chronicle verify <plan_hex> <trusted_pubkey_hex>...\n\
          \x20                                        recompute the digest + check a trusted signature\n\
          \x20 chronicle schema <plan_hex>            the message layouts its Plan seals, as\n\
          \x20                                        FileDescriptorSet hex\n\
          \x20 chronicle compat <old_plan_hex> <new_plan_hex>\n\
          \x20                                        IDENTICAL, COMPATIBLE or BREAKING\n\
          \x20 chronicle oci-init                     create an OCI image layout in the store\n\
          \x20 chronicle oci-push <hex> <tag>         publish a bundle, print its manifest digest\n\
          \x20 chronicle oci-resolve <tag>            the digest a tag points at\n\
          \x20 chronicle oci-fetch <digest_hex>       fetch by digest, verifying every layer\n\
          \x20 chronicle help\n\
          schema: 'Name{f:ty@N,...};ENUM=n;...'  params: 'name:Type,...' (order = index)\n\
          ty: int|uint|bool|str|bytes|MessageName. All commands run the same\n\
          include!'d cores the on-device engines run.\n",
    )
}

/// `compile <schema> <params> <source>`: the no-alloc CEL front end. Emits the
/// flat checked IR (RET appended for a scalar result), ready for
/// `stages`/`check`/`eval` or an `ir` param.
fn cmd_compile(s: &mut Work, schema: &[u8], params: &[u8], src: &[u8]) -> (usize, i32) {
    match celc_compile_auto(schema, params, src, &mut s.cont) {
        Ok(n) => emit_hex_buf(&s.cont, n, &mut s.out),
        Err(f) => {
            let mut p = append(&mut s.out, 0, b"error: compile failed: ");
            p = append_celc_fault(&mut s.out, p, f, src, 0);
            p = append(&mut s.out, p, b"\n");
            (p, 1)
        }
    }
}

/// `stages <ir_hex>...`: assemble stage IRs into the `ir` container the
/// pipeline module loads: `[nstages:u8]` then per stage `[len:u16 LE][ir]`.
fn cmd_stages(s: &mut Work, arec: &[u8], argv: &[(usize, usize)], argc: usize) -> (usize, i32) {
    let n = argc - 1;
    if n == 0 || n > MAX_INSTANCE_STAGES {
        return (
            append(&mut s.out, 0, b"error: stages needs 1..8 <ir_hex> args\n"),
            1,
        );
    }
    s.cont[0] = n as u8;
    let mut w = 1usize;
    for (a, b) in argv[1..=n].iter() {
        let Some(ilen) = hex_decode(&arec[*a..*b], &mut s.ir) else {
            return (
                append(&mut s.out, 0, b"error: stage IR is not valid hex\n"),
                1,
            );
        };
        // The length prefix is two bytes; the container bound is tighter.
        if ilen > u16::MAX as usize || w + 3 + ilen > s.cont.len() {
            return (append(&mut s.out, 0, b"error: container too large\n"), 1);
        }
        // Failure route: `stages` builds an unrouted chain. A routed table is
        // authored, not assembled from bare stage IRs on a command line.
        s.cont[w] = ROUTE_NONE;
        w += 1;
        s.cont[w..w + 2].copy_from_slice(&(ilen as u16).to_le_bytes());
        w += 2;
        s.cont[w..w + ilen].copy_from_slice(&s.ir[..ilen]);
        w += ilen;
    }
    emit_hex_buf(&s.cont, w, &mut s.out)
}

/// `decision <when_ir> <outcome_ir> ... <default_ir>`: assemble the first-hit
/// Decision container `run_decision` consumes — `[nrules:u8]` then per rule
/// `[when prog][result prog]`, then the default result's prog. Each IR is
/// lowered HERE with the device lowerer, so every embedded cost bound is the
/// one the device would derive; a rule that will not lower fails the whole
/// command rather than shipping a container the engine would reject.
fn cmd_decision(s: &mut Work, arec: &[u8], argv: &[(usize, usize)], argc: usize) -> (usize, i32) {
    let n = argc - 1;
    // 2 programs per rule + 1 default: an odd, non-zero count.
    if n == 0 || n.is_multiple_of(2) || n > 2 * MAX_INSTANCE_STAGES + 1 {
        return (
            append(
                &mut s.out,
                0,
                b"error: decision needs <when_ir> <outcome_ir> ... <default_ir> \
                  (pairs plus one default)\n",
            ),
            1,
        );
    }
    let mut w = 1usize;
    s.cont[0] = ((n - 1) / 2) as u8;
    for k in 0..n {
        let (a, b) = argv[1 + k];
        let Some((clen, cost)) = lower_arg_buf(&arec[a..b], &mut s.ir, &mut s.code) else {
            let mut p = append(&mut s.out, 0, b"error: program ");
            p = append_u32(&mut s.out, p, k as u32);
            p = append(&mut s.out, p, b" is not valid IR hex or failed to lower\n");
            return (p, 1);
        };
        if let Some(f) = scratch_over(&s.code[..clen], STAGE_SCRATCH_CAP) {
            let mut what = [0u8; 16];
            let q = append(&mut what, 0, b"program ");
            let q = append_u32(&mut what, q, k as u32);
            return (
                scratch_refused(&mut s.out, b"decision", &what[..q], f, STAGE_SCRATCH_CAP),
                1,
            );
        }
        if !put_prog(&mut s.cont, &mut w, &s.code[..clen], cost) {
            return (append(&mut s.out, 0, b"error: container too large\n"), 1);
        }
    }
    emit_hex_buf(&s.cont, w, &mut s.out)
}

/// `agg <window> <lateness> <lanes> <step> <horizon> <key_ir> <time_ir>
/// <emit_ir> [<kind>[/<param>]:<selector_ir>]...`: assemble the aggregation
/// aggregation IR container the engine lowers at load (`lower_def`). Programs stay as IR
/// here — unlike `decision`, the aggregation module re-derives every cost
/// itself. An operator with no selector (e.g. COUNT) takes an empty selector:
/// `0:`. TopK and Quantile carry their parameter: `6/3:<sel>` is the sum of the
/// three largest, `7/900:<sel>` the 90th percentile.
fn cmd_agg(s: &mut Work, arec: &[u8], argv: &[(usize, usize)], argc: usize) -> (usize, i32) {
    agg_from_argv(arec, argv, argc, &mut s.ir, &mut s.cont, &mut s.out)
}

/// `seal <schema> <params> <src> <pkg> <sym> <param> <param_msg> <result_ty>`:
/// compile the source, build the canonical Expression artefact, and print its
/// CONTENT DIGEST followed by the sealed artefact bytes as hex.
///
/// This is artefact identity produced entirely on device — the digest is the
/// sha256 of the canonical protobuf encoding with the digest field cleared,
/// pinned by the baked digests in `tests/harness/tests/chronicle_cli_suites/`
/// (the corpus suite). A node that can do this can author a
/// content-addressed artefact without a Linux toolchain.
#[allow(
    clippy::too_many_arguments,
    reason = "one argument per artefact field (`cmd_seal`)"
)]
fn cmd_seal(
    s: &mut Work,
    schema: &[u8],
    params: &[u8],
    src: &[u8],
    pkg: &[u8],
    sym: &[u8],
    param: &[u8],
    param_msg: &[u8],
    result_ty: &[u8],
) -> (usize, i32) {
    // A PIC module's stack is small; an expression's bytecode is hundreds of
    // bytes, not thousands. Everything larger lives in State (the module's arena).
    let mut code = [0u8; 512];
    let (clen, cost) = match compile_to_code_buf(schema, params, src, &mut code, &mut s.out) {
        Ok(v) => v,
        Err(p) => return (p, 1),
    };

    let header = HeaderSpec {
        package: pkg,
        symbol: sym,
        kind: KIND_EXPRESSION,
        capability: capability_for_kind(KIND_EXPRESSION),
    };
    let spec = ExpressionSpec {
        param_name: param,
        param_message: param_msg,
        more_params: &[],
        result_type: result_ty,
        source: src,
        bytecode: &code[..clen],
        max_cost: cost,
    };
    // Disjoint field borrows: `cont` receives the sealed artefact, `scratch`
    // holds the digest-free pass.
    match seal_expression(&mut s.cont[..BIN_BUF], &mut s.scratch, &header, &spec) {
        Ok((n, d)) => emit_sealed_buf(&s.cont, n, &d, &mut s.out),
        Err(_) => (append(&mut s.out, 0, b"error: artefact too large\n"), 1),
    }
}

/// `seal-tf <schema> <params> <src> <pkg> <sym> <in_ty> <out_ty>`: seal a
/// Transformation — the artefact a pipeline stage is made of.
#[allow(
    clippy::too_many_arguments,
    reason = "one argument per artefact field (`cmd_seal_tf`)"
)]
fn cmd_seal_tf(
    s: &mut Work,
    schema: &[u8],
    params: &[u8],
    src: &[u8],
    pkg: &[u8],
    sym: &[u8],
    in_ty: &[u8],
    out_ty: &[u8],
) -> (usize, i32) {
    let mut code = [0u8; 512];
    let (clen, cost) = match compile_to_code_buf(schema, params, src, &mut code, &mut s.out) {
        Ok(v) => v,
        Err(p) => return (p, 1),
    };
    let header = HeaderSpec {
        package: pkg,
        symbol: sym,
        kind: KIND_TRANSFORMATION,
        capability: capability_for_kind(KIND_TRANSFORMATION),
    };
    let spec = TransformationSpec {
        input_type: in_ty,
        output_type: out_ty,
        source: src,
        bytecode: &code[..clen],
        max_cost: cost,
        requires: &[],
        ensures: &[],
    };
    match seal_transformation(&mut s.cont[..BIN_BUF], &mut s.scratch, &header, &spec) {
        Ok((n, d)) => emit_sealed_buf(&s.cont, n, &d, &mut s.out),
        Err(_) => (append(&mut s.out, 0, b"error: artefact too large\n"), 1),
    }
}

/// `seal-plan <pkg> <sym> <rev> <toolchain> [<kind> <pkg.sym> <digest_hex>]…`
///
/// Seals the DEPLOYMENT UNIT: the artefact that names what it contains by
/// digest and carries provenance. A node that can do this can publish work it
/// authored itself, with an identity every consumer resolves to the same bytes.
fn cmd_seal_plan(s: &mut Work, arec: &[u8], argv: &[(usize, usize)], argc: usize) -> (usize, i32) {
    if argc < 5 || !(argc - 5).is_multiple_of(3) {
        return (
            append(
                &mut s.out,
                0,
                b"error: seal-plan needs <pkg> <sym> <rev> <toolchain> \
                  [<kind> <pkg.sym> <digest_hex>]...\n",
            ),
            1,
        );
    }
    const MAX_REFS: usize = 6;
    let nrefs = (argc - 5) / 3;
    if nrefs > MAX_REFS {
        return (append(&mut s.out, 0, b"error: too many refs\n"), 1);
    }

    // Two passes: decode every digest FIRST, then build the refs. A ref borrows
    // its digest out of `dbuf`, so decoding and borrowing cannot interleave.
    let mut dbuf = [[0u8; 32]; MAX_REFS];
    let mut kinds = [0i32; MAX_REFS];
    for k in 0..nrefs {
        let (ks, ke) = argv[5 + k * 3];
        let (ds, de) = argv[7 + k * 3];
        match kind_from_name(&arec[ks..ke]) {
            Some(kind) => kinds[k] = kind,
            None => return (append(&mut s.out, 0, b"error: unknown artefact kind\n"), 1),
        }
        if hex_decode(&arec[ds..de], &mut dbuf[k]) != Some(32) {
            return (
                append(&mut s.out, 0, b"error: a ref digest is not 32 hex bytes\n"),
                1,
            );
        }
    }
    let mut refs = [PlanEntry {
        package: &[],
        symbol: &[],
        kind: 0,
        digest: &[],
    }; MAX_REFS];
    for (k, (r, d)) in refs.iter_mut().zip(dbuf.iter()).enumerate().take(nrefs) {
        let (ns, ne) = argv[6 + k * 3];
        let (pkg, sym) = split_qualified(&arec[ns..ne]);
        *r = PlanEntry {
            package: pkg,
            symbol: sym,
            kind: kinds[k],
            digest: d,
        };
    }

    let (p1, p2) = (argv[1], argv[2]);
    let (r1, t1) = (argv[3], argv[4]);
    let header = HeaderSpec {
        package: &arec[p1.0..p1.1],
        symbol: &arec[p2.0..p2.1],
        kind: KIND_PLAN,
        capability: b"",
    };
    let spec = PlanSpec {
        source_revision: &arec[r1.0..r1.1],
        build_toolchain: &arec[t1.0..t1.1],
        // The raw encoder: a plan sealed here lists exactly what it is given.
        capabilities: &[],
        dependencies: &[],
    };
    match seal_plan(
        &mut s.cont[..BIN_BUF],
        &mut s.scratch,
        &header,
        &refs[..nrefs],
        &[],
        &[],
        &spec,
        &[],
    ) {
        Ok((n, d)) => emit_sealed_buf(&s.cont, n, &d, &mut s.out),
        Err(_) => (append(&mut s.out, 0, b"error: artefact too large\n"), 1),
    }
}

/// `author <plan_hex>`: compile a whole `.plan` document to SEALED artefacts,
/// printing one `<name> <digest>` line per artefact.
///
/// This is authoring end to end on device: parse the document, assemble the type
/// environment from its own declarations, compile each body, and seal it. No
/// host is involved at any step.
fn cmd_author(s: &mut Work, hex: &[u8]) -> (usize, i32) {
    let Some(n) = hex_decode(hex, &mut s.ir) else {
        return (append(&mut s.out, 0, b"error: not valid hex\n"), 1);
    };
    let mut arena = s.tables.arena();
    author_document(
        &s.ir[..n],
        &mut arena,
        &mut s.prog,
        &mut s.code,
        &mut s.cont,
        &mut s.scratch,
        &mut s.u_codepool,
        &mut s.out,
    )
}

/// `schema <plan_hex>`: the message layouts the document's Plan seals, as
/// the hex of the Schema's closure: a `google.protobuf.FileDescriptorSet`, so
/// any protobuf reader can check a producer's layout against it. A document
/// that declares no message has no Schema and prints an empty line.
fn cmd_schema(s: &mut Work, hex: &[u8]) -> (usize, i32) {
    let Some(n) = hex_decode(hex, &mut s.ir) else {
        return (append(&mut s.out, 0, b"error: not valid hex\n"), 1);
    };
    let mut arena = s.tables.arena();
    let Ok(doc) = plan_parse(&s.ir[..n], &mut arena) else {
        return (
            append(&mut s.out, 0, b"error: the document does not parse\n"),
            1,
        );
    };
    match plan_schema_closure(&s.ir[..n], &doc, &arena, &mut s.cont) {
        Ok(w) => emit_hex_buf(&s.cont, w, &mut s.out),
        Err(_) => (append(&mut s.out, 0, b"error: schema too large\n"), 1),
    }
}

/// `compat <old_plan_hex> <new_plan_hex>`: whether the new document's plan can
/// replace the old one's. Prints `IDENTICAL` (the same Plan digest),
/// `BREAKING` (an entry point gone, a capability newly required, or a message
/// or field of the old Schema removed, renumbered or retyped) or
/// `COMPATIBLE`, with exit 0; a document that does not author is refused.
fn cmd_compat(s: &mut Work, old_hex: &[u8], new_hex: &[u8]) -> (usize, i32) {
    // Both documents, side by side in `ir`: the argv record holds both as hex,
    // so together they fit the one buffer.
    let Some(n1) = hex_decode(old_hex, &mut s.ir) else {
        return (append(&mut s.out, 0, b"error: old: not valid hex\n"), 1);
    };
    let Some(n2) = hex_decode(new_hex, &mut s.ir[n1..]) else {
        return (append(&mut s.out, 0, b"error: new: not valid hex\n"), 1);
    };
    // Each sealed Plan is kept in the top half of `out` while the other
    // document authors into the bottom half.
    const HALF: usize = OUT_BUF / 2;
    let mut lens = [0usize; 2];
    for k in 0..2 {
        let (from, to) = if k == 0 { (0, n1) } else { (n1, n1 + n2) };
        // Checked, so no panic message (a pointer table) is linked.
        let Some((low, high)) = s.out.split_at_mut_checked(HALF) else {
            return (0, 1);
        };
        let mut arena = s.tables.arena();
        let (n, rc, plen) = author_document_sealed(
            &s.ir[from..to],
            &mut arena,
            &mut s.prog,
            &mut s.code,
            &mut s.cont,
            &mut s.scratch,
            &mut s.u_codepool,
            low,
        );
        if rc != 0 || plen == 0 {
            // `author`'s own refusal, after naming which document it is.
            let mut tmp = [0u8; 512];
            let m = if rc != 0 {
                append(&mut tmp, 0, &low[..n.min(low.len())])
            } else {
                0
            };
            let skip = if m > 7 && tmp[..7] == *b"error: " {
                7
            } else {
                0
            };
            let mut p = append(&mut s.out, 0, b"error: ");
            if k == 0 {
                p = append(&mut s.out, p, b"old: ");
            } else {
                p = append(&mut s.out, p, b"new: ");
            }
            p = append(&mut s.out, p, &tmp[skip..m]);
            if m == 0 {
                p = append(&mut s.out, p, b"the document seals no plan\n");
            }
            return (p, 1);
        }
        let at = if k == 0 { 0 } else { lens[0] };
        if at + plen > high.len() {
            return (
                append(&mut s.out, 0, b"error: plan too large to compare\n"),
                1,
            );
        }
        high[at..at + plen].copy_from_slice(&s.cont[..plen]);
        lens[k] = plen;
    }
    let high = &s.out[HALF..];
    let old_plan = &high[..lens[0]];
    let new_plan = &high[lens[0]..lens[0] + lens[1]];
    let Some((sa, sb)) = s.scratch.split_at_mut_checked(SEAL_BUF / 2) else {
        return (0, 1);
    };
    let plan = match plan_compatibility(old_plan, new_plan, sa, sb) {
        Ok(v) => v,
        Err(_) => return (append(&mut s.out, 0, b"error: a plan does not parse\n"), 1),
    };
    let verdict = if plan == COMPAT_IDENTICAL {
        COMPAT_IDENTICAL
    } else {
        // The two Schemas, rebuilt from the documents: the closures each
        // Plan's Schema seals.
        let mut clen = [0usize; 2];
        for (k, len) in clen.iter_mut().enumerate() {
            let (from, to) = if k == 0 { (0, n1) } else { (n1, n1 + n2) };
            let mut arena = s.tables.arena();
            let Ok(doc) = plan_parse(&s.ir[from..to], &mut arena) else {
                return (
                    append(&mut s.out, 0, b"error: a document does not parse\n"),
                    1,
                );
            };
            let made = if k == 0 {
                plan_schema_closure(&s.ir[from..to], &doc, &arena, &mut s.code)
            } else {
                plan_schema_closure(&s.ir[from..to], &doc, &arena, &mut s.cont)
            };
            match made {
                Ok(n) => *len = n,
                Err(_) => return (append(&mut s.out, 0, b"error: schema too large\n"), 1),
            }
        }
        match schema_compatibility(&s.code[..clen[0]], &s.cont[..clen[1]]) {
            Ok(v) if v == COMPAT_BREAKING || plan == COMPAT_BREAKING => COMPAT_BREAKING,
            Ok(_) => COMPAT_COMPATIBLE,
            Err(_) => {
                return (
                    append(&mut s.out, 0, b"error: a schema does not parse\n"),
                    1,
                )
            }
        }
    };
    let p = if verdict == COMPAT_IDENTICAL {
        append(&mut s.out, 0, b"IDENTICAL\n")
    } else if verdict == COMPAT_BREAKING {
        append(&mut s.out, 0, b"BREAKING\n")
    } else {
        append(&mut s.out, 0, b"COMPATIBLE\n")
    };
    (p, 0)
}

/// `slot-verify <image_digest_hex> [abi_surface_hex]`: check an OTA slot image
/// in the object store before it is written.
///
/// A device handed an image needs to know it is intact and built for THIS
/// runtime while there is still a working system to refuse with — writing it
/// first and discovering the problem at boot is how a node bricks itself.
///
/// Without an `abi_surface` the pin is reported but not enforced, which is
/// inspection rather than a go/no-go.
fn cmd_slot_verify(s: &mut Work, arg: &[u8], abi_hex: &[u8]) -> (usize, i32) {
    let mut abi = [0u8; 32];
    if !abi_hex.is_empty() {
        let mut buf = [0u8; 32];
        match hex_decode(abi_hex, &mut buf) {
            Some(32) => abi = buf,
            _ => {
                return (
                    append(
                        &mut s.out,
                        0,
                        b"error: abi surface must be 32 bytes of hex\n",
                    ),
                    1,
                )
            }
        }
    }

    // An image is as large as a board's slot: it cannot arrive through argv and
    // cannot be held in module state. So the argument is the image's CONTENT DIGEST and the bytes
    // are streamed from the object store in BIN_BUF chunks — which is also where
    // an image actually is after an OTA transfer.
    let mut digest = [0u8; 32];
    if hex_decode(arg, &mut digest) != Some(32) {
        return (
            append(
                &mut s.out,
                0,
                b"error: slot-verify takes the image's 32-byte store digest\n",
            ),
            1,
        );
    }

    // The header settles structure, epoch and the ABI pin after one small read,
    // so a mismatched image is refused before its payload is fetched at all.
    // SAFETY: `s.syscalls` is the live table installed by module_new.
    //
    // A read that answers "not yet" holds the command (`WAIT`): the verifier
    // and the parked read stay in `Work`, and the next step resumes the stream
    // at the same window.
    if s.slot_v.is_none() {
        let head = match unsafe { blob_range(&*s.syscalls, &mut s.hold, &digest, 0, &mut s.cont) } {
            Ok(n) => n,
            Err(BlobError::WouldBlock) => return (0, WAIT),
            Err(BlobError::NotFound) => {
                return (append(&mut s.out, 0, b"error: image not in the store\n"), 1)
            }
            Err(e) => return (oci_err(&mut s.out, OciError::from(e)), 1),
        };
        match SlotVerifier::begin(&s.cont[..head], &abi) {
            Ok(v) => s.slot_v = Some(v),
            Err(e) => {
                let mut p = append(&mut s.out, 0, b"error: ");
                p = append_slot_reason(&mut s.out, p, e);
                p = append(&mut s.out, p, b"\n");
                return (p, 1);
            }
        }
    }
    let Some(v) = s.slot_v.as_mut() else {
        return (append(&mut s.out, 0, b"error: slot verifier lost\n"), 1);
    };

    // Stream the payload. `next_range` says exactly what is still wanted, so the
    // loop reads no more of the image than it has to.
    loop {
        let (at, want) = v.next_range();
        if want == 0 {
            break;
        }
        let n =
            match unsafe { blob_range(&*s.syscalls, &mut s.hold, &digest, at as u64, &mut s.cont) }
            {
                Ok(n) => n,
                Err(BlobError::WouldBlock) => return (0, WAIT),
                Err(_) => {
                    return (
                        append(&mut s.out, 0, b"error: short read from the store\n"),
                        1,
                    );
                }
            };
        if n == 0 {
            // No progress: the store has less than the header promised.
            return (
                append(
                    &mut s.out,
                    0,
                    b"error: image is shorter than its header claims\n",
                ),
                1,
            );
        }
        let take = if n > want { want } else { n };
        if let Err(e) = v.feed_payload(&s.cont[..take]) {
            let mut p = append(&mut s.out, 0, b"error: ");
            p = append_slot_reason(&mut s.out, p, e);
            p = append(&mut s.out, p, b"\n");
            return (p, 1);
        }
    }

    let Some(v) = s.slot_v.take() else {
        return (append(&mut s.out, 0, b"error: slot verifier lost\n"), 1);
    };
    match v.finish() {
        Ok(sum) => {
            let mut p = append(&mut s.out, 0, b"ok epoch ");
            p = append_u32(&mut s.out, p, sum.epoch as u32);
            p = append(&mut s.out, p, b" payload ");
            p = append_u32(&mut s.out, p, sum.payload_len as u32);
            p = append(&mut s.out, p, b" abi ");
            let mut dhex = [0u8; 64];
            if let Some(dl) = hex_encode(&sum.abi_surface, &mut dhex) {
                p = append(&mut s.out, p, &dhex[..dl]);
            }
            p = append(&mut s.out, p, b"\n");
            (p, 0)
        }
        Err(e) => {
            let mut p = append(&mut s.out, 0, b"error: ");
            p = append_slot_reason(&mut s.out, p, e);
            p = append(&mut s.out, p, b"\n");
            (p, 1)
        }
    }
}

/// `release <default_tag> <tag>:<prog_hex>...`: build the `versions` param a
/// pipeline module loads to serve several versions at once.
///
/// The blue-green / canary substrate: one param carries every version the
/// instance can serve plus which one unselected traffic gets. Validated before
/// it is emitted, so a manifest that could not be represented on device fails
/// here rather than as a truncated param after rollout.
fn cmd_release(s: &mut Work, arec: &[u8], argv: &[(usize, usize)], argc: usize) -> (usize, i32) {
    release_from_argv(
        arec,
        argv,
        argc,
        &mut s.prog,
        &mut s.cont,
        &mut s.scratch,
        &mut s.out,
    )
}

/// `release-ctl add|default|remove <tag> [prog_hex]`: the hot-reload control
/// messages that converge a RUNNING instance onto a new release.
///
/// `add` loads a version; `default` is the blue-green flip; `remove` reclaims a
/// drained slot. Ordering is the caller's responsibility and it matters: a flip
/// to a version the instance has not loaded fails closed until it arrives.
fn cmd_release_ctl(
    s: &mut Work,
    arec: &[u8],
    argv: &[(usize, usize)],
    argc: usize,
) -> (usize, i32) {
    if argc < 3 {
        return (
            append(
                &mut s.out,
                0,
                b"error: release-ctl needs add|default|remove <tag> [prog_hex]\n",
            ),
            1,
        );
    }
    let (a, b) = argv[1];
    let (c, d) = argv[2];
    let (op, tag) = (&arec[a..b], &arec[c..d]);

    let r = if op == b"add" {
        if argc < 4 {
            return (append(&mut s.out, 0, b"error: add needs <prog_hex>\n"), 1);
        }
        let (e, f) = argv[3];
        let Some(pn) = hex_decode(&arec[e..f], &mut s.cont) else {
            return (
                append(&mut s.out, 0, b"error: program is not valid hex\n"),
                1,
            );
        };
        let program = &s.cont[..pn];
        let digest = version_digest(program);
        add_version_msg(&mut s.scratch, tag, program, &digest)
    } else if op == b"default" {
        set_default_msg(&mut s.scratch, tag)
    } else if op == b"remove" {
        remove_version_msg(&mut s.scratch, tag)
    } else {
        return (
            append(&mut s.out, 0, b"error: op must be add|default|remove\n"),
            1,
        );
    };

    match r {
        Ok(n) => {
            let Some(hn) = hex_encode(&s.scratch[..n], &mut s.prog) else {
                return (append(&mut s.out, 0, b"error: output too large\n"), 1);
            };
            let mut p = append(&mut s.out, 0, &s.prog[..hn]);
            p = append(&mut s.out, p, b"\n");
            (p, 0)
        }
        Err(e) => {
            let mut p = append(&mut s.out, 0, b"error: ");
            p = append_release_reason(&mut s.out, p, e);
            p = append(&mut s.out, p, b"\n");
            (p, 1)
        }
    }
}

/// `compile-source <schema> <param> <type> <source>`: type-check source handed
/// over at RUNTIME and emit the `ir` param a module loads.
///
/// The dynamic delivery path — "POST source, no build step" — as opposed to
/// compiling a `.plan` document. A node holds a schema and checks source it has
/// never seen against it, emitting the same shippable checked IR the modules
/// lower at load. The target then proves it can run the result by lowering it,
/// so there is no opaque bytecode and no out-of-band agreement on the opcode set.
///
/// Plain text, not hex: a schema and an expression are both printable, and the
/// point of this command is that a caller can hand over source directly.
fn cmd_compile_source(
    s: &mut Work,
    schema: &[u8],
    param: &[u8],
    input_type: &[u8],
    source: &[u8],
) -> (usize, i32) {
    match compile_ir(schema, source, param, input_type, Want::Any, &mut s.cont) {
        Ok((n, ty)) => {
            let Some(hn) = hex_encode(&s.cont[..n], &mut s.prog) else {
                return (append(&mut s.out, 0, b"error: output too large\n"), 1);
            };
            let mut p = append(&mut s.out, 0, &s.prog[..hn]);
            // The result type decides where the IR can be used: only a
            // message-constructing program is a valid pipeline stage, so it is
            // reported rather than left for the caller to rediscover.
            p = append(
                &mut s.out,
                p,
                if matches!(ty, CTy::Msg(..)) {
                    b"\nmessage\n"
                } else {
                    b"\nscalar\n"
                },
            );
            (p, 0)
        }
        Err(e) => {
            let mut p = append(&mut s.out, 0, b"error: source did not type-check: ");
            p = append_reg_why(&mut s.out, p, e, source, 0);
            (append(&mut s.out, p, b"\n"), 1)
        }
    }
}

/// `compile-stages <schema> <param> <type> <source>...`: type-check a chain of
/// stage sources and emit the `ir` param the pipeline module lowers.
///
/// Every stage must construct a message — the executor hands one stage's output
/// frame to the next, so a scalar has nothing to pass on. Each stage after the
/// first reads the previous stage's output, so they share the parameter binding.
fn cmd_compile_stages(
    s: &mut Work,
    arec: &[u8],
    argv: &[(usize, usize)],
    argc: usize,
) -> (usize, i32) {
    if argc < 5 {
        return (
            append(
                &mut s.out,
                0,
                b"error: compile-stages needs <schema> <param> <type> <source>...\n",
            ),
            1,
        );
    }
    let (a, b) = argv[1];
    let (c, d) = argv[2];
    let (e, f) = argv[3];
    let (schema, param, ity) = (&arec[a..b], &arec[c..d], &arec[e..f]);

    // Bounded by MAX_ITEMS, but argv is the tighter limit in practice: a record
    // carries at most MAX_ARGV fields, so at most MAX_ARGV-4 sources can arrive.
    // Checking the real bound keeps this from being a branch that never runs.
    let n = argc - 4;
    if n > MAX_ITEMS || n > MAX_ARGV - 4 {
        return (append(&mut s.out, 0, b"error: too many stages\n"), 1);
    }
    let mut stages = [StageSource {
        source: b"",
        param_name: b"",
        input_type: b"",
    }; MAX_ITEMS];
    for (i, (x, y)) in argv[4..argc].iter().enumerate() {
        stages[i] = StageSource {
            source: &arec[*x..*y],
            param_name: param,
            input_type: ity,
        };
    }
    match compile_pipeline_ir(schema, &stages[..n], &mut s.cont, &mut s.code) {
        Ok(cn) => {
            let Some(hn) = hex_encode(&s.cont[..cn], &mut s.prog) else {
                return (append(&mut s.out, 0, b"error: output too large\n"), 1);
            };
            let mut p = append(&mut s.out, 0, &s.prog[..hn]);
            p = append(&mut s.out, p, b"\n");
            (p, 0)
        }
        Err(RegError::NotAMessage(i)) => {
            let mut p = append(
                &mut s.out,
                0,
                b"error: every stage must construct a message: stage ",
            );
            p = append_u32(&mut s.out, p, i as u32);
            (append(&mut s.out, p, b" does not\n"), 1)
        }
        Err(e) => {
            let mut p = append(&mut s.out, 0, b"error: a stage did not type-check");
            // The source the refusal names is that stage's own argument.
            let text = match e.item() {
                Some(i) => {
                    p = append(&mut s.out, p, b": stage ");
                    p = append_u32(&mut s.out, p, i as u32);
                    stages.get(i as usize).map_or(&b""[..], |st| st.source)
                }
                None => b"",
            };
            p = append(&mut s.out, p, b": ");
            p = append_reg_why(&mut s.out, p, e, text, 0);
            (append(&mut s.out, p, b"\n"), 1)
        }
    }
}

/// `graph <plan_hex> <pipeline> <target> [bindings] [--stdio]`: lower a
/// document's pipeline all the way to the fluxor graph YAML a runtime boots.
///
/// This is the last hop of authoring: parse the document, compile each stage's
/// body against the document's own schema, pack the results into the params a
/// module loads, and emit the graph.
///
/// `target` is the fluxor target the graph runs on, and the one its programs
/// are checked against. The graph's shape is separate: its chain's ends are
/// left open for a surrounding graph to wire, or with `stdio` wired to the
/// platform's standard input and output.
///
/// An `Effect` stage is resolved from the deployment's `bindings` argument: a
/// connector binding names an endpoint and credentials that exist nowhere in
/// the document. A resource with no binding is refused rather than given an
/// invented default that would look runnable and point at nothing.
fn cmd_graph(
    s: &mut Work,
    hex: &[u8],
    pipeline: &[u8],
    target: &[u8],
    bindings_spec: &[u8],
    stdio: bool,
) -> (usize, i32) {
    let Some(n) = hex_decode(hex, &mut s.ir) else {
        return (append(&mut s.out, 0, b"error: not valid hex\n"), 1);
    };
    let mut arena = s.tables.arena();
    // The deployment's half of the document: which provider serves each
    // `resource` the pipeline declares.
    let mut param_store: BindingParamStore =
        [[(b"".as_slice(), b"".as_slice(), true); MAX_BINDING_PARAMS]; MAX_BINDINGS];
    let mut binds = [ResourceBinding {
        resource: b"",
        connector: Connector {
            kind: b"",
            provider: b"",
            version: b"",
            op: 0,
            method: 0,
            raw: None,
            params: &[],
        },
    }; MAX_BINDINGS];
    let Some(nb) = parse_bindings(bindings_spec, &mut param_store, &mut binds) else {
        return (append(&mut s.out, 0, b"error: malformed binding spec\n"), 1);
    };

    graph_document_sealed(
        &s.ir[..n],
        &mut arena,
        &mut s.prog,
        &mut s.code,
        &mut s.cont,
        &mut s.scratch,
        &mut s.u_codepool,
        &mut s.out,
        pipeline,
        &TargetProfile::new(target, stdio),
        &binds[..nb],
    )
}

/// `parse <plan_hex>`: parse a `.plan` document and summarise it.
///
/// Hex-encoded because argv is NUL-separated and a document contains newlines
/// and quotes.
fn cmd_parse(s: &mut Work, hex: &[u8]) -> (usize, i32) {
    let Some(n) = hex_decode(hex, &mut s.ir) else {
        return (append(&mut s.out, 0, b"error: not valid hex\n"), 1);
    };
    // Declaration arrays live in module state, not on the PIC stack — the
    // same arena `author`/`graph` use, so `parse` validates exactly the
    // documents they accept rather than a smaller subset.
    let mut arena = s.tables.arena();
    match plan_parse(&s.ir[..n], &mut arena) {
        Ok(doc) => {
            let mut p = append(&mut s.out, 0, b"plan ");
            p = append(&mut s.out, p, doc.name.of(&s.ir[..n]));
            p = append(&mut s.out, p, b" messages=");
            p = append_u32(&mut s.out, p, doc.n_messages as u32);
            p = append(&mut s.out, p, b" expressions=");
            p = append_u32(&mut s.out, p, doc.n_expressions as u32);
            p = append(&mut s.out, p, b" transformations=");
            p = append_u32(&mut s.out, p, doc.n_transformations as u32);
            p = append(&mut s.out, p, b" decisions=");
            p = append_u32(&mut s.out, p, doc.n_decisions as u32);
            p = append(&mut s.out, p, b" pipelines=");
            p = append_u32(&mut s.out, p, doc.n_pipelines as u32);
            p = append(&mut s.out, p, b" aggregations=");
            p = append_u32(&mut s.out, p, doc.n_aggregations as u32);
            p = append(&mut s.out, p, b" maps=");
            p = append_u32(&mut s.out, p, doc.n_maps as u32);
            p = append(&mut s.out, p, b" resources=");
            p = append_u32(&mut s.out, p, doc.n_resources as u32);
            p = append(&mut s.out, p, b" entries=");
            p = append_u32(&mut s.out, p, doc.n_entries as u32);
            p = append(&mut s.out, p, b"\n");
            (p, 0)
        }
        Err(e) => {
            let (line, col) = plan_line_col(&s.ir[..n], e.offset);
            let mut p = append(&mut s.out, 0, b"error: ");
            p = append_plan_reason(&mut s.out, p, e.kind);
            p = append(&mut s.out, p, b" at line ");
            p = append_u32(&mut s.out, p, line as u32);
            p = append(&mut s.out, p, b" column ");
            p = append_u32(&mut s.out, p, col as u32);
            p = append(&mut s.out, p, b"\n");
            (p, 1)
        }
    }
}

/// `ckpt-save <hex>`: persist a checkpoint and move `latest` to it.
fn cmd_ckpt_save(s: &mut Work, hex: &[u8]) -> (usize, i32) {
    let Some(n) = hex_decode(hex, &mut s.ir) else {
        return (append(&mut s.out, 0, b"error: not valid hex\n"), 1);
    };
    // SAFETY: `s.syscalls` is the live table installed by module_new.
    // A store busy deciding another write took nothing: the save is asked
    // again on the next step, and re-putting its body is safe.
    match unsafe { ckpt_save(&*s.syscalls, &s.ir[..n]) } {
        Ok(d) => print_digest(&mut s.out, &d),
        Err(CkptError::WouldBlock) => (0, WAIT),
        Err(e) => (ckpt_err(&mut s.out, e), 1),
    }
}

/// `ckpt-load`: read back whatever `latest` points at — the recovery path a
/// node takes on restart, when nobody is around to tell it a digest.
fn cmd_ckpt_load(s: &mut Work) -> (usize, i32) {
    // SAFETY: `s.syscalls` is the live table installed by module_new.
    // A read that answers "not yet" holds the command: `ckload` keeps the
    // pointer already followed and the parked read for the next step.
    match unsafe { ckpt_load_latest(&*s.syscalls, &mut s.ckload, &mut s.scratch) } {
        Ok((n, _)) => emit_hex_buf(&s.scratch, n, &mut s.out),
        Err(CkptError::WouldBlock) => (0, WAIT),
        Err(e) => (ckpt_err(&mut s.out, e), 1),
    }
}

/// Append a checkpoint-store failure reason. Appends inside the match for the
/// same PIC-relocation reason as [`oci_err`].
fn ckpt_err(out: &mut [u8], e: CkptError) -> usize {
    match e {
        CkptError::Store => append(
            out,
            0,
            b"error: store write failed (is a storage.object provider wired?)\n",
        ),
        CkptError::Pending => append(
            out,
            0,
            b"error: the store has not decided the write yet; repeating the command is safe\n",
        ),
        CkptError::WouldBlock => {
            append(out, 0, b"error: the store has not answered the read yet\n")
        }
        CkptError::NotFound => append(out, 0, b"error: no checkpoint saved\n"),
        // Never "no checkpoint": the store could not say.
        CkptError::ReadFailed(answer) => {
            let p = append_read_failed(out, answer);
            append(out, p, b"; a checkpoint may exist\n")
        }
        CkptError::TooLarge => append(out, 0, b"error: checkpoint too large for the buffers\n"),
        CkptError::DigestMismatch => append(
            out,
            0,
            b"error: checkpoint failed its content-address check\n",
        ),
        CkptError::CorruptPointer => append(out, 0, b"error: the latest pointer is corrupt\n"),
    }
}

/// `activate <plan_hex> <trusted_key_hex> <caps> <artefacts> <plans> <bindings>`
///
/// Runs the full activation sequence: verify, then resolve dependencies,
/// artefacts, capabilities and bindings against what this node holds. The four
/// list arguments are comma-separated (`-` for none); digests are 64-char hex.
fn cmd_activate(s: &mut Work, arec: &[u8], argv: &[(usize, usize)], argc: usize) -> (usize, i32) {
    if argc < 7 {
        return (
            append(
                &mut s.out,
                0,
                b"error: activate needs <plan_hex> <key_hex> <caps> <artefacts> <plans> <bindings> ('-' for none)\n",
            ),
            1,
        );
    }
    let (a, b) = argv[1];
    let Some(mlen) = hex_decode(&arec[a..b], &mut s.ir) else {
        return (append(&mut s.out, 0, b"error: plan is not valid hex\n"), 1);
    };
    let (ka, kb) = argv[2];
    let mut key = [0u8; 32];
    if kb - ka != 64 || hex_decode(&arec[ka..kb], &mut key) != Some(32) {
        return (
            append(&mut s.out, 0, b"error: trusted key is not 64 hex chars\n"),
            1,
        );
    }

    let mut caps = [b"".as_slice(); MAX_SET];
    let (ca, cb) = argv[3];
    let ncaps = split_csv(&arec[ca..cb], &mut caps);
    if ncaps > caps.len() {
        return (append(&mut s.out, 0, b"error: too many capabilities\n"), 1);
    }

    let mut arts = [[0u8; 32]; MAX_SET];
    let (aa, ab) = argv[4];
    let Some(narts) = split_digests(&arec[aa..ab], &mut arts) else {
        return (append(&mut s.out, 0, b"error: bad artefact digest\n"), 1);
    };

    let mut plans = [[0u8; 32]; MAX_SET];
    let (ma, mb) = argv[5];
    let Some(nplans) = split_digests(&arec[ma..mb], &mut plans) else {
        return (append(&mut s.out, 0, b"error: bad plan digest\n"), 1);
    };

    let mut binds = [b"".as_slice(); MAX_SET];
    let (ba, bb) = argv[6];
    let nbinds = split_csv(&arec[ba..bb], &mut binds);
    if nbinds > binds.len() {
        return (append(&mut s.out, 0, b"error: too many bindings\n"), 1);
    }

    let node = NodeState {
        capabilities: &caps[..ncaps],
        artefacts: &arts[..narts],
        plans: &plans[..nplans],
        bound_contracts: &binds[..nbinds],
    };
    match resolve_activation(&s.ir[..mlen], &[key], &node, &mut s.scratch) {
        Ok(p) => {
            let mut o = append(&mut s.out, 0, b"ok: activate deps=");
            o = append_u32(&mut s.out, o, p.dependencies as u32);
            o = append(&mut s.out, o, b" artefacts=");
            o = append_u32(&mut s.out, o, p.artefacts as u32);
            o = append(&mut s.out, o, b" caps=");
            o = append_u32(&mut s.out, o, p.capabilities_satisfied as u32);
            o = append(&mut s.out, o, b" bindings=");
            o = append_u32(&mut s.out, o, p.bindings as u32);
            o = append(&mut s.out, o, b"\n");
            (o, 0)
        }
        // Each arm appends its own literal: a `match` yielding `&[u8]`
        // literals can lower to a `.rodata` pointer table this PIC build does
        // not relocate.
        Err(e) => {
            let o = &mut s.out;
            let p = match e {
                ActivationError::NotVerified(_) => {
                    append(o, 0, b"error: not verified (digest or signature)\n")
                }
                ActivationError::MissingDependency => append(o, 0, b"error: missing dependency\n"),
                ActivationError::UnresolvedArtefact { .. } => {
                    append(o, 0, b"error: unresolved artefact\n")
                }
                ActivationError::CapabilityUnsupported => {
                    append(o, 0, b"error: capability unsupported\n")
                }
                ActivationError::MissingBinding => append(o, 0, b"error: missing binding\n"),
                ActivationError::Malformed => append(o, 0, b"error: not a well-formed Plan\n"),
            };
            (p, 1)
        }
    }
}

/// `verify <plan_hex> <trusted_pubkey_hex>...`: verify a sealed Plan.
///
/// Recomputes the plan's digest from its own bytes, checks it against the one
/// carried, then requires an ed25519 signature over it by one of the trusted
/// keys. Prints which key accepted, or why it was refused.
fn cmd_verify(s: &mut Work, arec: &[u8], argv: &[(usize, usize)], argc: usize) -> (usize, i32) {
    if argc < 3 {
        return (
            append(
                &mut s.out,
                0,
                b"error: verify needs <plan_hex> <trusted_pubkey_hex>...\n",
            ),
            1,
        );
    }
    let (a, b) = argv[1];
    let Some(mlen) = hex_decode(&arec[a..b], &mut s.ir) else {
        return (append(&mut s.out, 0, b"error: plan is not valid hex\n"), 1);
    };
    // Trusted keys, decoded into a bounded table.
    const MAX_TRUSTED: usize = 8;
    let mut trusted = [[0u8; 32]; MAX_TRUSTED];
    if argc - 2 > MAX_TRUSTED {
        return (append(&mut s.out, 0, b"error: too many trusted keys\n"), 1);
    }
    let n = argc - 2;
    for k in 0..n {
        let (c, d) = argv[2 + k];
        let mut kb = [0u8; 32];
        if d - c != 64 || hex_decode(&arec[c..d], &mut kb) != Some(32) {
            return (
                append(&mut s.out, 0, b"error: a trusted key is not 64 hex chars\n"),
                1,
            );
        }
        trusted[k] = kb;
    }
    match plan_verify(&s.ir[..mlen], &trusted[..n], &mut s.scratch) {
        Ok(k) => {
            let mut p = append(&mut s.out, 0, b"ok: signed by trusted key ");
            p = append_u32(&mut s.out, p, k as u32);
            p = append(&mut s.out, p, b"\n");
            (p, 0)
        }
        // Appends inside each arm, for the reason `cmd_activate` gives.
        Err(e) => {
            let o = &mut s.out;
            let p = match e {
                VerifyError::Malformed => append(o, 0, b"error: not a well-formed Plan\n"),
                VerifyError::NoDigest => append(o, 0, b"error: plan carries no content digest\n"),
                VerifyError::DigestMismatch => append(
                    o,
                    0,
                    b"error: digest mismatch (content altered since sealing)\n",
                ),
                VerifyError::SignatureInvalid => {
                    append(o, 0, b"error: no valid signature by a trusted signer\n")
                }
                VerifyError::TooLarge => append(o, 0, b"error: plan too large for the buffers\n"),
            };
            (p, 1)
        }
    }
}

/// `oci-init`: create the image layout (`oci-layout` + an empty `index.json`)
/// if it is not already there. Idempotent.
fn cmd_oci_init(s: &mut Work) -> (usize, i32) {
    // SAFETY: `s.syscalls` is the live table installed by module_new.
    // "Not yet" on the index read holds the command with nothing written: a
    // store that has not answered is never taken for one with no index.
    match unsafe { oci_init(&*s.syscalls, &mut s.hold, &mut s.scratch) } {
        Ok(()) => (append(&mut s.out, 0, b"ok\n"), 0),
        Err(OciError::WouldBlock) => (0, WAIT),
        Err(e) => (oci_err(&mut s.out, e), 1),
    }
}

/// `oci-push <hex> <tag>`: publish `hex` as a single plan layer under `tag`,
/// printing the bundle reference (the OCI manifest digest).
fn cmd_oci_push(s: &mut Work, hex: &[u8], tag: &[u8]) -> (usize, i32) {
    let Some(blen) = hex_decode(hex, &mut s.ir) else {
        return (append(&mut s.out, 0, b"error: not valid hex\n"), 1);
    };
    // Disjoint field borrows: the body is read out of `ir` while the manifest,
    // index and read buffers are written — none of them alias.
    let layers = [Layer {
        media_type: MEDIA_TYPE_PLAN,
        bytes: &s.ir[..blen],
        name: b"",
    }];
    // SAFETY: `s.syscalls` is the live table installed by module_new.
    let r = unsafe {
        oci_push(
            &*s.syscalls,
            &mut s.hold,
            &layers,
            tag,
            b"local-build",
            b"",
            PushBufs {
                manifest: &mut s.cont,
                index: &mut s.code,
                read: &mut s.scratch,
            },
        )
    };
    match r {
        Ok(d) => print_digest(&mut s.out, &d),
        // Held on the index read, before any write, or on a write the busy
        // store took nothing of: every write the push makes is idempotent, so
        // asking it again on the next step is safe.
        Err(OciError::WouldBlock) => (0, WAIT),
        Err(e) => (oci_err(&mut s.out, e), 1),
    }
}

/// `oci-resolve <tag>`: print the bundle digest a tag currently points at.
fn cmd_oci_resolve(s: &mut Work, tag: &[u8]) -> (usize, i32) {
    // SAFETY: `s.syscalls` is the live table installed by module_new.
    match unsafe { oci_resolve_tag(&*s.syscalls, &mut s.hold, tag, &mut s.scratch) } {
        Ok(d) => print_digest(&mut s.out, &d),
        Err(OciError::WouldBlock) => (0, WAIT),
        Err(e) => (oci_err(&mut s.out, e), 1),
    }
}

/// `oci-fetch <digest_hex>`: fetch a bundle by digest, printing one hex line per
/// layer. Every layer is content-address verified on the way out.
fn cmd_oci_fetch(s: &mut Work, hex: &[u8]) -> (usize, i32) {
    let mut d = [0u8; 32];
    if hex.len() != 64 || hex_decode(hex, &mut d) != Some(32) {
        return (append(&mut s.out, 0, b"error: need a 64-char digest\n"), 1);
    }
    // Kept in `Work` across a held read: the layers already printed stay
    // printed and are not fetched again.
    let mut p = s.fetch_p;
    // Set if any layer did not fit the output buffer. `append` clamps, so
    // without this a truncated line would read as a complete one.
    let mut overflowed = s.fetch_overflowed;
    let out = &mut s.out;
    // SAFETY: `s.syscalls` is the live table installed by module_new.
    let r = unsafe {
        oci_fetch(
            &*s.syscalls,
            &mut s.fetch,
            &d,
            &mut s.cont,
            &mut s.code,
            |_media, _name, bytes| {
                // Encode straight into `out`: a temp buffer would cap the layer
                // size at its own length and silently drop anything larger.
                if p + bytes.len() * 2 + 1 > out.len() {
                    overflowed = true;
                    return;
                }
                p = append_hex(out, p, bytes);
                p = append(out, p, b"\n");
            },
        )
    };
    match r {
        Err(OciError::WouldBlock) => {
            s.fetch_p = p;
            s.fetch_overflowed = overflowed;
            (0, WAIT)
        }
        Ok(_) if overflowed => (
            append(out, 0, b"error: a layer is larger than the output buffer\n"),
            1,
        ),
        Ok(_) => (p, 0),
        Err(e) => (oci_err(out, e), 1),
    }
}

/// `error: the store failed the read (answer -N)` — a refusal that is not
/// absence (`IO_FAILED`, `NO_SPACE`, `DENIED`, …). The caller finishes the line.
fn append_read_failed(out: &mut [u8], answer: i32) -> usize {
    let code = answer.unsigned_abs();
    let mut d = [0u8; 4];
    let dl = dec_u8(if code > 255 { 255 } else { code as u8 }, &mut d);
    let mut p = append(out, 0, b"error: the store failed the read (answer -");
    p = append(out, p, &d[..dl]);
    append(out, p, b")")
}

/// Append an OCI failure reason. Written as appends inside the match rather than
/// `match -> &'static [u8]`: a match yielding static references compiles to a
/// pointer table, and static pointer tables do not relocate in a PIC module.
fn oci_err(out: &mut [u8], e: OciError) -> usize {
    match e {
        OciError::Store => append(
            out,
            0,
            b"error: store write failed (is a storage.object provider wired?)\n",
        ),
        OciError::Pending => append(
            out,
            0,
            b"error: the store has not decided the write yet; repeating the command is safe\n",
        ),
        OciError::WouldBlock => append(out, 0, b"error: the store has not answered the read yet\n"),
        OciError::NotFound => append(out, 0, b"error: not found\n"),
        // Never "not found": the store could not say, and nothing was written.
        OciError::ReadFailed(answer) => {
            let p = append_read_failed(out, answer);
            append(out, p, b"; nothing was written\n")
        }
        OciError::TooLarge => append(out, 0, b"error: too large for the bounded buffers\n"),
        OciError::Malformed => append(out, 0, b"error: malformed index or manifest json\n"),
        OciError::DigestMismatch => append(
            out,
            0,
            b"error: content address mismatch (blob does not hash to its key)\n",
        ),
        OciError::TooMany => append(out, 0, b"error: too many layers or index entries\n"),
    }
}

/// `put <hex>`: store a blob under its own sha256 and print that digest.
///
/// Completes the self-hosting loop — a node that seals an artefact can also
/// KEEP it, content-addressed, without a Linux toolchain. The key layout is
/// `blobs/sha256/<hex>`, what an OCI image directory uses, so a store written
/// here is one a registry can serve.
fn cmd_put(s: &mut Work, hex: &[u8]) -> (usize, i32) {
    let Some(blen) = hex_decode(hex, &mut s.ir) else {
        return (append(&mut s.out, 0, b"error: not valid hex\n"), 1);
    };
    // SAFETY: `s.syscalls` is the live table installed by module_new.
    let r = unsafe { blob_put(&*s.syscalls, &s.ir[..blen]) };
    match r {
        Ok(d) => print_digest(&mut s.out, &d),
        // The store took nothing while it decides another write: ask again.
        Err(BlobError::Busy) => (0, WAIT),
        Err(e) => (oci_err(&mut s.out, OciError::from(e)), 1),
    }
}

/// `get <digest_hex>`: read the blob back, VERIFYING the content address, and
/// print it as hex. A digest mismatch is reported rather than returned — bytes
/// that no longer hash to their key are not the artefact anyone pinned.
fn cmd_get(s: &mut Work, hex: &[u8]) -> (usize, i32) {
    let mut digest = [0u8; 32];
    if hex_decode(hex, &mut digest) != Some(32) {
        return (
            append(&mut s.out, 0, b"error: digest must be 32 hex bytes\n"),
            1,
        );
    }
    // SAFETY: `s.syscalls` is the live table installed by module_new.
    let r = unsafe { blob_get(&*s.syscalls, &mut s.hold, &digest, &mut s.cont[..BIN_BUF]) };
    match r {
        // "Not yet" is not "not found": hold the command and ask again.
        Err(BlobError::WouldBlock) => (0, WAIT),
        Ok(n) => {
            let mut p = append_hex(&mut s.out, 0, &s.cont[..n]);
            p = append(&mut s.out, p, b"\n");
            (p, 0)
        }
        Err(BlobError::DigestMismatch) => (
            append(
                &mut s.out,
                0,
                b"error: stored bytes do not hash to their key (store corrupt)\n",
            ),
            1,
        ),
        Err(BlobError::NotFound) => (append(&mut s.out, 0, b"error: not found\n"), 1),
        Err(e) => (oci_err(&mut s.out, OciError::from(e)), 1),
    }
}

/// `check <ir_hex>`: decode, lower every stage (the exact load-time transcode a
/// pipeline .fmod performs), report per-stage cost — or the structured error.
fn cmd_check(s: &mut Work, ir_hex: &[u8]) -> (usize, i32) {
    let Some(ilen) = hex_decode(ir_hex, &mut s.ir) else {
        let p = append(&mut s.out, 0, b"error: ir_hex is not valid hex\n");
        return (p, 1);
    };
    // `ir` and `prog` are distinct fields, so the input is read in place.
    match lower_stages(&s.ir[..ilen], &mut s.prog) {
        Ok(plen) => {
            let n = stage_count(&s.prog[..plen]);
            let mut p = append(&mut s.out, 0, b"ok: ");
            p = append_u32(&mut s.out, p, n as u32);
            p = append(&mut s.out, p, b" stage(s), ");
            p = append_u32(&mut s.out, p, plen as u32);
            p = append(&mut s.out, p, b" bytecode byte(s)\n");
            for i in 0..n {
                if let Some(st) = stage_at(&s.prog[..plen], i) {
                    p = append(&mut s.out, p, b"  stage ");
                    p = append_u32(&mut s.out, p, i as u32);
                    p = append(&mut s.out, p, b": cost=");
                    p = append_u32(&mut s.out, p, st.max_cost as u32);
                    p = append(&mut s.out, p, b" len=");
                    p = append_u32(&mut s.out, p, st.code.len() as u32);
                    p = append(&mut s.out, p, b"\n");
                }
            }
            (p, 0)
        }
        Err(_) => {
            let p = append(
                &mut s.out,
                0,
                b"error: stage IR container failed to lower (a device would reject this param)\n",
            );
            (p, 1)
        }
    }
}

/// `eval <ir_hex> <record_hex>`: lower, execute over the record frame, print
/// the output frame as hex — byte-for-byte what the deployed engine emits.
fn cmd_eval(s: &mut Work, ir_hex: &[u8], rec_hex: &[u8]) -> (usize, i32) {
    let Some(ilen) = hex_decode(ir_hex, &mut s.ir) else {
        let p = append(&mut s.out, 0, b"error: ir_hex is not valid hex\n");
        return (p, 1);
    };
    if rec_hex.len() > 2 * REC_BUF {
        return (record_too_large(&mut s.out), 1);
    }
    let Some(rlen) = hex_decode(rec_hex, &mut s.record) else {
        let p = append(&mut s.out, 0, b"error: record_hex is not valid hex\n");
        return (p, 1);
    };
    let plen = match lower_stages(&s.ir[..ilen], &mut s.prog) {
        Ok(l) => l,
        Err(_) => {
            let p = append(
                &mut s.out,
                0,
                b"error: stage IR container failed to lower\n",
            );
            return (p, 1);
        }
    };
    let mut stages = [Stage {
        code: &[],
        max_cost: 0,
        on_failure: None,
        kind: STAGE_KIND_COMPUTE,
    }; MAX_INSTANCE_STAGES];
    let n = stage_count(&s.prog[..plen]);
    if n > MAX_INSTANCE_STAGES {
        return (append(&mut s.out, 0, b"error: too many stages\n"), 1);
    }
    let prog = &s.prog[..plen];
    for (i, slot) in stages.iter_mut().enumerate().take(n) {
        match stage_at(prog, i) {
            Some(st) => *slot = st,
            None => {
                let p = append(&mut s.out, 0, b"error: stage table is truncated\n");
                return (p, 1);
            }
        }
    }
    match run_stages(
        &stages[..n],
        &s.record[..rlen],
        &mut s.buf_a,
        &mut s.buf_b,
        &mut s.frame,
    ) {
        Ok(flen) => {
            // Straight into stdout (module state): a frame is at most
            // `REC_BUF`, and stdout holds twice that as hex.
            let mut p = append_hex(&mut s.out, 0, &s.frame[..flen]);
            p = append(&mut s.out, p, b"\n");
            (p, 0)
        }
        Err(e) => {
            // Name the structured error. On device a failed record only bumps
            // a counter, so this command is the diagnosis path — flattening
            // the error kind here would leave "records vanish" with no way to
            // tell a type error from an arena overflow from a missing
            // builtin.
            let mut p = append(&mut s.out, 0, b"error: execution failed: ");
            p = append_pipe_err(&mut s.out, p, e);
            p = append(&mut s.out, p, b"\n");
            (p, 1)
        }
    }
}

/// `decide <decision_hex> <record_hex>`: dry-run ONE record through a
/// first-hit decision container — the decision module's own path (decode the
/// frame, `run_decision_metered`, encode against the same arena). Prints which
/// arm fired (`rule <i>` or `default`) and the result frame, `drop` for an
/// empty result, or the branch a failed run stopped at and why — the same
/// account the decision module logs.
fn cmd_decide(s: &mut Work, dec_hex: &[u8], rec_hex: &[u8]) -> (usize, i32) {
    let Some(dlen) = hex_decode(dec_hex, &mut s.prog) else {
        return (
            append(&mut s.out, 0, b"error: decision_hex is not valid hex\n"),
            1,
        );
    };
    if rec_hex.len() > 2 * REC_BUF {
        return (record_too_large(&mut s.out), 1);
    }
    let Some(rlen) = hex_decode(rec_hex, &mut s.record) else {
        return (
            append(&mut s.out, 0, b"error: record_hex is not valid hex\n"),
            1,
        );
    };
    match scan_decision_container(&s.prog[..dlen]) {
        Ok(()) => {}
        // The instance's own load refusal, named as the instance names it.
        Err(tc::DecisionError::Eval(tc::EvalError::ScratchOverflow)) => {
            let mut p = append(
                &mut s.out,
                0,
                b"error: decision container failed to load: a branch builds more than STAGE_SCRATCH_CAP (",
            );
            p = append_u32(&mut s.out, p, STAGE_SCRATCH_CAP as u32);
            p = append(&mut s.out, p, b" B) of strings whatever the record holds\n");
            return (p, 1);
        }
        Err(_) => {
            return (
                append(&mut s.out, 0, b"error: decision container failed to load\n"),
                1,
            );
        }
    }
    let mut fields = [Field {
        number: 0,
        value: Value::Null,
    }; MAX_PIPE_FIELDS];
    let Ok(nf) = decode_frame(&s.record[..rlen], &mut fields) else {
        return (append(&mut s.out, 0, b"error: malformed record frame\n"), 1);
    };
    let params = [Message {
        fields: &fields[..nf],
    }];
    let mut builder = Builder::new();
    let mut sbuf = [0u8; STAGE_SCRATCH_CAP];
    let mut scratch = Scratch::new(&mut sbuf);
    let mut spent = 0u64;
    let fired = match run_decision_metered(
        &s.prog[..dlen],
        &params,
        &mut builder,
        &mut scratch,
        &mut spent,
    ) {
        Ok(b) => b,
        Err(u) => {
            let mut p = append(&mut s.out, 0, b"error: decision failed at ");
            p = append_branch(&mut s.out, p, u.at);
            p = append(&mut s.out, p, b": ");
            p = append_decision_err(&mut s.out, p, u.error);
            p = append(&mut s.out, p, b"\n");
            return (p, 1);
        }
    };
    let mut p = append_branch(&mut s.out, 0, fired);
    if builder.message().fields.is_empty() {
        p = append(&mut s.out, p, b" drop\n");
        return (p, 0);
    }
    // `s.frame` is the decision module's `REC_BUF`: a result refused here is one the
    // instance refuses too (`errors_encode`), and nothing smaller is.
    let flen = match encode_frame_scratch(&builder.message(), &scratch, &mut s.frame) {
        Ok(n) => n,
        Err(_) => {
            p = append(
                &mut s.out,
                p,
                b"\nerror: result frame larger than a decision instance's record (REC_BUF ",
            );
            p = append_u32(&mut s.out, p, REC_BUF as u32);
            p = append(&mut s.out, p, b" B)\n");
            return (p, 1);
        }
    };
    p = append(&mut s.out, p, b" ");
    p = append_hex(&mut s.out, p, &s.frame[..flen]);
    (append(&mut s.out, p, b"\n"), 0)
}

/// A record argument past the engines' `REC_BUF`: named as the bound it is,
/// not reported as bad hex.
fn record_too_large(out: &mut [u8]) -> usize {
    let mut p = append(
        out,
        0,
        b"error: record frame larger than the engine admits (REC_BUF ",
    );
    p = append_u32(out, p, REC_BUF as u32);
    append(out, p, b" B)\n")
}

fn dec_u8(v: u8, out: &mut [u8; 4]) -> usize {
    if v >= 100 {
        out[0] = b'0' + v / 100;
        out[1] = b'0' + (v / 10) % 10;
        out[2] = b'0' + v % 10;
        3
    } else if v >= 10 {
        out[0] = b'0' + v / 10;
        out[1] = b'0' + v % 10;
        2
    } else {
        out[0] = b'0' + v;
        1
    }
}

/// Name a decision failure. Each arm appends its own literal: a `match` that
/// RETURNS `&[u8]` literals can lower to a table of fat pointers in `.rodata`,
/// which this PIC build does not relocate — the applet would trap silently on
/// exactly the path that exists to explain a failure.
/// `rule <i>` or `default`.
fn append_branch(out: &mut [u8], at: usize, b: Branch) -> usize {
    match b {
        Branch::Rule(i) => {
            let p = append(out, at, b"rule ");
            let mut d = [0u8; 4];
            let dl = dec_u8(i, &mut d);
            append(out, p, &d[..dl])
        }
        Branch::Default => append(out, at, b"default"),
    }
}

fn append_decision_err(out: &mut [u8], at: usize, e: tc::DecisionError) -> usize {
    let mut p = at;
    tc::describe_decision_error(e, &mut |b| p = append(out, p, b));
    p
}

/// Append a `PipeError` (and its inner `EvalError`) as a stable diagnostic
/// name. Names, not Debug formatting: the device CLI has no `format!`. Each arm
/// appends its own literal — a `match` RETURNING literals can lower to a
/// `.rodata` table of fat pointers that this PIC build does not relocate.
fn append_pipe_err(out: &mut [u8], at: usize, e: tc::PipeError) -> usize {
    use tc::{EvalError, PipeError};
    match e {
        PipeError::NotConstructed => append(out, at, b"stage did not construct a message"),
        PipeError::RouteLoop => append(out, at, b"failure-routing loop"),
        PipeError::BadFrame => append(out, at, b"malformed record frame"),
        PipeError::Encode => append(out, at, b"output frame encoding failed"),
        PipeError::TooMany => append(
            out,
            at,
            b"map stage: more elements than its declared maximum",
        ),
        PipeError::GuardFailed => append(out, at, b"a guard did not hold"),
        PipeError::TooManyFields => append(
            out,
            at,
            b"record: more fields than this target's field table holds",
        ),
        PipeError::StageEval(ev) => match ev {
            EvalError::Truncated => append(out, at, b"stage eval: truncated program"),
            EvalError::BadOpcode(_) => append(out, at, b"stage eval: bad opcode"),
            EvalError::StackOverflow => append(out, at, b"stage eval: stack overflow"),
            EvalError::StackUnderflow => append(out, at, b"stage eval: stack underflow"),
            EvalError::BadParam(_) => append(out, at, b"stage eval: bad parameter index"),
            EvalError::NotAMessage => append(out, at, b"stage eval: selected into a non-message"),
            EvalError::CostExceeded => append(out, at, b"stage eval: cost ceiling exceeded"),
            EvalError::BadResultArity => append(out, at, b"stage eval: bad result arity"),
            EvalError::TypeError => append(out, at, b"stage eval: type error"),
            EvalError::BuildOverflow => append(out, at, b"stage eval: too many constructed fields"),
            EvalError::BadBuiltin(_) => append(out, at, b"stage eval: builtin not in this build"),
            EvalError::DivByZero => append(out, at, b"stage eval: division by zero"),
            EvalError::Overflow => append(out, at, b"stage eval: integer overflow"),
            EvalError::ScratchOverflow => append(
                out,
                at,
                b"stage eval: scratch arena overflow: the strings this stage builds pass STAGE_SCRATCH_CAP",
            ),
            EvalError::BadLocal(_) => append(out, at, b"stage eval: bad cel.bind local slot"),
        },
    }
}

/// `digest <hex>`: full sha256 of the decoded bytes. Release tables identify a
/// version by this digest's prefix; the OCI store addresses blobs by all of it.
fn cmd_digest(s: &mut Work, hex: &[u8]) -> (usize, i32) {
    let Some(blen) = hex_decode(hex, &mut s.ir) else {
        let p = append(&mut s.out, 0, b"error: not valid hex\n");
        return (p, 1);
    };
    let d = sha256(&s.ir[..blen]);
    print_digest(&mut s.out, &d)
}

fluxor_rt::module_facts! { state: State, stack: tc::CELC_MAX_DEPTH * 1024 + 16 * 1024 }

// The same figure as data, so `pack` records this engine's resident footprint
// in its manifest and a graph's state-arena demand is summable at compose time
// rather than discovered when the device fails to load it.

// Its stack depth. The build's call-graph walk measures every path except the
// compiler's recursive descent (`Celc::expr` -> ... -> `Celc::expr`), which it
// cannot bound, so the figure is derived by hand from the same walk over the
// aarch64 object (frame = the prologue's `sp` decrements, per function):
//
//   * deepest acyclic path: module_step > cmd_graph > lower_pipeline_with
//     = 25.3 KiB;
//   * recursive path: module_step > cmd_graph > compile_ir > celc_compile_ty
//     (12.6 KiB) + one descent level per nesting depth (0.97 KiB, the
//     expr..call_and_emit cycle) x `CELC_MAX_DEPTH` + the deepest callee
//     below the innermost level (1.6 KiB) = 29.7 KiB.
//
// Declared as 1 KiB per level plus 16 KiB, which covers both with margin.
// Every large work buffer lives in `Work`, so no command frame scales with an
// artefact or argv bound; re-derive this if one is added to a frame.

#[no_mangle]
#[link_section = ".text.module_new"]
#[allow(
    clippy::not_unsafe_ptr_arg_deref,
    reason = "the fluxor module ABI entry point: the runtime owns these pointers and \
              their validity is the ABI's contract, and the signature is fixed by that \
              contract rather than chosen here (`chronicle_cli::module_new`)"
)]
pub extern "C" fn module_new(
    in_chan: i32,
    out_chan: i32,
    _ctrl_chan: i32,
    _params: *const u8,
    _params_len: usize,
    state: *mut u8,
    state_size: usize,
    syscalls: *const c_void,
) -> i32 {
    unsafe {
        if syscalls.is_null() || state.is_null() {
            return -1;
        }
        if state_size < core::mem::size_of::<State>() {
            return -2;
        }
        let s = &mut *(state as *mut State);
        s.w.syscalls = syscalls as *const SyscallTable;
        s.args_chan = in_chan; // input port 0 ← cli_in.args_out
        s.out_chan = out_chan; // output port 0 → cli_out.bytes_in
        s.exit_chan = -1; // output port 1 → cli_out.exit_in (resolved lazily)
        s.done = 0;
        s.result_ready = 0;
        s.res_olen = 0;
        s.out_off = 0;
        s.res_code = 0;
        s.exit_done = 0;
        s.held = 0;
        s.held_alen = 0;
        // No drop glue in any of these, so assigning over the arena's
        // uninitialised bytes is a plain store.
        s.w.hold = ReadHold::new();
        s.w.ckload = CkptLoad::new();
        s.w.fetch = OciFetch::new();
        s.w.fetch_p = 0;
        s.w.fetch_overflowed = false;
        s.w.slot_v = None;
        0
    }
}

#[no_mangle]
#[link_section = ".text.module_step"]
pub extern "C" fn module_step(state: *mut u8) -> StepReturn {
    unsafe {
        if state.is_null() {
            return StepReturn::Done;
        }
        let s = &mut *(state as *mut State);
        if s.w.syscalls.is_null() {
            return StepReturn::Done;
        }
        let sys = &*s.w.syscalls;
        if s.done != 0 {
            return StepReturn::Done;
        }
        if s.exit_chan < 0 {
            s.exit_chan = dev_channel_port(sys, PORT_OUTPUT, 1);
        }

        if s.result_ready == 0 {
            // Read the argv record (one NUL-separated record from cli_in). cli_in
            // ends the stream once it is sent, and sends none for an empty argv
            // (no `--`): an ended stream with no record falls through to `help`,
            // and until then a write or the end steps the module. The end is
            // polled BEFORE the read, so a record written just ahead of it is
            // read rather than missed.
            // A held command already has its argv record: ask it again
            // rather than read a new one.
            let ended = s.args_chan < 0 || {
                let p = (sys.channel_poll)(s.args_chan, POLL_HUP);
                p > 0 && (p as u32 & POLL_HUP) != 0
            };
            let an = if s.held != 0 {
                s.held_alen as i32
            } else if s.args_chan >= 0 {
                (sys.channel_read)(s.args_chan, s.arec.as_mut_ptr(), s.arec.len())
            } else {
                0
            };
            if an == abi::kernel_abi::answer::RETRY && s.held == 0 && !ended {
                return StepReturn::Continue; // keep waiting for argv
            }
            let alen = if an > 0 { an as usize } else { 0 };

            let mut argv = [(0usize, 0usize); MAX_ARGV];
            let (olen, code): (usize, i32) = {
                // The commands borrow their arguments out of `arec` while they
                // write `Work`: two disjoint fields, so nothing is copied.
                let (arec, s) = (s.arec.get(..alen), &mut s.w);
                let argc = match arec {
                    Some(r) => split_argv(r, &mut argv),
                    None => 0,
                };
                let arec = arec.unwrap_or(&[]);
                if an > 0 && an as usize > ARGV_BUF {
                    (
                        append(
                            &mut s.out,
                            0,
                            b"error: argv record larger than the buffer\n",
                        ),
                        1,
                    )
                } else if argc > MAX_ARGV {
                    // Counted past the buffer by `split_argv`, so this is the real
                    // argument count: refuse rather than run a truncated command.
                    (append(&mut s.out, 0, b"error: too many arguments\n"), 1)
                } else if argc == 0 {
                    // No argv record arrived. `cli_in` sends none for an empty
                    // argv, and gives up on one too large for the channel — the two
                    // look alike here, so neither may pass for success.
                    let p = append(
                        &mut s.out,
                        0,
                        b"error: no arguments received (none given, or the argv record was \
                      too large to deliver)\n",
                    );
                    let h = cmd_help(&mut s.out[p..]);
                    (p + h, 2)
                } else {
                    let (s0, e0) = argv[0];
                    let sub = &arec[s0..e0];
                    if sub == b"compile" {
                        if argc >= 4 {
                            let (a, b) = argv[1];
                            let (c, d) = argv[2];
                            let (e, f) = argv[3];
                            cmd_compile(s, &arec[a..b], &arec[c..d], &arec[e..f])
                        } else {
                            (
                                append(
                                    &mut s.out,
                                    0,
                                    b"error: compile needs <schema> <params> <source>\n",
                                ),
                                1,
                            )
                        }
                    } else if sub == b"stages" {
                        cmd_stages(s, arec, &argv, argc)
                    } else if sub == b"seal" {
                        if argc >= 9 {
                            let a = |k: usize| {
                                let (x, y) = argv[k];
                                (x, y)
                            };
                            let (s1, e1) = a(1);
                            let (s2, e2) = a(2);
                            let (s3, e3) = a(3);
                            let (s4, e4) = a(4);
                            let (s5, e5) = a(5);
                            let (s6, e6) = a(6);
                            let (s7, e7) = a(7);
                            let (s8, e8) = a(8);
                            cmd_seal(
                                s,
                                &arec[s1..e1],
                                &arec[s2..e2],
                                &arec[s3..e3],
                                &arec[s4..e4],
                                &arec[s5..e5],
                                &arec[s6..e6],
                                &arec[s7..e7],
                                &arec[s8..e8],
                            )
                        } else {
                            (
                        append(
                            &mut s.out,
                            0,
                            b"error: seal needs <schema> <params> <src> <pkg> <sym> <param> <param_msg> <result_ty>\n",
                        ),
                        1,
                    )
                        }
                    } else if sub == b"put" {
                        if argc >= 2 {
                            let (a, b) = argv[1];
                            cmd_put(s, &arec[a..b])
                        } else {
                            (append(&mut s.out, 0, b"error: put needs <hex>\n"), 1)
                        }
                    } else if sub == b"get" {
                        if argc >= 2 {
                            let (a, b) = argv[1];
                            cmd_get(s, &arec[a..b])
                        } else {
                            (append(&mut s.out, 0, b"error: get needs <digest_hex>\n"), 1)
                        }
                    } else if sub == b"seal-tf" {
                        if argc >= 8 {
                            let g = |k: usize| argv[k];
                            let (a1, b1) = g(1);
                            let (a2, b2) = g(2);
                            let (a3, b3) = g(3);
                            let (a4, b4) = g(4);
                            let (a5, b5) = g(5);
                            let (a6, b6) = g(6);
                            let (a7, b7) = g(7);
                            cmd_seal_tf(
                                s,
                                &arec[a1..b1],
                                &arec[a2..b2],
                                &arec[a3..b3],
                                &arec[a4..b4],
                                &arec[a5..b5],
                                &arec[a6..b6],
                                &arec[a7..b7],
                            )
                        } else {
                            (
                        append(
                            &mut s.out,
                            0,
                            b"error: seal-tf needs <schema> <params> <src> <pkg> <sym> <in_ty> <out_ty>\n",
                        ),
                        1,
                    )
                        }
                    } else if sub == b"seal-plan" {
                        cmd_seal_plan(s, arec, &argv, argc)
                    } else if sub == b"decision" {
                        cmd_decision(s, arec, &argv, argc)
                    } else if sub == b"agg" {
                        cmd_agg(s, arec, &argv, argc)
                    } else if sub == b"check" {
                        if argc >= 2 {
                            let (a, b) = argv[1];
                            cmd_check(s, &arec[a..b])
                        } else {
                            (append(&mut s.out, 0, b"error: check needs <ir_hex>\n"), 1)
                        }
                    } else if sub == b"eval" {
                        if argc >= 3 {
                            let (a, b) = argv[1];
                            let (c, d) = argv[2];
                            cmd_eval(s, &arec[a..b], &arec[c..d])
                        } else {
                            (
                                append(&mut s.out, 0, b"error: eval needs <ir_hex> <record_hex>\n"),
                                1,
                            )
                        }
                    } else if sub == b"decide" {
                        if argc >= 3 {
                            let (a, b) = argv[1];
                            let (c, d) = argv[2];
                            cmd_decide(s, &arec[a..b], &arec[c..d])
                        } else {
                            (
                                append(
                                    &mut s.out,
                                    0,
                                    b"error: decide needs <decision_hex> <record_hex>\n",
                                ),
                                1,
                            )
                        }
                    } else if sub == b"digest" {
                        if argc >= 2 {
                            let (a, b) = argv[1];
                            cmd_digest(s, &arec[a..b])
                        } else {
                            (append(&mut s.out, 0, b"error: digest needs <hex>\n"), 1)
                        }
                    } else if sub == b"author" {
                        if argc >= 2 {
                            let (a, b) = argv[1];
                            cmd_author(s, &arec[a..b])
                        } else {
                            (
                                append(&mut s.out, 0, b"error: author needs <plan_hex>\n"),
                                1,
                            )
                        }
                    } else if sub == b"schema" {
                        if argc >= 2 {
                            let (a, b) = argv[1];
                            cmd_schema(s, &arec[a..b])
                        } else {
                            (
                                append(&mut s.out, 0, b"error: schema needs <plan_hex>\n"),
                                1,
                            )
                        }
                    } else if sub == b"compat" {
                        if argc >= 3 {
                            let (a, b) = argv[1];
                            let (c, d) = argv[2];
                            cmd_compat(s, &arec[a..b], &arec[c..d])
                        } else {
                            (
                                append(
                                    &mut s.out,
                                    0,
                                    b"error: compat needs <old_plan_hex> <new_plan_hex>\n",
                                ),
                                1,
                            )
                        }
                    } else if sub == b"slot-verify" {
                        if argc >= 2 {
                            let (a, b) = argv[1];
                            let abi = if argc >= 3 {
                                let (c, d) = argv[2];
                                &arec[c..d]
                            } else {
                                b"".as_slice()
                            };
                            cmd_slot_verify(s, &arec[a..b], abi)
                        } else {
                            (
                            append(
                                &mut s.out,
                                0,
                                b"error: slot-verify needs <image_digest_hex> [abi_surface_hex]\n",
                            ),
                            1,
                        )
                        }
                    } else if sub == b"release" {
                        cmd_release(s, arec, &argv, argc)
                    } else if sub == b"release-ctl" {
                        cmd_release_ctl(s, arec, &argv, argc)
                    } else if sub == b"compile-source" {
                        if argc >= 5 {
                            let (a, b) = argv[1];
                            let (c, d) = argv[2];
                            let (e, f) = argv[3];
                            let (g, h) = argv[4];
                            cmd_compile_source(
                                s,
                                &arec[a..b],
                                &arec[c..d],
                                &arec[e..f],
                                &arec[g..h],
                            )
                        } else {
                            (
                            append(
                                &mut s.out,
                                0,
                                b"error: compile-source needs <schema> <param> <type> <source>\n",
                            ),
                            1,
                        )
                        }
                    } else if sub == b"compile-stages" {
                        cmd_compile_stages(s, arec, &argv, argc)
                    } else if sub == b"graph" {
                        // `--stdio` may stand anywhere after the command; the
                        // rest are positional: plan, pipeline, target, and the
                        // deployment's bindings, which a document with no
                        // `effect` does not need.
                        let mut stdio = false;
                        let mut pos = [(0usize, 0usize); 4];
                        let mut np = 0;
                        for &(a, b) in argv.iter().take(argc).skip(1) {
                            if &arec[a..b] == b"--stdio" {
                                stdio = true;
                            } else if np < pos.len() {
                                pos[np] = (a, b);
                                np += 1;
                            }
                        }
                        if np >= 3 {
                            let (a, b) = pos[0];
                            let (c, d) = pos[1];
                            let (e, f) = pos[2];
                            let bindings = if np >= 4 {
                                let (g, h) = pos[3];
                                &arec[g..h]
                            } else {
                                b"".as_slice()
                            };
                            cmd_graph(s, &arec[a..b], &arec[c..d], &arec[e..f], bindings, stdio)
                        } else {
                            (
                                append(
                                    &mut s.out,
                                    0,
                                    b"error: graph needs <plan_hex> <pipeline> <target> [bindings] [--stdio]\n",
                                ),
                                1,
                            )
                        }
                    } else if sub == b"parse" {
                        if argc >= 2 {
                            let (a, b) = argv[1];
                            cmd_parse(s, &arec[a..b])
                        } else {
                            (append(&mut s.out, 0, b"error: parse needs <plan_hex>\n"), 1)
                        }
                    } else if sub == b"ckpt-save" {
                        if argc >= 2 {
                            let (a, b) = argv[1];
                            cmd_ckpt_save(s, &arec[a..b])
                        } else {
                            (append(&mut s.out, 0, b"error: ckpt-save needs <hex>\n"), 1)
                        }
                    } else if sub == b"ckpt-load" {
                        cmd_ckpt_load(s)
                    } else if sub == b"activate" {
                        cmd_activate(s, arec, &argv, argc)
                    } else if sub == b"verify" {
                        cmd_verify(s, arec, &argv, argc)
                    } else if sub == b"oci-init" {
                        cmd_oci_init(s)
                    } else if sub == b"oci-push" {
                        if argc >= 3 {
                            let (a, b) = argv[1];
                            let (c, d) = argv[2];
                            cmd_oci_push(s, &arec[a..b], &arec[c..d])
                        } else {
                            (
                                append(&mut s.out, 0, b"error: oci-push needs <hex> <tag>\n"),
                                1,
                            )
                        }
                    } else if sub == b"oci-resolve" {
                        if argc >= 2 {
                            let (a, b) = argv[1];
                            cmd_oci_resolve(s, &arec[a..b])
                        } else {
                            (
                                append(&mut s.out, 0, b"error: oci-resolve needs <tag>\n"),
                                1,
                            )
                        }
                    } else if sub == b"oci-fetch" {
                        if argc >= 2 {
                            let (a, b) = argv[1];
                            cmd_oci_fetch(s, &arec[a..b])
                        } else {
                            (
                                append(&mut s.out, 0, b"error: oci-fetch needs <digest_hex>\n"),
                                1,
                            )
                        }
                    } else if sub == b"help" {
                        (cmd_help(&mut s.out), 0)
                    } else {
                        let mut p = append(&mut s.out, 0, b"error: unknown command '");
                        p = append(&mut s.out, p, sub);
                        p = append(&mut s.out, p, b"' (try `help`)\n");
                        (p, 1)
                    }
                }
            };

            if code == WAIT {
                // A store read answered "not yet", or a write found the
                // store busy and was taken nothing of. The command decided
                // nothing and wrote nothing after that call; it is asked
                // again when the store steps it (its answer made this module
                // the store's waiter) — never within this one, since a store
                // frees room only between steps.
                s.held = 1;
                s.held_alen = alen as u32;
                return StepReturn::Continue;
            }
            s.held = 0;
            s.res_olen = olen as u16;
            s.res_code = code;
            s.out_off = 0;
            s.exit_done = 0;
            s.result_ready = 1;
        }

        // Deliver the produced output and exit status, retrying across steps on a
        // full ring — the command already ran, so nothing re-executes. The result is
        // complete only when BOTH stdout and exit are accepted; a terminal
        // channel fault gives up rather than spinning.
        if s.out_chan >= 0 && s.out_off < s.res_olen {
            let remaining = (s.res_olen - s.out_off) as usize;
            let w = (sys.channel_write)(
                s.out_chan,
                s.w.out.as_ptr().add(s.out_off as usize),
                remaining,
            );
            // A full ring answers RETRY (writes are all-or-nothing):
            // retry next step. Any other negative is a broken channel.
            if w > 0 {
                s.out_off += w as u16;
            } else if w == 0 || w == abi::kernel_abi::answer::RETRY {
                return StepReturn::Continue;
            } else {
                s.done = 1;
                return StepReturn::Done;
            }
            if s.out_off < s.res_olen {
                // A short write: the rest goes in the next pass.
                dev_wake_self(sys);
                return StepReturn::Continue;
            }
        }
        if s.exit_chan >= 0 && s.exit_done == 0 {
            let c = s.res_code.to_le_bytes();
            let w = (sys.channel_write)(s.exit_chan, c.as_ptr(), c.len());
            if w == c.len() as i32 {
                s.exit_done = 1;
            } else if w == 0 || w == abi::kernel_abi::answer::RETRY {
                return StepReturn::Continue;
            } else {
                s.done = 1;
                return StepReturn::Done;
            }
        }
        s.done = 1;
        StepReturn::Done
    }
}

fluxor_rt::wasm_entry!();
