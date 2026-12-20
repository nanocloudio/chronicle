// Bounded, no_std, no-alloc PIPELINE threading core. Like `core.rs` it carries
// NO inner attributes and NO test module, so it is `include!`d verbatim by both
// this crate (`lib.rs`) and the on-device Fluxor module
// (`modules/app/pipeline/mod.rs`) — one source of truth for staged execution,
// host and device.
//
// A Pipeline runs an ordered list of `Stage`s. Each stage is one artefact's
// bytecode (a Transformation-shaped construction) run on the bounded evaluator;
// its constructed output message is serialized to a typed record frame and fed
// as the input of the next stage — exactly the serialize-at-the-boundary
// semantics a real multi-module pipeline has (messages cross channels as bytes).
// Threading through frames also sidesteps borrow lifetimes: each stage's input
// borrows only its own decode buffer, never a previous stage's `Builder`.
//
// Typed record frame (self-describing, so integer fields survive a round trip):
//   [count:u8] then count × [number:u8][type:u8][len:u16 LE][payload]
//   type 0 = byte string (payload = raw bytes)
//   type 1 = i64        (payload = 8 bytes little-endian)
//   type 2 = message    (payload = the nested message's own frame)

/// Maximum fields a pipeline record frame may carry: the builder's bound, so
/// any record a stage can construct, the next stage can decode. A frame
/// claiming more is refused with [`PipeError::TooManyFields`].
pub const MAX_PIPE_FIELDS: usize = MAX_BUILD_FIELDS;

/// The largest compiled artefact container an engine will hold, per target class.
///
/// These live here, in the core every engine and the authoring CLI `include!`s,
/// because they are the numbers both halves must agree on and neither owns. An
/// engine that sized its own param buffer independently would be guessing at what
/// the authoring path can produce, and a guess in the generous direction buys a
/// buffer no artefact can fill — unreachable by construction, since the container
/// is assembled in `author_core::BIN_BUF` and cannot leave it larger than that.
///
/// TIERED, because one number cannot serve both ends of a 4000× range in arena.
/// On a target with arena to spare the bound IS `author_core::BIN_BUF`: the
/// engine loads anything the authoring path can assemble, which is the strongest
/// form of the agreement and the one that needs no estimate to be right. On an
/// tiny-class target the arena decides instead, and the honest consequence is
/// that a rich table is not deployable there — a fact about that target, not a
/// budget every other target should be held to.
///
/// Arms that carry a full result cost about 272 bytes each (a 29-arm lifecycle
/// table measures 7894 bytes), so `TINY` holds fewer than 23 of them.
/// `author_core::BIN_BUF` asserts it is at least `HOST`, so the two
/// cannot cross.
pub const MAX_CONTAINER_BIN_FULL: usize = 16384;

/// The same bound on a tiny-class target (a 64 KiB arena or less).
pub const MAX_CONTAINER_BIN: usize = 6144;

// ── Target classes ──────────────────────────────────────────────────────────
//
// A module sizes its buffers by the class of the target it is compiled for
// (`abi::config::TARGET_CLASS`). The toolchain builds a graph for any target
// from one host, so it needs the same numbers BY TARGET: what each class
// holds is defined once here, and both the modules (by their own class) and
// `chronicle graph` (by the target it lowers for) read it.

/// The coarse memory classes, numbered as fluxor's `abi::config::target_class`
/// numbers them; each mounting module asserts the two agree.
pub const CLASS_TINY: u8 = 0;
pub const CLASS_SMALL: u8 = 1;
pub const CLASS_HOST: u8 = 2;

/// What a compile for a target checks its programs against: the target's
/// memory class, and whether its pointers are 64 bits wide, which the bounds
/// held on a step's stack key on.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct TargetFacts {
    pub class: u8,
    pub wide: bool,
}

impl TargetFacts {
    pub const fn new(class: u8, wide: bool) -> TargetFacts {
        TargetFacts { class, wide }
    }
}

/// The largest target, which `author` holds every program to.
pub const TARGET_LARGEST: TargetFacts = TargetFacts::new(CLASS_HOST, true);

/// Fluxor's facts for the target named `target`, as its SDK sets them for a
/// module built there (`abi::config::TARGET_CLASS`, and the pointer width of
/// the target's module ABI). Fluxor does not yet report them to a compile, so
/// they are restated here, once; an empty name is the largest target.
pub fn target_facts(target: &[u8]) -> TargetFacts {
    match target {
        b"rp2040" => TargetFacts::new(CLASS_TINY, false),
        b"rp2350" => TargetFacts::new(CLASS_SMALL, false),
        b"wasm" => TargetFacts::new(CLASS_HOST, false),
        _ => TARGET_LARGEST,
    }
}

/// `tiny`, `small` or `host`, by `class`.
pub const fn by_class(class: u8, tiny: usize, small: usize, host: usize) -> usize {
    if class == CLASS_TINY {
        tiny
    } else if class == CLASS_SMALL {
        small
    } else {
        host
    }
}

/// Aggregation lanes (keys held at once) an instance holds.
pub const fn agg_lanes_for(class: u8) -> usize {
    by_class(class, 4, 16, 128)
}
/// Window panes one lane holds.
pub const fn agg_panes_for(class: u8) -> usize {
    by_class(class, 4, 8, 8)
}
/// Operators one aggregation holds.
pub const fn agg_ops_for(class: u8) -> usize {
    by_class(class, 4, 8, 8)
}
/// Values one collection operator's cell holds.
pub const fn agg_coll_for(class: u8) -> usize {
    by_class(class, 4, 16, 16)
}
/// The aggregation definition an instance loads, as its `ir` param and as the
/// bytecode it lowers to.
pub const fn agg_cont_buf_for(class: u8) -> usize {
    by_class(class, 1024, 2048, 4096)
}
/// The container a decision instance loads.
pub const fn decision_cont_buf_for(class: u8) -> usize {
    by_class(
        class,
        MAX_CONTAINER_BIN,
        MAX_CONTAINER_BIN_FULL,
        MAX_CONTAINER_BIN_FULL,
    )
}
/// A pipeline instance's `ir` param, on every class.
pub const PIPE_PROG_BUF: usize = 2048;

/// Window panes one key of an aggregation needs at once: the windows still
/// open under the lateness allowance, `(size + lateness) / step`, and the
/// closed ones kept for corrections, `horizon / step`, rounded up together.
/// Every window a lane holds starts within that span, so a lane with this
/// many panes never runs out. `step` is the window size for a tumbling window.
pub fn agg_panes_needed(size: i64, step: i64, lateness: i64, horizon: i64) -> i64 {
    let span = size.saturating_add(lateness).saturating_add(horizon);
    match (span.checked_div(step), span.checked_rem(step)) {
        (Some(q), Some(r)) => q.saturating_add((r != 0) as i64),
        _ => i64::MAX,
    }
}

/// Words of state `panes` panes lend a rolling window, which keeps its key's
/// latest events in them: two an accumulator, and one a collection value.
pub const fn agg_rolling_words(panes: usize, ops: usize, coll: usize) -> usize {
    panes * (2 * ops + coll)
}
/// Words one kept event takes: its time, which operators fold it, and a value
/// for each operator that selects one (every kind but count).
pub const fn agg_rolling_entry_words(value_ops: usize) -> usize {
    2 + value_ops
}
/// The most events a rolling window keeps a key on `class`.
pub const fn agg_rolling_events_for(class: u8, value_ops: usize) -> usize {
    let words = agg_rolling_words(
        agg_panes_for(class),
        agg_ops_for(class),
        agg_coll_for(class),
    );
    match words.checked_div(agg_rolling_entry_words(value_ops)) {
        Some(n) => n,
        None => 0,
    }
}

/// The largest answer an aggregation instance delivers, as a record frame.
pub const fn agg_frame_max_for(class: u8) -> usize {
    by_class(class, 128, 128, 256)
}
/// Maximum length of a byte-string partition key.
pub const AGG_KEY_CAP: usize = 48;
/// Bytes of strings an aggregation's key, event time, or an operator's selector
/// or filter may build for one event.
pub const AGG_EVENT_SCRATCH: usize = 128;
/// The strings an aggregation's `emit` may build on target `t`: what its
/// engine declares as `EMIT_SCRATCH` there.
pub const fn agg_emit_scratch_for(t: TargetFacts) -> usize {
    if t.wide {
        2 * agg_frame_max_for(t.class)
    } else {
        agg_frame_max_for(t.class)
    }
}
/// Buckets of an aggregation's refusal record.
pub const AGG_REFUSED_BUCKETS: usize = 8;
/// The largest checkpoint an instance takes or resumes from. One record, and
/// one `state` param, which carries at most 65,535 bytes.
pub const fn agg_ckpt_max_for(class: u8) -> usize {
    by_class(class, 4096, 40960, 61440)
}
/// A checkpoint's fixed part: version, operator and pane capacity, definition,
/// latest event time, seven counters, the refusal record, the lane count, the
/// processing clock and the checksum.
pub const AGG_CKPT_GLOBAL_BYTES: usize = 3 + 8 + 8 + 7 * 4 + 8 * AGG_REFUSED_BUCKETS + 1 + 8 + 8;
/// One lane's, without its panes: slot, key kind, key, refusal mark and pane
/// count.
pub const AGG_CKPT_LANE_BYTES: usize = 1 + 1 + 2 + AGG_KEY_CAP + 8 + 1;
/// One pane's, with `accs` accumulators and `values` collection values in use:
/// its slot, whether it is final, its start, the accumulator count, the events
/// since it last emitted, and the value count.
pub const fn agg_ckpt_pane_bytes(accs: usize, values: usize) -> usize {
    1 + 1 + 8 + 1 + 4 + 1 + 16 * accs + 8 * values
}

/// The most bytes one lane of a tumbling or sliding window checkpoints: every
/// pane it can need, each with every operator and, when one of them is a
/// collection, a full cell of `coll` values.
pub const fn agg_ckpt_window_lane(panes: usize, ops: usize, coll: usize) -> usize {
    AGG_CKPT_LANE_BYTES + panes * agg_ckpt_pane_bytes(ops, coll)
}

/// The most bytes one rolling lane checkpoints: `words` of kept events over
/// panes of `ops` accumulators and `coll` values.
pub const fn agg_ckpt_rolling_lane(words: usize, ops: usize, coll: usize) -> usize {
    let per = agg_rolling_words(1, ops, coll);
    let (full, rest) = match (words.checked_div(per), words.checked_rem(per)) {
        (Some(q), Some(r)) => (q, r),
        _ => (0, 0),
    };
    let last = if rest == 0 {
        0
    } else if rest <= 2 * ops {
        agg_ckpt_pane_bytes(rest.div_ceil(2), 0)
    } else {
        agg_ckpt_pane_bytes(ops, rest - 2 * ops)
    };
    AGG_CKPT_LANE_BYTES + full * agg_ckpt_pane_bytes(ops, coll) + last
}

/// The most bytes `lanes` lanes of `lane` bytes checkpoint.
pub const fn agg_ckpt_bytes(lanes: usize, lane: usize) -> usize {
    AGG_CKPT_GLOBAL_BYTES.saturating_add(lanes.saturating_mul(lane))
}

const TY_BYTES: u8 = 0;
const TY_I64: u8 = 1;
/// A nested message: its payload is the message's own frame.
const TY_MSG: u8 = 2;

/// One pipeline stage: an artefact's bytecode and its static cost ceiling.
#[derive(Debug, Clone, Copy)]
pub struct Stage<'a> {
    pub code: &'a [u8],
    pub max_cost: u64,
    /// Failure routing: the stage index to continue from when this stage FAILS,
    /// or `None` to abort the pipeline.
    ///
    /// This is the one piece of the stage policy that is meaningful in a
    /// pure-compute executor. Retries and compensation are not: a deterministic
    /// stage re-run on the same input fails identically, and there is no effect
    /// to undo. On device an effect is a separate connector `.fmod` wired into
    /// the graph, so retry and compensation are graph-level concerns — see the
    /// note on `run_stages`.
    pub on_failure: Option<u8>,
    /// Which executor runs this stage's `code`.
    ///
    /// NOT carried in the stage container: the wire format is
    /// `[count][route][cost][len][code]`, so a recorded graph and an emitted
    /// `ir` hex mean the same thing whatever kinds accompany them. A
    /// caller that runs mixed kinds supplies them alongside the container
    /// (see the pipeline module's `stage_kinds` param); `stage_at` reports
    /// `STAGE_KIND_COMPUTE`, so a container read on its own is all compute.
    pub kind: u8,
}

/// The stage's `code` is transformation bytecode for the expression VM.
pub const STAGE_KIND_COMPUTE: u8 = 0;
/// The stage's `code` is a DECISION container — first-hit routing over the
/// record. Structurally the same step as a compute stage (decode the frame,
/// evaluate, encode the result), so it threads through the same executor
/// rather than occupying an instance of its own.
pub const STAGE_KIND_DECISION: u8 = 1;
/// The stage's `code` is a MAP container: a predicate applied to every
/// element of a repeated field, bounded by a declared maximum, the verdicts
/// counted into the record. The iteration is the driver's and declarative;
/// the per-element logic is ordinary expression bytecode (docs/architecture/bytecode.md,
/// "constrained artefact kinds").
pub const STAGE_KIND_MAP: u8 = 2;
/// The stage's `code` is a GUARD: a bool program over the record. True passes
/// the record on unchanged; false or unknown fails the stage
/// ([`PipeError::GuardFailed`]), which takes its failure route. A
/// transformation's `requires` and `ensures` lower to guards either side of
/// its compute stage.
pub const STAGE_KIND_GUARD: u8 = 3;

/// Whether this build runs stages of `kind`. A stage whose kind is not
/// declared is compute; a declared kind outside these is refused at load
/// (`lower_stages_kinded`, the pipeline module's scan), never run as compute.
pub fn stage_kind_known(kind: u8) -> bool {
    kind == STAGE_KIND_COMPUTE
        || kind == STAGE_KIND_DECISION
        || kind == STAGE_KIND_MAP
        || kind == STAGE_KIND_GUARD
}

/// Stages one pipeline instance runs: the stage table it builds per record holds
/// this many. The graph lowering refuses a run of compute and map stages
/// longer than this, and `author` refuses the pipeline that would need one,
/// so no instance is handed more stages than it runs.
pub const MAX_INSTANCE_STAGES: usize = 8;

/// A map container's fixed header: `[over][max][out_true][out_false][out_unknown]`,
/// then the predicate program `[cost:u32 LE][len:u16 LE][code]`.
///
/// * `over` — the repeated field whose elements (each a nested message) are
///   mapped; more than `max` of them refuses the stage (`TooMany`). A
///   container whose `max` and three counts cannot fit this target's field
///   table is refused at load.
/// * the predicate runs with params `[element, record]` and answers true,
///   false or unknown. Whatever an element is judged against travels in the
///   element itself — a producer that pairs, pairs before the stage.
/// * the counts land at `out_true`/`out_false`/`out_unknown` (replacing any
///   the record carried); "every element holds" is `false == 0 && unknown == 0`.
pub const MAP_HEADER: usize = 5;

/// How one stage is evaluated.
///
/// A trait rather than a `match` inside this core, because the decision
/// executor lives in `decision_core` and this file is mounted by modules that
/// have no reason to carry it (`aggregation`, `expression`, `chronicle_cli`).
/// Generic dispatch monomorphises, so a PIC build gets a direct call and no
/// pointer table — which a static dispatch table could not survive.
pub trait StageEval {
    fn eval(
        &self,
        stage: &Stage,
        src: &[u8],
        dst: &mut [u8],
        spent: &mut u64,
    ) -> Result<usize, PipeError>;
}

/// The default: every stage is transformation bytecode.
pub struct ComputeOnly;

impl StageEval for ComputeOnly {
    fn eval(
        &self,
        stage: &Stage,
        src: &[u8],
        dst: &mut [u8],
        spent: &mut u64,
    ) -> Result<usize, PipeError> {
        if stage.kind == STAGE_KIND_MAP {
            return run_map_stage(stage.code, src, dst, spent);
        }
        if stage.kind == STAGE_KIND_GUARD {
            return run_guard_stage(stage, src, dst, spent);
        }
        run_stage_metered(stage, src, dst, spent)
    }
}

/// The route byte meaning "no failure route" — abort instead of routing.
pub const ROUTE_NONE: u8 = 0xff;

/// Deterministic pipeline failures. Never panics on malformed input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PipeError {
    /// A stage's bytecode failed to evaluate.
    StageEval(EvalError),
    /// A stage did not construct a message (its program must end in FINISH_MSG).
    NotConstructed,
    /// Failure routing did not terminate within the step budget — a route cycle.
    RouteLoop,
    /// A record frame was truncated or malformed.
    BadFrame,
    /// The output buffer was too small, or a field type is not serializable.
    Encode,
    /// A map stage met more elements than its declared maximum — refused
    /// whole, never evaluated in part. Routable: the bound is declared by the
    /// author, so exceeding it is a condition a failure route can answer.
    TooMany,
    /// A frame claims more fields than this target's field table holds
    /// (`MAX_PIPE_FIELDS`). Well formed, but not representable here.
    TooManyFields,
    /// A guard stage's condition was false or unknown. Routable: the
    /// condition is the author's, so a failure route can answer it.
    GuardFailed,
}

impl PipeError {
    /// Whether the record was refused for exceeding a bound — more fields
    /// than the table holds, read or built, or more elements than a map stage
    /// declares — as opposed to failing to evaluate or being malformed.
    /// Engines count these apart.
    pub fn over_bound(self) -> bool {
        matches!(
            self,
            PipeError::TooMany
                | PipeError::TooManyFields
                | PipeError::StageEval(EvalError::BuildOverflow)
        )
    }
}

/// Decode a typed record frame into borrowed fields. Returns the field count.
/// Shared with the aggregation core (`agg_core.rs`).
pub fn decode_frame<'a>(
    data: &'a [u8],
    fields: &mut [Field<'a>; MAX_PIPE_FIELDS],
) -> Result<usize, PipeError> {
    if data.is_empty() {
        return Ok(0);
    }
    let count = data[0] as usize;
    if count > MAX_PIPE_FIELDS {
        return Err(PipeError::TooManyFields);
    }
    let mut off = 1usize;
    let mut fi = 0usize;
    while fi < count {
        if off + 4 > data.len() {
            return Err(PipeError::BadFrame);
        }
        let number = data[off] as u32;
        let ty = data[off + 1];
        let len = u16::from_le_bytes([data[off + 2], data[off + 3]]) as usize;
        off += 4;
        if off + len > data.len() {
            return Err(PipeError::BadFrame);
        }
        let payload = &data[off..off + len];
        let value = match ty {
            TY_BYTES => Value::Bytes(payload),
            TY_MSG => Value::Frame(payload),
            TY_I64 => {
                if len != 8 {
                    return Err(PipeError::BadFrame);
                }
                Value::Int(i64::from_le_bytes([
                    payload[0], payload[1], payload[2], payload[3], payload[4], payload[5],
                    payload[6], payload[7],
                ]))
            }
            _ => return Err(PipeError::BadFrame),
        };
        fields[fi] = Field { number, value };
        off += len;
        fi += 1;
    }
    Ok(fi)
}

/// A serialized stage table for param-driven pipelines: `[nstages:u8]` then, per
/// stage, `[route:u8][max_cost:u32 LE][code_len:u16 LE][code bytes]` (`route` is
/// the failure route, `ROUTE_NONE` for none). This is what a config carries
/// (hex-encoded) so one pipeline `.fmod` runs any Pipeline.
///
/// Number of stages in `container`, or 0 if empty/truncated.
pub fn stage_count(container: &[u8]) -> usize {
    if container.is_empty() {
        0
    } else {
        container[0] as usize
    }
}

/// The `index`-th stage of `container` as `(max_cost, code)`, or `None` if the
/// container is malformed or `index` is out of range.
pub fn stage_at(container: &[u8], index: usize) -> Option<Stage<'_>> {
    let n = stage_count(container);
    if index >= n {
        return None;
    }
    let mut off = 1usize;
    let mut i = 0usize;
    loop {
        if off + 7 > container.len() {
            return None;
        }
        let route = container[off];
        let cost = u32::from_le_bytes([
            container[off + 1],
            container[off + 2],
            container[off + 3],
            container[off + 4],
        ]) as u64;
        let len = u16::from_le_bytes([container[off + 5], container[off + 6]]) as usize;
        off += 7;
        if off + len > container.len() {
            return None;
        }
        if i == index {
            return Some(Stage {
                code: &container[off..off + len],
                max_cost: cost,
                kind: STAGE_KIND_COMPUTE,
                on_failure: if route == ROUTE_NONE {
                    None
                } else {
                    Some(route)
                },
            });
        }
        off += len;
        i += 1;
    }
}

/// Load-time validation of a bytecode-stages container: every stage must
/// parse AND pass [`scan_stage_code`] — no unknown opcodes, no truncation, no
/// builtin this build does not carry, no program past the scratch floor.
/// Engines call this at init/reload so a
/// broken container is refused once, loudly, instead of failing per record.
pub fn scan_stage_container(container: &[u8]) -> Result<(), EvalError> {
    let n = stage_count(container);
    let mut i = 0;
    while i < n {
        let st = stage_at(container, i).ok_or(EvalError::Truncated)?;
        scan_stage_code(st.code)?;
        i += 1;
    }
    Ok(())
}

/// Byte length of the first typed record frame in `data`, or `None` if it is
/// truncated. Lets a reader split a batch of concatenated frames.
pub fn frame_len(data: &[u8]) -> Option<usize> {
    if data.is_empty() {
        return None;
    }
    let count = data[0] as usize;
    let mut off = 1usize;
    for _ in 0..count {
        if off + 4 > data.len() {
            return None;
        }
        let len = u16::from_le_bytes([data[off + 2], data[off + 3]]) as usize;
        off += 4 + len;
    }
    if off > data.len() {
        None
    } else {
        Some(off)
    }
}

/// `frame` without any field numbered `number`, written to `out`: the other
/// fields' bytes in their order, under a count that matches. `None` when the
/// frame is truncated or `out` is too small. A requester sends a record this
/// way so its carry never reaches the provider.
pub fn frame_without(frame: &[u8], number: u8, out: &mut [u8]) -> Option<usize> {
    frame_len(frame)?;
    if out.is_empty() {
        return None;
    }
    let mut kept = 0u8;
    let mut w = 1usize;
    let mut off = 1usize;
    for _ in 0..frame[0] {
        let len = u16::from_le_bytes([frame[off + 2], frame[off + 3]]) as usize;
        let next = off + 4 + len;
        if frame[off] != number {
            let dst = out.get_mut(w..w + (next - off))?;
            dst.copy_from_slice(frame.get(off..next)?);
            w += next - off;
            kept += 1;
        }
        off = next;
    }
    out[0] = kept;
    Some(w)
}

/// The reserved field a record's CARRIED CONTEXT rides in: a nested message
/// (its own frame, as bytes) that comes back unchanged on the record made from
/// an effect's answer, so a request built before an effect and the answer
/// handled after it share no state but the record. A requester keeps it beside
/// the open exchange, held to the contract's `KEY_MAX`; it never reaches the
/// provider. Engine meanings take `240..=255` (celc's `RESERVED_FIELD_MIN`);
/// data fields are `1..=239`.
pub const CARRY_FIELD: u32 = 254;

/// The reserved field a record made from an exchange answer carries its
/// status in: the HTTP status code the provider answered with — what the
/// provider said, apart from anything the body says. Only a record made from
/// an answer carries it.
pub const EXCHANGE_STATUS_FIELD: u32 = 253;

/// Serialize a constructed message into a typed record frame. Returns its length.
/// Shared with the aggregation core (`agg_core.rs`).
pub fn encode_frame(msg: &Message, out: &mut [u8]) -> Result<usize, PipeError> {
    encode_frame_scratch(msg, &Scratch::new(&mut []), out)
}

/// [`encode_frame`] for messages whose fields may be `Value::Scratch` —
/// offsets into the arena the constructing evaluation wrote. The arena must
/// be the SAME one that evaluation used; a foreign arena would serialize
/// someone else's bytes, which is why the scratch-less wrapper above exists
/// only for paths that provably run no writing builtin (rd-decoded frames,
/// status frames).
pub fn encode_frame_scratch(
    msg: &Message,
    scratch: &Scratch<'_>,
    out: &mut [u8],
) -> Result<usize, PipeError> {
    // An ABSENT field (Null — a stage copied a field its input never carried)
    // is left out of the frame rather than written as zero-length bytes: the
    // next stage must see it absent, and fail as absence fails, not read ""
    // and decide on it. The count is of the fields actually written.
    let n = msg
        .fields
        .iter()
        .filter(|f| !matches!(f.value, Value::Null))
        .count();
    if n > u8::MAX as usize || out.is_empty() {
        return Err(PipeError::Encode);
    }
    out[0] = n as u8;
    let mut off = 1usize;

    let put = |bytes: &[u8], out: &mut [u8], off: &mut usize| -> Result<(), PipeError> {
        if *off + bytes.len() > out.len() {
            return Err(PipeError::Encode);
        }
        out[*off..*off + bytes.len()].copy_from_slice(bytes);
        *off += bytes.len();
        Ok(())
    };

    for f in msg.fields {
        // The frame stores the field number as a u8, so a wider number would
        // truncate silently (field 256 -> 0). Reject rather than corrupt.
        if f.number > u8::MAX as u32 {
            return Err(PipeError::Encode);
        }
        if matches!(f.value, Value::Null) {
            continue;
        }
        // An arena-backed result serializes as what it holds.
        let value = resolve_scratch(f.value, scratch);
        let f = &Field {
            number: f.number,
            value,
        };
        let (ty, payload): (u8, [u8; 8]) = match f.value {
            Value::Int(i) => (TY_I64, i.to_le_bytes()),
            // The frame's integer is an i64: an unsigned value past it is
            // refused, never written as the negative number it would wrap to.
            Value::Uint(u) => match i64::try_from(u) {
                Ok(i) => (TY_I64, i.to_le_bytes()),
                Err(_) => return Err(PipeError::StageEval(EvalError::Overflow)),
            },
            Value::Bool(b) => (TY_I64, (b as i64).to_le_bytes()),
            Value::Frame(_) => (TY_MSG, [0u8; 8]),
            _ => (TY_BYTES, [0u8; 8]),
        };
        // header: number:u8, type:u8, len:u16 LE
        let (len, bytes): (usize, &[u8]) = match f.value {
            Value::Bytes(b) | Value::Frame(b) => (b.len(), b),
            Value::Str(s) => (s.len(), s.as_bytes()),
            // A Msg has no typed frame representation; reject rather than emit
            // a zero-filled byte string mislabelled as data.
            Value::Msg(_) => return Err(PipeError::Encode),
            _ => (8, &payload[..]),
        };
        if len > u16::MAX as usize {
            return Err(PipeError::Encode);
        }
        put(&[f.number as u8, ty], out, &mut off)?;
        put(&(len as u16).to_le_bytes(), out, &mut off)?;
        put(&bytes[..len], out, &mut off)?;
    }
    Ok(off)
}

/// Scratch-arena bytes available to one stage's — or one decision run's —
/// writing builtins: string `+`, case mapping, `replace`, base64, and the
/// nested messages a construction packs. Stage-local and reset per stage — a
/// stage's outputs are SERIALIZED into the frame before the next stage runs,
/// so nothing outlives the stage; a decision hands back what each predicate
/// built once it has answered. Overflow fails the stage closed
/// (`ScratchOverflow`), like every other bound here, and a program that
/// overflows whatever the record says is refused at load
/// ([`scan_stage_code`]).
///
/// Sized from the record, not from a guess at string lengths: a result is
/// at most one `REC_BUF` (4096 B at `HOST`) frame, a chain of `+`
/// costs its result once (it extends in place), and each level of nested
/// message the strings are packed into copies them once more. Three records
/// carry the built strings and two levels of nesting around them — the
/// pipeline decoder's `DEC_SCRATCH` reaches the same figure for its own
/// copies.
///
/// Keyed on pointer width, as `MAX_BUILD_FIELDS` is, because the arena is on
/// the step's STACK (every engine that runs a stage, and the CLI that dry-runs
/// one, declares it the same way, so the two cannot disagree): a 64-bit core
/// gives a module at least 64 KiB of stack, a 32-bit core as little as 2 KiB,
/// where 512 B is what fits beside the field tables.
pub const STAGE_SCRATCH_CAP: usize = if cfg!(target_pointer_width = "64") {
    STAGE_SCRATCH_64
} else {
    STAGE_SCRATCH_32
};
/// [`STAGE_SCRATCH_CAP`] on a 64-bit core.
pub const STAGE_SCRATCH_64: usize = 12288;
/// [`STAGE_SCRATCH_CAP`] on a 32-bit core.
pub const STAGE_SCRATCH_32: usize = 512;

/// The stage scratch arena of target `t`: what an engine built for it
/// declares as [`STAGE_SCRATCH_CAP`]. A compile for a target checks against
/// this, not against the arena of the machine doing the compiling.
pub const fn stage_scratch_cap_for(t: TargetFacts) -> usize {
    if t.wide {
        STAGE_SCRATCH_64
    } else {
        STAGE_SCRATCH_32
    }
}

/// [`scan_code`] plus the scratch floor: a program that builds at least
/// [`STAGE_SCRATCH_CAP`] bytes whatever its record holds (literals, and what
/// it builds from them — [`scratch_floor`]) can never complete here, so it is
/// refused once, at load, as `ScratchOverflow`, rather than failing every
/// record. Engines scan every compute stage, map predicate and decision branch
/// with this.
pub fn scan_stage_code(code: &[u8]) -> Result<(), EvalError> {
    scan_code(code)?;
    if scratch_floor(code) > STAGE_SCRATCH_CAP {
        return Err(EvalError::ScratchOverflow);
    }
    Ok(())
}

/// Run one stage: decode `src`, evaluate, and serialize the constructed message
/// into `dst`, adding the stage program's VM instructions to `spent`. Returns the
/// encoded length. Public so a caller supplying its own [`StageEval`] can delegate the
/// compute case rather than reimplementing it.
///
/// Never inlined: a stage runner's field tables belong on the stack only
/// while that runner runs, not in the frame of whichever caller dispatches
/// across kinds.
#[inline(never)]
pub fn run_stage_metered(
    stage: &Stage,
    src: &[u8],
    dst: &mut [u8],
    spent: &mut u64,
) -> Result<usize, PipeError> {
    let mut fields = [Field {
        number: 0,
        value: Value::Null,
    }; MAX_PIPE_FIELDS];
    let nf = decode_frame(src, &mut fields)?;
    let params = [Message {
        fields: &fields[..nf],
    }];
    let mut builder = Builder::new();
    let mut sbuf = [0u8; STAGE_SCRATCH_CAP];
    let mut scratch = Scratch::new(&mut sbuf);
    let mut w = 0u64;
    let r = eval_full_scratch_metered(
        stage.code,
        &params,
        &mut builder,
        &mut scratch,
        stage.max_cost,
        &mut w,
    );
    *spent += w;
    match r {
        Ok(EvalResult::Constructed) => encode_frame_scratch(&builder.message(), &scratch, dst),
        Ok(EvalResult::Scalar(_)) => Err(PipeError::NotConstructed),
        Err(e) => Err(PipeError::StageEval(e)),
    }
}

/// Run one GUARD stage: evaluate its bool program over the record `src` and,
/// when it holds, pass `src` on unchanged. False and unknown fail the stage
/// with [`PipeError::GuardFailed`]; a value that is not a bool is a type
/// error. Never inlined, for the reason [`run_stage_metered`] gives.
#[inline(never)]
pub fn run_guard_stage(
    stage: &Stage,
    src: &[u8],
    dst: &mut [u8],
    spent: &mut u64,
) -> Result<usize, PipeError> {
    let mut fields = [Field {
        number: 0,
        value: Value::Null,
    }; MAX_PIPE_FIELDS];
    let nf = decode_frame(src, &mut fields)?;
    let params = [Message {
        fields: &fields[..nf],
    }];
    let mut sbuf = [0u8; STAGE_SCRATCH_CAP];
    let mut scratch = Scratch::new(&mut sbuf);
    let mut w = 0u64;
    let v = eval_scratch_metered(stage.code, &params, &mut scratch, stage.max_cost, &mut w);
    *spent += w;
    match v.map_err(PipeError::StageEval)? {
        Value::Bool(true) => {}
        Value::Bool(false) | Value::Null => return Err(PipeError::GuardFailed),
        _ => return Err(PipeError::StageEval(EvalError::TypeError)),
    }
    if src.len() > dst.len() {
        return Err(PipeError::Encode);
    }
    // Element by element, for the reason `run_stages_with` gives.
    for (d, s) in dst.iter_mut().zip(src) {
        *d = *s;
    }
    Ok(src.len())
}

/// Check a map container's shape at load: header, one program the VM
/// accepts, nothing after it.
pub fn scan_map_container(c: &[u8]) -> Result<(), PipeError> {
    let hdr = c.get(..MAP_HEADER).ok_or(PipeError::BadFrame)?;
    if hdr[0] == 0 {
        return Err(PipeError::BadFrame);
    }
    if hdr[1] as usize + 3 > MAX_PIPE_FIELDS {
        return Err(PipeError::TooManyFields);
    }
    let lb = c
        .get(MAP_HEADER + 4..MAP_HEADER + 6)
        .ok_or(PipeError::BadFrame)?;
    let len = u16::from_le_bytes([lb[0], lb[1]]) as usize;
    let code = c
        .get(MAP_HEADER + 6..MAP_HEADER + 6 + len)
        .ok_or(PipeError::BadFrame)?;
    if MAP_HEADER + 6 + len != c.len() {
        return Err(PipeError::BadFrame);
    }
    scan_stage_code(code).map_err(PipeError::StageEval)
}

/// Run one MAP stage over the record `src`, writing the record with its
/// counts into `dst`. See [`STAGE_KIND_MAP`] and [`MAP_HEADER`]. Never
/// inlined, for the reason [`run_stage_metered`] gives.
#[inline(never)]
pub fn run_map_stage(
    code: &[u8],
    src: &[u8],
    dst: &mut [u8],
    spent: &mut u64,
) -> Result<usize, PipeError> {
    let h = code.get(..MAP_HEADER).ok_or(PipeError::BadFrame)?;
    let (over, max) = (h[0], h[1]);
    let (o_true, o_false, o_unknown) = (h[2], h[3], h[4]);
    let cb = code
        .get(MAP_HEADER..MAP_HEADER + 6)
        .ok_or(PipeError::BadFrame)?;
    let cost = u32::from_le_bytes([cb[0], cb[1], cb[2], cb[3]]) as u64;
    let plen = u16::from_le_bytes([cb[4], cb[5]]) as usize;
    let prog = code
        .get(MAP_HEADER + 6..MAP_HEADER + 6 + plen)
        .ok_or(PipeError::BadFrame)?;

    let mut rf = [Field {
        number: 0,
        value: Value::Null,
    }; MAX_PIPE_FIELDS];
    let nr = decode_frame(src, &mut rf)?;
    let rec = &rf[..nr];
    let elements = rec.iter().filter(|f| f.number == over as u32).count();
    if elements > max as usize {
        return Err(PipeError::TooMany);
    }
    let (mut n_true, mut n_false, mut n_unknown) = (0i64, 0i64, 0i64);
    // One field table for the whole stage, reused per element. A table is
    // `MAX_PIPE_FIELDS` fields and this runs on the step's stack, so a table
    // per element is a cost worth not paying.
    let mut efs = [Field {
        number: 0,
        value: Value::Null,
    }; MAX_PIPE_FIELDS];
    for ef in rec.iter().filter(|f| f.number == over as u32) {
        let Value::Frame(eb) = ef.value else {
            return Err(PipeError::BadFrame);
        };
        let ne = decode_frame(eb, &mut efs)?;
        let params = [Message { fields: &efs[..ne] }, Message { fields: rec }];
        let mut w = 0u64;
        let mut sbuf = [0u8; STAGE_SCRATCH_CAP];
        let mut scratch = Scratch::new(&mut sbuf);
        let v = eval_scratch_metered(prog, &params, &mut scratch, cost, &mut w);
        *spent += w;
        match v.map_err(PipeError::StageEval)? {
            Value::Bool(true) => n_true += 1,
            Value::Bool(false) => n_false += 1,
            Value::Null => n_unknown += 1,
            _ => return Err(PipeError::StageEval(EvalError::TypeError)),
        }
    }

    // The record, less any counts it carried, plus the three counts — built in
    // the element table, which the loop no longer needs.
    let out = &mut efs;
    let mut n = 0usize;
    for f in rec {
        let num = f.number;
        if num == o_true as u32 || num == o_false as u32 || num == o_unknown as u32 {
            continue;
        }
        let slot = out.get_mut(n).ok_or(PipeError::Encode)?;
        *slot = *f;
        n += 1;
    }
    for (num, c) in [(o_true, n_true), (o_false, n_false), (o_unknown, n_unknown)] {
        let slot = out.get_mut(n).ok_or(PipeError::Encode)?;
        *slot = Field {
            number: num as u32,
            value: Value::Int(c),
        };
        n += 1;
    }
    encode_frame(&Message { fields: &out[..n] }, dst)
}

/// Execute a pipeline: thread `input` (a typed record frame) through every stage
/// in order, serializing each stage's output as the next stage's input, and
/// write the final frame into `out`. `buf_a`/`buf_b` are caller-provided scratch
/// buffers (ping-ponged between stages) so the executor allocates nothing — on
/// device they live in module state. Returns the final frame length.
///
/// Stages are also subject to per-stage FAILURE ROUTING, and to nothing else
/// from the policy knobs a process engine usually offers:
///
/// * **failure routing** — implemented here. A stage that fails evaluation, or
///   a map stage over its declared maximum, continues from its `on_failure`
///   stage instead of aborting, which is
///   deterministic and needs nothing outside this executor.
/// * **retries** — NOT implemented, because they would be a lie. A stage here is
///   pure compute over its input; re-running one that failed yields the same
///   failure. Retries are only meaningful for an effect that can fail
///   transiently.
/// * **compensation** — NOT implemented, for the same reason: there is no effect
///   to undo.
/// * **timeouts** — not enforceable in a synchronous executor. A requester's
///   wait is bounded by its provider, which answers TIMEOUT (504) for a
///   backend that does not answer; the requester holds no clock of its own.
///
/// That is not a gap so much as a placement. On device an effect IS a separate
/// connector `.fmod` wired into the graph, not an action inside this VM — so
/// retry and compensation belong to the graph and to the connector that owns the
/// external interaction, where a real timeout and a real undo exist. Putting
/// them here would give a deployment the appearance of durability with none of
/// the mechanism.
///
/// Routing is bounded: routes may form a cycle, so the walk carries a step
/// budget and returns `PipeError::RouteLoop` rather than spinning.
pub fn run_stages(
    stages: &[Stage],
    input: &[u8],
    buf_a: &mut [u8],
    buf_b: &mut [u8],
    out: &mut [u8],
) -> Result<usize, PipeError> {
    let mut spent = 0u64;
    run_stages_metered(stages, input, buf_a, buf_b, out, &mut spent)
}

/// [`run_stages`] that reports the total VM instructions spent across every stage
/// executed, including re-executed routes (work units).
pub fn run_stages_metered(
    stages: &[Stage],
    input: &[u8],
    buf_a: &mut [u8],
    buf_b: &mut [u8],
    out: &mut [u8],
    spent: &mut u64,
) -> Result<usize, PipeError> {
    run_stages_with(&ComputeOnly, stages, input, buf_a, buf_b, out, spent)
}

/// [`run_stages_metered`] with the per-stage evaluator supplied.
///
/// This is the one executor: failure routing, the bounded route walk and the
/// buffer ping-pong are identical whatever a stage runs. A caller that mixes
/// compute and decision stages threads them through HERE rather than through
/// a channel, so a chain that routes mid-way is one module instance.
pub fn run_stages_with<E: StageEval>(
    ev: &E,
    stages: &[Stage],
    input: &[u8],
    buf_a: &mut [u8],
    buf_b: &mut [u8],
    out: &mut [u8],
    spent: &mut u64,
) -> Result<usize, PipeError> {
    *spent = 0;
    if stages.is_empty() {
        if input.len() > out.len() {
            return Err(PipeError::Encode); // don't silently clip a pass-through
        }
        out[..input.len()].copy_from_slice(input);
        return Ok(input.len());
    }
    // Index-driven rather than a plain iteration, because a FAILURE ROUTE can
    // move execution to another stage. `steps` bounds the walk: routes may form
    // a cycle, and a pipeline that never terminates is not an option on device.
    let budget = stages.len().saturating_mul(4).saturating_add(8);
    let mut cur_len = 0usize;
    let mut latest_is_a = false;
    let mut i = 0usize;
    let mut steps = 0usize;
    let mut started = false;
    while i < stages.len() {
        steps += 1;
        if steps > budget {
            return Err(PipeError::RouteLoop);
        }
        let stage = &stages[i];
        // The input a stage reads is the previous stage's output — or, for the
        // first stage executed, the pipeline input. A routed-to stage reads the
        // same bytes the FAILED stage read: the failure produced no output, so
        // there is nothing newer to hand it.
        let res = if !started {
            ev.eval(stage, input, buf_a, spent)
        } else if latest_is_a {
            ev.eval(stage, &buf_a[..cur_len], buf_b, spent)
        } else {
            ev.eval(stage, &buf_b[..cur_len], buf_a, spent)
        };
        match res {
            Ok(n) => {
                cur_len = n;
                if !started {
                    latest_is_a = true;
                    started = true;
                } else {
                    latest_is_a = !latest_is_a;
                }
                i += 1;
            }
            Err(e) => {
                // Only a failure the author could anticipate is routable: an
                // evaluation failure, a map stage exceeding the maximum it
                // declared, or a guard that did not hold. A structural fault (a truncated frame, an
                // undersized buffer, a record too wide for this target) is a
                // defect in the deployment, and the stage routed to would read
                // the same bytes, so it propagates whatever the policy says.
                let routable = matches!(
                    e,
                    PipeError::StageEval(_)
                        | PipeError::NotConstructed
                        | PipeError::TooMany
                        | PipeError::GuardFailed
                );
                match stage.on_failure {
                    Some(target) if routable && (target as usize) < stages.len() => {
                        i = target as usize;
                    }
                    _ => return Err(e),
                }
            }
        }
    }
    let final_frame: &[u8] = if latest_is_a {
        &buf_a[..cur_len]
    } else {
        &buf_b[..cur_len]
    };
    if cur_len > out.len() {
        return Err(PipeError::Encode); // don't silently clip the final frame
    }
    // Copied element by element: the two branches above give `final_frame`
    // a length the compiler cannot fold into one value, and a slice copy it
    // cannot prove equal carries a panic path a module image links none of.
    for (dst, src) in out.iter_mut().zip(final_frame) {
        *dst = *src;
    }
    Ok(cur_len)
}
