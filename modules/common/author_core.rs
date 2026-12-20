// Authoring core: the chronicle_cli domain orchestration
// for `chronicle author`, kept out of the `.fmod` wrapper as a flat, host-
// testable core. The command wrapper in mod.rs is ABI adaptation only — decode
// hex, build the parse arena over module state, format the reply — while the
// compile→seal→reference logic lives here over plain buffers.
//
// Mounted inside chronicle_cli's `mod tc {}` AFTER celc_core/lower_core/plan_core/
// artefact_core, so `celc_compile_auto`, `lower_flat`, `plan_parse`, the `seal_*`
// builders and `split_qname` are all in scope. The shared CLI output helpers
// (`append`/`append_u32`) and the `compile_one`/`compile_failed` pair live here too
// and are re-exported to the crate root, so every `cmd_*` resolves them.

pub fn parse_i64(b: &[u8]) -> Option<i64> {
    let (neg, digits) = match b.first() {
        Some(b'-') => (true, &b[1..]),
        _ => (false, b),
    };
    if digits.is_empty() {
        return None;
    }
    let mut v: i64 = 0;
    for c in digits {
        if !c.is_ascii_digit() {
            return None;
        }
        v = v.checked_mul(10)?.checked_add((c - b'0') as i64)?;
    }
    Some(if neg { -v } else { v })
}

/// Split a NUL-separated argv record into `(start, end)` spans over `rec`.
///
/// `cli_in` NUL-JOINS the arguments (no terminator), so every piece is an
/// argument — an empty one included. Dropping empty pieces would shift every
/// later argument into the wrong position. An empty record is no arguments.
///
/// Returns the number of arguments PRESENT, not the number stored: arguments
/// past `MAX_ARGV` are counted and not written, so a caller comparing the
/// result against `MAX_ARGV` refuses an over-long argv rather than acting on a
/// silently truncated one. Same discipline as `split_on`.
pub fn split_argv(rec: &[u8], out: &mut [(usize, usize); MAX_ARGV]) -> usize {
    if rec.is_empty() {
        return 0;
    }
    let mut n = 0;
    let mut start = 0;
    let mut i = 0;
    while i <= rec.len() {
        if i == rec.len() || rec[i] == 0 {
            if n < out.len() {
                out[n] = (start, i);
            }
            n += 1;
            start = i + 1;
        }
        i += 1;
    }
    n
}

/// Append a `CelcErr`'s stable name. Each arm appends its own literal: a
/// `match` RETURNING literals can lower to a `.rodata` table of fat pointers,
/// which a PIC build does not relocate.
pub fn append_celc_err(out: &mut [u8], at: usize, e: CelcErr) -> usize {
    use CelcErr as E;
    match e {
        E::Empty => append(out, at, b"empty source"),
        E::Parse(_) => append(out, at, b"parse error"),
        E::BadInteger => append(out, at, b"integer out of range"),
        E::Trailing => append(out, at, b"trailing input"),
        E::UnknownName(..) => append(out, at, b"unknown name"),
        E::UnknownParam(..) => append(out, at, b"unknown parameter"),
        E::UnknownField { .. } => append(out, at, b"unknown field"),
        E::UnknownMessageType { .. } => append(out, at, b"unknown message type"),
        E::NotAMessage { .. } => append(out, at, b"selected into a non-message"),
        E::NotBool => append(out, at, b"operand is not bool"),
        E::NotInteger => append(out, at, b"operand is not integer"),
        E::NotComparable => append(out, at, b"operands of different kinds do not compare"),
        E::FieldType { want, got, .. } => append_type_clash(out, at, want, got, b" for field"),
        E::DuplicateField { .. } => append(out, at, b"field given twice"),
        E::ResultType { want, got } => append_type_clash(out, at, want, got, b""),
        E::NestedConstruction => append(out, at, b"nested construction"),
        E::Depth => append(out, at, b"expression too deep"),
        E::Capacity => append(out, at, b"input too large"),
        E::BadSchema(_) => append(out, at, b"malformed schema"),
        E::UnknownFunction(..) => append(out, at, b"unknown function"),
        E::BadCallArgs(..) => append(out, at, b"bad call arguments"),
        E::LocalDepth => append(out, at, b"cel.bind nesting too deep"),
        E::ReservedField(_) => append(
            out,
            at,
            b"reserved field number (240..=255) used other than as its fixed type",
        ),
    }
}

/// `it is <got> where <want> is wanted<what>`, by type code.
fn append_type_clash(out: &mut [u8], at: usize, want: u8, got: u8, what: &[u8]) -> usize {
    let name = |out: &mut [u8], at: usize, code: u8| match code {
        0 => append(out, at, b"int"),
        1 => append(out, at, b"uint"),
        2 => append(out, at, b"bool"),
        3 => append(out, at, b"string"),
        4 => append(out, at, b"bytes"),
        5 => append(out, at, b"a message"),
        _ => append(out, at, b"int, uint, string or bytes"),
    };
    let mut p = append(out, at, b"it is ");
    p = if want == 5 && got == 5 {
        append(out, p, b"another message")
    } else {
        name(out, p, got)
    };
    p = append(out, p, b" where ");
    p = name(out, p, want);
    p = append(out, p, b" is wanted");
    append(out, p, what)
}

pub fn put_prog(cont: &mut [u8], w: &mut usize, code: &[u8], cost: u64) -> bool {
    // The length prefix is two bytes and `read_prog` frames the next program
    // off it, so a longer program is refused here — the same refusal
    // `pk_prog` makes — rather than wrapped into a length that silently
    // mis-frames everything after it. The cost narrowing beside it needs no
    // check: `lower_core` proves the bound at compile time.
    if code.len() > u16::MAX as usize || *w + 6 + code.len() > cont.len() {
        return false;
    }
    cont[*w..*w + 4].copy_from_slice(&(cost as u32).to_le_bytes());
    cont[*w + 4..*w + 6].copy_from_slice(&(code.len() as u16).to_le_bytes());
    cont[*w + 6..*w + 6 + code.len()].copy_from_slice(code);
    *w += 6 + code.len();
    true
}

pub fn put_ir_prog(cont: &mut [u8], w: &mut usize, ir: &[u8]) -> bool {
    // Same two-byte length prefix as `put_prog`: a longer program is refused
    // rather than wrapped into a length that mis-frames the rest.
    if ir.len() > u16::MAX as usize || *w + 2 + ir.len() > cont.len() {
        return false;
    }
    cont[*w..*w + 2].copy_from_slice(&(ir.len() as u16).to_le_bytes());
    cont[*w + 2..*w + 2 + ir.len()].copy_from_slice(ir);
    *w += 2 + ir.len();
    true
}

pub fn kind_from_name(n: &[u8]) -> Option<i32> {
    match n {
        b"schema" => Some(KIND_SCHEMA),
        b"expression" => Some(KIND_EXPRESSION),
        b"transformation" => Some(KIND_TRANSFORMATION),
        b"decision" => Some(KIND_DECISION),
        b"aggregation" => Some(KIND_AGGREGATION),
        b"pipeline" => Some(KIND_PIPELINE),
        _ => None,
    }
}

pub fn split_qualified(n: &[u8]) -> (&[u8], &[u8]) {
    let mut i = n.len();
    while i > 0 {
        i -= 1;
        if n[i] == b'.' {
            return (&n[..i], &n[i + 1..]);
        }
    }
    (&[], n)
}

/// Split a comma-separated argument into slices over `arg`.
///
/// Returns the number of items PRESENT, not the number stored: items past
/// `out`'s capacity are counted and not written, so a caller comparing the
/// result against `out.len()` refuses an over-long list rather than acting on a
/// silently truncated one. Same discipline as `split_on`.
pub fn split_csv<'a>(arg: &'a [u8], out: &mut [&'a [u8]]) -> usize {
    if arg == b"-" || arg.is_empty() {
        return 0;
    }
    let mut n = 0;
    let mut start = 0;
    let mut i = 0;
    while i <= arg.len() {
        if i == arg.len() || arg[i] == b',' {
            if i > start {
                if n < out.len() {
                    out[n] = &arg[start..i];
                }
                n += 1;
            }
            start = i + 1;
        }
        i += 1;
    }
    n
}

pub fn split_digests(arg: &[u8], out: &mut [[u8; 32]]) -> Option<usize> {
    let mut items = [b"".as_slice(); MAX_SET];
    let n = split_csv(arg, &mut items);
    if n > items.len() || n > out.len() {
        return None; // more digests than the set holds — refuse, never truncate
    }
    for k in 0..n {
        if items[k].len() != 64 || hex_decode(items[k], &mut out[k]) != Some(32) {
            return None;
        }
    }
    Some(n)
}

pub fn append_slot_reason(out: &mut [u8], at: usize, e: SlotError) -> usize {
    match e {
        SlotError::TooShort => append(out, at, b"shorter than the slot header"),
        SlotError::BadMagic => append(out, at, b"not a slot image"),
        SlotError::BadVersion => append(out, at, b"unknown slot format version"),
        SlotError::BadExtent => append(out, at, b"a blob extent falls outside the image"),
        SlotError::ShaMismatch => append(out, at, b"payload does not match its recorded sha256"),
        SlotError::AbiMismatch => append(out, at, b"built for a different fluxor ABI surface"),
    }
}

pub fn version_digest(program: &[u8]) -> [u8; VERSION_DIGEST_LEN] {
    let h = sha256(program);
    let mut d = [0u8; VERSION_DIGEST_LEN];
    d.copy_from_slice(&h[..VERSION_DIGEST_LEN]);
    d
}

pub fn append_release_reason(out: &mut [u8], at: usize, e: ReleaseError) -> usize {
    match e {
        ReleaseError::TooManyVersions => append(out, at, b"more versions than the table holds"),
        ReleaseError::TagTooLong => append(out, at, b"a tag is too long"),
        ReleaseError::ProgramTooLarge => append(out, at, b"a program is too large"),
        ReleaseError::DuplicateTag => append(out, at, b"two versions share a tag"),
        ReleaseError::UnknownDefaultTag => append(out, at, b"the default tag names no version"),
        ReleaseError::BadDigestLen => append(out, at, b"a digest is the wrong width"),
        ReleaseError::TooLarge => append(out, at, b"the output does not fit"),
        ReleaseError::TagRebound => {
            append(out, at, b"a tag is already bound to a different digest")
        }
    }
}

pub const MAX_ARGV: usize = 24;
/// Items one comma-separated argument lists: as many as the artefacts a plan
/// seals, so `activate` can be told of every one.
pub const MAX_SET: usize = PLAN_ARTEFACTS;

/// The compile work buffers one `.plan` artefact is assembled in: the
/// container, the lowered code, and the digest-free encoding the two-pass
/// seal needs. All three live in module STATE (`chronicle_cli::State`), never
/// on the PIC stack, so the bound costs state rather than a frame.
pub const BIN_BUF: usize = 16384;
/// The largest artefact `author` seals: a decision holds its container's
/// bytecode and the source of every arm beside it, so three times the largest
/// container an engine loads.
pub const SEAL_BUF: usize = 3 * MAX_CONTAINER_BIN_FULL;

/// The authoring buffer must be able to assemble anything a runtime engine will
/// accept. Stated as an assertion because the two numbers live in different
/// files for good reasons — this one is the tool's work buffer, the other is the
/// wire bound every engine sizes to — and the relation between them is the only
/// thing that makes either claim about the other true.
///
/// Crossing it in one direction would mean a container an engine admits but the
/// CLI cannot produce; in the other, an engine sizing for artefacts no author can
/// emit. Neither is detectable from either file alone.
///
/// Held against `HOST`, which is the one a full-arena engine sizes to:
/// equality there means such an engine loads anything assembled here. `TINY` is
/// deliberately below this — an RP2040-class target admits less than the
/// CLI can produce, and that gap is a property of the target rather than a
/// mistake, so it is not what this assert guards.
const _: () = assert!(BIN_BUF >= MAX_CONTAINER_BIN_FULL);

/// Rule arms in ONE decision.
///
/// A decision is how a document expresses a state machine, and a state
/// machine's arm count follows its states rather than its author's restraint:
/// a lifecycle with a handful of states, each with an entry and an exit
/// condition, reaches the twenties without padding. 32 is that shape with
/// headroom, and the arms' programs live in a [`CodePool`], so the bound
/// costs state and not a PIC frame.
pub const MAX_RULE: usize = 32;

/// Stages in ONE pipeline declaration. `author` (which seals the Pipeline)
/// and `graph` (which lowers it) share this bound, so a pipeline one accepts
/// the other does too.
pub const MAX_PIPELINE_STAGES: usize = 16;

/// `requires` and `ensures` guards on one transformation, together. Shared by
/// `author` and `graph` like [`MAX_PIPELINE_STAGES`].
pub const MAX_GUARDS: usize = 4;

/// `error:` for a transformation with more than [`MAX_GUARDS`] guards.
fn too_many_guards(out: &mut [u8]) -> (usize, i32) {
    (
        append(out, 0, b"error: too many guards on one transformation\n"),
        1,
    )
}

/// Operations one resource contract declares.
pub const MAX_RESOURCE_OPS: usize = 8;

/// `error:` for a pipeline declaring more than [`MAX_PIPELINE_STAGES`].
fn too_many_stages(out: &mut [u8]) -> (usize, i32) {
    let mut p = append(out, 0, b"error: a pipeline declares at most ");
    p = append_u32(out, p, MAX_PIPELINE_STAGES as u32);
    (append(out, p, b" stages\n"), 1)
}

/// Stages one pipeline lowers to, each transformation's guards counted as
/// stages of their own. `author` counts them as `graph` lowers them, so a
/// pipeline one accepts the other does too.
pub const MAX_LOWERED_STAGES: usize = 2 * MAX_PIPELINE_STAGES;

/// `error:` for a pipeline lowering to more than [`MAX_LOWERED_STAGES`].
fn too_many_lowered(out: &mut [u8]) -> (usize, i32) {
    let mut p = append(out, 0, b"error: a pipeline lowers to at most ");
    p = append_u32(out, p, MAX_LOWERED_STAGES as u32);
    (append(out, p, b" stages, its guards counted\n"), 1)
}

/// `error:` for a run of compute and map stages longer than one pipeline instance
/// runs: the run lowers to one instance, which runs at most `MAX_INSTANCE_STAGES`.
fn run_too_long(out: &mut [u8]) -> (usize, i32) {
    let mut p = append(out, 0, b"error: a pipeline instance runs at most ");
    p = append_u32(out, p, MAX_INSTANCE_STAGES as u32);
    (append(out, p, b" consecutive compute or map stages\n"), 1)
}

/// `error:` for a stage calling a plain expression. An expression yields a
/// value, not a record, so a stage calls a transformation, map, decision or
/// aggregation, or names a resource.
fn stage_calls_expression(out: &mut [u8], target: &[u8]) -> (usize, i32) {
    let mut p = append(out, 0, b"error: stage calls expression '");
    p = append(out, p, target);
    (
        append(
            out,
            p,
            b"'; a stage calls a transformation, map, decision or aggregation, or names a resource\n",
        ),
        1,
    )
}

/// Bytecode the programs of one declaration may compile to together: as much
/// as the largest container an engine loads, so `author` seals whatever `graph`
/// lowers.
pub const CODE_POOL: usize = 2 * MAX_CONTAINER_BIN_FULL;

/// The most messages a document declares: the parser's message table.
pub const PLAN_MESSAGES: usize = 32;
/// The most fields a document's messages declare between them.
pub const PLAN_FIELDS: usize = 256;
/// The parser's tables of declarations that each seal one artefact.
pub const PLAN_EXPRESSIONS: usize = 16;
pub const PLAN_TRANSFORMATIONS: usize = 24;
pub const PLAN_MAPS: usize = 8;
pub const PLAN_DECISIONS: usize = 16;
pub const PLAN_PIPELINES: usize = 16;
pub const PLAN_AGGREGATIONS: usize = 8;
pub const PLAN_RESOURCES: usize = 8;
/// The artefacts one document seals at most: its Schema, and one for each
/// declaration the parser's tables can hold that seals one (an expression, a
/// transformation, a map's predicate, a decision, a pipeline, an aggregation,
/// a resource contract). Derived from those tables, so every document that
/// parses seals; the table is module state ([`PlanTables`]), not a frame.
pub const PLAN_ARTEFACTS: usize = 1
    + PLAN_EXPRESSIONS
    + PLAN_TRANSFORMATIONS
    + PLAN_MAPS
    + PLAN_DECISIONS
    + PLAN_PIPELINES
    + PLAN_AGGREGATIONS
    + PLAN_RESOURCES;

/// The declaration tables a `.plan` parses into: one definition, so every
/// module that reads a plan (the `chronicle_cli` applet, the
/// `chronicle_compile` build step) accepts the same documents. Held in module
/// state; [`PlanTables::arena`] lends them to the parser.
///
/// Sized for a document that routes a whole protocol surface: the reference
/// identity provider declares 80 message fields across 13 messages and 33
/// decision rules across 8 junctions.
pub struct PlanTables {
    pub messages: [MessageDecl; PLAN_MESSAGES],
    pub fields: [FieldDecl; PLAN_FIELDS],
    /// A `decision` matches on a TYPED DISCRIMINANT another module produced,
    /// so a document that routes a protocol names every value of every
    /// discriminant it routes on: kagi's `verify_err` alone is twelve.
    pub enums: [EnumDecl; 48],
    pub expressions: [FnDecl; PLAN_EXPRESSIONS],
    pub transformations: [FnDecl; PLAN_TRANSFORMATIONS],
    pub decisions: [DecisionDecl; PLAN_DECISIONS],
    pub rules: [RuleDecl; 48],
    pub resources: [ResourceDecl; PLAN_RESOURCES],
    pub pipelines: [PipelineDecl; PLAN_PIPELINES],
    pub stages: [StageDecl; 48],
    pub args: [Span; 32],
    pub aggregations: [AggregationDecl; PLAN_AGGREGATIONS],
    pub operators: [OperatorDecl; 16],
    pub entries: [EntryDecl; 8],
    pub resource_ops: [ResourceOpDecl; 16],
    pub imports: [ImportDecl; 8],
    pub maps: [MapDecl; PLAN_MAPS],
    /// The artefacts authoring seals from the document, for its Plan.
    pub refs: [ArtefactRef; PLAN_ARTEFACTS],
}

/// Empty tables. A module's are its state, set as the parser fills them;
/// this is for a host that builds them on its own.
impl Default for PlanTables {
    fn default() -> Self {
        PlanTables {
            messages: [Default::default(); PLAN_MESSAGES],
            fields: [Default::default(); PLAN_FIELDS],
            enums: [Default::default(); 48],
            expressions: [Default::default(); PLAN_EXPRESSIONS],
            transformations: [Default::default(); PLAN_TRANSFORMATIONS],
            decisions: [Default::default(); PLAN_DECISIONS],
            rules: [Default::default(); 48],
            resources: [Default::default(); PLAN_RESOURCES],
            pipelines: [Default::default(); PLAN_PIPELINES],
            stages: [Default::default(); 48],
            args: [Default::default(); 32],
            aggregations: [Default::default(); PLAN_AGGREGATIONS],
            operators: [Default::default(); 16],
            entries: [Default::default(); 8],
            resource_ops: [Default::default(); 16],
            imports: [Default::default(); 8],
            maps: [Default::default(); PLAN_MAPS],
            refs: [Default::default(); PLAN_ARTEFACTS],
        }
    }
}

impl PlanTables {
    /// The tables as the parser's arena.
    pub fn arena(&mut self) -> PlanArena<'_> {
        PlanArena {
            messages: &mut self.messages,
            fields: &mut self.fields,
            enums: &mut self.enums,
            expressions: &mut self.expressions,
            transformations: &mut self.transformations,
            decisions: &mut self.decisions,
            rules: &mut self.rules,
            resources: &mut self.resources,
            pipelines: &mut self.pipelines,
            stages: &mut self.stages,
            args: &mut self.args,
            aggregations: &mut self.aggregations,
            operators: &mut self.operators,
            entries: &mut self.entries,
            resource_ops: &mut self.resource_ops,
            imports: &mut self.imports,
            maps: &mut self.maps,
            refs: &mut self.refs,
        }
    }
}

/// Where one declaration's programs are compiled, end to end. In module state,
/// not on the stack, so the bound costs state and not a PIC frame.
pub struct CodePool {
    pub buf: [u8; CODE_POOL],
}

impl CodePool {
    pub const fn new() -> Self {
        Self {
            buf: [0u8; CODE_POOL],
        }
    }
}

impl Default for CodePool {
    fn default() -> Self {
        Self::new()
    }
}

/// A program in a [`CodePool`]: where it begins and its length.
type PoolSpan = (usize, usize);

fn in_pool(pool: &[u8], (at, len): PoolSpan) -> &[u8] {
    pool.get(at..at + len).unwrap_or(&[])
}

/// `error:` for an artefact that did not seal. Its declaration has compiled,
/// so what is left is its size.
fn seal_refused(out: &mut [u8], name: &[u8]) -> (usize, i32) {
    let mut p = append(out, 0, b"error: '");
    p = append(out, p, name);
    p = append(
        out,
        p,
        b"' is too large to seal: an artefact holds at most ",
    );
    p = append_u32(out, p, SEAL_BUF as u32);
    (append(out, p, b" bytes\n"), 1)
}

pub fn print_digest(out: &mut [u8], d: &[u8; 32]) -> (usize, i32) {
    let mut dhex = [0u8; 64];
    let Some(dl) = hex_encode(d, &mut dhex) else {
        return (append(out, 0, b"error: encode\n"), 1);
    };
    let mut p = append(out, 0, &dhex[..dl]);
    p = append(out, p, b"\n");
    (p, 0)
}

pub fn emit_hex_buf(cont: &[u8], w: usize, out: &mut [u8]) -> (usize, i32) {
    // Encoded straight into `out`, which is module state. Going through a
    // `2 * BIN_BUF` stack buffer would tie a PIC frame to the artefact bound,
    // doubling the frame every time the artefact grew.
    let Some(hl) = hex_encode(&cont[..w], out) else {
        return (append(out, 0, b"error: container too large to print\n"), 1);
    };
    let p = append(out, hl, b"\n");
    (p, 0)
}

pub fn lower_arg_buf(hex: &[u8], ir: &mut [u8], code: &mut [u8]) -> Option<(usize, u64)> {
    let ilen = hex_decode(hex, ir)?;
    lower_flat(&ir[..ilen], code).ok()
}

pub fn compile_to_code_buf(
    schema: &[u8],
    params: &[u8],
    src: &[u8],
    code: &mut [u8],
    out: &mut [u8],
) -> Result<(usize, u64), usize> {
    let mut ir = [0u8; 512];
    let ilen = match celc_compile_auto(schema, params, src, &mut ir) {
        Ok(n) => n,
        Err(f) => {
            let mut p = append(out, 0, b"error: compile failed: ");
            p = append_celc_fault(out, p, f, src, 0);
            p = append(out, p, b"\n");
            return Err(p);
        }
    };
    match lower_flat(&ir[..ilen], code) {
        Ok(v) => Ok(v),
        Err(e) => {
            let mut p = append(out, 0, b"error: compile failed: ");
            p = append_compile_why(out, p, CompileWhy::Lower(e), src, 0);
            Err(append(out, p, b"\n"))
        }
    }
}

pub fn emit_sealed_buf(cont: &[u8], n: usize, digest: &[u8; 32], out: &mut [u8]) -> (usize, i32) {
    let (mut p, rc) = print_digest(out, digest);
    if rc != 0 {
        return (p, rc);
    }
    p = append_hex(out, p, &cont[..n]);
    p = append(out, p, b"\n");
    (p, 0)
}

/// Copy `src` into `dst` at `at`, bounded by `dst`'s capacity; returns the new
/// write cursor. The CLI's one output-appending primitive.
pub fn append(dst: &mut [u8], at: usize, src: &[u8]) -> usize {
    let n = src.len().min(dst.len().saturating_sub(at));
    dst[at..at + n].copy_from_slice(&src[..n]);
    at + n
}

/// Hex-encode `src` straight into `dst` a byte at a time — no second full-size
/// buffer, so the source can be as large as the output has room for.
pub fn append_hex(dst: &mut [u8], at: usize, src: &[u8]) -> usize {
    let mut p = at;
    for b in src {
        let mut pair = [0u8; 2];
        if hex_encode(core::slice::from_ref(b), &mut pair).is_none() {
            break;
        }
        p = append(dst, p, &pair);
    }
    p
}

/// Append `n` as decimal text.
pub fn append_u32(dst: &mut [u8], at: usize, mut n: u32) -> usize {
    if at >= dst.len() {
        return at;
    }
    if n == 0 {
        dst[at] = b'0';
        return at + 1;
    }
    let mut tmp = [0u8; 10];
    let mut i = 0;
    while n > 0 && i < tmp.len() {
        tmp[i] = b'0' + (n % 10) as u8;
        n /= 10;
        i += 1;
    }
    let mut p = at;
    while i > 0 && p < dst.len() {
        i -= 1;
        dst[p] = tmp[i];
        p += 1;
    }
    p
}

/// Why one body did not become bytecode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompileWhy {
    /// The compiler refused it, at a byte of the body.
    Celc(CelcFault),
    /// It type-checked, and lowering the IR to bytecode failed.
    Lower(LowerError),
    /// A map declaration does not resolve against the schema
    /// ([`map_validate`]); its predicate was never compiled.
    Map,
    /// A body that must be a predicate type-checked to something other than a
    /// bool ([`compile_bool`]).
    NotBool,
}

/// Compile one CEL body, which must come to `want`, against a schema+params
/// into flat IR, then lower it to bytecode. Returns `(bytecode_len, cost_bound)`.
pub fn compile_one(
    schema: &[u8],
    params: &[u8],
    body: &[u8],
    want: Want,
    ir: &mut [u8],
    code: &mut [u8],
) -> Result<(usize, u64), CompileWhy> {
    let (n, cost, _) = compile_typed(schema, params, body, want, ir, code)?;
    Ok((n, cost))
}

/// [`compile_one`], and the type the body came to.
fn compile_typed(
    schema: &[u8],
    params: &[u8],
    body: &[u8],
    want: Want,
    ir: &mut [u8],
    code: &mut [u8],
) -> Result<(usize, u64, CTy), CompileWhy> {
    let (n, ty) = celc_compile_as(schema, params, body, want, ir).map_err(CompileWhy::Celc)?;
    let (len, cost) = lower_flat(&ir[..n], code).map_err(CompileWhy::Lower)?;
    Ok((len, cost, ty))
}

/// The type a document's declaration names, as the compiler names it.
fn declared<'t>(src: &'t [u8], ty: Span) -> Want<'t> {
    Want::Type(schema_type_name(ty.of(src)))
}

/// [`compile_one`] for a predicate: the body must type-check to a bool, or it is
/// refused before it is lowered.
pub fn compile_bool(
    schema: &[u8],
    params: &[u8],
    body: &[u8],
    ir: &mut [u8],
    code: &mut [u8],
) -> Result<(usize, u64), CompileWhy> {
    let n = compile_bool_ir(schema, params, body, ir)?;
    lower_flat(&ir[..n], code).map_err(CompileWhy::Lower)
}

/// A predicate's flat checked IR, `RET`-terminated: the body must type-check to
/// a bool.
pub fn compile_bool_ir(
    schema: &[u8],
    params: &[u8],
    body: &[u8],
    ir: &mut [u8],
) -> Result<usize, CompileWhy> {
    let (n, ty) = celc_compile_ty(schema, params, body, ir).map_err(CompileWhy::Celc)?;
    if ty != CTy::Bool {
        return Err(CompileWhy::NotBool);
    }
    *ir.get_mut(n)
        .ok_or(CompileWhy::Lower(LowerError::Overflow))? = ir::RET;
    Ok(n + 1)
}

/// Why an aggregation's IR container could not be built: which body failed
/// and why, or that the container outgrew its buffer.
pub enum AggIrError {
    /// `(part, why, body)`: the body (`the key`, `operator 2 where`, …) and its
    /// span in the document.
    Body([u8; 24], usize, CompileWhy, Span),
    TooLarge,
}

/// An aggregation declaration as the engine's IR container
/// (`pack_agg_ir_def`): its window, lateness, lanes and horizon, its key,
/// event-time and emit programs, each operator with its selector and filter,
/// and its trigger. Every program is compiled to flat checked IR, which the
/// `aggregation` module lowers at load.
///
/// `schema` is the document's schema text at `[..slen]`, and is extended in
/// place past `slen` with the types `emit` reads; `ir` holds the compiled
/// programs while they are packed into `out`. Returns the container's length.
#[allow(
    clippy::too_many_arguments,
    reason = "flat over caller buffers, like the other document builders"
)]
pub fn agg_ir_container(
    src: &[u8],
    ag: &AggregationDecl,
    arena: &PlanArena,
    pkg: &[u8],
    schema: &mut [u8],
    slen: usize,
    ir: &mut [u8],
    out: &mut [u8],
) -> Result<usize, AggIrError> {
    const MAX_OP: usize = 8;
    let n_ops = ag.n_ops as usize;
    if n_ops > MAX_OP {
        return Err(AggIrError::TooLarge);
    }
    let body_err = |part: &[u8], why: CompileWhy, at: Span| {
        let mut b = [0u8; 24];
        let n = append(&mut b, 0, part);
        AggIrError::Body(b, n, why, at)
    };
    let mut params = [0u8; 256];
    let plen = plan_params_text(src, ag.param_name, ag.input_type, &mut params)
        .map_err(|_| AggIrError::TooLarge)?;

    // Each program's IR lands in `ir` end to end; `spans` says where. `None`
    // asks for a filter, a bool.
    fn compile(
        (schema, params): (&[u8], &[u8]),
        body: &[u8],
        want: Option<Want>,
        ir: &mut [u8],
        used: &mut usize,
    ) -> Result<((usize, usize), CTy), CompileWhy> {
        let dst = ir
            .get_mut(*used..)
            .ok_or(CompileWhy::Lower(LowerError::Overflow))?;
        let (n, ty) = match want {
            None => (compile_bool_ir(schema, params, body, dst)?, CTy::Bool),
            Some(want) => {
                celc_compile_as(schema, params, body, want, dst).map_err(CompileWhy::Celc)?
            }
        };
        let span = (*used, n);
        *used += n;
        Ok((span, ty))
    }
    let mut used = 0usize;
    let int = Some(Want::Type(b"int"));
    let event = (&schema[..slen], &params[..plen]);
    let (key, key_ty) = compile(event, ag.key.of(src), Some(Want::Key), ir, &mut used)
        .map_err(|w| body_err(b"the key", w, ag.key))?;
    let (time, _) = compile(event, ag.event_time.of(src), int, ir, &mut used)
        .map_err(|w| body_err(b"the event_time", w, ag.event_time))?;
    let mut sel = [(0usize, 0usize); MAX_OP];
    let mut fil = [(0usize, 0usize); MAX_OP];
    let mut kinds = [(0u8, 0u16); MAX_OP];
    for k in 0..n_ops {
        let o = arena.operators[ag.first_op as usize + k];
        kinds[k] = (agg_kind_to_container(o.kind), o.param as u16);
        if !o.selector.is_empty() {
            (sel[k], _) = compile(event, o.selector.of(src), int, ir, &mut used).map_err(|w| {
                let mut part = [0u8; 24];
                let q = append(&mut part, 0, b"operator ");
                let q = append_u32(&mut part, q, k as u32);
                let q = append(&mut part, q, b" selector");
                body_err(&part[..q], w, o.selector)
            })?;
        }
        if !o.filter.is_empty() {
            (fil[k], _) = compile(event, o.filter.of(src), None, ir, &mut used).map_err(|w| {
                let mut part = [0u8; 24];
                let q = append(&mut part, 0, b"operator ");
                let q = append_u32(&mut part, q, k as u32);
                let q = append(&mut part, q, b" where");
                body_err(&part[..q], w, o.filter)
            })?;
        }
    }

    // `emit` reads `ctx`, whose type is synthesized from the operator set.
    let elen = plan_agg_emit_schema(src, ag, arena, pkg, &key_ty, schema, slen)
        .map_err(|_| AggIrError::TooLarge)?;
    let mut eparams = [0u8; 256];
    let eplen =
        plan_agg_emit_params(src, ag, pkg, &mut eparams).map_err(|_| AggIrError::TooLarge)?;
    let (emit, _) = compile(
        (&schema[..elen], &eparams[..eplen]),
        ag.emit.of(src),
        Some(declared(src, ag.output_type)),
        ir,
        &mut used,
    )
    .map_err(|w| body_err(b"the emit", w, ag.emit))?;

    let at = |(o, n): (usize, usize)| &ir[o..o + n];
    let mut ops = [PackedIrOp {
        kind: 0,
        param: 0,
        selector: &[],
        predicate: &[],
    }; MAX_OP];
    for k in 0..n_ops {
        ops[k] = PackedIrOp {
            kind: kinds[k].0,
            param: kinds[k].1,
            selector: at(sel[k]),
            predicate: at(fil[k]),
        };
    }
    // Non-negative: the parser refuses anything else.
    let hdr = AggHeader {
        window_size: ag.window_size_ms,
        lateness: ag.lateness_ms,
        max_lanes: ag.max_lanes,
        window_step: if ag.window_kind == WINDOW_SLIDING {
            ag.window_step_ms
        } else {
            0
        },
        correction_horizon: ag.horizon_ms,
    };
    let trigger = if ag.window_kind == WINDOW_ROLLING {
        AggTrigger {
            kind: 4,
            count: ag.window_events,
        }
    } else {
        AggTrigger {
            kind: ag.trigger_kind,
            count: ag.trigger_count,
        }
    };
    pack_agg_ir_def(
        out,
        &hdr,
        at(key),
        at(time),
        at(emit),
        &ops[..n_ops],
        trigger,
    )
    .map_err(|_| AggIrError::TooLarge)
}

/// Append why a source did not compile: the refusal's stable name, the source
/// text it names (the identifier, field, type or function it could not
/// resolve) and where — `line L column C` of `text`, the buffer the source sits
/// in at byte `base` (a `.plan` document and the body's span start, or the
/// source itself and 0).
pub fn append_celc_fault(
    out: &mut [u8],
    at: usize,
    f: CelcFault,
    text: &[u8],
    base: usize,
) -> usize {
    use CelcErr as E;
    let mut p = append_celc_err(out, at, f.err);
    let named = match f.err {
        E::UnknownName(s, e)
        | E::UnknownParam(s, e)
        | E::UnknownFunction(s, e)
        | E::BadCallArgs(s, e) => Some((s, e)),
        E::UnknownField {
            field_s, field_e, ..
        }
        | E::FieldType {
            field_s, field_e, ..
        }
        | E::DuplicateField { field_s, field_e } => Some((field_s, field_e)),
        E::UnknownMessageType { buf: BUF_SRC, s, e } => Some((s, e)),
        E::NotAMessage { path_s, path_e, .. } => Some((path_s, path_e)),
        _ => None,
    };
    if let Some((s, e)) = named {
        let lo = base.saturating_add(s as usize);
        let hi = base.saturating_add(e as usize);
        if let Some(name) = text.get(lo..hi) {
            p = append(out, p, b" '");
            p = append(out, p, name);
            p = append(out, p, b"'");
        }
    }
    let (line, col) = plan_line_col(text, base.saturating_add(f.at as usize));
    p = append(out, p, b" at line ");
    p = append_u32(out, p, line as u32);
    p = append(out, p, b" column ");
    append_u32(out, p, col as u32)
}

/// Append why a body did not become bytecode ([`CompileWhy`]); `text`/`base`
/// as for [`append_celc_fault`].
pub fn append_compile_why(
    out: &mut [u8],
    at: usize,
    why: CompileWhy,
    text: &[u8],
    base: usize,
) -> usize {
    match why {
        CompileWhy::Celc(f) => append_celc_fault(out, at, f, text, base),
        CompileWhy::Lower(LowerError::Overflow | LowerError::ProgramTooLong) => {
            append(out, at, b"the compiled program is larger than its buffer")
        }
        CompileWhy::Lower(_) => append(out, at, b"the checked IR failed to lower"),
        CompileWhy::Map => append(
            out,
            at,
            b"the map's over/count fields, max or result type do not resolve against the schema",
        ),
        CompileWhy::NotBool => {
            // The whole body is the culprit, so the place is where it starts.
            let (line, col) = plan_line_col(text, base);
            let mut p = append(out, at, b"it must be a bool at line ");
            p = append_u32(out, p, line as u32);
            p = append(out, p, b" column ");
            append_u32(out, p, col as u32)
        }
    }
}

/// The stable "compile failed for <name>" reply line, with the reason:
/// `error: compile failed for <name> (<part>): <why>` — `part` says which
/// body of the declaration (`the body`, `rule 2 when`, …; empty for none) and
/// `body` is its span in the document `src`.
pub fn compile_failed(
    out: &mut [u8],
    name: &[u8],
    part: &[u8],
    why: CompileWhy,
    src: &[u8],
    body: Span,
) -> usize {
    let mut p = append(out, 0, b"error: compile failed for ");
    p = append(out, p, name);
    if !part.is_empty() {
        p = append(out, p, b" (");
        p = append(out, p, part);
        p = append(out, p, b")");
    }
    p = append(out, p, b": ");
    p = append_compile_why(out, p, why, src, body.start as usize);
    append(out, p, b"\n")
}

/// The reply line for a graph stage the registry refused ([`RegError`]):
/// `error: <what><name>' did not compile[ (<part>)]: <why>`. The call compiled
/// `items` sources and `body` is the document span of the one the refusal
/// names ([`RegError::item`]); with more than one the part is named — a
/// decision's `rule k when`, `rule k result`, or `the default` for the last.
#[allow(
    clippy::too_many_arguments,
    reason = "a flat reply renderer over the caller's buffers: the refusal, its document and the body it names"
)]
pub fn reg_refused(
    out: &mut [u8],
    what: &[u8],
    name: &[u8],
    e: RegError,
    src: &[u8],
    items: usize,
    body: Span,
) -> usize {
    let mut p = append(out, 0, b"error: ");
    p = append(out, p, what);
    p = append(out, p, name);
    p = append(out, p, b"' did not compile");
    if let Some(i) = e.item().map(|i| i as usize).filter(|_| items > 1) {
        let mut part = [0u8; 24];
        let q = if i + 1 == items {
            append(&mut part, 0, b"the default")
        } else {
            rule_part(
                &mut part,
                i / 2,
                if i % 2 == 0 { b" when" } else { b" result" },
            )
        };
        p = append(out, p, b" (");
        p = append(out, p, &part[..q]);
        p = append(out, p, b")");
    }
    p = append(out, p, b": ");
    p = append_reg_why(out, p, e, src, body.start as usize);
    append(out, p, b"\n")
}

/// Append why the registry refused a compile ([`RegError`]); a source-level
/// refusal is placed in `text` at `base` as [`append_celc_fault`] does.
pub fn append_reg_why(out: &mut [u8], at: usize, e: RegError, text: &[u8], base: usize) -> usize {
    match e {
        RegError::Compile { fault, .. } => append_celc_fault(out, at, fault, text, base),
        RegError::Lower(l) => append_compile_why(out, at, CompileWhy::Lower(l), text, base),
        RegError::Pack(_) => append(out, at, b"the compiled programs do not fit their container"),
        RegError::NotAMessage(_) => append(out, at, b"it must construct a message"),
        RegError::NotBool(_) => append(out, at, b"a `when` must be a bool"),
        RegError::Capacity => append(out, at, b"a compile buffer is too small for it"),
        RegError::TooManyItems => append(out, at, b"too many stages or rules"),
        RegError::Scratch(_) => append(out, at, b"it builds more strings than STAGE_SCRATCH_CAP"),
    }
}

/// `rule <k><what>` into `buf` — the part name of one decision rule's body.
pub fn rule_part(buf: &mut [u8; 24], k: usize, what: &[u8]) -> usize {
    let q = append(buf, 0, b"rule ");
    let q = append_u32(buf, q, k.min(u32::MAX as usize) as u32);
    append(buf, q, what)
}

/// `Some(floor)` when `code` builds more than `cap`, an engine's stage scratch,
/// on every record that lets it finish ([`scratch_floor`]): the program can
/// never complete there, so it is refused when it is authored, with the
/// numbers, rather than at load or per record. `author` checks against the
/// largest arena ([`STAGE_SCRATCH_HOST`]), since what it seals runs on any
/// target, and `graph` against its target's ([`stage_scratch_cap_for`]).
pub fn scratch_over(code: &[u8], cap: usize) -> Option<usize> {
    let f = scratch_floor(code);
    (f > cap).then_some(f)
}

/// The stable reply line for a program [`scratch_over`] refuses: what it is,
/// the floor, and the arena.
pub fn scratch_refused(
    out: &mut [u8],
    name: &[u8],
    what: &[u8],
    floor: usize,
    cap: usize,
) -> usize {
    let mut p = append(out, 0, b"error: ");
    p = append(out, p, name);
    p = append(out, p, b": ");
    p = append(out, p, what);
    p = append(out, p, b" builds at least ");
    p = append_u32(out, p, floor.min(u32::MAX as usize) as u32);
    p = append(
        out,
        p,
        b" B of strings on any record; a stage's scratch arena (STAGE_SCRATCH_CAP) holds ",
    );
    p = append_u32(out, p, cap.min(u32::MAX as usize) as u32);
    append(out, p, b" B\n")
}

/// The scratch floor of the flat checked IR `ir`, lowered into `code`, when it
/// passes `cap`. A program that does not lower is the engine's to refuse at
/// load, so it is not this check's.
fn ir_floor_over(ir: &[u8], code: &mut [u8], cap: usize) -> Option<usize> {
    let (n, _) = lower_flat(ir, code).ok()?;
    scratch_over(code.get(..n)?, cap)
}

/// The first program of an aggregation IR container (`pack_agg_ir_def`) whose
/// scratch floor passes its arena on a target of `class`: `(part, floor, cap)`,
/// part 0 the key, 1 the event time, 2 the emit, and 3 on an operator's
/// selector or filter. The key, time, selectors and filters share
/// [`AGG_EVENT_SCRATCH`]; the emit has [`agg_emit_scratch_for`].
fn agg_floor_over(agg_ir: &[u8], code: &mut [u8], class: u8) -> Option<(u8, usize, usize)> {
    let prog = |at: usize| -> Option<(&[u8], usize)> {
        let n = u16::from_le_bytes([*agg_ir.get(at)?, *agg_ir.get(at + 1)?]) as usize;
        Some((agg_ir.get(at + 2..at + 2 + n)?, at + 2 + n))
    };
    let check = |ir: &[u8], code: &mut [u8], cap: usize| {
        if ir.is_empty() {
            None
        } else {
            ir_floor_over(ir, code, cap)
        }
    };
    let mut at = 36usize;
    for part in 0..3u8 {
        let (ir, next) = prog(at)?;
        let cap = if part == 2 {
            agg_emit_scratch_for(class)
        } else {
            AGG_EVENT_SCRATCH
        };
        if let Some(f) = check(ir, code, cap) {
            return Some((part, f, cap));
        }
        at = next;
    }
    let nops = *agg_ir.get(at)? as usize;
    at += 1;
    for _ in 0..nops {
        at += 1 + def_op_param_len(*agg_ir.get(at)?);
        for _ in 0..2 {
            let (ir, next) = prog(at)?;
            if let Some(f) = check(ir, code, AGG_EVENT_SCRATCH) {
                return Some((3, f, AGG_EVENT_SCRATCH));
            }
            at = next;
        }
    }
    None
}

/// The stable reply line for an aggregation program whose literals alone
/// pass its arena.
fn agg_scratch_refused(out: &mut [u8], name: &[u8], part: u8, floor: usize, cap: usize) -> usize {
    let what: &[u8] = match part {
        0 => b"the key",
        1 => b"the event_time",
        2 => b"the emit",
        _ => b"an operator",
    };
    let mut p = append(out, 0, b"error: ");
    p = append(out, p, name);
    p = append(out, p, b": ");
    p = append(out, p, what);
    p = append(out, p, b" builds at least ");
    p = append_u32(out, p, floor.min(u32::MAX as usize) as u32);
    p = append(out, p, b" B of strings on any record; its arena holds ");
    p = append_u32(out, p, cap.min(u32::MAX as usize) as u32);
    append(out, p, b" B\n")
}

pub fn agg_kind_to_op(kind: u8) -> i32 {
    match kind {
        AGG_SUM => OP_SUM,
        AGG_COUNT => OP_COUNT,
        AGG_AVG => OP_AVG,
        AGG_MIN => OP_MIN,
        AGG_MAX => OP_MAX,
        AGG_DISTINCT => OP_DISTINCT,
        AGG_TOPK => OP_TOPK,
        _ => OP_QUANTILE,
    }
}
/// A plan operator kind (`plan_core::AGG_*`) as the engine container's kind byte
/// (`agg_core::agg_op_read`: 0 Count, 1 Sum, 2 Min, 3 Max, 4 Avg, 5 Distinct,
/// 6 TopK, 7 Quantile). The two numberings differ, as the proto's does from both.
pub fn agg_kind_to_container(kind: u8) -> u8 {
    match kind {
        AGG_COUNT => 0,
        AGG_SUM => 1,
        AGG_MIN => 2,
        AGG_MAX => 3,
        AGG_AVG => 4,
        AGG_DISTINCT => 5,
        AGG_TOPK => 6,
        _ => 7,
    }
}

/// The kind a LOCAL declaration named `symbol` was declared as, or `None`
/// when the document declares nothing by that name. A map's predicate is
/// sealed as an Expression; the iteration is the calling Stage's MapSpec.
pub fn declared_kind(arena: &PlanArena, doc: &Doc, src: &[u8], symbol: &[u8]) -> Option<i32> {
    for i in 0..doc.n_expressions {
        if arena.expressions[i].name.of(src) == symbol {
            return Some(KIND_EXPRESSION);
        }
    }
    for i in 0..doc.n_transformations {
        if arena.transformations[i].name.of(src) == symbol {
            return Some(KIND_TRANSFORMATION);
        }
    }
    for i in 0..doc.n_decisions {
        if arena.decisions[i].name.of(src) == symbol {
            return Some(KIND_DECISION);
        }
    }
    for i in 0..doc.n_aggregations {
        if arena.aggregations[i].name.of(src) == symbol {
            return Some(KIND_AGGREGATION);
        }
    }
    if find_map(arena, doc, src, symbol).is_some() {
        return Some(KIND_EXPRESSION);
    }
    None
}

/// The local symbol a stage target names: the bare name, or `<pkg>.<name>`
/// for this document's own package. `None` for a name in another package,
/// which a document cannot resolve (and so cannot type or lower).
pub fn local_target<'a>(target: &'a [u8], pkg: &[u8]) -> Option<&'a [u8]> {
    let (tp, ts) = split_qname(target);
    if tp.is_empty() || tp == pkg {
        Some(ts)
    } else {
        None
    }
}

/// A transformation's guards: `requires` names, then `ensures` names.
pub fn n_guards(f: &FnDecl) -> usize {
    f.n_requires as usize + f.n_ensures as usize
}

/// Guard `k` of `f` (its `requires` first, then its `ensures`): the
/// expression it names, and whether it is an `ensures`. The expression must
/// be one this document declares, take the type it guards (the input for
/// `requires`, the output for `ensures`) and yield a bool; `Err(ensures)`
/// says it does not.
pub fn guard_decl(
    arena: &PlanArena,
    doc: &Doc,
    src: &[u8],
    f: &FnDecl,
    k: usize,
) -> Result<(FnDecl, bool), bool> {
    let ensures = k >= f.n_requires as usize;
    let name = arena.args[f.first_guard as usize + k].of(src);
    let guarded = if ensures { f.result_type } else { f.param_type };
    (0..doc.n_expressions)
        .map(|i| arena.expressions[i])
        .find(|e| {
            e.name.of(src) == name
                && e.param_type.of(src) == guarded.of(src)
                && e.result_type.of(src) == b"bool"
        })
        .map(|e| (e, ensures))
        .ok_or(ensures)
}

/// Why guard `k` of transformation `f` was refused (see [`guard_decl`]).
pub fn guard_refused(
    out: &mut [u8],
    arena: &PlanArena,
    src: &[u8],
    f: &FnDecl,
    k: usize,
    ensures: bool,
) -> (usize, i32) {
    let mut p = append(out, 0, b"error: transformation '");
    p = append(out, p, f.name.of(src));
    p = append(
        out,
        p,
        if ensures {
            b"' ensures '"
        } else {
            b"' requires '"
        },
    );
    p = append(out, p, arena.args[f.first_guard as usize + k].of(src));
    p = append(
        out,
        p,
        b"', which must name an expression of this document taking ",
    );
    p = append(
        out,
        p,
        if ensures {
            f.result_type.of(src)
        } else {
            f.param_type.of(src)
        },
    );
    (append(out, p, b" and yielding bool\n"), 1)
}

/// The input type of a stage that joins a compute run — a call on a
/// transformation or a map — or `None` for every other stage (a decision, an
/// aggregation, an effect, or a name the document does not declare).
fn run_stage_input(
    arena: &PlanArena,
    doc: &Doc,
    src: &[u8],
    pkg: &[u8],
    st: &StageDecl,
) -> Option<Span> {
    if st.kind == STAGE_EFFECT {
        return None;
    }
    let ts = local_target(st.target.of(src), pkg)?;
    if let Some(f) = (0..doc.n_transformations)
        .map(|i| arena.transformations[i])
        .find(|f| f.name.of(src) == ts)
    {
        return Some(f.param_type);
    }
    find_map(arena, doc, src, ts).map(|m| m.param_type)
}

/// The resource named `name` (as an effect writes it), if declared.
pub fn resource_named(
    arena: &PlanArena,
    doc: &Doc,
    src: &[u8],
    name: &[u8],
) -> Option<ResourceDecl> {
    (0..doc.n_resources)
        .map(|i| arena.resources[i])
        .find(|r| r.name.of(src) == name)
}

/// Operation `op` of resource `r`'s contract, if it declares one.
pub fn contract_op(
    arena: &PlanArena,
    src: &[u8],
    r: &ResourceDecl,
    op: &[u8],
) -> Option<ResourceOpDecl> {
    arena
        .resource_ops
        .iter()
        .skip(r.first_op as usize)
        .take(r.n_ops as usize)
        .find(|o| o.name.of(src) == op)
        .copied()
}

/// An effect names a resource the document declares, whose contract declares
/// the operation it asks: the contract is what types the effect.
/// `Some` is the refusal.
fn effect_refused(
    out: &mut [u8],
    arena: &PlanArena,
    doc: &Doc,
    src: &[u8],
    st: &StageDecl,
) -> Option<(usize, i32)> {
    let Some(r) = resource_named(arena, doc, src, st.target.of(src)) else {
        let mut p = append(out, 0, b"error: effect '");
        p = append(out, p, st.name.of(src));
        p = append(out, p, b"' names resource '");
        p = append(out, p, st.target.of(src));
        p = append(out, p, b"', which the document does not declare\n");
        return Some((p, 1));
    };
    if !r.contract {
        let mut p = append(out, 0, b"error: effect '");
        p = append(out, p, st.name.of(src));
        p = append(out, p, b"' asks resource '");
        p = append(out, p, st.target.of(src));
        p = append(
            out,
            p,
            b"', which has no contract; declare its operations\n",
        );
        return Some((p, 1));
    }
    if contract_op(arena, src, &r, st.operation.of(src)).is_some() {
        return None;
    }
    let mut p = append(out, 0, b"error: effect '");
    p = append(out, p, st.name.of(src));
    p = append(out, p, b"' names no operation of resource '");
    p = append(out, p, st.target.of(src));
    p = append(out, p, b"''s contract\n");
    Some((p, 1))
}

/// The reserved fields a raw operation's types may declare beside the body:
/// the carry never leaves the requester, and the status is the exchange's.
const RAW_REQUEST: &[u32] = &[CARRY_FIELD];
const RAW_RESPONSE: &[u32] = &[CARRY_FIELD, EXCHANGE_STATUS_FIELD];

/// The number of the one field of message `ty` a raw body is, `beside` the
/// reserved fields named: a string or bytes field, and the only other one.
fn raw_body_field(
    arena: &PlanArena,
    doc: &Doc,
    src: &[u8],
    ty: &[u8],
    beside: &[u32],
) -> Option<u32> {
    let m = (0..doc.n_messages)
        .map(|i| arena.messages[i])
        .find(|m| m.name.of(src) == ty)?;
    let mut fields = arena.fields[m.first_field as usize..][..m.n_fields as usize]
        .iter()
        .filter(|f| !beside.contains(&f.number));
    let f = fields.next()?;
    let text = matches!(f.ty.of(src), b"string" | b"bytes");
    (text && fields.next().is_none()).then_some(f.number)
}

/// The first declaration whose parameter is not a message the document
/// declares. A record is a message, and every body reads one: a parameter of
/// another type would seal a body no stage can run. `author` and `graph` both
/// check it.
fn parameters_refused(
    out: &mut [u8],
    arena: &PlanArena,
    doc: &Doc,
    src: &[u8],
) -> Option<(usize, i32)> {
    let declared =
        |ty: Span| (0..doc.n_messages).any(|i| arena.messages[i].name.of(src) == ty.of(src));
    let refuse = |out: &mut [u8], what: &[u8], name: Span, ty: Span| {
        let mut p = append(out, 0, b"error: ");
        p = append(out, p, what);
        p = append(out, p, b" '");
        p = append(out, p, name.of(src));
        p = append(out, p, b"' reads ");
        p = append(out, p, ty.of(src));
        p = append(
            out,
            p,
            b"; a parameter is a message the document declares\n",
        );
        Some((p, 1))
    };
    for f in (0..doc.n_expressions).map(|i| arena.expressions[i]) {
        if !declared(f.param_type) {
            return refuse(out, b"expression", f.name, f.param_type);
        }
    }
    for f in (0..doc.n_transformations).map(|i| arena.transformations[i]) {
        if !declared(f.param_type) {
            return refuse(out, b"transformation", f.name, f.param_type);
        }
    }
    for d in (0..doc.n_decisions).map(|i| arena.decisions[i]) {
        if !declared(d.input_type) {
            return refuse(out, b"decision", d.name, d.input_type);
        }
    }
    for a in (0..doc.n_aggregations).map(|i| arena.aggregations[i]) {
        if !declared(a.input_type) {
            return refuse(out, b"aggregation", a.name, a.input_type);
        }
    }
    for m in (0..doc.n_maps).map(|i| arena.maps[i]) {
        if !declared(m.param_type) {
            return refuse(out, b"map", m.name, m.param_type);
        }
    }
    for pl in (0..doc.n_pipelines).map(|i| arena.pipelines[i]) {
        if !declared(pl.input_type) {
            return refuse(out, b"pipeline", pl.name, pl.input_type);
        }
    }
    None
}

/// The first contract of the document that cannot be sealed: more operations
/// than [`MAX_RESOURCE_OPS`], an operation declared twice, a method that asks
/// no exchange, a type the document does not declare, or a raw body no one
/// field of its type holds. `author` and `graph`
/// both check it, so a document one refuses the other does too.
fn contracts_refused(
    out: &mut [u8],
    arena: &PlanArena,
    doc: &Doc,
    src: &[u8],
) -> Option<(usize, i32)> {
    for res in (0..doc.n_resources).map(|i| arena.resources[i]) {
        if !res.contract {
            continue;
        }
        if res.n_ops as usize > MAX_RESOURCE_OPS {
            return Some((
                append(out, 0, b"error: too many operations in one resource\n"),
                1,
            ));
        }
        let ops = &arena.resource_ops[res.first_op as usize..][..res.n_ops as usize];
        for (k, o) in ops.iter().enumerate() {
            if binding_method(o.method.of(src)).is_none() {
                let mut p = append(out, 0, b"error: resource '");
                p = append(out, p, res.name.of(src));
                p = append(out, p, b"' operation '");
                p = append(out, p, o.name.of(src));
                p = append(out, p, b"' asks '");
                p = append(out, p, o.method.of(src));
                p = append(
                    out,
                    p,
                    b"', which is none of PUBLISH, CALL and an HTTP method asking a call\n",
                );
                return Some((p, 1));
            }
            for ty in [o.request, o.response] {
                if !(0..doc.n_messages).any(|i| arena.messages[i].name.of(src) == ty.of(src)) {
                    let mut p = append(out, 0, b"error: resource '");
                    p = append(out, p, res.name.of(src));
                    p = append(out, p, b"' operation '");
                    p = append(out, p, o.name.of(src));
                    p = append(out, p, b"' carries ");
                    p = append(out, p, ty.of(src));
                    p = append(out, p, b", which the document does not declare\n");
                    return Some((p, 1));
                }
            }
            for (ty, beside) in [(o.request, RAW_REQUEST), (o.response, RAW_RESPONSE)] {
                if o.raw && raw_body_field(arena, doc, src, ty.of(src), beside).is_none() {
                    let mut p = append(out, 0, b"error: resource '");
                    p = append(out, p, res.name.of(src));
                    p = append(out, p, b"' operation '");
                    p = append(out, p, o.name.of(src));
                    p = append(out, p, b"' is raw, and ");
                    p = append(out, p, ty.of(src));
                    p = append(
                        out,
                        p,
                        b" does not declare exactly one string or bytes field as the body\n",
                    );
                    return Some((p, 1));
                }
            }
            if ops[..k].iter().any(|x| x.name.of(src) == o.name.of(src)) {
                let mut p = append(out, 0, b"error: resource '");
                p = append(out, p, res.name.of(src));
                p = append(out, p, b"' declares operation '");
                p = append(out, p, o.name.of(src));
                return Some((append(out, p, b"' twice\n"), 1));
            }
        }
    }
    None
}

/// The types a call to `symbol` reads and yields, when it names a
/// transformation, map, decision or aggregation of the document.
fn call_types(arena: &PlanArena, doc: &Doc, src: &[u8], symbol: &[u8]) -> Option<(Span, Span)> {
    if let Some(f) = transformation_named(arena, doc, src, symbol) {
        return Some((f.param_type, f.result_type));
    }
    if let Some(m) = find_map(arena, doc, src, symbol) {
        return Some((m.param_type, m.result_type));
    }
    if let Some(d) = (0..doc.n_decisions)
        .map(|i| arena.decisions[i])
        .find(|d| d.name.of(src) == symbol)
    {
        return Some((d.input_type, d.output_type));
    }
    (0..doc.n_aggregations)
        .map(|i| arena.aggregations[i])
        .find(|a| a.name.of(src) == symbol)
        .map(|a| (a.input_type, a.output_type))
}

/// The types stage `st` reads and yields, where the document says: a call's
/// from its target's declaration, an effect's from its resource's contract
/// operation. `None` for a stage another check refuses.
fn stage_types(
    arena: &PlanArena,
    doc: &Doc,
    src: &[u8],
    pkg: &[u8],
    st: &StageDecl,
) -> Option<(Span, Span)> {
    if st.kind == STAGE_EFFECT {
        let r = resource_named(arena, doc, src, st.target.of(src))?;
        return contract_op(arena, src, &r, st.operation.of(src)).map(|o| (o.request, o.response));
    }
    call_types(arena, doc, src, local_target(st.target.of(src), pkg)?)
}

/// The name stage `st` reads, as the pipeline writes its argument; empty for
/// a call with none.
fn stage_argument<'a>(arena: &PlanArena, src: &'a [u8], st: &StageDecl) -> &'a [u8] {
    if st.kind == STAGE_EFFECT {
        st.arg0.of(src)
    } else if st.n_args > 0 {
        arena.args[st.first_arg as usize].of(src)
    } else {
        b""
    }
}

/// Where pipeline `pl` is not a straight line of typed stages. The graph
/// hands each stage what the stage before it yields, and answers with what the
/// last one yields, so a document that names any other value describes a
/// pipeline that would not run as written. The first stage reads the
/// parameter; each is handed the type it reads; and the last yields the
/// pipeline's result type. `author` and `graph` both check it.
fn flow_refused(
    out: &mut [u8],
    arena: &PlanArena,
    doc: &Doc,
    src: &[u8],
    pkg: &[u8],
    pl: &PipelineDecl,
) -> Option<(usize, i32)> {
    const LINE: &[u8] = b"'; a pipeline is a straight line\n";
    let first = pl.first_stage as usize;
    let n = (pl.n_stages as usize).min(MAX_PIPELINE_STAGES);
    // What the next stage is handed: the name the document gives it, and its
    // type where a declaration says one.
    let mut name = pl.port_name;
    let mut holds = Some(pl.input_type);
    for k in 0..n {
        let st = arena.stages[first + k];
        // A stage carries one binding; a call naming more arguments, or none,
        // would be sealed as a different call.
        if st.kind != STAGE_EFFECT && st.n_args != 1 {
            return Some((
                append(out, 0, b"error: a call takes exactly one argument\n"),
                1,
            ));
        }
        let arg = stage_argument(arena, src, &st);
        if arg != name.of(src) {
            let mut p = append(out, 0, b"error: stage '");
            p = append(out, p, st.name.of(src));
            p = append(out, p, b"' reads '");
            p = append(out, p, arg);
            p = append(out, p, b"', and is handed '");
            p = append(out, p, name.of(src));
            return Some((append(out, p, LINE), 1));
        }
        let types = stage_types(arena, doc, src, pkg, &st);
        if let (Some(has), Some((reads, _))) = (holds, types) {
            if has.of(src) != reads.of(src) {
                let mut p = append(out, 0, b"error: stage '");
                p = append(out, p, st.name.of(src));
                p = append(out, p, b"' reads a ");
                p = append(out, p, reads.of(src));
                p = append(out, p, b", and '");
                p = append(out, p, arg);
                p = append(out, p, b"' is a ");
                p = append(out, p, has.of(src));
                return Some((append(out, p, b"\n"), 1));
            }
        }
        name = st.name;
        holds = types.map(|t| t.1);
    }
    let ret = pl.return_stage.of(src);
    if ret != name.of(src) {
        let mut p = append(out, 0, b"error: pipeline '");
        p = append(out, p, pl.name.of(src));
        p = append(out, p, b"' returns '");
        p = append(out, p, ret);
        p = append(out, p, b"', and ends at '");
        p = append(out, p, name.of(src));
        return Some((append(out, p, LINE), 1));
    }
    match holds {
        Some(t) if t.of(src) != pl.output_type.of(src) => {
            let mut p = append(out, 0, b"error: pipeline '");
            p = append(out, p, pl.name.of(src));
            p = append(out, p, b"' yields a ");
            p = append(out, p, pl.output_type.of(src));
            p = append(out, p, b", and returns '");
            p = append(out, p, ret);
            p = append(out, p, b"', a ");
            p = append(out, p, t.of(src));
            Some((append(out, p, b"\n"), 1))
        }
        _ => None,
    }
}

/// The refusal for an aggregation the lanes of `target` cannot hold (the
/// largest target's when `target` is empty): more window panes a key than a
/// lane holds, so a window would be left short, or more operators than an
/// instance holds.
fn agg_fit_refused(
    out: &mut [u8],
    src: &[u8],
    ag: &AggregationDecl,
    arena: &PlanArena,
    target: &[u8],
) -> Option<(usize, i32)> {
    let class = if target.is_empty() {
        CLASS_HOST
    } else {
        target_class_of(target)
    };
    let step = if ag.window_step_ms > 0 {
        ag.window_step_ms
    } else {
        ag.window_size_ms
    };
    let need = agg_panes_needed(ag.window_size_ms, step, ag.lateness_ms, ag.horizon_ms);
    let ops = &arena.operators[ag.first_op as usize..][..ag.n_ops as usize];
    let rolling = ag.window_kind == WINDOW_ROLLING;
    let values = ops.iter().filter(|o| o.kind != AGG_COUNT).count();
    let kept = agg_rolling_events_for(class, values);
    let (what, have, hold): (&[u8], i64, usize) = if rolling && ag.window_events as usize > kept {
        (
            b" events a key, and with its operators a lane",
            i64::from(ag.window_events),
            kept,
        )
    } else if !rolling && need > agg_panes_for(class) as i64 {
        (
            b" window panes a key, (size + lateness + horizon) / step, and a lane",
            need,
            agg_panes_for(class),
        )
    } else if ag.n_ops as usize > agg_ops_for(class) {
        (
            b" operators, and an instance",
            ag.n_ops as i64,
            agg_ops_for(class),
        )
    } else if ag.max_lanes as usize > agg_lanes_for(class) {
        (
            b" lanes, and an instance",
            i64::from(ag.max_lanes),
            agg_lanes_for(class),
        )
    } else {
        // What its lanes checkpoint at most, as the engine bounds it at load
        // (`AggSpec::check`).
        let lane = if rolling {
            agg_ckpt_rolling_lane(
                ag.window_events as usize * agg_rolling_entry_words(values),
                agg_ops_for(class),
                agg_coll_for(class),
            )
        } else {
            let cell = ops
                .iter()
                .any(|o| matches!(o.kind, AGG_DISTINCT | AGG_TOPK | AGG_QUANTILE));
            agg_ckpt_window_lane(
                need as usize,
                ag.n_ops as usize,
                if cell { agg_coll_for(class) } else { 0 },
            )
        };
        let bytes = agg_ckpt_bytes(ag.max_lanes as usize, lane);
        if bytes <= agg_ckpt_max_for(class) {
            return None;
        }
        (
            b" bytes to checkpoint its lanes, and an instance",
            bytes as i64,
            agg_ckpt_max_for(class),
        )
    };
    let mut p = append(out, 0, b"error: aggregation '");
    p = append(out, p, ag.name.of(src));
    p = append(out, p, b"' needs ");
    p = append_u32(out, p, have.min(u32::MAX as i64) as u32);
    p = append(out, p, what);
    p = limit_on(out, p, target, b" holds ", hold);
    Some((append(out, p, b"\n"), 1))
}

/// `<verb>at most <n>` (the largest target's), or ` on <target><verb><n>`.
fn limit_on(out: &mut [u8], p: usize, target: &[u8], verb: &[u8], n: usize) -> usize {
    let mut p = p;
    if !target.is_empty() {
        p = append(out, p, b" on ");
        p = append(out, p, target);
    }
    p = append(out, p, verb);
    if target.is_empty() {
        p = append(out, p, b"at most ");
    }
    append_u32(out, p, n as u32)
}

/// The refusal for an instance whose loaded program, `n` bytes, passes the
/// `room` an instance on `target` loads.
fn too_large_for(
    out: &mut [u8],
    what: &[u8],
    name: &[u8],
    n: usize,
    room: usize,
    target: &[u8],
) -> usize {
    let mut p = append(out, 0, b"error: ");
    p = append(out, p, what);
    p = append(out, p, name);
    p = append(out, p, b"' needs ");
    p = append_u32(out, p, n.min(u32::MAX as usize) as u32);
    p = append(out, p, b" bytes, and an instance");
    p = limit_on(out, p, target, b" loads ", room);
    append(out, p, b"\n")
}

/// The transformation named `symbol`, if the document declares one.
pub fn transformation_named(
    arena: &PlanArena,
    doc: &Doc,
    src: &[u8],
    symbol: &[u8],
) -> Option<FnDecl> {
    (0..doc.n_transformations)
        .map(|i| arena.transformations[i])
        .find(|f| f.name.of(src) == symbol)
}

/// Why guard `k` of a transformation did not become a guard stage.
pub enum GuardStageError {
    /// It names no bool expression over the type it guards.
    Undeclared(bool),
    /// Its expression did not compile.
    Compile(CompileWhy, Span),
}

impl GuardStageError {
    fn refuse(
        self,
        out: &mut [u8],
        arena: &PlanArena,
        src: &[u8],
        f: &FnDecl,
        k: usize,
    ) -> (usize, i32) {
        match self {
            GuardStageError::Undeclared(ensures) => guard_refused(out, arena, src, f, k, ensures),
            GuardStageError::Compile(why, body) => {
                let mut p = append(out, 0, b"error: guard '");
                p = append(out, p, arena.args[f.first_guard as usize + k].of(src));
                p = append(out, p, b"' did not compile: ");
                p = append_compile_why(out, p, why, src, body.start as usize);
                (append(out, p, b"\n"), 1)
            }
        }
    }
}

/// Guard `k` of transformation `f` as a guard stage's flat checked IR in
/// `out`: its expression's bool body over the type it guards. Returns the
/// IR's length.
fn guard_stage(
    arena: &PlanArena,
    doc: &Doc,
    src: &[u8],
    schema: &[u8],
    f: &FnDecl,
    k: usize,
    out: &mut [u8],
) -> Result<usize, GuardStageError> {
    let (g, _) = guard_decl(arena, doc, src, f, k).map_err(GuardStageError::Undeclared)?;
    let mut params = [0u8; 256];
    let plen = plan_params_text(src, g.param_name, g.param_type, &mut params)
        .map_err(|_| GuardStageError::Compile(CompileWhy::Lower(LowerError::Overflow), g.body))?;
    compile_bool_ir(schema, &params[..plen], g.body.of(src), out)
        .map_err(|w| GuardStageError::Compile(w, g.body))
}

/// Why a stage's `else` route was refused.
#[derive(Clone, Copy)]
pub enum RouteWhy {
    /// The failing stage is a decision, an aggregation or an effect, each its
    /// own instance with no stage of its run to continue from.
    NotRoutable,
    /// The route names no later stage of the pipeline.
    NoLaterStage,
    /// A decision, an aggregation or an effect lies between the two, so the
    /// stage routed to runs in another instance.
    LeavesRun,
    /// The stage routed to reads a different type from the one the failed
    /// stage read, which is what it is handed.
    TypeMismatch,
    /// The failed stage's transformation has `ensures` guards, which read its
    /// output, and the stage routed to reads a different type: a failing
    /// `ensures` would hand it the output.
    EnsuresTypeMismatch,
}

/// Stage `k` of `pl`'s failure route, as the index within the pipeline of the
/// stage it continues from, or `None` for a stage without one. The stage
/// routed to must be later, in the same compute run, and read the type the
/// failed stage read, since that input is what it is handed.
pub fn route_target(
    arena: &PlanArena,
    doc: &Doc,
    src: &[u8],
    pkg: &[u8],
    pl: &PipelineDecl,
    k: usize,
) -> Result<Option<usize>, RouteWhy> {
    let first = pl.first_stage as usize;
    let st = arena.stages[first + k];
    if st.on_failure.is_empty() {
        return Ok(None);
    }
    let input = run_stage_input(arena, doc, src, pkg, &st).ok_or(RouteWhy::NotRoutable)?;
    let n = pl.n_stages as usize;
    let t = (k + 1..n)
        .find(|&j| arena.stages[first + j].name.of(src) == st.on_failure.of(src))
        .ok_or(RouteWhy::NoLaterStage)?;
    let mut target_input = input;
    for j in k + 1..=t {
        target_input = run_stage_input(arena, doc, src, pkg, &arena.stages[first + j])
            .ok_or(RouteWhy::LeavesRun)?;
    }
    if target_input.of(src) != input.of(src) {
        return Err(RouteWhy::TypeMismatch);
    }
    let ensures_reads = local_target(st.target.of(src), pkg)
        .and_then(|ts| transformation_named(arena, doc, src, ts))
        .filter(|f| f.n_ensures > 0)
        .map(|f| f.result_type);
    if ensures_reads.is_some_and(|out| out.of(src) != input.of(src)) {
        return Err(RouteWhy::EnsuresTypeMismatch);
    }
    Ok(Some(t))
}

/// The refusal for stage `st`'s route.
pub fn route_refused(out: &mut [u8], src: &[u8], st: &StageDecl, why: RouteWhy) -> (usize, i32) {
    let mut p = append(out, 0, b"error: stage '");
    p = append(out, p, st.name.of(src));
    if let RouteWhy::NotRoutable = why {
        p = append(
            out,
            p,
            b"' has a failure route, which only a transformation or map stage can take\n",
        );
        return (p, 1);
    }
    p = append(out, p, b"' routes to '");
    p = append(out, p, st.on_failure.of(src));
    p = match why {
        RouteWhy::NoLaterStage => {
            append(out, p, b"', which is not a later stage of the pipeline\n")
        }
        RouteWhy::LeavesRun => append(
            out,
            p,
            b"' past a decision, aggregation or effect; a route stays within one compute run\n",
        ),
        RouteWhy::EnsuresTypeMismatch => append(
            out,
            p,
            b"', but an ensures guard reads what the call yields, a different type; \
              a failing guard hands its route what it read\n",
        ),
        _ => append(
            out,
            p,
            b"', which reads a different type; it is handed what the failed stage read\n",
        ),
    };
    (p, 1)
}

/// The map declaration named `symbol`, if the document declares one.
pub fn find_map(arena: &PlanArena, doc: &Doc, src: &[u8], symbol: &[u8]) -> Option<MapDecl> {
    (0..doc.n_maps)
        .map(|i| arena.maps[i])
        .find(|m| m.name.of(src) == symbol)
}

/// The parameters a map's predicate is compiled against: its element and the
/// record — `e:E,r:T`, in the order the map stage passes them.
fn map_params_text(src: &[u8], d: &MapDecl, out: &mut [u8]) -> Result<usize, ()> {
    let mut p = 0usize;
    let put = |b: &[u8], out: &mut [u8], p: &mut usize| -> Result<(), ()> {
        let dst = out.get_mut(*p..*p + b.len()).ok_or(())?;
        for (x, y) in dst.iter_mut().zip(b.iter()) {
            *x = *y;
        }
        *p += b.len();
        Ok(())
    };
    put(d.elem_name.of(src), out, &mut p)?;
    put(b":", out, &mut p)?;
    put(schema_type_name(d.elem_type.of(src)), out, &mut p)?;
    put(b",", out, &mut p)?;
    put(d.param_name.of(src), out, &mut p)?;
    put(b":", out, &mut p)?;
    put(schema_type_name(d.param_type.of(src)), out, &mut p)?;
    Ok(p)
}

/// Check a map declaration against the schema and return its container
/// header `[over][max][out_true][out_false][out_unknown]` (see
/// `pipeline_core::MAP_HEADER`). `author` and `graph` both call this, so the
/// two accept and refuse exactly the same maps.
///
/// Refused rather than lowered to something else:
/// * `over`/`count` naming a parameter other than the map's own;
/// * a `max` outside `1..=255` (the header holds it in one byte);
/// * a result type other than the parameter type (the stage emits the record
///   it read, with its counts filled in);
/// * an `over` field that is not a message, or whose message is not the
///   declared element type — the predicate would read one message's fields
///   by another's numbers;
/// * a count field that is not an int, or two counts naming the same field;
/// * any field number above 255 (each header slot is one byte).
fn map_validate(schema: &[u8], src: &[u8], d: &MapDecl) -> Result<[u8; MAP_HEADER], ()> {
    let pn = d.param_name.of(src);
    if d.over_param.of(src) != pn
        || d.count_params.iter().any(|c| c.of(src) != pn)
        || d.max < 1
        || d.max > u8::MAX as i64
        || d.result_type.of(src) != d.param_type.of(src)
    {
        return Err(());
    }
    let body = find_message(schema, schema_type_name(d.param_type.of(src))).ok_or(())?;
    let field = |name: &[u8]| -> Result<(u8, CTy), ()> {
        let (n, ty) = find_field(schema, body, name).map_err(|_| ())?.ok_or(())?;
        if n > u8::MAX as u32 {
            return Err(());
        }
        Ok((n as u8, ty))
    };
    let (over, over_ty) = field(d.over.of(src))?;
    let CTy::Msg(false, ms, me) = over_ty else {
        return Err(());
    };
    if schema.get(ms as usize..me as usize) != Some(schema_type_name(d.elem_type.of(src))) {
        return Err(());
    }
    let mut hdr = [over, d.max as u8, 0, 0, 0];
    for k in 0..3 {
        let (n, ty) = field(d.counts[k].of(src))?;
        if ty != CTy::Int {
            return Err(());
        }
        hdr[2 + k] = n;
    }
    if hdr[2] == hdr[3] || hdr[2] == hdr[4] || hdr[3] == hdr[4] {
        return Err(());
    }
    Ok(hdr)
}

/// Build a map stage's container (`pipeline_core::MAP_HEADER` then the
/// lowered predicate) from its declaration, after [`map_validate`].
pub fn map_container(
    schema: &[u8],
    src: &[u8],
    d: &MapDecl,
    st_ir: &mut [u8],
    out: &mut [u8],
) -> Result<usize, CompileWhy> {
    let full = CompileWhy::Lower(LowerError::Overflow);
    let hdr = map_validate(schema, src, d).map_err(|()| CompileWhy::Map)?;
    let mut params = [0u8; 256];
    let pl = map_params_text(src, d, &mut params).map_err(|()| full)?;
    let code = out.get_mut(MAP_HEADER + 6..).ok_or(full)?;
    let (clen, cost) = compile_bool(schema, &params[..pl], d.when.of(src), st_ir, code)?;
    if clen > u16::MAX as usize {
        return Err(CompileWhy::Lower(LowerError::ProgramTooLong));
    }
    let head = out.get_mut(..MAP_HEADER + 6).ok_or(full)?;
    for (x, y) in head.iter_mut().zip(hdr.iter()) {
        *x = *y;
    }
    // The cost narrowing is proven at compile time in `lower_core`.
    let c = (cost as u32).to_le_bytes();
    let l = (clen as u16).to_le_bytes();
    for (x, y) in head[MAP_HEADER..].iter_mut().zip(c.iter().chain(l.iter())) {
        *x = *y;
    }
    Ok(MAP_HEADER + 6 + clen)
}

pub fn append_plan_reason(out: &mut [u8], at: usize, k: PlanErrorKind) -> usize {
    match k {
        PlanErrorKind::ExpectedPlan => append(out, at, b"expected a `plan` header"),
        PlanErrorKind::ExpectedIdent => append(out, at, b"expected an identifier"),
        PlanErrorKind::ExpectedByte(_) => append(out, at, b"unexpected byte"),
        PlanErrorKind::ExpectedType => append(out, at, b"expected a type"),
        PlanErrorKind::ExpectedInt => append(out, at, b"expected an integer"),
        PlanErrorKind::ExpectedString => append(out, at, b"expected a string"),
        PlanErrorKind::ExpectedArrow => append(out, at, b"expected `->`"),
        PlanErrorKind::UnknownDeclaration => append(out, at, b"unknown declaration"),
        PlanErrorKind::UnknownOperator => append(out, at, b"unknown operator kind"),
        PlanErrorKind::UnterminatedBody => append(out, at, b"unterminated body"),
        PlanErrorKind::TrailingInput => append(out, at, b"content after the plan's closing brace"),
        PlanErrorKind::MissingClause => append(out, at, b"a required clause is missing"),
        PlanErrorKind::TooMany => append(out, at, b"more entries than the plan arena holds"),
        PlanErrorKind::DuplicateClause => {
            append(out, at, b"a clause appears twice in one declaration")
        }
        PlanErrorKind::DuplicateName => append(out, at, b"two declarations share a name"),
        PlanErrorKind::OutOfRange => append(out, at, b"integer out of range for its field"),
        PlanErrorKind::UnsupportedType => {
            append(out, at, b"unsupported type (no double/float scalar)")
        }
        PlanErrorKind::TooManyCollections => append(
            out,
            at,
            b"at most one distinct, topk or quantile operator per aggregation",
        ),
        PlanErrorKind::ExpectedDigest => {
            append(out, at, b"expected `sha256:` and 64 lowercase hex digits")
        }
        PlanErrorKind::RollingWindow => append(
            out,
            at,
            b"a rolling window answers each event once: it takes no trigger, horizon, distinct, topk or quantile",
        ),
        PlanErrorKind::WindowShape => {
            append(out, at, b"a sliding window's step is at most its size")
        }
    }
}

/// The `FieldDescriptorProto.type` a plan field's type is written as:
/// `int` INT64, `uint` UINT64, `bool` BOOL, `string` STRING, `bytes` BYTES,
/// and anything else a message (MESSAGE, with its name in `type_name`).
fn descriptor_type(ty: &[u8]) -> i32 {
    match ty {
        b"int" => 3,
        b"uint" => 4,
        b"bool" => 8,
        b"string" | b"str" => 9,
        b"bytes" => 12,
        _ => 11,
    }
}

/// The plan's message layouts as a `FileDescriptorSet`, in the one order a
/// Schema is written in: one `FileDescriptorProto { package = 2,
/// message_type = 4 }` per package, ascending by package; within it each
/// `DescriptorProto { name = 1, field = 2 }`, ascending by name; within that
/// each `FieldDescriptorProto { name = 1, number = 3, type = 5, type_name = 6 }`,
/// ascending by number. Nothing else of descriptor.proto is written: no file
/// name, and no label, since repetition is a property of the frame, not the declaration. So
/// equal layouts are equal bytes, whatever order the document declares them in.
pub fn plan_schema_closure(
    src: &[u8],
    doc: &Doc,
    arena: &PlanArena,
    out: &mut [u8],
) -> Result<usize, PbError> {
    // Sized by the parser's own tables, so a document that parsed fits.
    let n = doc.n_messages;
    if n > PLAN_MESSAGES {
        return Err(PbError::Overflow);
    }
    // Messages ascending by (package, name); a name splits at its last dot.
    let mut order = [0usize; PLAN_MESSAGES];
    for (k, o) in order.iter_mut().enumerate().take(n) {
        *o = k;
    }
    // `(package, name)`, both slices of the declared name: split by index, so
    // no literal slice enters a comparison a module would lower to a table.
    let key = |k: usize| {
        let q = arena.messages[k].name.of(src);
        let dot = q.iter().rposition(|&c| c == b'.');
        match dot {
            Some(d) => (&q[..d], &q[d + 1..]),
            None => (&q[..0], q),
        }
    };
    for i in 1..n {
        let mut j = i;
        while j > 0 && key(order[j - 1]) > key(order[j]) {
            order.swap(j - 1, j);
            j -= 1;
        }
    }
    let mut w = Pb::new(out);
    let mut i = 0;
    while i < n {
        let (pkg, _) = key(order[i]);
        let file = w.open(1)?;
        w.bytes_field(2, pkg)?;
        while i < n && key(order[i]).0 == pkg {
            let m = arena.messages[order[i]];
            let msg = w.open(4)?;
            w.bytes_field(1, key(order[i]).1)?;
            let nf = m.n_fields as usize;
            if nf > PLAN_FIELDS {
                return Err(PbError::Overflow);
            }
            let mut fo = [0u16; PLAN_FIELDS];
            for (k, o) in fo.iter_mut().enumerate().take(nf) {
                *o = k as u16;
            }
            let num = |k: u16| arena.fields[m.first_field as usize + k as usize].number;
            for a in 1..nf {
                let mut b = a;
                while b > 0 && num(fo[b - 1]) > num(fo[b]) {
                    fo.swap(b - 1, b);
                    b -= 1;
                }
            }
            for &k in fo.iter().take(nf) {
                let f = arena.fields[m.first_field as usize + k as usize];
                let ty = f.ty.of(src);
                let t = descriptor_type(ty);
                let fd = w.open(2)?;
                w.bytes_field(1, f.name.of(src))?;
                w.u64_field(3, u64::from(f.number))?;
                w.i32_field(5, t)?;
                if t == 11 {
                    let tn = w.open(6)?;
                    w.raw(b".")?;
                    w.raw(ty)?;
                    w.close(tn)?;
                }
                w.close(fd)?;
            }
            w.close(msg)?;
            i += 1;
        }
        w.close(file)?;
    }
    Ok(w.len())
}

/// Author every artefact a `.plan` declares: parse it, emit the schema, compile
/// and seal each expression / transformation / decision / pipeline / aggregation,
/// then seal a Plan referencing them all. Pure compute over caller buffers — no
/// ABI, no syscalls — so the host harness drives it directly.
#[allow(
    clippy::too_many_arguments,
    reason = "the CLI State buffers, passed explicitly so the core stays a flat function (`author_document`)"
)]
pub fn author_document(
    src: &[u8],
    arena: &mut PlanArena,
    st_prog: &mut [u8],
    st_code: &mut [u8],
    st_cont: &mut [u8],
    st_scratch: &mut [u8],
    st_pool: &mut CodePool,
    st_out: &mut [u8],
) -> (usize, i32) {
    let mut plan_len = 0;
    let mut digest = [0u8; 32];
    author_into(
        src,
        arena,
        st_prog,
        st_code,
        st_cont,
        st_scratch,
        st_pool,
        st_out,
        &mut plan_len,
        &mut digest,
    )
}

/// [`author_document`], also giving the length of the sealed, unsigned Plan
/// it leaves at the start of `st_cont` (0 when the document seals none), for
/// a caller that signs and activates it.
#[allow(
    clippy::too_many_arguments,
    reason = "author_document's CLI State buffers, unchanged, for a caller that also takes the sealed Plan"
)]
pub fn author_document_sealed(
    src: &[u8],
    arena: &mut PlanArena,
    st_prog: &mut [u8],
    st_code: &mut [u8],
    st_cont: &mut [u8],
    st_scratch: &mut [u8],
    st_pool: &mut CodePool,
    st_out: &mut [u8],
) -> (usize, i32, usize) {
    let mut plan_len = 0;
    let mut digest = [0u8; 32];
    let (n, rc) = author_into(
        src,
        arena,
        st_prog,
        st_code,
        st_cont,
        st_scratch,
        st_pool,
        st_out,
        &mut plan_len,
        &mut digest,
    );
    (n, rc, if rc == 0 { plan_len } else { 0 })
}

/// The digest of the Plan `src` seals, as `author` prints it on its `PLAN`
/// line. A document that does not author is refused with `author`'s reply;
/// one that declares nothing seals no Plan, and is refused.
#[allow(
    clippy::too_many_arguments,
    reason = "author_document's CLI State buffers, unchanged"
)]
pub fn author_plan_digest(
    src: &[u8],
    arena: &mut PlanArena,
    st_prog: &mut [u8],
    st_code: &mut [u8],
    st_cont: &mut [u8],
    st_scratch: &mut [u8],
    st_pool: &mut CodePool,
    st_out: &mut [u8],
) -> Result<[u8; 32], (usize, i32)> {
    let mut plan_len = 0;
    let mut digest = [0u8; 32];
    let (n, rc) = author_into(
        src,
        arena,
        st_prog,
        st_code,
        st_cont,
        st_scratch,
        st_pool,
        st_out,
        &mut plan_len,
        &mut digest,
    );
    if rc != 0 {
        return Err((n, rc));
    }
    if plan_len == 0 {
        return Err((append(st_out, 0, b"error: the document seals no plan\n"), 1));
    }
    Ok(digest)
}

#[allow(
    clippy::too_many_arguments,
    reason = "the CLI State buffers both author entry points share, plus the sealed Plan's length out"
)]
fn author_into(
    src: &[u8],
    arena: &mut PlanArena,
    st_prog: &mut [u8],
    st_code: &mut [u8],
    st_cont: &mut [u8],
    st_scratch: &mut [u8],
    st_pool: &mut CodePool,
    st_out: &mut [u8],
    plan_len: &mut usize,
    plan_digest: &mut [u8; 32],
) -> (usize, i32) {
    // The sealed-artefact table travels with the arena (module state); it is
    // lent to the body apart from the parser's tables, which the body reads
    // while it fills this one, and handed back whatever the outcome.
    let refs = core::mem::take(&mut arena.refs);
    let r = author_with_refs(
        src,
        arena,
        refs,
        st_prog,
        st_code,
        st_cont,
        st_scratch,
        st_pool,
        st_out,
        plan_len,
        plan_digest,
    );
    arena.refs = refs;
    r
}

/// The artefacts the document will seal: its Schema (when it declares a
/// message) and one per expression, transformation, map, decision, pipeline,
/// aggregation and resource contract.
fn sealed_artefact_count(doc: &Doc, arena: &PlanArena) -> usize {
    let contracts = arena.resources[..doc.n_resources]
        .iter()
        .filter(|r| r.contract)
        .count();
    usize::from(doc.n_messages > 0)
        + doc.n_expressions
        + doc.n_transformations
        + doc.n_maps
        + doc.n_decisions
        + doc.n_pipelines
        + doc.n_aggregations
        + contracts
}

/// `error: the plan seals N artefacts, and at most M fit`.
fn too_many_artefacts(out: &mut [u8], count: usize, limit: usize) -> (usize, i32) {
    let mut p = append(out, 0, b"error: the plan seals ");
    p = append_u32(out, p, count as u32);
    p = append(out, p, b" artefacts, and at most ");
    p = append_u32(out, p, limit as u32);
    (append(out, p, b" fit\n"), 1)
}

/// The sealed artefacts as the Plan encoder reads them: each a [`PlanEntry`]
/// made on demand from the table, so no entry array is built on the stack.
struct SealedRefs<'a> {
    package: &'a [u8],
    src: &'a [u8],
    refs: &'a [ArtefactRef],
}

impl PlanRefs for SealedRefs<'_> {
    fn count(&self) -> usize {
        self.refs.len()
    }
    fn entry(&self, i: usize) -> PlanEntry<'_> {
        let r = &self.refs[i];
        PlanEntry {
            package: self.package,
            symbol: r.symbol.of(self.src),
            kind: r.kind,
            digest: &r.digest,
        }
    }
}

#[allow(
    clippy::too_many_arguments,
    reason = "author_into's work buffers, and the table it lends"
)]
fn author_with_refs(
    src: &[u8],
    arena: &mut PlanArena,
    refs: &mut [ArtefactRef],
    st_prog: &mut [u8],
    st_code: &mut [u8],
    st_cont: &mut [u8],
    st_scratch: &mut [u8],
    st_pool: &mut CodePool,
    st_out: &mut [u8],
    plan_len: &mut usize,
    plan_digest: &mut [u8; 32],
) -> (usize, i32) {
    let doc = match plan_parse(src, &mut *arena) {
        Ok(d) => d,
        Err(e) => {
            let (line, col) = plan_line_col(src, e.offset);
            let mut p = append(&mut *st_out, 0, b"error: ");
            p = append_plan_reason(&mut *st_out, p, e.kind);
            p = append(&mut *st_out, p, b" at line ");
            p = append_u32(&mut *st_out, p, line as u32);
            p = append(&mut *st_out, p, b" column ");
            p = append_u32(&mut *st_out, p, col as u32);
            p = append(&mut *st_out, p, b"\n");
            return (p, 1);
        }
    };

    if let Some(refusal) = parameters_refused(&mut *st_out, &*arena, &doc, src) {
        return refusal;
    }
    let Ok(slen) = plan_schema_text(src, &doc, arena, &mut *st_prog) else {
        return (append(&mut *st_out, 0, b"error: schema too large\n"), 1);
    };
    let (pkg, _sym) = split_qname(doc.name.of(src));

    // Every sealed artefact becomes a Plan entry, so the document produces a
    // deployment unit rather than a loose pile of digests.
    let sealing = sealed_artefact_count(&doc, &*arena);
    if sealing > refs.len() {
        return too_many_artefacts(&mut *st_out, sealing, refs.len());
    }
    let mut nrefs = 0usize;

    let mut out_p = 0usize;
    let emit = |out: &mut [u8], at: usize, name: &[u8], digest: &[u8; 32]| -> usize {
        let mut dhex = [0u8; 64];
        let mut p = append(out, at, name);
        p = append(out, p, b" ");
        if let Some(dl) = hex_encode(digest, &mut dhex) {
            p = append(out, p, &dhex[..dl]);
        }
        append(out, p, b"\n")
    };

    // ---- The Schema: the plan's message layouts, so the Plan's digest covers
    //      every field's name, number and type ------------------------------
    if doc.n_messages > 0 {
        let tail = &mut st_prog[slen..];
        let Ok(clen) = plan_schema_closure(src, &doc, arena, tail) else {
            return (append(&mut *st_out, 0, b"error: schema too large\n"), 1);
        };
        let header = HeaderSpec {
            package: pkg,
            symbol: _sym,
            kind: KIND_SCHEMA,
            capability: b"",
        };
        let Ok((_, digest)) = seal_schema(&mut *st_cont, &mut *st_scratch, &header, &tail[..clen])
        else {
            return seal_refused(&mut *st_out, b"the schema");
        };
        // The plan's own symbol: the name's tail after its last dot.
        let name = doc.name;
        let dot = name
            .of(src)
            .iter()
            .rposition(|&c| c == b'.')
            .map_or(0, |i| i + 1) as u32;
        refs[0] = ArtefactRef {
            kind: KIND_SCHEMA,
            symbol: Span {
                start: name.start + dot,
                len: name.len - dot,
            },
            digest,
        };
        nrefs = 1;
        out_p = emit(&mut *st_out, out_p, b"SCHEMA", &digest);
    }

    // ---- Expressions and Transformations: one compiled body each ----------
    for i in 0..doc.n_expressions + doc.n_transformations {
        let is_expr = i < doc.n_expressions;
        let d = if is_expr {
            arena.expressions[i]
        } else {
            arena.transformations[i - doc.n_expressions]
        };
        let mut params = [0u8; 256];
        let Ok(plen) = plan_params_text(src, d.param_name, d.param_type, &mut params) else {
            return (append(&mut *st_out, 0, b"error: params too large\n"), 1);
        };
        let code = &mut st_pool.buf;
        let (clen, cost) = match compile_one(
            &st_prog[..slen],
            &params[..plen],
            d.body.of(src),
            declared(src, d.result_type),
            &mut *st_code,
            code,
        ) {
            Ok(v) => v,
            Err(why) => {
                return (
                    compile_failed(&mut *st_out, d.name.of(src), b"the body", why, src, d.body),
                    1,
                )
            }
        };
        if let Some(f) = scratch_over(&code[..clen], STAGE_SCRATCH_HOST) {
            return (
                scratch_refused(
                    &mut *st_out,
                    d.name.of(src),
                    b"the body",
                    f,
                    STAGE_SCRATCH_HOST,
                ),
                1,
            );
        }
        // Each artefact kind declares its own capability; they are part of the
        // sealed header and therefore part of the identity.
        let header = HeaderSpec {
            package: pkg,
            symbol: d.name.of(src),
            kind: if is_expr {
                KIND_EXPRESSION
            } else {
                KIND_TRANSFORMATION
            },
            capability: capability_for_kind(if is_expr {
                KIND_EXPRESSION
            } else {
                KIND_TRANSFORMATION
            }),
        };
        // A transformation's guards name expressions sealed earlier in this
        // loop, which seals every expression first.
        let mut greq = [GuardRef {
            package: b"",
            symbol: b"",
            digest: &[],
        }; MAX_GUARDS];
        let mut gens = greq;
        let ng = if is_expr { 0 } else { n_guards(&d) };
        if ng > MAX_GUARDS {
            return too_many_guards(&mut *st_out);
        }
        let (mut nreq, mut nens) = (0usize, 0usize);
        for k in 0..ng {
            let (g, ensures) = match guard_decl(&*arena, &doc, src, &d, k) {
                Ok(v) => v,
                Err(ensures) => return guard_refused(&mut *st_out, &*arena, src, &d, k, ensures),
            };
            let Some(at) = (0..nrefs).find(|&r| {
                refs[r].kind == KIND_EXPRESSION && refs[r].symbol.of(src) == g.name.of(src)
            }) else {
                return guard_refused(&mut *st_out, &*arena, src, &d, k, ensures);
            };
            let gr = GuardRef {
                package: pkg,
                symbol: refs[at].symbol.of(src),
                digest: &refs[at].digest,
            };
            if ensures {
                gens[nens] = gr;
                nens += 1;
            } else {
                greq[nreq] = gr;
                nreq += 1;
            }
        }
        let sealed = if is_expr {
            seal_expression(
                &mut *st_cont,
                &mut *st_scratch,
                &header,
                &ExpressionSpec {
                    param_name: d.param_name.of(src),
                    param_message: param_message_name(d.param_type.of(src)),
                    more_params: &[],
                    result_type: d.result_type.of(src),
                    source: d.body.of(src),
                    bytecode: &code[..clen],
                    max_cost: cost,
                },
            )
        } else {
            seal_transformation(
                &mut *st_cont,
                &mut *st_scratch,
                &header,
                &TransformationSpec {
                    input_type: d.param_type.of(src),
                    output_type: d.result_type.of(src),
                    source: d.body.of(src),
                    bytecode: &code[..clen],
                    max_cost: cost,
                    requires: &greq[..nreq],
                    ensures: &gens[..nens],
                },
            )
        };
        let Ok((_, digest)) = sealed else {
            return seal_refused(&mut *st_out, header.symbol);
        };
        if nrefs >= refs.len() {
            return too_many_artefacts(&mut *st_out, sealing, refs.len());
        }
        refs[nrefs] = ArtefactRef {
            kind: if is_expr {
                KIND_EXPRESSION
            } else {
                KIND_TRANSFORMATION
            },
            symbol: d.name,
            digest,
        };
        nrefs += 1;
        out_p = emit(&mut *st_out, out_p, d.name.of(src), &digest);
    }

    // ---- Maps: the predicate is an Expression over (element, record); the
    //      iteration is the calling Stage's MapSpec ----------------------
    for i in 0..doc.n_maps {
        let d = arena.maps[i];
        // The same check `graph` applies, so the two commands accept and
        // refuse the same documents.
        if map_validate(&st_prog[..slen], src, &d).is_err() {
            let mut p = append(&mut *st_out, 0, b"error: map '");
            p = append(&mut *st_out, p, d.name.of(src));
            return (
                append(&mut *st_out, p, b"' is invalid against the schema\n"),
                1,
            );
        }
        let mut params = [0u8; 256];
        let Ok(plen) = map_params_text(src, &d, &mut params) else {
            return (append(&mut *st_out, 0, b"error: params too large\n"), 1);
        };
        let code = &mut st_pool.buf;
        let (clen, cost) = match compile_bool(
            &st_prog[..slen],
            &params[..plen],
            d.when.of(src),
            &mut *st_code,
            code,
        ) {
            Ok(v) => v,
            Err(why) => {
                return (
                    compile_failed(
                        &mut *st_out,
                        d.name.of(src),
                        b"the predicate",
                        why,
                        src,
                        d.when,
                    ),
                    1,
                )
            }
        };
        if let Some(f) = scratch_over(&code[..clen], STAGE_SCRATCH_HOST) {
            return (
                scratch_refused(
                    &mut *st_out,
                    d.name.of(src),
                    b"the predicate",
                    f,
                    STAGE_SCRATCH_HOST,
                ),
                1,
            );
        }
        let header = HeaderSpec {
            package: pkg,
            symbol: d.name.of(src),
            kind: KIND_EXPRESSION,
            capability: capability_for_kind(KIND_EXPRESSION),
        };
        let record_param = [(
            d.param_name.of(src),
            param_message_name(d.param_type.of(src)),
        )];
        let Ok((_, digest)) = seal_expression(
            &mut *st_cont,
            &mut *st_scratch,
            &header,
            &ExpressionSpec {
                param_name: d.elem_name.of(src),
                param_message: param_message_name(d.elem_type.of(src)),
                more_params: &record_param,
                result_type: b"bool",
                source: d.when.of(src),
                bytecode: &code[..clen],
                max_cost: cost,
            },
        ) else {
            return seal_refused(&mut *st_out, header.symbol);
        };
        if nrefs >= refs.len() {
            return too_many_artefacts(&mut *st_out, sealing, refs.len());
        }
        refs[nrefs] = ArtefactRef {
            kind: KIND_EXPRESSION,
            symbol: d.name,
            digest,
        };
        nrefs += 1;
        out_p = emit(&mut *st_out, out_p, d.name.of(src), &digest);
    }

    // ---- Decisions: a compiled when + result per rule, plus a default ----
    for i in 0..doc.n_decisions {
        let d = arena.decisions[i];
        let mut params = [0u8; 256];
        let Ok(plen) = plan_params_text(src, d.param_name, d.input_type, &mut params) else {
            return (append(&mut *st_out, 0, b"error: params too large\n"), 1);
        };
        if d.n_rules as usize > MAX_RULE {
            return (
                append(&mut *st_out, 0, b"error: too many rules in one decision\n"),
                1,
            );
        }
        let pool = &mut st_pool.buf;
        let mut used = 0usize;
        let mut wcode: [PoolSpan; MAX_RULE] = [(0, 0); MAX_RULE];
        let mut ocode: [PoolSpan; MAX_RULE] = [(0, 0); MAX_RULE];
        let mut wcost = [0u64; MAX_RULE];
        let mut ocost = [0u64; MAX_RULE];
        for k in 0..d.n_rules as usize {
            let r = arena.rules[d.first_rule as usize + k];
            match compile_bool(
                &st_prog[..slen],
                &params[..plen],
                r.when.of(src),
                &mut *st_code,
                &mut pool[used..],
            ) {
                Ok((l, c)) => {
                    wcode[k] = (used, l);
                    used += l;
                    wcost[k] = c;
                }
                Err(why) => {
                    let mut part = [0u8; 24];
                    let q = rule_part(&mut part, k, b" when");
                    let name = d.name.of(src);
                    return (
                        compile_failed(&mut *st_out, name, &part[..q], why, src, r.when),
                        1,
                    );
                }
            }
            if let Some(f) = scratch_over(in_pool(pool, wcode[k]), STAGE_SCRATCH_HOST) {
                let mut what = [0u8; 24];
                let q = append(&mut what, 0, b"rule ");
                let q = append_u32(&mut what, q, k as u32);
                let q = append(&mut what, q, b" when");
                return (
                    scratch_refused(
                        &mut *st_out,
                        d.name.of(src),
                        &what[..q],
                        f,
                        STAGE_SCRATCH_HOST,
                    ),
                    1,
                );
            }
            match compile_one(
                &st_prog[..slen],
                &params[..plen],
                r.result.of(src),
                declared(src, d.output_type),
                &mut *st_code,
                &mut pool[used..],
            ) {
                Ok((l, c)) => {
                    ocode[k] = (used, l);
                    used += l;
                    ocost[k] = c;
                }
                Err(why) => {
                    let mut part = [0u8; 24];
                    let q = rule_part(&mut part, k, b" result");
                    let name = d.name.of(src);
                    return (
                        compile_failed(&mut *st_out, name, &part[..q], why, src, r.result),
                        1,
                    );
                }
            }
            if let Some(f) = scratch_over(in_pool(pool, ocode[k]), STAGE_SCRATCH_HOST) {
                let mut what = [0u8; 24];
                let q = append(&mut what, 0, b"rule ");
                let q = append_u32(&mut what, q, k as u32);
                let q = append(&mut what, q, b" result");
                return (
                    scratch_refused(
                        &mut *st_out,
                        d.name.of(src),
                        &what[..q],
                        f,
                        STAGE_SCRATCH_HOST,
                    ),
                    1,
                );
            }
        }
        let (dlen, dcost) = match compile_one(
            &st_prog[..slen],
            &params[..plen],
            d.default.of(src),
            declared(src, d.output_type),
            &mut *st_code,
            &mut pool[used..],
        ) {
            Ok(v) => v,
            Err(why) => {
                return (
                    compile_failed(
                        &mut *st_out,
                        d.name.of(src),
                        b"the default",
                        why,
                        src,
                        d.default,
                    ),
                    1,
                )
            }
        };
        let dcode = in_pool(pool, (used, dlen));
        if let Some(f) = scratch_over(dcode, STAGE_SCRATCH_HOST) {
            return (
                scratch_refused(
                    &mut *st_out,
                    d.name.of(src),
                    b"the default",
                    f,
                    STAGE_SCRATCH_HOST,
                ),
                1,
            );
        }
        // Declaration order is the rules' precedence: the first whose `when`
        // holds wins.
        let mut rules = [RuleSpec {
            when_source: b"",
            when_code: b"",
            when_cost: 0,
            result_source: b"",
            result_code: b"",
            result_cost: 0,
        }; MAX_RULE];
        for k in 0..d.n_rules as usize {
            let r = arena.rules[d.first_rule as usize + k];
            rules[k] = RuleSpec {
                when_source: r.when.of(src),
                when_code: in_pool(pool, wcode[k]),
                when_cost: wcost[k],
                result_source: r.result.of(src),
                result_code: in_pool(pool, ocode[k]),
                result_cost: ocost[k],
            };
        }
        let header = HeaderSpec {
            package: pkg,
            symbol: d.name.of(src),
            kind: KIND_DECISION,
            capability: capability_for_kind(KIND_DECISION),
        };
        let Ok((_, digest)) = seal_decision(
            &mut *st_cont,
            &mut *st_scratch,
            &header,
            &DecisionSpec {
                input_type: d.input_type.of(src),
                output_type: d.output_type.of(src),
                default_source: d.default.of(src),
                default_code: dcode,
                default_cost: dcost,
            },
            &rules[..d.n_rules as usize],
        ) else {
            return seal_refused(&mut *st_out, header.symbol);
        };
        if nrefs >= refs.len() {
            return too_many_artefacts(&mut *st_out, sealing, refs.len());
        }
        refs[nrefs] = ArtefactRef {
            kind: KIND_DECISION,
            symbol: d.name,
            digest,
        };
        nrefs += 1;
        out_p = emit(&mut *st_out, out_p, d.name.of(src), &digest);
    }

    // ---- Pipelines: structure only; stages name artefacts, they do not
    //      embed logic, so nothing here is compiled --------------------------
    // The contracts first: a pipeline's types are checked against them.
    if let Some(refusal) = contracts_refused(&mut *st_out, &*arena, &doc, src) {
        return refusal;
    }
    for i in 0..doc.n_pipelines {
        let pl = arena.pipelines[i];
        if pl.n_stages as usize > MAX_PIPELINE_STAGES {
            return too_many_stages(&mut *st_out);
        }
        if let Some(refusal) = flow_refused(&mut *st_out, &*arena, &doc, src, pkg, &pl) {
            return refusal;
        }
        // Consecutive compute and map stages so far: they lower to one instance.
        let mut run = 0usize;
        // Every stage so far as `graph` lowers it, guards included.
        let mut lowered = 0usize;
        let mut stages = [StageSpec {
            name: b"",
            target_package: b"",
            target_symbol: b"",
            target_kind: KIND_EXPRESSION,
            operation: b"",
            argument: b"",
            map: None,
            on_failure: b"",
        }; MAX_PIPELINE_STAGES];
        for (k, st) in arena
            .stages
            .iter()
            .skip(pl.first_stage as usize)
            .take(pl.n_stages as usize)
            .enumerate()
        {
            let st = *st;
            let target = st.target.of(src);
            // An EFFECT targets a Resource; a `call` targets an artefact this
            // document declares, which is the only way its kind is known.
            let (target_symbol, target_kind, map) = if st.kind == STAGE_EFFECT {
                if let Some(refusal) = effect_refused(&mut *st_out, &*arena, &doc, src, &st) {
                    return refusal;
                }
                (split_qname(target).1, KIND_RESOURCE, None)
            } else {
                let resolved = local_target(target, pkg)
                    .and_then(|ts| declared_kind(&*arena, &doc, src, ts).map(|k| (ts, k)));
                let Some((ts, kind)) = resolved else {
                    let mut p = append(&mut *st_out, 0, b"error: unknown artefact '");
                    p = append(&mut *st_out, p, target);
                    return (append(&mut *st_out, p, b"'\n"), 1);
                };
                // A call on a `map` carries the declared iteration; the call
                // itself targets the map's sealed predicate expression.
                let map = find_map(&*arena, &doc, src, ts).map(|m| MapStageSpec {
                    over: m.over.of(src),
                    max: m.max as u64,
                    count_true: m.counts[0].of(src),
                    count_false: m.counts[1].of(src),
                    count_unknown: m.counts[2].of(src),
                });
                (ts, kind, map)
            };
            if target_kind == KIND_EXPRESSION && map.is_none() {
                return stage_calls_expression(&mut *st_out, target);
            }
            // A decision, an aggregation or an effect ends the run; the graph
            // gives each its own instance.
            // A transformation's guards are stages of the run too.
            let guards = transformation_named(&*arena, &doc, src, target_symbol)
                .filter(|_| st.kind != STAGE_EFFECT && target_kind == KIND_TRANSFORMATION)
                .map_or(0, |f| n_guards(&f));
            run = if st.kind == STAGE_EFFECT
                || target_kind == KIND_DECISION
                || target_kind == KIND_AGGREGATION
            {
                0
            } else {
                run + 1 + guards
            };
            lowered += 1 + guards;
            if lowered > MAX_LOWERED_STAGES {
                return too_many_lowered(&mut *st_out);
            }
            if let Err(why) = route_target(&*arena, &doc, src, pkg, &pl, k) {
                return route_refused(&mut *st_out, src, &st, why);
            }
            if run > MAX_INSTANCE_STAGES {
                return run_too_long(&mut *st_out);
            }
            stages[k] = StageSpec {
                name: st.name.of(src),
                target_package: pkg,
                target_symbol,
                target_kind,
                operation: st.operation.of(src),
                map,
                argument: stage_argument(&*arena, src, &st),
                on_failure: st.on_failure.of(src),
            };
        }
        let header = HeaderSpec {
            package: pkg,
            symbol: pl.name.of(src),
            kind: KIND_PIPELINE,
            capability: capability_for_kind(KIND_PIPELINE),
        };
        let Ok((_, digest)) = seal_pipeline(
            &mut *st_cont,
            &mut *st_scratch,
            &header,
            &PipelineSpec {
                input_port: pl.port_name.of(src),
                input_type: pl.input_type.of(src),
                output_type: pl.output_type.of(src),
                return_stage: pl.return_stage.of(src),
            },
            &stages[..pl.n_stages as usize],
        ) else {
            return seal_refused(&mut *st_out, header.symbol);
        };
        if nrefs >= refs.len() {
            return too_many_artefacts(&mut *st_out, sealing, refs.len());
        }
        refs[nrefs] = ArtefactRef {
            kind: KIND_PIPELINE,
            symbol: pl.name,
            digest,
        };
        nrefs += 1;
        out_p = emit(&mut *st_out, out_p, pl.name.of(src), &digest);
    }

    // ---- Aggregations: key/event_time/selectors over the input, and `emit`
    //      over a SYNTHESIZED context the engine builds from the finished
    //      window (it does not read the input event) ------------------------
    for i in 0..doc.n_aggregations {
        let ag = arena.aggregations[i];
        // Sealed for any target, so held to what the largest one holds.
        if let Some(refusal) = agg_fit_refused(&mut *st_out, src, &ag, arena, b"") {
            return refusal;
        }
        const MAX_OP: usize = 8;
        if ag.n_ops as usize > MAX_OP {
            return (
                append(
                    &mut *st_out,
                    0,
                    b"error: too many operators in one aggregation\n",
                ),
                1,
            );
        }
        let mut params = [0u8; 256];
        let Ok(plen) = plan_params_text(src, ag.param_name, ag.input_type, &mut params) else {
            return (append(&mut *st_out, 0, b"error: params too large\n"), 1);
        };

        let pool = &mut st_pool.buf;
        let (klen, kcost, key_ty) = match compile_typed(
            &st_prog[..slen],
            &params[..plen],
            ag.key.of(src),
            Want::Key,
            &mut *st_code,
            &mut pool[..],
        ) {
            Ok(v) => v,
            Err(why) => {
                return (
                    compile_failed(&mut *st_out, ag.name.of(src), b"the key", why, src, ag.key),
                    1,
                )
            }
        };
        let kcode: PoolSpan = (0, klen);
        let mut used = klen;
        let (tlen, tcost) = match compile_one(
            &st_prog[..slen],
            &params[..plen],
            ag.event_time.of(src),
            Want::Type(b"int"),
            &mut *st_code,
            &mut pool[used..],
        ) {
            Ok(v) => v,
            Err(why) => {
                return (
                    compile_failed(
                        &mut *st_out,
                        ag.name.of(src),
                        b"the event_time",
                        why,
                        src,
                        ag.event_time,
                    ),
                    1,
                )
            }
        };

        let tcode: PoolSpan = (used, tlen);
        used += tlen;
        let mut scode: [PoolSpan; MAX_OP] = [(0, 0); MAX_OP];
        let mut scost = [0u64; MAX_OP];
        let mut fcode: [PoolSpan; MAX_OP] = [(0, 0); MAX_OP];
        let mut fcost = [0u64; MAX_OP];
        for k in 0..ag.n_ops as usize {
            let o = arena.operators[ag.first_op as usize + k];
            // A `where` filter reads the same event a selector does, and must be
            // a bool.
            if !o.filter.is_empty() {
                match compile_bool(
                    &st_prog[..slen],
                    &params[..plen],
                    o.filter.of(src),
                    &mut *st_code,
                    &mut pool[used..],
                ) {
                    Ok((l, c)) => {
                        fcode[k] = (used, l);
                        used += l;
                        fcost[k] = c;
                    }
                    Err(why) => {
                        let mut part = [0u8; 24];
                        let q = append(&mut part, 0, b"operator ");
                        let q = append_u32(&mut part, q, k as u32);
                        let q = append(&mut part, q, b" where");
                        let name = ag.name.of(src);
                        return (
                            compile_failed(&mut *st_out, name, &part[..q], why, src, o.filter),
                            1,
                        );
                    }
                }
            }
            // Count selects nothing — it counts events, so it has no selector.
            if o.selector.is_empty() {
                continue;
            }
            match compile_one(
                &st_prog[..slen],
                &params[..plen],
                o.selector.of(src),
                Want::Type(b"int"),
                &mut *st_code,
                &mut pool[used..],
            ) {
                Ok((l, c)) => {
                    scode[k] = (used, l);
                    used += l;
                    scost[k] = c;
                }
                Err(why) => {
                    let mut part = [0u8; 24];
                    let q = append(&mut part, 0, b"operator ");
                    let q = append_u32(&mut part, q, k as u32);
                    let q = append(&mut part, q, b" selector");
                    let name = ag.name.of(src);
                    return (
                        compile_failed(&mut *st_out, name, &part[..q], why, src, o.selector),
                        1,
                    );
                }
            }
        }

        // `emit` reads `ctx`, whose type is synthesized from the operator set.
        let Ok(elen_schema) =
            plan_agg_emit_schema(src, &ag, arena, pkg, &key_ty, &mut *st_prog, slen)
        else {
            return (
                append(&mut *st_out, 0, b"error: emit schema too large\n"),
                1,
            );
        };
        let mut eparams = [0u8; 256];
        let Ok(eplen) = plan_agg_emit_params(src, &ag, pkg, &mut eparams) else {
            return (append(&mut *st_out, 0, b"error: params too large\n"), 1);
        };
        let (eclen, ecost) = match compile_one(
            &st_prog[..elen_schema],
            &eparams[..eplen],
            ag.emit.of(src),
            declared(src, ag.output_type),
            &mut *st_code,
            &mut pool[used..],
        ) {
            Ok(v) => v,
            Err(why) => {
                return (
                    compile_failed(
                        &mut *st_out,
                        ag.name.of(src),
                        b"the emit",
                        why,
                        src,
                        ag.emit,
                    ),
                    1,
                )
            }
        };

        // A program whose literals alone pass its arena can never finish:
        // the key, time, selectors and filters share `AGG_EVENT_SCRATCH` on
        // every target, and the emit has the largest target's answer arena.
        let event_progs = [kcode, tcode]
            .into_iter()
            .chain(scode.into_iter().take(ag.n_ops as usize))
            .chain(fcode.into_iter().take(ag.n_ops as usize));
        for (i, span) in event_progs.enumerate() {
            if let Some(f) = scratch_over(in_pool(pool, span), AGG_EVENT_SCRATCH) {
                let part = match i {
                    0 => 0,
                    1 => 1,
                    _ => 3,
                };
                let name = ag.name.of(src);
                return (
                    agg_scratch_refused(&mut *st_out, name, part, f, AGG_EVENT_SCRATCH),
                    1,
                );
            }
        }
        let emit_cap = agg_emit_scratch_for(CLASS_HOST);
        if let Some(f) = scratch_over(in_pool(pool, (used, eclen)), emit_cap) {
            let name = ag.name.of(src);
            return (agg_scratch_refused(&mut *st_out, name, 2, f, emit_cap), 1);
        }

        let mut ops = [OperatorSpec {
            name: b"",
            kind: OP_COUNT,
            selector_source: b"",
            selector_code: b"",
            selector_cost: 0,
            predicate_source: b"",
            predicate_code: b"",
            predicate_cost: 0,
            parameter: 0,
        }; MAX_OP];
        for k in 0..ag.n_ops as usize {
            let o = arena.operators[ag.first_op as usize + k];
            ops[k] = OperatorSpec {
                name: o.name.of(src),
                kind: agg_kind_to_op(o.kind),
                selector_source: o.selector.of(src),
                selector_code: in_pool(pool, scode[k]),
                selector_cost: scost[k],
                predicate_source: o.filter.of(src),
                predicate_code: in_pool(pool, fcode[k]),
                predicate_cost: fcost[k],
                parameter: o.param as u64,
            };
        }

        let header = HeaderSpec {
            package: pkg,
            symbol: ag.name.of(src),
            kind: KIND_AGGREGATION,
            capability: capability_for_kind(KIND_AGGREGATION),
        };
        let Ok((_, digest)) = seal_aggregation(
            &mut *st_cont,
            &mut *st_scratch,
            &header,
            &AggregationSpec {
                input_type: ag.input_type.of(src),
                output_type: ag.output_type.of(src),
                key_source: ag.key.of(src),
                key_code: in_pool(pool, kcode),
                key_cost: kcost,
                time_source: ag.event_time.of(src),
                time_code: in_pool(pool, tcode),
                time_cost: tcost,
                // Non-negative: the parser refuses anything else.
                window_size_ms: ag.window_size_ms as u64,
                window_step_ms: if ag.window_kind == WINDOW_SLIDING {
                    ag.window_step_ms as u64
                } else {
                    0
                },
                window_events: ag.window_events,
                trigger_kind: ag.trigger_kind,
                trigger_count: ag.trigger_count,
                // Non-negative: the parser refuses anything else.
                lateness_ms: ag.lateness_ms as u64,
                horizon_ms: ag.horizon_ms as u64,
                emit_source: ag.emit.of(src),
                emit_code: in_pool(pool, (used, eclen)),
                emit_cost: ecost,
                max_lanes: ag.max_lanes,
            },
            &ops[..ag.n_ops as usize],
        ) else {
            return seal_refused(&mut *st_out, header.symbol);
        };
        if nrefs >= refs.len() {
            return too_many_artefacts(&mut *st_out, sealing, refs.len());
        }
        refs[nrefs] = ArtefactRef {
            kind: KIND_AGGREGATION,
            symbol: ag.name,
            digest,
        };
        nrefs += 1;
        out_p = emit(&mut *st_out, out_p, ag.name.of(src), &digest);
    }

    // ---- Resource contracts: a resource declared with a body, its typed
    //      operations each asking one exchange method ----------------------
    for i in 0..doc.n_resources {
        let res = arena.resources[i];
        if !res.contract {
            continue;
        }
        let mut ops = [ResourceOpSpec {
            name: b"",
            method: b"",
            request: b"",
            response: b"",
            raw: false,
        }; MAX_RESOURCE_OPS];
        for (k, o) in arena
            .resource_ops
            .iter()
            .skip(res.first_op as usize)
            .take(res.n_ops as usize)
            .enumerate()
        {
            ops[k] = ResourceOpSpec {
                name: o.name.of(src),
                method: o.method.of(src),
                request: o.request.of(src),
                response: o.response.of(src),
                raw: o.raw,
            };
        }
        let header = HeaderSpec {
            package: pkg,
            symbol: res.name.of(src),
            kind: KIND_RESOURCE,
            capability: capability_for_kind(KIND_RESOURCE),
        };
        let Ok((_, digest)) = seal_resource_contract(
            &mut *st_cont,
            &mut *st_scratch,
            &header,
            &ops[..res.n_ops as usize],
        ) else {
            return seal_refused(&mut *st_out, header.symbol);
        };
        if nrefs >= refs.len() {
            return too_many_artefacts(&mut *st_out, sealing, refs.len());
        }
        refs[nrefs] = ArtefactRef {
            kind: KIND_RESOURCE,
            symbol: res.name,
            digest,
        };
        nrefs += 1;
        out_p = emit(&mut *st_out, out_p, res.name.of(src), &digest);
    }

    // ---- The Plan itself: the deployment unit the artefacts belong to ------
    {
        let sealed = SealedRefs {
            package: pkg,
            src,
            refs: &refs[..nrefs],
        };
        // Resource declarations become binding REQUIREMENTS the deployment must
        // satisfy; `entry` declarations become the plan's activatable surfaces.
        const MAX_BIND: usize = 8;
        let mut binds = [BindingSpec {
            package: &[],
            symbol: &[],
            required: false,
        }; MAX_BIND];
        if doc.n_resources as usize > MAX_BIND {
            return (append(&mut *st_out, 0, b"error: too many resources\n"), 1);
        }
        let nb = doc.n_resources as usize;
        for (k, r) in arena.resources.iter().take(nb).enumerate() {
            let r = *r;
            binds[k] = BindingSpec {
                package: pkg,
                symbol: r.name.of(src),
                required: r.required,
            };
        }
        let mut ents = [EntrySpec {
            name: &[],
            package: &[],
            symbol: &[],
            digest: &[],
        }; MAX_BIND];
        let mut ne = 0usize;
        if doc.n_entries as usize > MAX_BIND {
            return (append(&mut *st_out, 0, b"error: too many entries\n"), 1);
        }
        for k in 0..doc.n_entries as usize {
            let e = arena.entries[k];
            // An entry names a pipeline; its digest is the one just sealed. An
            // entry naming no pipeline is refused, never left out.
            let target = e.pipeline.of(src);
            let Some(r) = (0..nrefs)
                .find(|&r| refs[r].kind == KIND_PIPELINE && refs[r].symbol.of(src) == target)
            else {
                let mut p = append(&mut *st_out, 0, b"error: entry '");
                p = append(&mut *st_out, p, e.name.of(src));
                p = append(&mut *st_out, p, b"' names no pipeline '");
                p = append(&mut *st_out, p, target);
                return (append(&mut *st_out, p, b"'\n"), 1);
            };
            ents[ne] = EntrySpec {
                name: e.name.of(src),
                package: pkg,
                symbol: target,
                digest: &refs[r].digest,
            };
            ne += 1;
        }
        // The plans this one imports, each pinned by digest: activation
        // refuses it on a node that does not hold them.
        let mut ddigest = [[0u8; 32]; MAX_BIND];
        let mut deps = [PlanEntry {
            package: &[],
            symbol: &[],
            kind: KIND_PLAN,
            digest: &[],
        }; MAX_BIND];
        if doc.n_imports > MAX_BIND {
            return (append(&mut *st_out, 0, b"error: too many imports\n"), 1);
        }
        for (k, d) in ddigest.iter_mut().enumerate().take(doc.n_imports) {
            // The parser admits only 64 lowercase hex digits, so this decodes.
            let _ = hex_decode(arena.imports[k].digest.of(src), d);
        }
        for k in 0..doc.n_imports {
            let (dp, ds) = split_qname(arena.imports[k].name.of(src));
            deps[k] = PlanEntry {
                package: dp,
                symbol: ds,
                kind: KIND_PLAN,
                digest: &ddigest[k],
            };
        }
        // What the plan requires of the runtime: one capability per kind it
        // contains, which activation checks before anything runs.
        let mut caps = [b"".as_slice(); 5];
        let header = HeaderSpec {
            package: pkg,
            symbol: _sym,
            kind: KIND_PLAN,
            capability: b"",
        };
        let spec = PlanSpec {
            source_revision: doc.provenance_revision.of(src),
            build_toolchain: if doc.provenance_toolchain.is_empty() {
                b"chronicle".as_slice()
            } else {
                doc.provenance_toolchain.of(src)
            },
            capabilities: plan_capabilities(&sealed, &mut caps),
            dependencies: &deps[..doc.n_imports],
        };
        let Ok((plen, pdigest)) = seal_plan(
            &mut *st_cont,
            &mut *st_scratch,
            &header,
            &sealed,
            &binds[..nb],
            &ents[..ne],
            &spec,
            &[],
        ) else {
            return (append(&mut *st_out, 0, b"error: plan seal failed\n"), 1);
        };
        *plan_len = plen;
        *plan_digest = pdigest;
        out_p = emit(&mut *st_out, out_p, b"PLAN", &pdigest);
    }

    if out_p == 0 {
        out_p = append(&mut *st_out, out_p, b"no artefacts declared\n");
    }
    (out_p, 0)
}

/// A pipeline of a `.plan` compiled to its graph stages: what both
/// [`graph_document`] and [`compile_program`] lower.
pub struct Lowered<'a> {
    pub stages: [GraphStage<'a>; MAX_LOWERED_STAGES],
    /// Parallel to `stages`: the graph stage each continues from when it
    /// fails, or `ROUTE_NONE`.
    pub routes: [u8; MAX_LOWERED_STAGES],
    pub n: usize,
    /// Where each declared stage's graph stages begin: a transformation with
    /// guards lowers to more than one.
    pub begins: [usize; MAX_PIPELINE_STAGES],
    /// The pipeline, as declared.
    pub pipe: PipelineDecl,
}

impl Lowered<'_> {
    pub fn blank() -> Self {
        Lowered {
            stages: [GraphStage::Compute { stage_ir: b"" }; MAX_LOWERED_STAGES],
            routes: [ROUTE_NONE; MAX_LOWERED_STAGES],
            n: 0,
            begins: [0; MAX_PIPELINE_STAGES],
            pipe: PipelineDecl::default(),
        }
    }
}

/// Compile pipeline `pipeline` of the `.plan` `src` into `low`, every check
/// `author` applies held, its programs sized for `target`'s class. A refusal
/// is the message written to `st_out` and exit status 1.
///
/// `bindings` says what serves each `resource` an effect stage names, and an
/// unbound one is refused. `None` binds none: the effect stands for its
/// resource alone, as a build step that gives one program needs, since no
/// binding changes a program's bytes.
#[allow(
    clippy::too_many_arguments,
    reason = "the CLI State buffers, passed explicitly so the core stays a flat function (`plan_graph_stages`)"
)]
pub fn plan_graph_stages<'a>(
    src: &'a [u8],
    arena: &mut PlanArena,
    st_prog: &mut [u8],
    st_code: &mut [u8],
    st_cont: &'a mut [u8],
    st_scratch: &mut [u8],
    st_out: &mut [u8],
    pipeline: &[u8],
    target: &[u8],
    bindings: Option<&'a [ResourceBinding<'a>]>,
    low: &mut Lowered<'a>,
) -> Result<(), (usize, i32)> {
    let doc = match plan_parse(src, &mut *arena) {
        Ok(d) => d,
        Err(e) => {
            let (line, col) = plan_line_col(src, e.offset);
            let mut p = append(&mut *st_out, 0, b"error: ");
            p = append_plan_reason(&mut *st_out, p, e.kind);
            p = append(&mut *st_out, p, b" at line ");
            p = append_u32(&mut *st_out, p, line as u32);
            p = append(&mut *st_out, p, b" column ");
            p = append_u32(&mut *st_out, p, col as u32);
            p = append(&mut *st_out, p, b"\n");
            return Err((p, 1));
        }
    };

    let Ok(slen) = plan_schema_text(src, &doc, arena, &mut *st_prog) else {
        return Err((append(&mut *st_out, 0, b"error: schema too large\n"), 1));
    };
    let schema = &st_prog[..slen];

    // Find the named pipeline.
    let mut pipe = None;
    for i in 0..doc.n_pipelines {
        if arena.pipelines[i].name.of(src) == pipeline {
            pipe = Some(arena.pipelines[i]);
            break;
        }
    }
    let Some(pipe) = pipe else {
        let mut p = append(&mut *st_out, 0, b"error: no pipeline named '");
        p = append(&mut *st_out, p, pipeline);
        p = append(&mut *st_out, p, b"'\n");
        return Err((p, 1));
    };

    if let Some(refusal) = parameters_refused(&mut *st_out, &*arena, &doc, src) {
        return Err(refusal);
    }
    if let Some(refusal) = contracts_refused(&mut *st_out, &*arena, &doc, src) {
        return Err(refusal);
    }

    // Compile every stage into its graph stage. Stage IR accumulates end to end in
    // `cont`; `graph_stages[]` holds slices into it. Stage kinds are the executor's
    // (`STAGE_KIND_*`), plus `EFFECT` for a connector stage.
    // A transformation's guards become stages of their own, so a pipeline
    // lowers to more graph stages than it declares.
    const EFFECT: u8 = 0xff;
    const AGGREGATION: u8 = 0xfe;
    let mut spans = [(0usize, 0usize); MAX_LOWERED_STAGES];
    let mut kinds = [STAGE_KIND_COMPUTE; MAX_LOWERED_STAGES];
    // Connectors resolved from the deployment's bindings, parallel to `kinds`.
    let mut effects = [None::<Connector>; MAX_LOWERED_STAGES];
    // The declared stage each graph stage lowers, where each declared stage's
    // graph stages begin, and the declared stage each one routes to.
    let mut owner = [0usize; MAX_LOWERED_STAGES];
    let mut begins = [0usize; MAX_PIPELINE_STAGES];
    let mut route_to = [None::<usize>; MAX_PIPELINE_STAGES];
    let mut used = 0usize;
    let mut n_stages = 0usize;
    let (pkg, _) = split_qname(doc.name.of(src));

    if pipe.n_stages as usize > MAX_PIPELINE_STAGES {
        return Err(too_many_stages(&mut *st_out));
    }
    if let Some(refusal) = flow_refused(&mut *st_out, &*arena, &doc, src, pkg, &pipe) {
        return Err(refusal);
    }
    for k in 0..pipe.n_stages as usize {
        let st = arena.stages[pipe.first_stage as usize + k];
        // Every branch below adds at least one graph stage; a transformation
        // checks its guards' share again where it expands them.
        if n_stages >= MAX_LOWERED_STAGES {
            return Err(too_many_lowered(&mut *st_out));
        }
        begins[k] = n_stages;
        for o in owner.iter_mut().skip(n_stages) {
            *o = k;
        }
        route_to[k] = match route_target(&*arena, &doc, src, pkg, &pipe, k) {
            Ok(t) => t,
            Err(why) => return Err(route_refused(&mut *st_out, src, &st, why)),
        };
        let target_name = if st.kind == STAGE_EFFECT {
            st.target.of(src)
        } else {
            // The same resolution `author` applies: a local name, bare or
            // qualified with this document's package.
            match local_target(st.target.of(src), pkg) {
                Some(ts) => ts,
                None => {
                    let mut p = append(&mut *st_out, 0, b"error: unknown artefact '");
                    p = append(&mut *st_out, p, st.target.of(src));
                    p = append(&mut *st_out, p, b"'\n");
                    return Err((p, 1));
                }
            }
        };

        // An EFFECT names a `resource`; the deployment says what serves it.
        // The document deliberately does not, so an unbound resource is a
        // deployment error and says so.
        if st.kind == STAGE_EFFECT {
            // What the document says of the resource first, as `author` checks
            // it; then what the deployment binds it to.
            if let Some(refusal) = effect_refused(&mut *st_out, &*arena, &doc, src, &st) {
                return Err(refusal);
            }
            let unbound = Connector {
                kind: target_name,
                provider: b"",
                version: b"",
                op: 0,
                method: 0,
                raw: None,
                params: &[],
            };
            let connector = match bindings {
                // A build step gives one program, which no binding changes:
                // the effect stands for its resource alone.
                None => Some(&unbound),
                Some(b) => resolve_binding(b, target_name),
            };
            let Some(connector) = connector else {
                let mut p = append(&mut *st_out, 0, b"error: resource '");
                p = append(&mut *st_out, p, target_name);
                p = append(
                    &mut *st_out,
                    p,
                    b"' has no binding; supply one for each `resource` the \
                      pipeline uses\n",
                );
                return Err((p, 1));
            };
            // The method each request asks is the contract's for the operation
            // named; a binding that states one must agree. `effect_refused`
            // has found the operation, and `contracts_refused` has held its
            // method to one `binding_method` reads.
            let mut c = *connector;
            let operation = resource_named(&*arena, &doc, src, target_name)
                .and_then(|r| contract_op(&*arena, src, &r, st.operation.of(src)));
            let declared = operation.and_then(|o| binding_method(o.method.of(src)));
            let Some(want) = declared else {
                return Err((append(&mut *st_out, 0, b"error: effect has no method\n"), 1));
            };
            if c.op != 0 && (c.op, c.method) != want {
                let mut p = append(&mut *st_out, 0, b"error: the binding for '");
                p = append(&mut *st_out, p, target_name);
                p = append(
                    &mut *st_out,
                    p,
                    b"' asks a different method from its contract's operation '",
                );
                p = append(&mut *st_out, p, st.operation.of(src));
                return Err((append(&mut *st_out, p, b"'\n"), 1));
            }
            (c.op, c.method) = want;
            if let Some(o) = operation.filter(|o| o.raw) {
                // Its answer is read by a `response_decode`, which a tiny
                // instance does not hold.
                if target_class_of(target) == CLASS_TINY {
                    let mut p = append(&mut *st_out, 0, b"error: operation '");
                    p = append(&mut *st_out, p, st.operation.of(src));
                    p = append(&mut *st_out, p, b"' of '");
                    p = append(&mut *st_out, p, target_name);
                    p = append(&mut *st_out, p, b"' is raw, which a pipeline on ");
                    p = append(&mut *st_out, p, target);
                    return Err((append(&mut *st_out, p, b" cannot read\n"), 1));
                }
                // `contracts_refused` has found both.
                let request = raw_body_field(&*arena, &doc, src, o.request.of(src), RAW_REQUEST);
                let response = raw_body_field(&*arena, &doc, src, o.response.of(src), RAW_RESPONSE);
                c.raw = request.zip(response);
            }
            effects[n_stages] = Some(c);
            kinds[n_stages] = EFFECT;
            spans[n_stages] = (used, 0);
            n_stages += 1;
            continue;
        }

        // A Call names a transformation (a compute stage), a map (a stage of
        // the compute run) or a decision (its own instance). The parser refuses two
        // declarations sharing a name (`DuplicateName`), so at most one matches.
        let mut done = false;
        for i in 0..doc.n_transformations {
            let f = arena.transformations[i];
            if f.name.of(src) != target_name {
                continue;
            }
            if n_guards(&f) > MAX_GUARDS {
                return Err(too_many_guards(&mut *st_out));
            }
            if n_stages + 1 + n_guards(&f) > MAX_LOWERED_STAGES {
                return Err(too_many_lowered(&mut *st_out));
            }
            // The `requires` guards run on the input, before the stage.
            for g in 0..f.n_requires as usize {
                match guard_stage(&*arena, &doc, src, schema, &f, g, &mut st_cont[used..]) {
                    Ok(n) => {
                        spans[n_stages] = (used, n);
                        kinds[n_stages] = STAGE_KIND_GUARD;
                        used += n;
                        n_stages += 1;
                    }
                    Err(e) => return Err(e.refuse(&mut *st_out, &*arena, src, &f, g)),
                }
            }
            let (irn, ty) = match compile_ir(
                schema,
                f.body.of(src),
                f.param_name.of(src),
                f.param_type.of(src),
                declared(src, f.result_type),
                &mut st_cont[used..],
            ) {
                Ok(v) => v,
                Err(e) => {
                    return Err((
                        reg_refused(&mut *st_out, b"stage '", target_name, e, src, 1, f.body),
                        1,
                    ));
                }
            };
            if !matches!(ty, CTy::Msg(..)) {
                let mut p = append(&mut *st_out, 0, b"error: stage '");
                p = append(&mut *st_out, p, target_name);
                p = append(&mut *st_out, p, b"' must construct a message\n");
                return Err((p, 1));
            }
            spans[n_stages] = (used, irn);
            kinds[n_stages] = STAGE_KIND_COMPUTE;
            used += irn;
            n_stages += 1;
            // The `ensures` guards run on its output, after it.
            for g in f.n_requires as usize..n_guards(&f) {
                match guard_stage(&*arena, &doc, src, schema, &f, g, &mut st_cont[used..]) {
                    Ok(n) => {
                        spans[n_stages] = (used, n);
                        kinds[n_stages] = STAGE_KIND_GUARD;
                        used += n;
                        n_stages += 1;
                    }
                    Err(e) => return Err(e.refuse(&mut *st_out, &*arena, src, &f, g)),
                }
            }
            done = true;
            break;
        }
        if done {
            continue;
        }

        // A map is a stage of the compute run, not an instance of its own: it does
        // not branch. Its container is built now, resolved against the schema.
        if let Some(m) = find_map(&*arena, &doc, src, target_name) {
            match map_container(schema, src, &m, &mut *st_code, &mut st_cont[used..]) {
                Ok(n) => {
                    spans[n_stages] = (used, n);
                    kinds[n_stages] = STAGE_KIND_MAP;
                    used += n;
                    n_stages += 1;
                    continue;
                }
                Err(why) => {
                    let mut p = append(&mut *st_out, 0, b"error: map '");
                    p = append(&mut *st_out, p, target_name);
                    p = append(&mut *st_out, p, b"' did not compile: ");
                    p = append_compile_why(&mut *st_out, p, why, src, m.when.start as usize);
                    return Err((append(&mut *st_out, p, b"\n"), 1));
                }
            }
        }

        for i in 0..doc.n_decisions {
            let d = arena.decisions[i];
            if d.name.of(src) != target_name {
                continue;
            }
            let mut rules = [RuleSource {
                when: b"",
                result: b"",
            }; MAX_ITEMS];
            let nr = d.n_rules as usize;
            if nr > MAX_ITEMS {
                return Err((append(&mut *st_out, 0, b"error: too many rules\n"), 1));
            }
            for (r, rd) in arena
                .rules
                .iter()
                .skip(d.first_rule as usize)
                .take(nr)
                .enumerate()
            {
                rules[r] = RuleSource {
                    when: rd.when.of(src),
                    result: rd.result.of(src),
                };
            }
            let dn = match compile_decision(
                schema,
                d.param_name.of(src),
                d.input_type.of(src),
                declared(src, d.output_type),
                &rules[..nr],
                d.default.of(src),
                &mut st_cont[used..],
                &mut *st_code,
                stage_scratch_cap_for(target_class_of(target)),
            ) {
                Ok(v) => v,
                Err(RegError::Scratch(f)) => {
                    return Err((
                        scratch_refused(
                            &mut *st_out,
                            target_name,
                            b"a branch",
                            f,
                            stage_scratch_cap_for(target_class_of(target)),
                        ),
                        1,
                    ));
                }
                Err(e) => {
                    // The item a refusal names is rule k's `when` (2k), its
                    // result (2k + 1) or the default (2 * rules).
                    let i = e.item().map_or(2 * nr, |i| i as usize);
                    let body = match arena.rules.get(d.first_rule as usize + i / 2) {
                        Some(rd) if i < 2 * nr && i % 2 == 0 => rd.when,
                        Some(rd) if i < 2 * nr => rd.result,
                        _ => d.default,
                    };
                    let n = 2 * nr + 1;
                    return Err((
                        reg_refused(&mut *st_out, b"decision '", target_name, e, src, n, body),
                        1,
                    ));
                }
            };
            let room = decision_cont_buf_for(target_class_of(target));
            if dn > room {
                return Err((
                    too_large_for(&mut *st_out, b"decision '", target_name, dn, room, target),
                    1,
                ));
            }
            spans[n_stages] = (used, dn);
            kinds[n_stages] = STAGE_KIND_DECISION;
            used += dn;
            n_stages += 1;
            done = true;
            break;
        }
        if done {
            continue;
        }

        // An aggregation is its own instance: its IR container, lowered by
        // the `aggregation` module at load. Its `emit` reads a context type
        // synthesized past the document's schema, so it compiles against a
        // copy of the schema in `scratch`.
        for i in 0..doc.n_aggregations {
            let ag = arena.aggregations[i];
            if ag.name.of(src) != target_name {
                continue;
            }
            if st_scratch.len() < slen {
                return Err((append(&mut *st_out, 0, b"error: schema too large\n"), 1));
            }
            st_scratch[..slen].copy_from_slice(schema);
            if let Some(refusal) = agg_fit_refused(&mut *st_out, src, &ag, arena, target) {
                return Err(refusal);
            }
            let n = match agg_ir_container(
                src,
                &ag,
                &*arena,
                pkg,
                &mut *st_scratch,
                slen,
                &mut *st_code,
                &mut st_cont[used..],
            ) {
                Ok(n) => n,
                Err(AggIrError::Body(part, plen, why, body)) => {
                    let mut p = append(&mut *st_out, 0, b"error: aggregation '");
                    p = append(&mut *st_out, p, target_name);
                    p = append(&mut *st_out, p, b"' ");
                    p = append(&mut *st_out, p, &part[..plen]);
                    p = append(&mut *st_out, p, b" did not compile: ");
                    p = append_compile_why(&mut *st_out, p, why, src, body.start as usize);
                    return Err((append(&mut *st_out, p, b"\n"), 1));
                }
                Err(AggIrError::TooLarge) => {
                    let mut p = append(&mut *st_out, 0, b"error: aggregation '");
                    p = append(&mut *st_out, p, target_name);
                    p = append(&mut *st_out, p, b"' is too large\n");
                    return Err((p, 1));
                }
            };
            // The `ir` param arrives in, and lowers into, buffers of the
            // target's size.
            let room = agg_cont_buf_for(target_class_of(target));
            let lowered = lower_def(&st_cont[used..used + n], &mut *st_code).unwrap_or(usize::MAX);
            if n > room || lowered > room {
                return Err((
                    too_large_for(
                        &mut *st_out,
                        b"aggregation '",
                        target_name,
                        n.max(lowered),
                        room,
                        target,
                    ),
                    1,
                ));
            }
            spans[n_stages] = (used, n);
            kinds[n_stages] = AGGREGATION;
            used += n;
            n_stages += 1;
            done = true;
            break;
        }
        if !done {
            if declared_kind(&*arena, &doc, src, target_name) == Some(KIND_EXPRESSION) {
                return Err(stage_calls_expression(&mut *st_out, target_name));
            }
            let mut p = append(&mut *st_out, 0, b"error: unknown artefact '");
            p = append(&mut *st_out, p, target_name);
            p = append(&mut *st_out, p, b"'\n");
            return Err((p, 1));
        }
    }

    // Every graph stage of a declared stage takes its route, to the first
    // graph stage of the stage routed to: a guard that does not hold fails
    // the call it guards.
    for (g, r) in low.routes.iter_mut().enumerate().take(n_stages) {
        if let Some(t) = route_to[owner[g]] {
            *r = begins[t] as u8;
        }
    }
    // Each program against its arena on this target, not on the machine
    // compiling it: one that cannot finish there would be refused at load. A
    // decision was checked as it compiled.
    let class = target_class_of(target);
    let cap = stage_scratch_cap_for(class);
    for i in 0..n_stages {
        let (off, len) = spans[i];
        let bytes = &st_cont[off..off + len];
        let name = arena.stages[pipe.first_stage as usize + owner[i]]
            .name
            .of(src);
        let over = match kinds[i] {
            STAGE_KIND_COMPUTE | STAGE_KIND_GUARD => ir_floor_over(bytes, &mut *st_code, cap),
            STAGE_KIND_MAP => bytes
                .get(MAP_HEADER + 6..)
                .and_then(|code| scratch_over(code, cap)),
            AGGREGATION => {
                if let Some((part, f, c)) = agg_floor_over(bytes, &mut *st_code, class) {
                    return Err((agg_scratch_refused(&mut *st_out, name, part, f, c), 1));
                }
                None
            }
            _ => None,
        };
        if let Some(f) = over {
            return Err((scratch_refused(&mut *st_out, name, b"a program", f, cap), 1));
        }
    }

    let cont: &'a [u8] = st_cont;
    for i in 0..n_stages {
        let (off, len) = spans[i];
        let bytes = &cont[off..off + len];
        low.stages[i] = match kinds[i] {
            STAGE_KIND_COMPUTE => GraphStage::Compute { stage_ir: bytes },
            STAGE_KIND_DECISION => GraphStage::Decision { container: bytes },
            STAGE_KIND_MAP => GraphStage::Map { container: bytes },
            STAGE_KIND_GUARD => GraphStage::Guard { stage_ir: bytes },
            AGGREGATION => GraphStage::Aggregation { container: bytes },
            // Resolved above from the deployment's bindings; an effect stage
            // without one cannot reach here, and is refused rather than
            // silently lowered as compute if it ever does.
            _ => match effects[i] {
                Some(c) => GraphStage::Effect(c),
                None => {
                    return Err((
                        append(
                            &mut *st_out,
                            0,
                            b"error: effect stage has no resolved binding\n",
                        ),
                        1,
                    ))
                }
            },
        };
    }
    low.n = n_stages;
    low.begins = begins;
    low.pipe = pipe;
    Ok(())
}

/// Build a deployment GRAPH from a `.plan`: parse it, resolve the named pipeline
/// to its graph stages, and emit the graph for `profile`: its programs checked
/// against `profile.target`, its shape as `profile` says. Flat over caller
/// buffers so the host harness drives it directly.
#[allow(
    clippy::too_many_arguments,
    reason = "the CLI State buffers, passed explicitly so the core stays a flat function (`graph_document`)"
)]
pub fn graph_document(
    src: &[u8],
    arena: &mut PlanArena,
    st_prog: &mut [u8],
    st_code: &mut [u8],
    st_cont: &mut [u8],
    st_scratch: &mut [u8],
    st_out: &mut [u8],
    pipeline: &[u8],
    profile: &TargetProfile,
    bindings: &[ResourceBinding],
    plan: Option<&[u8; 32]>,
) -> (usize, i32) {
    let mut low = Lowered::blank();
    if let Err(refusal) = plan_graph_stages(
        src,
        arena,
        st_prog,
        st_code,
        st_cont,
        &mut *st_scratch,
        &mut *st_out,
        pipeline,
        profile.target,
        Some(bindings),
        &mut low,
    ) {
        return refusal;
    }
    match lower_pipeline_with(
        &low.stages[..low.n],
        &low.routes[..low.n],
        profile,
        1000,
        plan,
        &mut *st_out,
        &mut *st_scratch,
    ) {
        Ok(p) => (p, 0),
        Err(e) => graph_refused(&mut *st_out, e),
    }
}

/// `chronicle graph`: lower `pipeline` with the digest of the Plan the whole
/// document seals on every engine instance (`plan_stamp_core`), so the graph
/// names the Plan its programs were compiled from. A pipeline that does not
/// lower is refused as `graph` refuses it; a document that lowers but does
/// not author, with `author`'s reply.
#[allow(
    clippy::too_many_arguments,
    reason = "graph_document's CLI State buffers, plus the code pool sealing needs"
)]
pub fn graph_document_sealed(
    src: &[u8],
    arena: &mut PlanArena,
    st_prog: &mut [u8],
    st_code: &mut [u8],
    st_cont: &mut [u8],
    st_scratch: &mut [u8],
    st_pool: &mut CodePool,
    st_out: &mut [u8],
    pipeline: &[u8],
    profile: &TargetProfile,
    bindings: &[ResourceBinding],
) -> (usize, i32) {
    // `graph` holds what it prints to `BIN_BUF`.
    let bound = st_cont.len().min(BIN_BUF);
    let lowered = graph_document(
        src,
        arena,
        st_prog,
        st_code,
        &mut st_cont[..bound],
        st_scratch,
        st_out,
        pipeline,
        profile,
        bindings,
        None,
    );
    if lowered.1 != 0 {
        return lowered;
    }
    let digest = match author_plan_digest(
        src, arena, st_prog, st_code, st_cont, st_scratch, st_pool, st_out,
    ) {
        Ok(d) => d,
        Err(refusal) => return refusal,
    };
    graph_document(
        src,
        arena,
        st_prog,
        st_code,
        &mut st_cont[..bound],
        st_scratch,
        st_out,
        pipeline,
        profile,
        bindings,
        Some(&digest),
    )
}

/// The `@plan_compiler` build step's `param: plan`: the 32 bytes of the
/// digest of the Plan `src` seals, for an engine's `plan` param. `pipeline`
/// must be one the document declares, as for every other `param`.
#[allow(
    clippy::too_many_arguments,
    reason = "author_document's CLI State buffers, plus the pipeline it names"
)]
pub fn plan_digest_document(
    src: &[u8],
    arena: &mut PlanArena,
    st_prog: &mut [u8],
    st_code: &mut [u8],
    st_cont: &mut [u8],
    st_scratch: &mut [u8],
    st_pool: &mut CodePool,
    st_out: &mut [u8],
    pipeline: &[u8],
) -> (usize, i32) {
    let digest = match author_plan_digest(
        src, arena, st_prog, st_code, st_cont, st_scratch, st_pool, st_out,
    ) {
        Ok(d) => d,
        Err(refusal) => return refusal,
    };
    // `author_into` left this document's declarations in `arena`.
    let Ok(doc) = plan_parse(src, arena) else {
        return (0, 1);
    };
    let named = (0..doc.n_pipelines).any(|k| arena.pipelines[k].name.of(src) == pipeline);
    if !named {
        let mut p = append(st_out, 0, b"error: no pipeline named '");
        p = append(st_out, p, pipeline);
        return (append(st_out, p, b"'\n"), 1);
    }
    (append(st_out, 0, &digest), 0)
}

/// The refusal for a pipeline its graph stages do not lower.
fn graph_refused(st_out: &mut [u8], e: GraphError) -> (usize, i32) {
    match e {
        // Appends inside each arm: a match yielding `&'static [u8]` compiles
        // to a pointer table, which does not relocate in a PIC module.
        GraphError::RunTooLong => run_too_long(&mut *st_out),
        GraphError::TooLarge => (append(&mut *st_out, 0, b"error: graph too large\n"), 1),
        GraphError::RouteOutsideRun => (
            append(
                &mut *st_out,
                0,
                b"error: a failure route leaves its compute run\n",
            ),
            1,
        ),
        GraphError::EffectUnbound => (
            append(&mut *st_out, 0, b"error: an effect stage has no binding\n"),
            1,
        ),
        GraphError::RunIrTooLarge => {
            let mut p = append(
                &mut *st_out,
                0,
                b"error: a compute run's stages pack to more than the ",
            );
            p = append_u32(&mut *st_out, p, PIPE_PROG_BUF as u32);
            (
                append(&mut *st_out, p, b" bytes a pipeline instance loads\n"),
                1,
            )
        }
    }
}

/// Whether `param` names a blob param a lowered pipeline carries: `program`,
/// `ir`, `stage_kinds`, `encode` or `response_decode`. Compared one by one
/// rather than through a table of names, which would not relocate in a PIC
/// module.
fn is_program_param(param: &[u8]) -> bool {
    param == b"program"
        || param == b"ir"
        || param == b"stage_kinds"
        || param == b"encode"
        || param == b"response_decode"
}

/// Whether instance `inst` of `c` carries blob `param`, `""` naming the
/// instance's own program.
fn has_param(c: &Chain, inst: usize, param: &[u8]) -> bool {
    match c.kinds[inst] {
        INSTANCE_DECISION => param.is_empty() || param == b"program",
        INSTANCE_AGGREGATION => param.is_empty() || param == b"ir",
        INSTANCE_PIPELINE => {
            c.run_lens[inst] > 0 && (param.is_empty() || param == b"ir" || param == b"stage_kinds")
        }
        _ => {
            c.effects[inst].is_some_and(|e| e.raw.is_some())
                && (param == b"encode" || param == b"response_decode")
        }
    }
}

/// Write blob `param` of instance `inst` of `c` into `out`; `None` when the
/// instance carries no such param ([`has_param`]) or `out` cannot hold it.
///
/// A pipeline instance's `stage_kinds` is written for every run, an
/// all-compute one too. The graph leaves it out there, and the module reads
/// an all-compute table as it reads none; a build step must write something,
/// or the build fails.
fn chain_param(
    c: &Chain,
    scratch: &[u8],
    inst: usize,
    param: &[u8],
    out: &mut [u8],
) -> Option<usize> {
    if !has_param(c, inst, param) {
        return None;
    }
    let mut raw = [0u8; 9];
    let bytes: &[u8] = match c.kinds[inst] {
        INSTANCE_DECISION | INSTANCE_AGGREGATION => c.containers[inst],
        INSTANCE_PIPELINE if param == b"stage_kinds" => &c.run_kinds[inst][..c.run_lens[inst]],
        INSTANCE_PIPELINE => {
            let (off, len) = c.ir_spans[inst];
            &scratch[off..off + len]
        }
        _ => {
            let (request, response) = c.effects[inst]?.raw?;
            if param == b"encode" {
                raw = raw_encode(request);
                &raw[..]
            } else {
                raw[..7].copy_from_slice(&raw_response_decode(response));
                &raw[..7]
            }
        }
    };
    let dst = out.get_mut(..bytes.len())?;
    dst.copy_from_slice(bytes);
    Some(bytes.len())
}

/// Append the declared stages of `low`'s pipeline that `pick` keeps,
/// `, `-separated.
fn append_stage_names(
    out: &mut [u8],
    mut p: usize,
    arena: &PlanArena,
    src: &[u8],
    low: &Lowered,
    pick: impl Fn(usize) -> bool,
) -> usize {
    let mut first = true;
    for k in 0..low.pipe.n_stages as usize {
        if !pick(k) {
            continue;
        }
        if !first {
            p = append(out, p, b", ");
        }
        first = false;
        p = append(
            out,
            p,
            arena.stages[low.pipe.first_stage as usize + k].name.of(src),
        );
    }
    p
}

/// `` `param` `` for a param named, or `a program` for the stage's own.
fn append_param_named(out: &mut [u8], p: usize, param: &[u8]) -> usize {
    if param.is_empty() {
        return append(out, p, b"a program");
    }
    let p = append(out, p, b"`");
    let p = append(out, p, param);
    append(out, p, b"`")
}

/// One program of a `.plan`, as a build step gives it: blob `param` of the
/// instance stage `stage` of pipeline `pipeline` lowers into. These are the
/// bytes [`graph_document`] writes into that instance's param, from the same
/// lowering.
///
/// `stage` is the stage's own name in the pipeline (`call rated = ...`).
/// Empty, it is the one stage whose instance carries `param`, refused when
/// several do. `param` is `program`, `ir`, `stage_kinds`, `encode` or
/// `response_decode`; empty, it is the instance's own program: a decision's
/// `program`, an aggregation's or a compute run's `ir`. An effect stage
/// carries its requester's `encode` and `response_decode`, a `raw`
/// operation's only. A transformation, a map and a guard share their compute
/// run's instance, so each names the run's `ir` and `stage_kinds`.
///
/// Writes the program's bytes to `st_out` and returns their length and exit
/// status 0, or the refusal and 1. `target` sizes the checks, as `graph`'s
/// does. No binding is needed: none changes a program.
#[allow(
    clippy::too_many_arguments,
    reason = "the CLI State buffers, passed explicitly so the core stays a flat function (`compile_program`)"
)]
pub fn compile_program(
    src: &[u8],
    arena: &mut PlanArena,
    st_prog: &mut [u8],
    st_code: &mut [u8],
    st_cont: &mut [u8],
    st_scratch: &mut [u8],
    st_out: &mut [u8],
    pipeline: &[u8],
    stage: &[u8],
    param: &[u8],
    target: &[u8],
) -> (usize, i32) {
    if !param.is_empty() && !is_program_param(param) {
        let mut p = append(
            &mut *st_out,
            0,
            b"error: `param` is program, ir, stage_kinds, encode, response_decode or plan, \
              or empty for the stage's own program; not '",
        );
        p = append(&mut *st_out, p, param);
        return (append(&mut *st_out, p, b"'\n"), 1);
    }
    let mut low = Lowered::blank();
    if let Err(refusal) = plan_graph_stages(
        src,
        arena,
        st_prog,
        st_code,
        st_cont,
        &mut *st_scratch,
        &mut *st_out,
        pipeline,
        target,
        None,
        &mut low,
    ) {
        return refusal;
    }
    let mut c = Chain::blank();
    if let Err(e) = lower_chain(
        &low.stages[..low.n],
        &low.routes[..low.n],
        &mut *st_scratch,
        &mut c,
    ) {
        return graph_refused(&mut *st_out, e);
    }
    let scratch = &*st_scratch;
    let n_declared = low.pipe.n_stages as usize;
    let name_of = |k: usize| arena.stages[low.pipe.first_stage as usize + k].name.of(src);
    let inst_of = |k: usize| c.instance_of[low.begins[k]] as usize;
    // Each instance is offered once, by the first stage lowered into it.
    let offers =
        |k: usize| (0..k).all(|j| inst_of(j) != inst_of(k)) && has_param(&c, inst_of(k), param);

    let k = if stage.is_empty() {
        match (0..n_declared).filter(|&k| offers(k)).count() {
            1 => match (0..n_declared).find(|&k| offers(k)) {
                Some(k) => k,
                None => return (0, 1),
            },
            0 => {
                let mut p = append(&mut *st_out, 0, b"error: no stage of pipeline '");
                p = append(&mut *st_out, p, pipeline);
                p = append(&mut *st_out, p, b"' carries ");
                p = append_param_named(&mut *st_out, p, param);
                return (append(&mut *st_out, p, b"\n"), 1);
            }
            _ => {
                let mut p = append(&mut *st_out, 0, b"error: more than one stage of pipeline '");
                p = append(&mut *st_out, p, pipeline);
                p = append(&mut *st_out, p, b"' carries ");
                p = append_param_named(&mut *st_out, p, param);
                p = append(&mut *st_out, p, b"; name one with `stage`: ");
                p = append_stage_names(&mut *st_out, p, arena, src, &low, offers);
                return (append(&mut *st_out, p, b"\n"), 1);
            }
        }
    } else {
        match (0..n_declared).find(|&k| name_of(k) == stage) {
            Some(k) => k,
            None => {
                let mut p = append(&mut *st_out, 0, b"error: pipeline '");
                p = append(&mut *st_out, p, pipeline);
                p = append(&mut *st_out, p, b"' has no stage named '");
                p = append(&mut *st_out, p, stage);
                p = append(&mut *st_out, p, b"'; its stages: ");
                p = append_stage_names(&mut *st_out, p, arena, src, &low, |_| true);
                return (append(&mut *st_out, p, b"\n"), 1);
            }
        }
    };
    let inst = inst_of(k);
    if let Some(n) = chain_param(&c, scratch, inst, param, &mut *st_out) {
        return (n, 0);
    }
    let mut p = append(&mut *st_out, 0, b"error: stage '");
    p = append(&mut *st_out, p, name_of(k));
    p = append(&mut *st_out, p, b"' carries no ");
    p = append_param_named(&mut *st_out, p, param);
    if has_param(&c, inst, param) {
        // It carries it, and the output buffer cannot hold it.
        return (append(&mut *st_out, p, b": it is too large\n"), 1);
    }
    p = append(&mut *st_out, p, b"; it carries: ");
    let mut any = false;
    for (has, name) in [
        (has_param(&c, inst, b"program"), &b"program"[..]),
        (has_param(&c, inst, b"ir"), &b"ir"[..]),
        (has_param(&c, inst, b"stage_kinds"), &b"stage_kinds"[..]),
        (has_param(&c, inst, b"encode"), &b"encode"[..]),
        (
            has_param(&c, inst, b"response_decode"),
            &b"response_decode"[..],
        ),
    ] {
        if !has {
            continue;
        }
        if any {
            p = append(&mut *st_out, p, b", ");
        }
        any = true;
        p = append(&mut *st_out, p, name);
    }
    if !any {
        p = append(
            &mut *st_out,
            p,
            b"nothing, being an effect on an operation that is not raw",
        );
    }
    (append(&mut *st_out, p, b"\n"), 1)
}

/// Assemble the aggregation IR container from CLI argv: the window
/// scalars, the early-firing trigger, the key / event-time / emit programs and
/// each operator with its selector and optional filter. Flat over caller
/// buffers.
#[allow(
    clippy::too_many_arguments,
    reason = "the CLI State buffers, passed explicitly so the core stays a flat function (`agg_from_argv`)"
)]
pub fn agg_from_argv(
    arec: &[u8],
    argv: &[(usize, usize)],
    argc: usize,
    st_ir: &mut [u8],
    st_cont: &mut [u8],
    st_out: &mut [u8],
) -> (usize, i32) {
    if argc < 10 {
        return (
            append(
                &mut *st_out,
                0,
                b"error: agg needs <window> <lateness> <lanes> <step> <horizon> <trigger> \
                  <key_ir> <time_ir> <emit_ir> [<kind>[/<param>]:<sel_ir>[:<filter_ir>]]...\n",
            ),
            1,
        );
    }
    // The trigger: `close`, `continuous`, `count/<n>`, `events/<n>`, or
    // `rolling/<n>` for a rolling window keeping `n` events a key.
    let trigger = {
        let (a, b) = argv[6];
        let t = &arec[a..b];
        let counted = |prefix: &[u8], kind: u8| -> Option<AggTrigger> {
            let n = t.strip_prefix(prefix)?;
            let n = parse_i64(n).filter(|v| (1..=u32::MAX as i64).contains(v))?;
            Some(AggTrigger {
                kind,
                count: n as u32,
            })
        };
        let parsed = match t {
            b"close" => Some(AggTrigger::ON_CLOSE),
            b"continuous" => Some(AggTrigger { kind: 1, count: 0 }),
            _ => counted(b"count/", 2)
                .or_else(|| counted(b"events/", 3))
                .or_else(|| counted(b"rolling/", 4)),
        };
        match parsed {
            Some(t) => t,
            None => {
                return (
                    append(
                        &mut *st_out,
                        0,
                        b"error: trigger must be close, continuous, count/<n>, events/<n> or rolling/<n> (n 1..4294967295)\n",
                    ),
                    1,
                )
            }
        }
    };
    let mut nums = [0i64; 5];
    for (k, slot) in nums.iter_mut().enumerate() {
        let (a, b) = argv[1 + k];
        match parse_i64(&arec[a..b]) {
            Some(v) => *slot = v,
            None => {
                return (
                    append(&mut *st_out, 0, b"error: window scalars must be integers\n"),
                    1,
                )
            }
        }
    }
    // Lanes travel as a u32: a value that does not fit is refused, never
    // wrapped into a different ceiling.
    if !(0..=u32::MAX as i64).contains(&nums[2]) {
        return (
            append(&mut *st_out, 0, b"error: lanes must be 0..4294967295\n"),
            1,
        );
    }
    if st_cont.len() < 36 {
        return (append(&mut *st_out, 0, b"error: container too large\n"), 1);
    }
    let mut w = 0usize;
    // 36-byte header: window, lateness, lanes(u32), step, horizon.
    st_cont[0..8].copy_from_slice(&nums[0].to_le_bytes());
    st_cont[8..16].copy_from_slice(&nums[1].to_le_bytes());
    st_cont[16..20].copy_from_slice(&(nums[2] as u32).to_le_bytes());
    st_cont[20..28].copy_from_slice(&nums[3].to_le_bytes());
    st_cont[28..36].copy_from_slice(&nums[4].to_le_bytes());
    w += 36;

    // key / time / emit, each a flat checked IR.
    // Each program decodes into `st_ir` (module state) before it is framed.
    for k in 0..3 {
        let (a, b) = argv[7 + k];
        let Some(ilen) = hex_decode(&arec[a..b], &mut *st_ir) else {
            return (
                append(&mut *st_out, 0, b"error: a program is not valid IR hex\n"),
                1,
            );
        };
        if !put_ir_prog(&mut *st_cont, &mut w, &st_ir[..ilen]) {
            return (append(&mut *st_out, 0, b"error: container too large\n"), 1);
        }
    }

    // Operators: `<kind>[/<param>]:<selector_ir_hex>[:<filter_ir_hex>]`, the
    // selector optionally empty. TopK (6) and Quantile (7) take their
    // parameter; no other kind does.
    let nops = argc - 10;
    if nops > 255 {
        return (append(&mut *st_out, 0, b"error: too many operators\n"), 1);
    }
    if w >= st_cont.len() {
        return (append(&mut *st_out, 0, b"error: container too large\n"), 1);
    }
    st_cont[w] = nops as u8;
    w += 1;
    // A pane holds one collection cell, so the engine refuses a second
    // Distinct (5), TopK (6) or Quantile (7) at load; refused here first.
    let mut has_collection = false;
    for k in 0..nops {
        let (a, b) = argv[10 + k];
        let arg = &arec[a..b];
        let Some(colon) = arg.iter().position(|c| *c == b':') else {
            return (
                append(
                    &mut *st_out,
                    0,
                    b"error: an operator must be <kind>[/<param>]:<sel_ir>[:<filter_ir>]\n",
                ),
                1,
            );
        };
        let head = &arg[..colon];
        let (kind_text, param_text) = match head.iter().position(|c| *c == b'/') {
            Some(slash) => (&head[..slash], Some(&head[slash + 1..])),
            None => (head, None),
        };
        let Some(kind) = parse_i64(kind_text).filter(|k| (0..=255).contains(k)) else {
            return (
                append(&mut *st_out, 0, b"error: operator kind must be 0..255\n"),
                1,
            );
        };
        if (5..=7).contains(&kind) {
            if has_collection {
                return (
                    append(
                        &mut *st_out,
                        0,
                        b"error: at most one distinct (5), topk (6) or quantile (7) operator\n",
                    ),
                    1,
                );
            }
            has_collection = true;
        }
        let param = match param_text {
            None => 0,
            Some(t) => match parse_i64(t).filter(|v| (0..=u16::MAX as i64).contains(v)) {
                Some(v) => v as u16,
                None => {
                    return (
                        append(
                            &mut *st_out,
                            0,
                            b"error: operator parameter must be 0..65535\n",
                        ),
                        1,
                    )
                }
            },
        };
        let progs = &arg[colon + 1..];
        let (sel, filter) = match progs.iter().position(|c| *c == b':') {
            Some(c) => (&progs[..c], &progs[c + 1..]),
            None => (progs, &progs[progs.len()..]),
        };
        let ilen = if sel.is_empty() {
            0
        } else {
            match hex_decode(sel, &mut *st_ir) {
                Some(n) => n,
                None => {
                    return (
                        append(&mut *st_out, 0, b"error: a selector is not valid IR hex\n"),
                        1,
                    )
                }
            }
        };
        w = match pack_op_head(&mut *st_cont, w, kind as u8, param) {
            Ok(p) => p,
            Err(PackError::BadParameter) => {
                return (
                    append(
                        &mut *st_out,
                        0,
                        b"error: topk (6) takes k 1..65535, quantile (7) permille 0..1000; \
                          no other kind takes a parameter\n",
                    ),
                    1,
                )
            }
            Err(_) => return (append(&mut *st_out, 0, b"error: container too large\n"), 1),
        };
        if !put_ir_prog(&mut *st_cont, &mut w, &st_ir[..ilen]) {
            return (append(&mut *st_out, 0, b"error: container too large\n"), 1);
        }
        let flen = if filter.is_empty() {
            0
        } else {
            match hex_decode(filter, &mut *st_ir) {
                Some(n) => n,
                None => {
                    return (
                        append(&mut *st_out, 0, b"error: a filter is not valid IR hex\n"),
                        1,
                    )
                }
            }
        };
        if !put_ir_prog(&mut *st_cont, &mut w, &st_ir[..flen]) {
            return (append(&mut *st_out, 0, b"error: container too large\n"), 1);
        }
    }
    w = match pk_trigger(&mut *st_cont, w, trigger) {
        Ok(p) => p,
        Err(_) => return (append(&mut *st_out, 0, b"error: container too large\n"), 1),
    };
    emit_hex_buf(st_cont, w, &mut *st_out)
}

/// Assemble and seal a RELEASE artefact from CLI argv. Flat over caller buffers.
#[allow(
    clippy::too_many_arguments,
    reason = "the CLI State buffers, passed explicitly so the core stays a flat function (`release_from_argv`)"
)]
pub fn release_from_argv(
    arec: &[u8],
    argv: &[(usize, usize)],
    argc: usize,
    st_prog: &mut [u8],
    st_cont: &mut [u8],
    st_scratch: &mut [u8],
    st_out: &mut [u8],
) -> (usize, i32) {
    if argc < 3 {
        return (
            append(
                &mut *st_out,
                0,
                b"error: release needs <default_tag> <tag>:<prog_hex>...\n",
            ),
            1,
        );
    }
    let (a, b) = argv[1];
    let default_tag = &arec[a..b];

    let n = argc - 2;
    if n > MAX_VERSIONS {
        return (append(&mut *st_out, 0, b"error: too many versions\n"), 1);
    }
    // Programs decode end to end into `cont`; the specs borrow from it.
    let mut spans = [(0usize, 0usize); MAX_VERSIONS];
    let mut tags = [b"".as_slice(); MAX_VERSIONS];
    let mut used = 0usize;
    for (i, (x, y)) in argv[2..argc].iter().enumerate() {
        let arg = &arec[*x..*y];
        // `<tag>:<hex>` — split at the FIRST colon, since hex has none.
        let Some(c) = arg.iter().position(|&ch| ch == b':') else {
            return (
                append(&mut *st_out, 0, b"error: expected <tag>:<prog_hex>\n"),
                1,
            );
        };
        tags[i] = &arg[..c];
        let Some(pn) = hex_decode(&arg[c + 1..], &mut st_cont[used..]) else {
            return (
                append(&mut *st_out, 0, b"error: program is not valid hex\n"),
                1,
            );
        };
        spans[i] = (used, pn);
        used += pn;
    }

    let mut specs = [VersionSpec {
        tag: b"",
        program: b"",
        digest: [0u8; VERSION_DIGEST_LEN],
    }; MAX_VERSIONS];
    for i in 0..n {
        let (off, len) = spans[i];
        let program = &st_cont[off..off + len];
        specs[i] = VersionSpec {
            tag: tags[i],
            program,
            digest: version_digest(program),
        };
    }

    // Validate BEFORE building: an unknown default tag would otherwise fall back
    // to index 0 and silently serve whichever version was listed first.
    let refs: [VersionRef; MAX_VERSIONS] = core::array::from_fn(|i| VersionRef {
        tag: specs[i].tag,
        program: specs[i].program,
        digest: &specs[i].digest,
    });
    let manifest = ManifestRef {
        versions: &refs[..n],
        default_tag,
    };
    if let Err(e) = manifest.validate() {
        let mut p = append(&mut *st_out, 0, b"error: ");
        p = append_release_reason(&mut *st_out, p, e);
        p = append(&mut *st_out, p, b"\n");
        return (p, 1);
    }

    let Some(bn) = build_versions_param(&specs[..n], default_tag, &mut *st_scratch) else {
        return (
            append(&mut *st_out, 0, b"error: versions param too large\n"),
            1,
        );
    };
    let Some(hn) = hex_encode(&st_scratch[..bn], &mut *st_prog) else {
        return (append(&mut *st_out, 0, b"error: output too large\n"), 1);
    };
    let mut p = append(&mut *st_out, 0, &st_prog[..hn]);
    p = append(&mut *st_out, p, b"\n");
    (p, 0)
}

// ── Deployment bindings ───────────────────────────────────────────────────
//
// A `.plan` names the resources a pipeline needs and deliberately says
// nothing about what serves them. This parses the other half — the
// deployment's answer — from one argument, so a node can lower a document
// with effects without a build host.
//
// Grammar, one binding per `|`:
//
//   <resource>,<kind>,<provider>,<version>,<method>,<params>
//
// where `<method>` is the exchange method each request asks — an HTTP method
// token, `CALL` for a provider that takes no method, or `PUBLISH` for a
// durable destination — and `<params>` is `k=v`
// pairs joined by `;` (so neither `,` nor `;` nor `=` can appear inside a
// value), a value led by `#` being NUMERIC: emitted unquoted, because a
// provider's `u32` decoder rejects a quoted number.
//
//   orders_store,pg,pg_client,0.1.0,CALL,authority=127.0.0.1:5432;user=app
//   feed,kafka,kafka_sink,0.1.0,PUBLISH,authority=10.0.0.1:9092;topic=orders
//
// Every provider takes requests on `request_in` and answers on
// `response_out`, so the ports need no naming. The rest is the PROVIDER's,
// not chronicle's: the param names and the module name arrive from the
// deployment, which is what lets a new destination be a config change rather
// than a code change.

/// Bindings a single `chronicle graph` invocation may carry.
pub const MAX_BINDINGS: usize = 8;
/// Params one binding may carry.
pub const MAX_BINDING_PARAMS: usize = 12;
/// One connector param as the binding carries it: `(name, value, quoted)`.
pub type BindingParam<'a> = (&'a [u8], &'a [u8], bool);
/// Caller-owned storage the parsed bindings' params point into.
pub type BindingParamStore<'a> = [[BindingParam<'a>; MAX_BINDING_PARAMS]; MAX_BINDINGS];

/// Split `src` on `sep`, writing up to `out.len()` pieces. Returns the number
/// of pieces in `src`, which exceeds `out.len()` when some were not stored —
/// a caller refuses that rather than acting on a prefix.
fn split_on<'a>(src: &'a [u8], sep: u8, out: &mut [&'a [u8]]) -> usize {
    let (mut n, mut start, mut i) = (0usize, 0usize, 0usize);
    while i <= src.len() {
        if i == src.len() || src[i] == sep {
            if n < out.len() {
                out[n] = &src[start..i];
            }
            n += 1;
            start = i + 1;
        }
        i += 1;
    }
    n
}

/// Parse the deployment's bindings. Returns the count, or `None` on a
/// malformed field, a binding with the wrong field count, or more bindings or
/// params than fit — a binding that cannot be read is refused rather than
/// half-applied, because a partly-bound graph is worse than an unbuilt one.
///
/// Two passes, deliberately: the params are filled first, and only then are
/// the bindings built pointing INTO them. One pass cannot borrow the buffer
/// it is still writing to.
/// The `(op, method)` a binding's method word names: `PUBLISH` is the
/// exchange contract's PUBLISH with no method, `CALL` its CALL with none (what
/// a provider outside the HTTP binding takes, a database client say), an HTTP
/// method token a CALL with the HTTP binding's verb for it. `None` for any other word, and for
/// `CONNECT`, which opens a session rather than asking a call.
fn binding_method(tok: &[u8]) -> Option<(u8, u8)> {
    use crate::abi::contracts::exchange::op;
    use crate::abi::contracts::exchange_http::{method, method_from_token};
    if tok == b"PUBLISH" {
        return Some((op::PUBLISH, 0));
    }
    if tok == b"CALL" {
        return Some((op::CALL, 0));
    }
    let m = method_from_token(tok);
    (m != 0 && !method::opens(m)).then_some((op::CALL, m))
}

pub fn parse_bindings<'a>(
    src: &'a [u8],
    params: &'a mut BindingParamStore<'a>,
    out: &mut [ResourceBinding<'a>; MAX_BINDINGS],
) -> Option<usize> {
    if src.is_empty() {
        return Some(0);
    }
    let mut specs = [b"".as_slice(); MAX_BINDINGS];
    let n = split_on(src, b'|', &mut specs);
    if n > MAX_BINDINGS {
        return None;
    }

    // Fields per binding, held until the params are in place.
    let mut fields = [[b"".as_slice(); 6]; MAX_BINDINGS];
    let mut methods = [(0u8, 0u8); MAX_BINDINGS];
    let mut lens = [0usize; MAX_BINDINGS];

    for (b, spec) in specs.iter().take(n).enumerate() {
        let mut f = [b"".as_slice(); 6];
        if split_on(spec, b',', &mut f) != 6 {
            return None;
        }
        // An empty method is the contract's: `graph` takes it from the
        // operation the effect names. Op 0 is no exchange op, so it marks it.
        methods[b] = if f[4].is_empty() {
            (0, 0)
        } else {
            binding_method(f[4])?
        };
        fields[b] = f;

        let mut kvs = [b"".as_slice(); MAX_BINDING_PARAMS];
        let np = split_on(f[5], b';', &mut kvs);
        if np > MAX_BINDING_PARAMS {
            return None;
        }
        let mut pn = 0usize;
        for kv in kvs.iter().take(np) {
            if kv.is_empty() {
                continue;
            }
            let mut halves = [b"".as_slice(); 2];
            if split_on(kv, b'=', &mut halves) != 2 {
                return None;
            }
            let (key, mut val) = (halves[0], halves[1]);
            // `#` marks a numeric value: emitted unquoted.
            let quoted = val.is_empty() || val[0] != b'#';
            if !quoted {
                val = &val[1..];
            }
            params[b][pn] = (key, val, quoted);
            pn += 1;
        }
        lens[b] = pn;
    }

    // The fill is done; take the buffer immutably for the bindings to borrow.
    let params: &'a BindingParamStore<'a> = params;
    for b in 0..n {
        out[b] = ResourceBinding {
            resource: fields[b][0],
            connector: Connector {
                kind: fields[b][1],
                provider: fields[b][2],
                version: fields[b][3],
                op: methods[b].0,
                method: methods[b].1,
                raw: None,
                params: &params[b][..lens[b]],
            },
        };
    }
    Some(n)
}
