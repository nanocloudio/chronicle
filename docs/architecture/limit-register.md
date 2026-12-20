# Limit register

Every bound that shapes what a Chronicle artefact may hold or do is recorded
here with its source, so a reader can see the whole resource envelope in one
place. Fluxor checks the fenced blocks below against the source on every build,
so the register cannot drift from the code.

The register is normative for every Fluxor target. Where a bound differs by
target class it is written for all three classes, in the order
`host / small / tiny`.

Two rules govern every limit:

- No hidden `min(...)`. Where exceeding a declared input count would change
  meaning, the module rejects before mutating and reports a stable reason; it
  never silently clamps.
- Output sizing is reject, not clip. A result that does not fit its record
  buffer fails with `Reason::TooLarge` (`expression_step_core`,
  `decision_step_core`); it is never truncated into a different record that
  looks successful.

Dimensions: **B**=bytes, **rec**=records/frames, **fld**=fields, **st**=stages,
**ver**=versions, **ln**=lanes, **pn**=panes, **op**=operators, **win**=windows,
**ms**=milliseconds, **inst**=instruments, **vmi**=VM instructions,
**val**=operand values, **req**=exchanges, **run**=sorted runs.

## Target classes

A ceiling that varies by target is keyed on the memory the target actually has,
never on a die name. The arena is the reason the bound differs, so it is what
the expression tests, through the SDK's coarse `abi::config::TARGET_CLASS`
(`target_class::{TINY, SMALL, HOST}`), which is in scope in every module and
compiles under any toolchain. The kernel's own `STATE_ARENA_SIZE` is kernel
capacity, not ABI: fluxor keeps it out of the SDK so raising it moves no ABI
epoch, and no module reads it.

| Class | Predicate | State arena |
|---|---|---|
| host | neither below (`HOST`) | above 512 KiB |
| small | `TARGET_CLASS <= SMALL` | at most 512 KiB |
| tiny | `TARGET_CLASS == TINY` | at most 64 KiB |

Fluxor assigns each target its class. A deployment may additionally declare a
lower capacity for itself (the composer writes the graph's demand into the
image and the kernel's resource ledger holds the pool to it), and the lower of
the two binds at load. Class selection is a compile-time choice.

`TINY` and `SMALL` are the two predicates; `tiny` implies `small`, so a bound
that splits only at the top uses `SMALL` and a bound that singles out the tiny
class uses `TINY`. Three-way bounds are written `by_arena(tiny, small, host)`.

The record field table is the one exception, and for the same reason turned
round: its cost is stack, not arena, and a module's stack follows the core (at
least 64 KiB on a 64-bit core, as little as 2 KiB on a 32-bit one), so
`MAX_BUILD_FIELDS` is keyed on pointer width.

Aggregation's lane, pane, operator and collection ceilings reach the same answer
by a different route: they live in `agg_core`, which is `include!`d and cannot
see the arena, so the mounting site supplies them (see `AGG_CAP_*` below).

Because a class bound is an expression rather than a `cfg`, one declaration
covers every target, and each row below records the whole expression alongside
the values it resolves to.

## Constraints

A limit's value is half of what makes it safe. The other half is its
relationship to the limits around it. `expression`, `decision` and `pipeline`
each carry a `REC_BUF` that is correct at any value on its own, and an instance
holding less than the one feeding it would drop exactly the records that
instance had carried. No value row states that, because it is not a fact about
any one of them.

The block below states those relationships, and Fluxor checks that each is
enforced rather than merely described. Two forms:

- `relation | <source path>`: the relation must be the CONDITION of an `assert!`
  in that file. Not its message: a coupling stated in an assert's failure text
  reads convincingly while enforcing nothing.
- `relation | derived`: for a relation no single compilation can see. The
  engines are separate PIC modules; no build has another's constants in scope,
  so there is no assert any of them could carry. Both sides are register rows
  named `NAME@path`, and the check is that both have the same recorded
  right-hand side. Identical derivation is stronger than the equality it stands
  in for: it says the two move together by construction rather than happening to
  agree.

```limit-constraints
REC_BUF@modules/app/decision/mod.rs == REC_BUF@modules/app/pipeline/mod.rs | derived
REC_BUF@modules/app/expression/mod.rs == REC_BUF@modules/app/decision/mod.rs | derived
REC_BUF@modules/app/chronicle_cli/mod.rs == REC_BUF@modules/app/decision/mod.rs | derived
BIN_BUF >= MAX_CONTAINER_BIN_FULL | modules/common/author_core.rs
PROPOSAL_MAX <= MAX_SNAPSHOT | modules/app/aggregation/mod.rs
MAX_SNAPSHOT <= u16::MAX as usize | modules/app/aggregation/mod.rs
MAX_FRAME <= REC_BUF | modules/app/sensor_intake/mod.rs
MAX_WIN_PER_EVENT <= MAX_PANES | modules/common/agg_core.rs
MAX_LANES >= 1 && MAX_PANES >= 1 && MAX_OPS >= 1 | modules/common/agg_core.rs
COLL_CAP >= 1 | modules/common/agg_core.rs
EXT_MAX_FANIN >= 2 && EXT_MAX_FANIN <= EXT_MAX_RUNS | modules/common/extsort_core.rs
EXT_KEY_MAX <= u16::MAX as usize | modules/common/extsort_core.rs
MAX_BUILD_FIELDS <= u8::MAX as usize | modules/common/vm_core.rs
```

## Record / buffer capacities

| Limit | Value | Dim | Scope | Kind | Failure (input consumed?) | Memory/work | Rationale | Change rule |
|---|---|---|---|---|---|---|---|---|
| `REC_BUF` (expression, decision, pipeline) | 4096 / 4096 / 512 | B | per record, per module | capacity | oversized frame → `BoundaryLost` → `inputs_rejected`, channel reset (consumed: whole stream drained) | one in + one out buffer per module: 8 KiB above `TINY`, 1 KiB on `TINY` | one typed frame. `expression`, `decision` and `pipeline` carry the SAME bound and the register couples them — the three sit on one channel family, so an instance admitting more than its downstream would pass records that instance must refuse. Each declares the matching per-target `max_record`, so the advertised ceiling and the buffer behind it are one number | fix-forward format change moves all producers+consumers together |
| `STAGE_SCRATCH_CAP` | `if cfg!(target_pointer_width = "64") { STAGE_SCRATCH_HOST } else { STAGE_SCRATCH_RP }` — 12288 / 512 / 512 | B | per record (one stage, one decision run) | capacity | building past it → `ScratchOverflow` → eval error → `inputs_failed` (consumed); the `decision` instance logs `failed closed at <branch>: scratch arena overflow: the strings this branch builds pass STAGE_SCRATCH_CAP`, `chronicle decide` prints the same, and `chronicle eval` prints `stage eval: scratch arena overflow: the strings this stage builds pass STAGE_SCRATCH_CAP`. A program whose LITERALS alone pass it (`scratch_floor`) is refused before any record: by `author` against the largest arena, by `graph` and the `@plan_compiler` step against their target's (`stage_scratch_cap_for`), and by `decision` against its own, at compile time (`error: <name>: <branch> builds at least N B of strings on any record; …`), and at load by every engine (`scan_stage_code`: the `decision` FAULT names it) | one arena on the step's STACK, reset per stage; a decision hands back each predicate's strings once it has answered; never retained | what a stage or a decision BUILDS: string `+` (a chain extends in place, so it costs its result once), case maps, `replace`, base64, and the nested messages a construction packs (each level copies what it packs). Three 4096-byte records: a result is at most one `REC_BUF` frame, plus two levels of nesting around its strings — the figure the pipeline decoder's `DEC_SCRATCH` reaches for its own copies. Keyed on pointer width like `MAX_BUILD_FIELDS`, because the cost is stack; `chronicle decide` declares the same constant, so the dry run and the engine hold one bound | tracks `REC_BUF`; on the stack, so raise with the module stack, never past it |
| `STAGE_SCRATCH_HOST` / `STAGE_SCRATCH_RP` | `12288` / `512` | B | per target class | capacity source | n/a — they are the two values `STAGE_SCRATCH_CAP` takes | none | `STAGE_SCRATCH_CAP` picks one by the engine's pointer width, and `stage_scratch_cap_for(class)` by target class, so a compile for a target checks the arena its engine declares, not the compiling machine's | with `STAGE_SCRATCH_CAP` |
| `MAX_BUILD_FIELDS` | `if cfg!(target_pointer_width = "64") { 128 } else { 32 }` — 128 / 32 / 32 | fld | per record | capacity | a frame claiming more → `TooManyFields`; a stage or decoder building more → `BuildOverflow`; both → `inputs_failed` and the pipeline's `over_bound` (consumed) | one table of `Field`s per decoded or built record, on the step's stack: 4 KiB at 128 on a 64-bit core, 768 B at 32 on a 32-bit one | a typed record's field count. Keyed on pointer width, not arena, because the cost is stack: a 64-bit core gives a module at least 64 KiB of it, a 32-bit one as little as 2 KiB. At 128, `REC_BUF` rather than the field count binds for realistic records | bounded by the frame's one-byte count |
| `MAX_PIPE_FIELDS` | `MAX_BUILD_FIELDS` | fld | per record | capacity | as `MAX_BUILD_FIELDS` — the alias exists so pipeline code names the bound it is subject to | none of its own | the record field ceiling seen from the pipeline core; one name, one value | tracks `MAX_BUILD_FIELDS` |
| `STACK_CAP` | 32 | val | per program evaluation | capacity | operand 33 → `StackOverflow` → eval error → `inputs_failed` (consumed) | 32 × `Value` on the step, never retained | the operand stack one expression may build; with `MAX_LOCALS` it is the whole of a program's mutable state | fix-forward ISA change |
| `MAX_LOCALS` | 8 | val | per program evaluation | capacity | a `cel.bind` nested past it → `LocalDepth` at compile time; a program naming a slot past it → `BadLocal`, refused at load | 8 × `Value` on the step, never retained | the local slots `cel.bind` stores into; with `STACK_CAP` it is the whole of a program's mutable state | fix-forward ISA change |

## Pipeline

| Limit | Value | Dim | Scope | Kind | Failure (input consumed?) | Memory/work | Rationale | Change rule |
|---|---|---|---|---|---|---|---|---|
| `MAX_INSTANCE_STAGES` | 8 | st | per record | capacity | the graph lowering refuses a compute/map run past it (`GraphError::RunTooLong`) and `author` refuses the pipeline first; a stage container past it reaching an instance anyway → `inputs_failed`, never truncated (consumed) | 8 × `Stage` descriptor on the step | the stages one pipeline instance runs, which a compute run lowers into; the pipeline module and the CLI's stage assembly both size their tables by it | larger variant |
| `DECISION_STAGE_COST` | 100_000 | vmi | per decision stage | policy default | n/a — recorded, not consulted | none | the `max_cost` field the stage format requires; a decision stage's real bounds are the per-program costs inside its own container, enforced by `run_decision` | tracks the format |
| `MAX_CALL_ARITY_BOUND` | `u8::MAX as u64` (255) | op | per `CALL` | proof bound | n/a — not a refusal point; it sizes a compile-time assertion | none | the widest argument count a `CALL` could add to a program's static cost. With code capped at `u16::MAX` bytes by its length prefix and every op adding one unit plus this at most, the cost cannot exceed `u32::MAX`, which is what lets every wire site narrow the `u64` cost to the container's `u32` field unchecked. Held at a `u8`'s width rather than the table's actual maximum (three) so a builtin gaining arguments cannot outgrow the proof without the assertion saying so | tracks the `[cost:u32]` wire field; widening the field retires it |
| `XREC` | `if TINY { 1024 } else { RECORD_MAX }` — 8192 / 8192 / 1024 | B | per exchange record | capacity | a record that would frame larger is refused before the send (`inputs_failed`); one arriving larger than the port declares is refused by the channel | two outboxes and one intake record | one whole exchange record at the contract's `RECORD_MAX`, what each exchange port declares as `max_record`; a tiny target's ports declare 1024 | tracks the contract |
| `XSLOTS` | `if SMALL { 1 } else { 4 }` — 4 / 1 / 1 | req | per module (provider) | capacity | a request past the slots → answered 503 by the collector (consumed, counted `requests_refused`) | `XSLOTS` × (target + meta + body) in the collector | requests collected at once while their records run | larger variant |
| `XHDRS` | `if TINY { 256 } else { 2048 }` — 2048 / 2048 / 256 | B | per collected request | capacity | a request whose meta exceeds it → answered 413, never truncated (consumed) | one block per slot | the meta run a stage may read through `meta_field` | larger variant |
| `XBODY` | `if TINY { REC_BUF } else { PAYLOAD_MAX }` — 8192 / 8192 / 512 | B | per exchange body | capacity | a request body past it → answered 413; a response body past it → the response fails (`answers_failed`) and its window slot is released; never truncated (consumed) | one body per collector slot and per window slot | the contract's whole payload above `TINY`; one record on `TINY`, which decodes no larger | tracks the contract |
| `WINDOW` | `if TINY { 1 } else if SMALL { 2 } else { 8 }` — 8 / 2 / 1 | req | per module (requester) | capacity | window full → no record admitted until a response frees a slot (backpressure, consumed: no) | `WINDOW` × (request record + carry + response body) | exchanges open at once; each slot keeps its request for a replay after LINK UP | larger variant |
| `CT_BUF` | 64 | B | per module | capacity | a `content_type` param past it → load fault (`faulted`) | one buffer | the content type a pipeline with `answer` set uses when its record names none | larger variant |
| `ENC_BUF` | `REC_BUF` — 4096 / 4096 / 512 | B | per record | capacity | encoder output past it → the record fails (`inputs_failed`), never truncated (consumed) | two buffers: the trailing encoder's output and the leading decoder's frame | an encoded payload is copied into the one-record output buffer and a decoded frame is a stage input, so neither can usefully exceed a record | tracks `REC_BUF` |
| `KEY_BUF` | `if TINY { 64 } else { KEY_MAX }` — 512 / 512 / 64 | B | per open exchange | capacity | a record whose carry (field 254) exceeds it is refused before the send (`carry_refused`), never truncated — a clipped context rejoins the wrong request; a collected request target past it → answered 413 | one carry per window slot, one target per collector slot | the carry the requester keeps beside an exchange, and a request target, held to the contract's `KEY_MAX` | tracks the contract |
| `RDEC_PROG_BUF` | `if TINY { 0 } else { PROG_BUF }` | B | per module | capacity | `response_decode` past the buffer → load fault (`faulted`); a tiny target carries no reply decoder and takes responses whose body is already a frame | one program buffer (the `response_decode` blob arrives straight into it) | the program that turns a response body into a record | larger variant |
| `MAP_STAGE_COST` | 100,000 | vmi | per map stage | proof bound | n/a — the recorded bound; the driver meters every element's predicate against the container's own cost | none | a map stage's recorded cost, like a decision's: the element count is bounded by the declared `max` (≤ 255) | fix-forward |
| `EXCHANGE_STATUS_FIELD` | 253 | fld | per response record | invariant | n/a — a field number; a body's own 253 is replaced, not duplicated | none | the HTTP status an exchange was answered with, on a record made from the response, apart from anything the body says; the schema compiler accepts it only as an int | fix-forward format change |
| `MAX_VERSIONS` | 8 | ver | per module | capacity | reload adding a 9th version → reload rejected, active table unchanged | version table in `VBIN_BUF` | concurrent blue/green + a few pinned generations | larger variant |
| `VERSION_TAG_CAP` | 24 | B | per version | capacity | a release manifest naming a tag > 24 B is refused at validation (`release_core`), before anything is applied; the device's control path bounds a tag only by its one-byte length | one 24 B default-tag copy in the reconciler | a version label, not a payload | fix-forward |
| `VERSION_DIGEST_LEN` | 8 | B | per version | invariant | a reload frame whose entry is short of 8 digest bytes → reload rejected, active table unchanged | 8 B × versions | a content digest wide enough to name a program in a table of `MAX_VERSIONS`; the device resolves by tag and does not verify the digest on the fast path — it is the control plane's content identity, so one tag means one set of bytes across a fleet | fix-forward format change |
| `VERSION_SELECTOR_FIELD` | 255 | fld | per record | invariant | a record whose selector names no loaded version → fails closed, never the default | none — a field number, not storage | the reserved field a request pins its version with; in the engines' reserved block `240..=255`, outside data fields `1..=239`; the schema compiler accepts it only as a string or bytes | fix-forward format change |
| `CARRY_FIELD` | 254 | fld | per record | invariant | n/a — a field number, not a refusal point; a connector returns it unchanged | none — a field number, not storage | the reserved field a record's carried context (a nested message) rides in across an effect; in the engines' reserved block `240..=255`, outside data fields `1..=239`; the schema compiler accepts it only as a message | fix-forward format change |
| `VBIN_BUF` | `if TINY { 3072 } else { 8192 }` — 8192 / 8192 / 3072 | B | per module | capacity | candidate table past the ceiling → reload rejected, active table untouched | held in TWO copies, active and candidate, so it costs twice what it says: 16 KiB above `TINY`, 6 KiB on `TINY` | the compiled version table, holding every stage of every loaded version. Staging a candidate beside the active table is what lets a reload be rejected without disturbing what is running. A tiny target carries one program plus headroom instead, since a node that size is reconfigured by OTA rather than by hot-swapping versions under load | larger variant |
| `PROG_BUF` | `pipe::PIPE_PROG_BUF` (2048, every class) | B | per program | capacity | program > 2 KiB → load fault (`faulted`) | per encoder/decoder slot | one compiled stage/encoder/decoder program | larger variant |
| `DEC_SCRATCH` | `if TINY { 1024 } else { 3 * REC_BUF }` — 12288 / 12288 / 1024 | B | per record (pipeline decoder) | capacity | a decoder building past it → `ScratchOverflow` → the record fails to decode (counted, consumed) | one arena, reset per record | what a decode program BUILDS rather than borrows: keys and hex (`CAT`, `HEX`), and a document with a policy's defaults applied (`JSONDEF`, one copy per default — three of a full-ceiling body above `TINY`) | tracks `REC_BUF` |
| `RESYNC_STEP` | 64 | B | per step (pipeline raw intake) | work | a longer run of bytes that start no record → resynchronised over several steps, never dropped unaccounted (each run one `inputs_rejected`, its bytes in `resync_bytes`) | one decode attempt per byte dropped | bounds the decode attempts one step spends resynchronising a raw stream on `record_in`, so garbage cannot hold the scheduler; the run continues next step | larger slice per step |

## Decision

| Limit | Value | Dim | Scope | Kind | Failure (input consumed?) | Memory/work | Rationale | Change rule |
|---|---|---|---|---|---|---|---|---|
| `CONT_BUF` | `decision_cont_buf_for(TARGET_CLASS)`: `MAX_CONTAINER_BIN` on tiny, else `MAX_CONTAINER_BIN_FULL` — 16384 / 16384 / 6144 | B | per module | capacity | container past the buffer, or one cut short → FAULT; the instance names it and refuses input | one container — the `program` param arrives straight into it — 16 KiB state, 6 KiB on `TINY` | the largest container the authoring path can produce, TAKEN from `pipeline_core` rather than restated. Split by target class because one number cannot serve both ends of the arena range: a 29-arm lifecycle table measures 7894 B, about 272 B an arm, so `TINY` cannot hold even 23 arms of that shape, while 16 KiB is a negligible share of a 960 MiB arena | derived — checked, not chosen; `author_core` asserts `BIN_BUF >= MAX_CONTAINER_BIN_FULL` |

## Aggregation

| Limit | Value | Dim | Scope | Kind | Failure (input consumed?) | Memory/work | Rationale | Change rule |
|---|---|---|---|---|---|---|---|---|
| `AGG_CAP_LANES` / `AGG_CAP_PANES` / `AGG_CAP_OPS` / `AGG_CAP_COLL` / `AGG_CAP_CKPT` / `AGG_CAP_FRAME` | `agg_*_for(CLASS)` in `pipeline_core.rs` — 128,8,8,16,61440,256 full / 16,8,8,16,40960,128 small / 4,4,4,4,4096,128 tiny; `chronicle author` and `graph` hold a definition to the same functions for the target they compile for | ln/pn/op/rec | per mount | capacity source | n/a — they are where the bounds below are CHOSEN | sizes every lane table, the emission queue and the snapshot | `agg_core` is `include!`d and cannot see the arena, so the mounting site supplies these: the engine chooses them from `TARGET_CLASS` (`TINY`). They dominate the engine's state because the emission queue, and the snapshot buffer are all lane×pane products | target class; a new class is an edit at the mount |
| `MAX_LANES` | `AGG_CAP_LANES` — 128 / 16 / 4 | ln | per module | capacity | a new key while every lane is held → counted in `lane_overflows`, and each of the event's open windows is answered with its state absent (consumed); a lane is released once its key's windows have all closed, and a lane the key takes later answers absent for any window that may hold the refused event (`REFUSED_BUCKETS`) | lane cells = lanes × panes × ops | distinct keys held concurrently; overflow is counted, never silent | larger variant / partition the keyspace |
| `MAX_PANES` | `AGG_CAP_PANES` — 8 / 8 / 4 | pn | per lane | capacity | a definition whose `ceil((size + lateness + horizon) / step)` exceeds it → refused (`AggError::PaneBudget` at ingest, a load FAULT in the module, an error in `chronicle author`/`graph` for the target); within that budget a lane cannot run out of panes | see lanes | sliding-window panes per key | larger variant |
| `MAX_OPS` | `AGG_CAP_OPS` — 8 / 8 / 4 | op | per module | capacity | an operator past the ceiling → build_spec reject (consumed: no) | ops × lane cells | operators per aggregation | larger variant |
| `MAX_WIN_PER_EVENT` | `AGG_CAP_PANES` — 8 / 8 / 4 | win | per event | capacity | n/a — the pane budget (`MAX_PANES`) refuses a definition whose event would fall in more windows | bounds per-event work | the windows one event falls in | larger variant |
| `COLL_CAP` | `AGG_CAP_COLL` — 16 / 16 / 4 | rec | per collection cell | capacity | a member past the ceiling → `coll_overflows`, and a Distinct or Quantile cell with no exact answer is emitted absent, never as a lower bound; TopK evicts its smallest and stays exact while `k` ≤ the ceiling (consumed) | one `i64` per retained value, per lane-pane cell | bounded collection operators | larger variant |
| `REFUSED_BUCKETS` | `AGG_REFUSED_BUCKETS` — 8 | rec | per module | capacity | n/a — two keys sharing a bucket share its refusal mark, which only ever makes an answer absent, never wrong | 8 × i64 in the state and the checkpoint | the refusal record: per bucket, the latest event time of a key refused a lane, so a lane taken later knows which windows may hold an event it never folded | fix-forward |
| `REC_BUF` (aggregation) | `by_arena(512, 1024, 4096)` — 4096 / 1024 / 512 | B | per event | capacity | oversized event frame → refused and counted, never truncated | one input buffer | one typed event frame. Three-way rather than the two the other engines use, because this module's other buffers already span two orders of magnitude and the small class can afford the middle size | target class |
| `CONT_BUF` (aggregation) | `agg_cont_buf_for(CLASS)` — 4096 / 2048 / 1024 | B | per module | capacity | container past the buffer, or cut short → FAULT; the instance names it and refuses input | one container plus a same-sized IR scratch | the compiled aggregation definition. Smaller than `decision`'s because an aggregation definition is a key program, a time program, an emit program and a handful of operators — not 32 rule arms | target class |
| `KEY_CAP` | `AGG_KEY_CAP` — 48 | B | per key | capacity | key > 48 B → `AggError::KeyTooLong`, the event is refused and counted in `inputs_failed` (consumed) | 48 B × lanes | a routing key, not a payload. NOT scaled with the class: a key is an identity, so truncating one would merge two distinct keys into a single lane and aggregate across them, and 48 bytes is what a routing key needs however many of them a die can hold | fix-forward |
| `EMIT_FRAME_CAP` | `AGG_CAP_FRAME` — 256 / 128 / 128 | B | per emission | capacity | an answer that encodes past it goes out with its `ctx.state` absent, counted in `emit_failures`; one whose key alone is past it is not delivered, counted in `outputs_failed` too. The event is folded either way (consumed) | stack, one frame | one answer's frame: the result `emit` constructs | larger variant |
| `EVENT_SCRATCH` | `AGG_EVENT_SCRATCH` — 128 | B | per key, time, selector or filter program | capacity | building past it → `ScratchOverflow`, the event is refused and counted in `inputs_failed` (consumed) | one arena on the step's stack, reset per program | the strings one of these programs builds; past a key's 48 bytes there is little use for more | fix-forward |
| `EMIT_SCRATCH` | `if cfg!(target_pointer_width = "64") { 2 * AGG_CAP_FRAME } else { AGG_CAP_FRAME }` — 512 / 128 / 128 | B | per emission | capacity | building past it faults the field being built, which is left absent and counted in `emit_failures` | one arena on the step's stack | the strings and nested messages an answer builds, twice the answer on a 64-bit core, whose stack holds it | tracks `AGG_CAP_FRAME` |
| `EMIT_FRAME_MAX` | `agg::EMIT_FRAME_CAP` — 256 / 128 / 128 | B | per emission | capacity | none of its own: the engine delivers nothing larger than `EMIT_FRAME_CAP` | queue frame bound | one answer in the emission queue | tracks `EMIT_FRAME_CAP` |
| `EMIT_Q_CAP` | `EMIT_FRAMES_PER_EVENT * (2 + EMIT_FRAME_MAX)` — 528,384 / 33,280 / 4,160 | B | per event | capacity | queue full → `emit_overflow` → `outputs_failed` (consumed) | the queue, and the largest single buffer the engine holds on `HOST` | a whole fan-out event's emissions, drained one/step | derived — checked, not chosen: a literal here can be cut below the fan-out it bounds, turning the no-drop invariant into a live `emit_overflow` path |
| `MAX_SNAPSHOT` | `AGG_CAP_CKPT` — 61,440 / 40,960 / 4,096 | B | per checkpoint | capacity | a definition whose lanes could checkpoint to more → refused (`AggError::CheckpointBudget` at ingest, a load FAULT in the module, an error in `chronicle author`/`graph` for the target), so no state an instance reaches is ever too large | snapshot staging buffer | one checkpoint, taken as one record and resumed from as one `state` param | the `state` param's `u16` length and the `Pending` cursor bound it at 65,535 |
| `PROPOSAL_MAX` | `3 + 2048` (2,051, every class) | B | per proposal | capacity | a checkpoint larger than one log entry → not proposed, counted in `proposals_refused`; a load FAULT while the instance is staged | staged in the checkpoint buffer | one replicated checkpoint: a 3-byte envelope and clustor's `MAX_ENTRY_BODY` | clustor's entry size |
| `EMIT_FRAMES_PER_EVENT` | `MAX_LANES * MAX_PANES * 2` — 2,048 / 256 / 32 | rec | per event | derived | n/a — it is the fan-out, not a refusal point | sizes `EMIT_Q_CAP` | every live pane on an `OnProcessing` trigger, then again on finalisation | derived — moves with the lane/pane capacities, which is the point |
| `AGG_CKPT_GLOBAL_BYTES` | `3 + 8 + 8 + 7 * 4 + 8 * AGG_REFUSED_BUCKETS + 1 + 8 + 8` (128, every class) | B | per checkpoint | derived | n/a | none | the snapshot's fixed part: version, the `MAX_OPS` and `MAX_PANES` it was laid out with, the definition's fingerprint, max event time, seven counters, the refusal record, lane count, processing clock, checksum | tracks the `agg_core::snapshot` layout |
| `AGG_CKPT_LANE_BYTES` | `1 + 1 + 2 + AGG_KEY_CAP + 8 + 1` (61, every class) | B | per lane | derived | n/a | none | one lane's header: slot, key discriminant, key length, key, refusal mark, pane count. A pane adds `agg_ckpt_pane_bytes`: 16, 16 per accumulator in use and 8 per collection value | tracks the `agg_core::snapshot` layout |

## External sort and grouping

`extsort_core` sorts any number of records in a caller-given work buffer,
spilling sorted runs to a run store; `monoid_core` folds grouped records
exactly. Their memory is the consumer's budget, not a constant; these are the
ceilings inside it.

| Limit | Value | Dim | Scope | Kind | Failure (input consumed?) | Memory/work | Rationale | Change rule |
|---|---|---|---|---|---|---|---|---|
| `EXT_MAX_FANIN` | 16 | run | per merge | capacity | more runs than fit → an extra merge pass, never a refusal | one read block per input run, and one `Reader` per fan-in slot in the sort's state | the reader table a sort holds — a pending block request and a cursor per input run of the merge in progress — so a merge's state is bounded whatever the input. A policy ceiling: the work buffer usually affords fewer (`cap / block − 1`, at least 2), and a merge that cannot take every run at once takes another pass | larger reader table |
| `EXT_MAX_RUNS` | 64 | run | per sort | capacity | runs near the ceiling are folded into one while input is still arriving — input length is unbounded | one `RunInfo` per run | the tracking table; folding keeps it bounded for any input | larger table |
| `EXT_KEY_MAX` | 1024 | B | per record | capacity | longer normalised key → `ExtErr::TooLarge` at push (consumed: no, the operator reports it) | on the record, in the buffer and runs | keys compare in full, so a key is held whole; the `u16` key-length field bounds it | fix-forward record format |
| `EXT_REC_HDR` | 16 | B | per record | format | n/a | per record | `[len u32][seq u64][gkey_len u16][key_len u16]` | fix-forward format change |
| `EXT_BLOCK_HDR` | 8 | B | per block | format | a block failing its CRC or framing, an empty block, or a run ending before its recorded length → `ExtErr::Corrupt`; a failing block's records are never emitted | per block | `[payload_len u32][crc32c u32]` | fix-forward format change |
| `MONOID_VALUE_CAP` | 64 | B | per accumulator | capacity | a longer bytes value is kept as this prefix and a truncation mark: a min/max/quantile answer that is truncated is reported absent, never as a different string, and a `distinct` count that met two such values sharing the prefix is reported absent rather than guessed | one cell per aggregate | bounded per-group state. A kept prefix still orders exactly against any value that differs within it or is no longer than it; only two values both past the cap and sharing the prefix cannot be told apart | larger cell |

## Authoring buffers

| Limit | Value | Dim | Scope | Kind | Failure (input consumed?) | Memory/work | Rationale | Change rule |
|---|---|---|---|---|---|---|---|---|
| `PLAN_BUF` | 65536 | B | per document | capacity | `.plan` source > 64 KiB → refused before author (does not hang) | source staging | one document carrying a whole protocol surface: discovery, authn, mTLS, authz, admission and CRUD on one request path | larger variant, in state |
| `ARGV_BUF` | `2 * PLAN_BUF` (131072) | B | per invocation | capacity | argv record past the buffer → bounded retry then ERROR, applet gets no argv | argv staging | the hex of a max document as one argv record; DERIVED so the two cannot drift apart and leave a document that compiles but never reaches the applet | tracks `PLAN_BUF` (2x) |
| `MAX_RULE` | 32 | rec | per decision (author) | capacity | 33rd rule arm → author reject | a span per program in the module's `CodePool` (`CODE_POOL`), not the stack | a state machine's arm count follows its states: entry and exit conditions over a handful of states reach the twenties without padding | raise with the buffers in state, never on a PIC frame |
| `PLAN_MESSAGES` | 32 | op | per document | capacity | message 33 → a parse error at that declaration (`TooMany`), compile aborts | one `MessageDecl` per message in the parser's tables (module state), and one index per message on the stack while the Schema's closure is sorted | the messages one plan's stages read and write; the Schema's closure is sized by this table, so a document that parses always seals | fix-forward |
| `PLAN_FIELDS` | 256 | op | per document | capacity | field 257 → a parse error at that declaration (`TooMany`), compile aborts | one `FieldDecl` per field in the parser's tables, and one `u16` per field of the message being sorted while the Schema's closure is built | every field of every message the document declares; the closure sorts one message's fields in a buffer of this size | fix-forward |
| `CODE_POOL` | `2 * MAX_CONTAINER_BIN_FULL` — 32768 | B | per declaration (author) | capacity | the programs of one decision or aggregation compiling past it together → author reject | one buffer in module state | every `when` and result of a decision, end to end; twice the largest container an engine loads, so `author` takes whatever `graph` lowers | tracks `MAX_CONTAINER_BIN_FULL` |
| `BIN_BUF` | 16384 | B | per artefact (author) | capacity | artefact past the buffer → author reports and refuses | 3 work buffers in module state | one sealed artefact: its container, its lowered code, and the digest-free encoding the two-pass seal needs | larger variant, in state |
| `SEAL_BUF` | `3 * MAX_CONTAINER_BIN_FULL` — 49152 | B | per sealed artefact (author) | capacity | `error: '<name>' is too large to seal: an artefact holds at most 49152 bytes` | 2 work buffers in module state | a sealed decision holds each arm's source beside its bytecode, so it is larger than the container an engine loads | tracks `MAX_CONTAINER_BIN_FULL` |
| `MAX_CONTAINER_BIN` | 6144 | B | per artefact (format) | capacity | the decision engine FAULTs on its load check (`CONT_BUF`); the authoring path refuses first | sizes the decision engine's container buffer on a 64 KiB-arena target | the largest compiled artefact container a `TINY` target can hold. A target whose whole state arena is 65,536 B cannot spend 16 KiB of it on one engine's container, so the floor buys its headroom back and accepts a table of roughly 22 arms | chosen; bounded above by `MAX_CONTAINER_BIN_FULL` |
| `MAX_CONTAINER_BIN_FULL` | 16384 | B | per artefact (format) | capacity | as `MAX_CONTAINER_BIN`: the decision engine FAULTs, the authoring path refuses first | sizes the decision engine's container buffer off `TINY` | the largest compiled artefact container that can exist. It is the number the authoring path and the runtime engines must agree on, so it lives in the core both `include!` and neither owns, and `BIN_BUF` is asserted against it. 16384 admits the 32 arms `MAX_RULE` already permits at the ~272 B an arm a real lifecycle table costs | chosen; raise with `author_core::BIN_BUF`, which asserts it is at least this |
| `OUT_BUF` | `2 * BIN_BUF + 4096` (36864) | B | per invocation | capacity | reply past the buffer → "too large to print", exit 1 | stdout staging in state | an artefact printed as HEX (2x) plus the YAML `graph` wraps it in; the `stdout` port takes one whole reply as a record | tracks `BIN_BUF` (2x) |
| `REC_BUF` (chronicle_cli) | `if TINY { 512 } else { 4096 }` — 4096 (the applet runs only on `HOST` targets) | B | per dry-run record | capacity | a `record_hex` past it → `error: record frame larger than the engine admits (REC_BUF 4096 B)`; a result or output frame past it → `error: result frame larger than a decision instance's record (REC_BUF 4096 B)`, exit 1 | the record, the stage ping-pong pair and the output frame, in state; the frame prints as hex straight into stdout | `eval` and `decide` are the diagnosis path for the engines, so they hold the engines' record bound — the SAME derivation, coupled by the register: a dry run holding less refuses results the engine carries, one holding more passes records the engine refuses | tracks the engines' `REC_BUF` |

## Authoring document and CLI ceilings

Ceilings on what one `.plan` document may declare and what the authoring CLI
accepts. Every one refuses: a document past a ceiling is rejected with a named
error and compiles to nothing, so a deployment unit is never a truncated version
of the document that produced it.

| Limit | Value | Dim | Scope | Kind | Failure (input consumed?) | Memory/work | Rationale | Change rule |
|---|---|---|---|---|---|---|---|---|
| `PLAN_ARTEFACTS` | 1 + `PLAN_EXPRESSIONS` + `PLAN_TRANSFORMATIONS` + `PLAN_MAPS` + `PLAN_DECISIONS` + `PLAN_PIPELINES` + `PLAN_AGGREGATIONS` + `PLAN_RESOURCES` — 97 | op | per document | capacity | unreachable from a document that parses: each declaration that seals is bounded by its parser table first (that table's `TooMany` at the declaration). Were the two ever to drift, authoring refuses before sealing anything: `error: the plan seals N artefacts, and at most M fit` | one `ArtefactRef` (kind, symbol span, digest: 44 B) per artefact in module state (`PlanTables::refs`), 4.3 KiB; the Plan encoder reads them one at a time (`PlanRefs`), so no entry array is built on the stack | every sealed artefact becomes a Plan ref, and the Schema is one of them: derived from the parser's tables, so the table never refuses a document the parser accepted | derived — checked, not chosen; tests hold it to the sum and seal a plan that fills every pipeline slot |
| `PLAN_EXPRESSIONS` | 16 | op | per document | capacity | expression 17 → a parse error at that declaration (`TooMany`), compile aborts | one declaration per entry in the parser's tables (module state) | an `expression` (and each `requires`/`ensures` guard names one): each seals one artefact, so this table is a term of `PLAN_ARTEFACTS` | fix-forward; raising it raises `PLAN_ARTEFACTS` with it |
| `PLAN_TRANSFORMATIONS` | 24 | op | per document | capacity | transformation 25 → a parse error at that declaration (`TooMany`), compile aborts | one declaration per entry in the parser's tables (module state) | a `transformation`: each seals one artefact, so this table is a term of `PLAN_ARTEFACTS` | fix-forward; raising it raises `PLAN_ARTEFACTS` with it |
| `PLAN_MAPS` | 8 | op | per document | capacity | map 9 → a parse error at that declaration (`TooMany`), compile aborts | one declaration per entry in the parser's tables (module state) | a `map`, whose predicate seals as an Expression: each seals one artefact, so this table is a term of `PLAN_ARTEFACTS` | fix-forward; raising it raises `PLAN_ARTEFACTS` with it |
| `PLAN_DECISIONS` | 16 | op | per document | capacity | decision 17 → a parse error at that declaration (`TooMany`), compile aborts | one declaration per entry in the parser's tables (module state) | a `decision`: each seals one artefact, so this table is a term of `PLAN_ARTEFACTS` | fix-forward; raising it raises `PLAN_ARTEFACTS` with it |
| `PLAN_PIPELINES` | 16 | op | per document | capacity | pipeline 17 → a parse error at that declaration (`TooMany`), compile aborts | one declaration per entry in the parser's tables (module state) | a `pipeline`: each seals one artefact, so this table is a term of `PLAN_ARTEFACTS` | fix-forward; raising it raises `PLAN_ARTEFACTS` with it |
| `PLAN_AGGREGATIONS` | 8 | op | per document | capacity | aggregation 9 → a parse error at that declaration (`TooMany`), compile aborts | one declaration per entry in the parser's tables (module state) | an `aggregation`: each seals one artefact, so this table is a term of `PLAN_ARTEFACTS` | fix-forward; raising it raises `PLAN_ARTEFACTS` with it |
| `PLAN_RESOURCES` | 8 | op | per document | capacity | resource 9 → a parse error at that declaration (`TooMany`), compile aborts | one declaration per entry in the parser's tables (module state) | a `resource` (a contract when it has a body): each seals one artefact, so this table is a term of `PLAN_ARTEFACTS` | fix-forward; raising it raises `PLAN_ARTEFACTS` with it |
| `MAX_PIPELINE_STAGES` | 16 | st | per pipeline, per document | capacity | stage 17 → `error: a pipeline declares at most 16 stages`, from `author` and `graph` alike | 16 × (span, kind, connector) while lowering | the stages one pipeline declares, decisions and effects included; each compute run within it is further held to `MAX_INSTANCE_STAGES` | fix-forward |
| `MAX_GUARDS` | 4 | op | per transformation, per document | capacity | guard 5 → `error: too many guards on one transformation`, from `author` and `graph` alike | 4 × `GuardRef` while sealing | the `requires` and `ensures` guards one transformation names together; each lowers to a stage of the transformation's compute run, so `MAX_INSTANCE_STAGES` bounds them too | fix-forward |
| `MAX_LOWERED_STAGES` | `2 * MAX_PIPELINE_STAGES` — 32 | st | per pipeline, per document | capacity | stage 33 → `error: a pipeline lowers to at most 32 stages, its guards counted`, from `author` and `graph` alike | 32 × (span, kind, connector, owner, route) while lowering | the stages a pipeline lowers to once each transformation's guards are stages of their own; within `MAX_CHAIN` | tracks `MAX_PIPELINE_STAGES` |
| `MAX_RESOURCE_OPS` | 8 | op | per resource contract, per document | capacity | operation 9 → `error: too many operations in one resource` | 8 × `ResourceOpSpec` while sealing | the operations one resource contract declares | fix-forward |
| `MAX_OP` | 8 | op | per aggregation, per document | capacity | operator 9 → `error: too many operators in one aggregation` | compile-time only | an aggregation's operator count; mirrors `MAX_OPS` in the engine | raise with `MAX_OPS` |
| `MAX_BIND` | 8 | op | per document | capacity | resource 9 → `error: too many resources`; entry 9 → `error: too many entries`; import 9 → `error: too many imports` | 8 × `BindingSpec` + 8 × `EntrySpec` + 8 × `PlanEntry` | the resource requirements, activatable entries and imported plans one document may declare. The applet's plan arena holds 8 imports and 16 resource operations across the document, so there a 9th import or a 17th operation is refused while parsing, as `more entries than the plan arena holds` | fix-forward |
| `MAX_BINDINGS` | 8 | op | per deployment | capacity | binding 9 → parse refuses, the deployment does not compile | 8 × `BindingSpec` | deployment bindings one graph may resolve | fix-forward |
| `MAX_BINDING_PARAMS` | 12 | fld | per binding | capacity | param 13 → parse refuses | 12 × param span per binding | a connector's parameter list | fix-forward |
| `MAX_ARGV` | 24 | op | per CLI invocation | capacity | argument 25 → `error: too many arguments`; `split_argv` counts past the buffer so the refusal is on the true count | 24 spans | the applet's argument vector | fix-forward |
| `MAX_SET` | `PLAN_ARTEFACTS` — 97 | op | per comma-separated argument | capacity | item 98 → `error: too many capabilities` / `too many bindings`, or a refused digest list; `split_csv` counts past the buffer | 97 slices on the `activate` frame | one list-valued CLI argument; `activate` must be told of every artefact a Plan may name | tracks `PLAN_ARTEFACTS` |
| `MAX_REFS` | 6 | op | per `seal-plan` invocation | capacity | ref 7 → `error: too many refs` | 6 × (digest, kind) | the `[<kind> <pkg.sym> <digest>]` artefact refs `chronicle seal-plan` takes | fix-forward |
| `MAX_TRUSTED` | 8 | op | per `verify` invocation | capacity | key 9 → `error: too many trusted keys` | 8 × 32 B | trusted signing keys one verification may be given | fix-forward |

## Observability

| Limit | Value | Dim | Scope | Kind | Failure (input consumed?) | Memory/work | Rationale | Change rule |
|---|---|---|---|---|---|---|---|---|
| `ACCT_METRIC_COUNT` | 14 | inst | per module | invariant | manifest not front-loading these 14 in order → the build is refused | 14 baseline instruments | the common accounting block emitted as ids 0..13 | fix-forward (adds shift downstream ids) |
| `TLM_INTERVAL_MS` | 5000 | ms | per module | policy default | n/a (throttle only) | one publish per 5 s when subscribed | a uniform collector cadence (matches the fluxor DNS module) | configuration change |

## OTA slot

`chronicle slot-verify` checks a stored node image before it is written over a
working slot (`slot_core.rs`). The header layout is Fluxor's, read from the
SDK's node-image codec rather than copied. The verifier enforces no slot
capacity: Fluxor sizes each board's slot from its flash layout, so only the
writer that knows the board can refuse an image as too large. The verifier
checks that every extent lies inside the image it was given.

| Limit | Value | Dim | Scope | Kind | Failure (input consumed?) | Memory/work | Rationale | Change rule |
|---|---|---|---|---|---|---|---|---|
| `SLOT_HEADER_SIZE` | `fluxor_abi::wire::node_image::HEADER_SIZE` — 256 | B | per image | format invariant | a shorter image → `TooShort` before any field is read | the fixed preamble the magic, version, epoch, payload digest and ABI pin live in | the node image's fixed header | follows Fluxor's node-image format |

## Machine-checked constants

Fluxor parses the block below and checks that each named constant still has the
recorded right-hand side at the recorded source path. Format per line: `NAME |
source_path | expected_rhs`, where the right-hand side is compared as TEXT after
whitespace normalisation, so a constant defined in terms of another is pinned to
that relationship rather than to a number that would quietly stop tracking it.

Every ceiling-shaped constant in a file this block names must appear here; an
unregistered one fails the build rather than waiting to be noticed. Keep it in
step with the tables above: the tables are prose, this block is what the build
checks.

```limit-register
MAX_LANES | modules/common/agg_core.rs | AGG_CAP_LANES
MAX_PANES | modules/common/agg_core.rs | AGG_CAP_PANES
MAX_OPS | modules/common/agg_core.rs | AGG_CAP_OPS
MAX_WIN_PER_EVENT | modules/common/agg_core.rs | AGG_CAP_PANES
COLL_CAP | modules/common/agg_core.rs | AGG_CAP_COLL
REFUSED_BUCKETS | modules/common/agg_core.rs | AGG_REFUSED_BUCKETS
KEY_CAP | modules/common/agg_core.rs | AGG_KEY_CAP
MAX_SNAPSHOT | modules/common/agg_core.rs | AGG_CAP_CKPT
EMIT_FRAME_CAP | modules/common/agg_core.rs | AGG_CAP_FRAME
EVENT_SCRATCH | modules/common/agg_core.rs | AGG_EVENT_SCRATCH
EMIT_SCRATCH | modules/common/agg_core.rs | if cfg!(target_pointer_width = "64") { 2 * AGG_CAP_FRAME } else { AGG_CAP_FRAME }
AGG_EVENT_SCRATCH | modules/common/pipeline_core.rs | 128
AGG_KEY_CAP | modules/common/pipeline_core.rs | 48
AGG_REFUSED_BUCKETS | modules/common/pipeline_core.rs | 8
AGG_CKPT_GLOBAL_BYTES | modules/common/pipeline_core.rs | 3 + 8 + 8 + 7 * 4 + 8 * AGG_REFUSED_BUCKETS + 1 + 8 + 8
AGG_CKPT_LANE_BYTES | modules/common/pipeline_core.rs | 1 + 1 + 2 + AGG_KEY_CAP + 8 + 1
AGG_CAP_LANES | modules/app/aggregation/mod.rs | agg_lanes_for(CLASS)
AGG_CAP_PANES | modules/app/aggregation/mod.rs | agg_panes_for(CLASS)
AGG_CAP_OPS | modules/app/aggregation/mod.rs | agg_ops_for(CLASS)
AGG_CAP_COLL | modules/app/aggregation/mod.rs | agg_coll_for(CLASS)
AGG_CAP_CKPT | modules/app/aggregation/mod.rs | agg_ckpt_max_for(CLASS)
AGG_CAP_FRAME | modules/app/aggregation/mod.rs | agg_frame_max_for(CLASS)
MAX_INSTANCE_STAGES | modules/common/pipeline_core.rs | 8
KEY_BUF | modules/app/pipeline/mod.rs | if TINY { 64 } else { KEY_MAX }
XREC | modules/app/pipeline/mod.rs | if TINY { 1024 } else { RECORD_MAX }
XSLOTS | modules/app/pipeline/mod.rs | if SMALL { 1 } else { 4 }
XHDRS | modules/app/pipeline/mod.rs | if TINY { 256 } else { 2048 }
XBODY | modules/app/pipeline/mod.rs | if TINY { REC_BUF } else { PAYLOAD_MAX }
WINDOW | modules/app/pipeline/mod.rs | if TINY { 1 } else if SMALL { 2 } else { 8 }
CT_BUF | modules/app/pipeline/mod.rs | 64
RDEC_PROG_BUF | modules/app/pipeline/mod.rs | if TINY { 0 } else { PROG_BUF }
MAX_PIPE_FIELDS | modules/common/pipeline_core.rs | MAX_BUILD_FIELDS
MAX_REFS | modules/app/chronicle_cli/mod.rs | 6
MAX_TRUSTED | modules/app/chronicle_cli/mod.rs | 8
MAX_ARGV | modules/common/author_core.rs | 24
MAX_SET | modules/common/author_core.rs | PLAN_ARTEFACTS
PLAN_ARTEFACTS | modules/common/author_core.rs | 1 + PLAN_EXPRESSIONS + PLAN_TRANSFORMATIONS + PLAN_MAPS + PLAN_DECISIONS + PLAN_PIPELINES + PLAN_AGGREGATIONS + PLAN_RESOURCES
PLAN_EXPRESSIONS | modules/common/author_core.rs | 16
PLAN_TRANSFORMATIONS | modules/common/author_core.rs | 24
PLAN_MAPS | modules/common/author_core.rs | 8
PLAN_DECISIONS | modules/common/author_core.rs | 16
PLAN_PIPELINES | modules/common/author_core.rs | 16
PLAN_AGGREGATIONS | modules/common/author_core.rs | 8
PLAN_RESOURCES | modules/common/author_core.rs | 8
MAX_PIPELINE_STAGES | modules/common/author_core.rs | 16
MAX_GUARDS | modules/common/author_core.rs | 4
MAX_LOWERED_STAGES | modules/common/author_core.rs | 2 * MAX_PIPELINE_STAGES
MAX_RESOURCE_OPS | modules/common/author_core.rs | 8
MAX_OP | modules/common/author_core.rs | 8
MAX_BIND | modules/common/author_core.rs | 8
MAX_BINDINGS | modules/common/author_core.rs | 8
MAX_BINDING_PARAMS | modules/common/author_core.rs | 12
DECISION_STAGE_COST | modules/common/lower_core.rs | 100_000
MAX_CALL_ARITY_BOUND | modules/common/lower_core.rs | u8::MAX as u64
ENC_BUF | modules/app/pipeline/mod.rs | REC_BUF
MAX_BUILD_FIELDS | modules/common/vm_core.rs | if cfg!(target_pointer_width = "64") { 128 } else { 32 }
MAX_VERSIONS | modules/common/version_core.rs | 8
VERSION_TAG_CAP | modules/common/version_core.rs | 24
VERSION_DIGEST_LEN | modules/common/version_core.rs | 8
VERSION_SELECTOR_FIELD | modules/common/version_core.rs | 255
MAX_LOCALS | modules/common/vm_core.rs | 8
MAP_STAGE_COST | modules/common/lower_core.rs | 100_000
DEC_SCRATCH | modules/app/pipeline/mod.rs | if TINY { 1024 } else { 3 * REC_BUF }
EXCHANGE_STATUS_FIELD | modules/common/pipeline_core.rs | 253
CARRY_FIELD | modules/common/pipeline_core.rs | 254
STACK_CAP | modules/common/vm_core.rs | 32
STAGE_SCRATCH_CAP | modules/common/pipeline_core.rs | if cfg!(target_pointer_width = "64") { STAGE_SCRATCH_HOST } else { STAGE_SCRATCH_RP }
STAGE_SCRATCH_HOST | modules/common/pipeline_core.rs | 12288
STAGE_SCRATCH_RP | modules/common/pipeline_core.rs | 512
MAX_RULE | modules/common/author_core.rs | 32
PLAN_MESSAGES | modules/common/author_core.rs | 32
PLAN_FIELDS | modules/common/author_core.rs | 256
CODE_POOL | modules/common/author_core.rs | 2 * MAX_CONTAINER_BIN_FULL
SEAL_BUF | modules/common/author_core.rs | 3 * MAX_CONTAINER_BIN_FULL
BIN_BUF | modules/common/author_core.rs | 16384
EXT_REC_HDR | modules/common/extsort_core.rs | 16
EXT_BLOCK_HDR | modules/common/extsort_core.rs | 8
EXT_MAX_FANIN | modules/common/extsort_core.rs | 16
EXT_MAX_RUNS | modules/common/extsort_core.rs | 64
EXT_KEY_MAX | modules/common/extsort_core.rs | 1024
MONOID_VALUE_CAP | modules/common/monoid_core.rs | 64
MAX_CONTAINER_BIN | modules/common/pipeline_core.rs | 6144
MAX_CONTAINER_BIN_FULL | modules/common/pipeline_core.rs | 16384
EMIT_FRAME_MAX | modules/app/aggregation/mod.rs | agg::EMIT_FRAME_CAP
REC_BUF | modules/app/expression/mod.rs | if TINY { 512 } else { 4096 }
REC_BUF | modules/app/pipeline/mod.rs | if TINY { 512 } else { 4096 }
REC_BUF | modules/app/decision/mod.rs | if TINY { 512 } else { 4096 }
REC_BUF | modules/app/aggregation/mod.rs | by_arena(512, 1024, 4096)
CONT_BUF | modules/app/aggregation/mod.rs | agg::agg_cont_buf_for(CLASS)
EMIT_Q_CAP | modules/app/aggregation/mod.rs | EMIT_FRAMES_PER_EVENT * (2 + EMIT_FRAME_MAX)
EMIT_FRAMES_PER_EVENT | modules/app/aggregation/mod.rs | MAX_LANES * MAX_PANES * 2
PROPOSAL_MAX | modules/app/aggregation/mod.rs | 3 + 2048
VBIN_BUF | modules/app/pipeline/mod.rs | if TINY { 3072 } else { 8192 }
PROG_BUF | modules/app/pipeline/mod.rs | pipe::PIPE_PROG_BUF
PIPE_PROG_BUF | modules/common/pipeline_core.rs | 2048
RESYNC_STEP | modules/app/pipeline/mod.rs | 64
ARGV_BUF | modules/app/chronicle_cli/mod.rs | 2 * PLAN_BUF
PLAN_BUF | modules/app/chronicle_cli/mod.rs | 65536
OUT_BUF | modules/app/chronicle_cli/mod.rs | 2 * tc::BIN_BUF + 4096
REC_BUF | modules/app/chronicle_cli/mod.rs | if TINY { 512 } else { 4096 }
CONT_BUF | modules/app/decision/mod.rs | dec::decision_cont_buf_for(abi::config::TARGET_CLASS)
TLM_INTERVAL_MS | modules/common/telemetry_core.rs | 5000
ACCT_METRIC_COUNT | modules/common/accounting_core.rs | 14
SLOT_HEADER_SIZE | modules/common/slot_core.rs | fluxor_abi::wire::node_image::HEADER_SIZE
```

## Related documentation

- [resource-summary.md](resource-summary.md): each module's ports, capacities and resident state per target
- [engines.md](engines.md): the engines these bounds apply to
- [semantics.md](semantics.md): what a refusal at each bound means for a plan
