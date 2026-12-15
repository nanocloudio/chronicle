# Bytecode growth policy

Chronicle carries a custom bytecode VM. This document fixes what it is for, what
it may never grow into, and how new capability is added instead. It exists
because the VM's value rests on a property that is easy to destroy by
increments: every program terminates, by construction.

## What the VM is for

Exactly one job: per-record pure compute, shipped as data.

The requirement is logic as data (pipelines loaded at run time, delivered over
the air in a node image, and reloaded by version) under constraints that rule
out the usual answers: `no_std`, no allocator, no `unsafe` outside the syscall
boundary, and a step short enough to sit inside a cooperative scheduler tick. A small VM whose ISA cannot express
non-termination is the smallest thing that satisfies all of it.

### What the cost bound is, and is not

A program's opcode count is its work bound: `lower_flat` returns it and
`vm_core` meters against it, one unit per dispatched opcode plus a builtin's
arity. Because the ISA has no backward branch, that count is known before the
program runs, and exceeding it is `CostExceeded` rather than a long step. The
design rests on this property, and it holds on every target.

It is not a time bound, and the register records it in `vmi` (VM instructions)
rather than microseconds for that reason. The meter's unit is not uniform: a
`CALL` to `replace` over a 4 KiB operand and a `PUSH_BOOL` are three units apart
in the meter and orders of magnitude apart in time, and the substring family is
worse than linear: `find` is a naive window walk, so its work is the product of
its two operands where the meter charges one unit plus arity. What keeps those
bounded is the operands themselves: a record is at most `REC_BUF` and a built
string at most the scratch arena (`STAGE_SCRATCH_CAP`), so every builtin is a
bounded scan over bounded values, which is enough for termination
and not enough to predict a duration.

Any microsecond figure for a step is therefore a measured property of one
target, not an enforced one. `fluxor.toml` builds three targets (`bcm2712`,
`rp2350`, `rp2040`) whose cores differ by orders of magnitude, so a timing claim
is a claim about the board it was measured on. Treat a tick budget as something
to measure per target, and the opcode count as what the runtime guarantees.

In scope:

- Expressions and transformations: a CEL subset, type-checked at compile time,
  lowered to flat IR, and transcoded on the device at load (`ir`).
- Decisions: first-hit rule containers. Each `when` and each result is VM
  bytecode; choosing among them is not. That choice runs in the decision's own
  driver, outside the ISA, because the ISA cannot branch (see below).
- Wire framing (encode and decode programs) at the edges between a record and a
  wire payload.
- Version tables: several loaded programs, swapped by tag.

Out of scope, permanently:

- Protocol logic. Protocols are stateful, take several round trips, and depend
  on the reply (SCRAM's client proof, MySQL's scramble response, Kafka's
  membership handshake). They live in compiled per-protocol modules owned by the
  project that owns the protocol.
- Aggregation state. Windows, lanes and operators are native to the aggregation
  engine; only its key, event-time, selector, filter and emit programs are VM
  bytecode.
- I/O of any kind. The VM sees a record and produces a record.

## Why not compile each pipeline to a wasm module instead

Fluxor compiles modules for `wasm32` as a first-class target: the envelope is the
same across targets and only the code payload changes. So the alternative worth
answering is not "embed an interpreter", since an in-process wasm interpreter
wants an allocator or an unsafe FFI surface and this tree has neither to give
it. It is: compile each pipeline ahead of time to a wasm module and delete the
VM (`vm_core`, `lower_core`, `builtins_core`, the ISA and this document).

Taken seriously, that alternative keeps more than it looks like it should:

- Termination is still decidable. Not by construction, but a wasm producer
  Chronicle controls can refuse to emit loops as easily as this ISA can refuse to
  encode them.
- Logic is still data. A wasm module is bytes, content-addressed and delivered
  over the air like anything else.
- There is no interpreter: no dispatch loop per record, and no interpreter
  footprint.

What it does not keep is the reason the VM exists:

- Per-record version selection. `version_core` holds up to `MAX_VERSIONS`
  programs in one module instance and picks one *per record* from a tag in the
  request (`VERSION_SELECTOR_FIELD`), so blue/green and canary are a property of a
  single running graph. Swapping a module is a graph reconfiguration: to serve
  two versions at once you must run two modules and route between them, which
  moves the decision from the record to the topology. This is the main
  difference, and wasm tooling does not recover it.
- The slot budget. Everything deployable shares one OTA slot, whose size the
  board's flash fixes. A program is a param bounded by `PROG_BUF` at 2 KiB, and a
  pipeline holds up to `MAX_VERSIONS` of them in one version table bounded by
  `VBIN_BUF` (8 KiB, 3 KiB on `TINY`). The wasm equivalent is a module
  per pipeline per version, each carrying whatever codec and string code it uses
  rather than calling a builtin table the engine already has. Whether that many
  modules fit the slot is an arithmetic question, and it is the one to answer
  before reopening this.
- The edit loop. A logic change is a param write. On wasm it is a build: not the
  full build, sign and flash cycle, since an authoring module could host the code
  generator, but a toolchain where the VM needs only a table write.

Compiling to wasm ahead of time is a real option, and footprint is not what
answers it. What keeps the VM is per-record version selection inside one module
instance, and a slot budget the alternative has not been shown to fit. A
proposal to remove the VM has to address those two.

## The fence: no branches, no loops, no calls

The ISA has no backward jump, no conditional jump, and no call into program
code. Termination is therefore a property of the instruction set, not of a fuel
counter, a verifier or a timeout. Cost is bounded before
execution: an engine derives it from checked IR at load, and takes the bound that
comes with a program given as bytecode.

The extension surface (below) makes one clarification necessary: the `CALL`
opcode is not a call in this sense. It transfers control to nothing a program
authored; it applies one named pure operator from a pinned builtin table
(`builtins_core.rs`), with fixed arity, work bounded by operand length (the same
class of bound as a byte comparison), and errors as values. Likewise `cel.bind`'s `STORE_LOCAL`/`LOAD_LOCAL`
move values through a bounded slot file; they cannot express a jump. The fence
is about control flow, and control flow remains impossible.

The fence stays closed. The pressure to open it arrives as a small, reasonable
feature: a loop for line items, a conditional for the null case, a helper call.
Each looks harmless alone; together they turn a VM that terminates by
construction into one that needs a verifier to be safe, and the verifier is
where this class of system goes wrong.

If you find yourself needing a branch or a loop, the answer is never a new
opcode. It is a new artefact kind.

## Absence

An absent field reads as `Null` (`GET_FIELD` of a number the record does not
carry), and absence is never a value:

- A comparison with an absent operand is UNKNOWN (`Null`), not `false` and
  not yet an error. A present operand of the wrong type is still `TypeError`.
- Operators and builtins propagate it: arithmetic, string `+` and any
  builtin with an absent operand answer UNKNOWN, as a CEL error propagates,
  so `has(l.value) && l.value.contains(v)` is `false` for an absent value,
  never a type error.
- `&&`, `||` and `!` are three-valued, as CEL specifies them over error
  operands: a decisive side wins in either order (`false && ?` is `false`,
  `true || ?` is `true`), over a fault on the other side as over an absence;
  otherwise the result stays unknown, or faults.
- `has(<param>.<field>…)` (`IS_SET`, 0x33) asks about presence and is never
  unknown: the one way a predicate reasons about absence instead of being undone
  by it. Its argument must be a field selection.
- A decision's `when` left unknown fails the whole decision
  (`DecisionError::Absent`): no rule and no default fires, since the rule
  that could not be evaluated may have been a refusal. The decision module
  counts it as `errors_absent`, a split of `inputs_failed`, and logs it at
  error level on the 1st, 2nd, 4th, … occurrence with the rule it stopped at
  and why; `chronicle decide` reports the same for one record.
- A frame never carries a `Null`: a stage that sets a field from an
  absent value leaves the field out, so the next stage sees it absent too.

This is not the "conditional for the null case" the fence forbids: nothing
branches, every operator stays a total function of its operands. It is why a
wire code of 0 can mean success (errno, kagi's `verify_err`) safely: a record
that never carried the code cannot satisfy `status == 0`.

So an unknown does not fail the stage that computes it: a stage that sets a
field from an absent comparison emits the field absent, and whatever reads that
field fails closed in turn. A `TypeError` is kept for what is genuinely wrong:
a present operand of the wrong type.

## Nested messages

A message-typed field crosses a frame as its own frame, under frame type 2, so
the frame itself says which fields are messages and a reader needs no schema to
walk the nesting. In the VM that field is a `Frame` value, and it is written back
as type 2 wherever it is passed on. Two operations make it transparent to an
author:

- `GET_FIELD` on a message reads its frame (absent → `Null`; a frame that does
  not frame → `NotAMessage`), so `r.ctx.cid` reads through a carried context. A
  byte string is not a message, whatever its bytes look like: selecting into one
  is `NotAMessage`.
- `FRAME_PACK n, nums…` (0x42, IR `PACK` 0x1A) pops `n` values and pushes the
  message they make, into the scratch arena. A construction compiles to it when
  it is another construction's field value (`Out{ ctx: Ctx{ cid: … } }`).
  Charged `1 + n`, like a call.

Both are pure and total, and neither branches. The carry field (254) is built
from them: context rides in one field, and copying it is
`ctx: r.ctx`.

## How capability is added instead: constrained artefact kinds

When a computation does not fit the VM, give it a construct whose shape is
itself constrained and whose execution is a native engine: a new artefact kind,
or a stage kind inside the Pipeline when it neither branches nor holds state:

| Need | Why the VM can't | The artefact kind |
| --- | --- | --- |
| Branch on rules | no conditional jump | Decision: a first-hit `[when, result]` container, `run_decision` |
| Windowed accumulation over time | unbounded, stateful | Aggregation: an operator definition and a pane engine |
| A predicate over every element of a list | no loop | Map stage: a Pipeline `Stage` with a `MapSpec` (declared max, counted verdicts) calling an Expression; `run_map_stage` |

A new artefact kind must:

1. Be declaratively bounded. Its shape makes the expensive property (iteration
   count, memory, time) visible without running it: a rule count, a window size,
   a lane cap, not a program to be analysed.
2. Have a native engine: `no_std`, allocation-free, and never panicking.
3. Be authored, type-checked and content-addressed like the others, so it
   inherits determinism and the over-the-air and reload path.
4. Change the dataflow only as a module instance of its own. The fence is about control
   flow *inside* a program. A kind that takes one record and makes one record,
   such as a decision or a map, chooses a *value*, not a *path*, so it may run as
   a pipeline stage beside compute (stage kinds `01` and `02`; a guard, `03`,
   passes the record on or fails the stage). A construct that
   chooses where a record goes, or sends it to more than one place, is a module
   instance of its own, never a stage. Today only an effect does that. Failure routing
   (`on_failure`) is the one exception, and it stays inside one instance's stage
   chain under a bounded walk.

The map stage answers a quantified question about a list (does every element
hold, does any, how many do not) and nothing else: it applies one predicate to
each element and writes three counts (true, false, unknown) into the record.
There is no per-element output, so it does not transform a list, and a
per-element computation whose results are combined ("for each line item, compute
a fee, and total them") is not a map stage. That is a fold: it belongs at the
codec edge, which already walks the document, or in aggregation once the items
travel as records.

The per-element logic stays inside the fence; the iteration is declarative and
bounded outside it. Its declared maximum is the bound in force: more elements
refuse the stage (`TooMany`), which a failure route can answer, and a container
whose maximum and three counts cannot fit the target's field table
(`MAX_PIPE_FIELDS`) is refused at load. Elements and the record's other fields
share that table, so a record wider than it is refused before the stage runs.
Both refusals are counted as `over_bound`. What an element is judged against
travels in the element: a producer that pairs (a selector term with the label
it names) pairs before the stage, which stays a pure quantifier.
It lives inside the Pipeline artefact (`Stage.map`) rather than as a new kind
because it neither branches nor holds state.

A decision may run as a pipeline stage for the same reason, and the pipeline
runtime runs one (stage kind `01`). The `.plan` lowering still gives
each decision a module instance of its own (`graph_lower_core`). The reason is capacity and
audit, not control flow:

- A pipeline instance's whole stage table must fit `PROG_BUF` (2 KiB). A decision
  module holds a container of up to 16 KiB above `TINY`, so a decision of
  more than a handful of rules cannot ride in a stage table.
- An instance runs at most `MAX_INSTANCE_STAGES` (8) stages, and lowering refuses a run
  that exceeds the cap rather than splitting it.
- The decision module publishes its own audit (`no_match`, `last_rule`,
  `errors_absent`, and the logged reason a run stopped), which a stage inside a
  pipeline instance does not report.

Inlining a decision that fits both caps would save the two channel hops either
side of it. It waits on the pipeline reporting the same audit.

## The pinned CEL extension surface

The expression language is a CEL subset, so its function library is not
invented here: it is a pinned subset of CEL's standard library and its versioned
extension libraries (`cel-go/ext`), adopted and gated per extension as module
features (Fluxor module variants). The `full` variant (the default, which emits
the unsuffixed `.fmod`) carries all of them; a variant may compose a subset for a
constrained target. An engine checks every `CALL` in a program when it loads it,
so a program that calls a builtin its build lacks is refused at load
(`BadBuiltin`), and an IR element outside the defined set is refused when it is
lowered (`LowerError::BadTag`). Encode and decode programs have opcodes of their
own and no `CALL`; a bad one fails the record it meets.

| feature | upstream | adopted | result discipline |
| --- | --- | --- | --- |
| `strings` | CEL stdlib + `ext.strings` v3 | `size`, `contains`, `startsWith`, `endsWith`, `indexOf`, `lastIndexOf`, `charAt`, `substring`(1 and 2-arg), `trim`, `reverse`, `lowerAscii`, `upperAscii`, `replace`(3-arg), string `+` (builtin id 27) | predicates/indexes → scalars; `substring`/`trim`/`charAt` → zero-copy subslices; `reverse`/case/`replace`/`+` → scratch arena |
| `math` | `ext.math`, integer subset | `greatest`/`least` (2-arg pin), `abs`, `sign`, `bitAnd`, `bitOr`, `bitXor`, `bitShiftLeft`, `bitShiftRight` | scalars |
| `encoders` | `ext.encoders` | `base64.encode`, `base64.decode` (strict: canonical padding or error) | scratch arena |
| every build | CEL stdlib conversion | `int(x)` (int, uint, or a decimal string); builtin id 28 | scalars |
| every build | CEL stdlib conversion | `string(x)` (int or uint → decimal text, bool → `true`/`false`, a string unchanged, bytes → text when valid UTF-8, else `TypeError`); builtin id 29. CEL's `string(double)` overload has no argument here: there are no doubles | scratch arena (a string argument: returned as is) |
| `bindings` | `ext.bindings` | `cel.bind(x, init, result)` | compiler + 2 slot opcodes, no runtime table entry |

Numbers. Every number is an integer. `int` arithmetic divides toward zero
(`/`) and takes the dividend's sign (`%`, opcode `REM`); a zero divisor is
`DivByZero`, and a result outside i64 (`+ - * /`) is `Overflow`, as CEL
specifies, never a wrapped number. A fractional value is a scaled integer whose
scale the schema's author fixes (thousandths, cents, milliseconds), so it
evaluates to the same bits on every target, the microcontrollers included, where
a position-independent module has no soft-float runtime. A fractional literal (`1.5`) is
a parse error.

Undefined codes. An expression program that names an opcode or builtin id outside the
defined set is refused at load (`BadOpcode`, `BadBuiltin`), and a frame field
whose type is outside the defined set is refused as the record is decoded
(`BadFrame`). Neither is read as something else.

Deviations from upstream: indices and `size` are BYTE offsets,
not code points, identical to CEL for ASCII, documented beyond it; `trim`
trims ASCII whitespace only (consistent with CEL's own ASCII-scoped case
functions); `reverse` is overloaded by static type (code-point-wise on
`str`, byte-wise on `bytes`) and resolved by the compiler, never by sniffing
content; `replace` has no limit overload; `charAt` returns a 1-byte slice.

Exclusions, each traceable to one principle: `split`, `join`, `lists`,
`sets`, `two_var_comprehensions`, `optional` — no collection or optional
types in the VM; `matches`, `ext.regex` — no unbounded matching engine in a
work-bounded PIC (pattern extraction is a compiled-module capability, per
the crypto precedent); `format`, `quote` — printf machinery, weak
power-to-weight; `ext.protos` — the codec layer (`pb_core`, `PBFIELD`)
already owns that problem at the right layer; `ext.json`-style document
access — documents are read by the decoder (`JSONAT`, `JSONDEF`), which keeps
absence distinct from an empty value.

Scratch arena: writing builtins append into a bounded caller-owned arena
(`STAGE_SCRATCH_CAP` per stage/record) and return offset-addressed values,
resolved at serialisation. A `CONCAT` whose left operand ends the arena
extends it in place rather than copying it, so a chain of `+` costs its result
once; the bytes of the value it extended are left as they were. A decision
rewinds the arena after each predicate. Overflow fails the evaluation closed
(`ScratchOverflow`), and a program whose literals alone pass the arena
(`scratch_floor`) is refused at load (`scan_stage_code`) and when authored. The
aggregation engine gives each key, event-time, selector and filter program 128
bytes, whose overflow refuses the event, and an answer an arena of its own, whose
overflow leaves the field absent.

Numbering: builtin ids are dense. A program names a builtin by id, so
renumbering one changes every program that calls it, and with it that
program's digest. New entries follow "Adding an opcode" below, plus a row in
this table.

## Correctness obligations

The VM has one implementation and no second one to compare against, so its
correctness rests on three things:

- Type-checking at compile time. A program that compiled is well typed; the
  device does not check types again. It derives the cost again from checked IR,
  and takes the one that comes with bytecode. A value of the wrong type still
  faults when it is met.
- Total evaluation. Malformed bytecode, frames and containers return a
  `Result`, never a panic: a panic inside a module takes the module down.
- Fixed meaning. A program's meaning is the output its bytecode produces, so a
  compiler or VM change that alters an existing program's output changes the
  meaning of programs already deployed, and is a breaking change.

## Adding an opcode

Rarely legitimate, but not never: arithmetic and comparison operators are
in-fence. The bar:

- It is a pure, total function of its operands: no trap and no unbounded work.
  Division's zero case is a structured `DivByZero` error, as in CEL, never a
  trap.
- It cannot change control flow.
- Its result is defined for every operand, malformed bytecode included, in the
  same change.
- It lives in the shared core (`*_core.rs`, `include!`d), so there is still one
  implementation.
