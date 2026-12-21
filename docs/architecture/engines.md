# The engines

This document describes the modules that run a plan on a device: what each
engine takes as params, the record frame they pass between them, the stage table
a pipeline runs, and what each engine holds and counts.
[semantics.md](semantics.md) defines what the programs they run mean.

Chronicle runs on Fluxor as four generic, param-driven engine modules, plus the
`sensor_intake` adapter and the toolchain applet. No engine carries specific
logic: each is one binary that runs whatever bytecode arrives in its params. A
graph wires the engines together with typed channels, and the compiler emits the
params.

| Module | Role | Params |
|--------|------|--------|
| `app/expression` | one checked-CEL Expression | `program` and `max_cost`, or `ir` |
| `app/pipeline` | staged Transformations, Decisions and map stages, with wire codecs, versions and the exchange roles | `ir` or `versions`, `stage_kinds`, `encode`, `decode`, `decode_len`, `response_decode`; for exchanges `id_field`, `method_field`, `target_field`, `meta_field`, `status_field`, `content_type_field`, `op`, `method`, `content_type`, `answer`, `ack`; `plan` |
| `app/aggregation` | the event-time stateful engine | `program` or `ir`, `state`, `checkpoint_every`, `barrier`, `plan` |
| `app/decision` | a first-hit rule container | `program`, `plan` |
| `app/sensor_intake` | a `SensorSample` to a typed record frame | none |
| `app/chronicle_cli` | the toolchain applet (`fluxor exec chronicle`) | none |
| `app/chronicle_compile` | the `@plan_compiler` build step, run on the build host | `pipeline`, `stage`, `param`, `target` |

Protocol I/O is not here. Connectors are provider modules that other projects
own, composed into the graph as module instances (see
[connectors.md](connectors.md)).

The execution cores (`vm_core.rs`, `pipeline_core.rs`, `agg_core.rs`,
`ser_core.rs`, `rd_core.rs`, `version_core.rs`, `celc_core.rs` and the rest)
live in `modules/common/`, and every module that uses one `include!`s it
verbatim (see [model.md](model.md#one-implementation)).

Source: `modules/app/`.

## The typed record frame

Every value that crosses a channel between engines is a typed record frame, the
on-device serialisation of a message:

<p align="center">
  <img src="../diagrams/record-frame.svg"
       alt="A frame is a count byte followed by that many fields, each a field number, a type, a 16-bit little-endian length and the payload. Type 0 is a byte string, 1 an 8-byte little-endian integer, 2 a nested message whose payload is itself a frame. Field numbers 1 to 239 are data; 253 is the exchange status, 254 the carry and 255 the version selector."
       width="920">
</p>

The type byte is `0` (a byte string), `1` (an `i64`, 8 bytes little-endian) or
`2` (a nested message, whose payload is its own frame); any other type is
refused (`BadFrame`). The field number is a `u8`, so field numbers are
`1..=255`, and the encoder rejects a wider number rather than truncate it. A
frame never carries an absent field: `encode_frame` leaves it out.

The engines own `240..=255`. Three of those numbers have fixed meanings, and the
schema compiler refuses `240..=252` outright (`ReservedField`):

| Number | Type | Meaning |
|---|---|---|
| `255` | string or bytes | the [version selector](versioning.md). Whatever produces the record sets it. |
| `254` | message | the carry (`CARRY_FIELD`): context that comes back unchanged on the record made from an effect's response, so a request built before an effect and the response handled after it share no state but the record. A requester keeps it beside the open exchange; it never reaches the provider. |
| `253` | int | the exchange status (`EXCHANGE_STATUS_FIELD`) on a record made from a provider's response, in HTTP's status vocabulary. |

A field with one of these numbers has its fixed meaning whatever the schema
calls it, so the schema compiler accepts one only as its fixed type. Data fields
are numbered below 240.

A nested message crosses a frame as its own frame, typed `2`. A construction
that is another construction's field value packs into one (`FRAME_PACK`), a path
through a message-typed field reads it (`GET_FIELD`), and passing it on keeps
its type. A byte-string field is never read as a message, and the elements a map
stage reads are messages. `encode_frame` and `decode_frame` are the only codec
for this format.

Source: `modules/common/pipeline_core.rs` (`encode_frame`, `decode_frame`).

## The pipeline module

`app/pipeline` runs, for each record:

<p align="center">
  <img src="../diagrams/pipeline.svg"
       alt="A record arrives on record_in or request_in. The optional decode program parses bytes into a frame. Field 255 selects one of up to eight loaded versions, or the default. The selected version's stages run in order, each a compute, decision, map or guard stage. The optional encode program renders the result. An unknown version is refused and answered 503; a failing stage takes its failure route or fails, answered 500. A control port adds, flips and removes versions."
       width="920">
</p>

- **Decode** (the optional `decode` param): a [decode
  program](../guides/codecs.md) that parses the bytes arriving into a record
  frame before the stages. The bytes are the next record of the raw byte stream
  on `record_in`, or a collected request's body. On `record_in` the program
  frames each record by what it reads, or `decode_len` declares a fixed width;
  either way, several records in one read and a record split across reads decode
  the same ([raw-stream
  framing](../guides/codecs.md#raw-stream-framing-record_in)). `response_decode`
  does the same for a requester's response bodies.
- **Select**: the record's version selector (field 255) resolves to one of the
  loaded [versions](versioning.md). An unknown version fails closed: the record
  is refused and counted, and its exchange, if it has one, is answered 503.
- **Stages**: an ordered chain of stage programs (see [stage
  kinds](#stage-kinds)). Each stage's constructed message is serialised as the
  next stage's input, so stages share no mutable state.
- **Encode** (the optional `encode` param): an [encode
  program](../guides/codecs.md) that renders the final record as wire bytes.

The stage table is a param container, not baked in, so one pipeline binary runs
any pipeline:

```text
[nstages:u8] then nstages × [route:u8][max_cost:u32 LE][code_len:u16 LE][code]
```

`route` is the index of the stage a failure goes to, or `0xff` for none. The
stage routed to is handed what the failed stage read, and the chain continues
from it. A `.plan` states a route as `call x = f(a) else y;`, and the lowering
writes it only within one compute run (see
[authoring.md](../guides/authoring.md#failure-routes-and-guards)). A stage that
fails with no route fails the record, which is counted, and its exchange is
answered 500. A route walk is bounded, so a route cycle ends rather than hangs.
An `ir` param is checked IR that the module lowers at load into a single
default-version table; a `versions` param supplies a ready-made multi-version
table.

Source: `modules/common/pipeline_core.rs` (`stage_at`, `ROUTE_NONE`).

### Stage kinds

A Pipeline's `call` stages lower to stage programs, the entries of this table;
its `effect` stages lower to a requester instead (see
[connectors.md](connectors.md#how-an-effect-binds)). A stage program's `code` is
Transformation bytecode by default. The optional `stage_kinds` param, one byte
per stage and parallel to the container (`stage_kinds: {hex: "0001"}`), names a
different executor for a stage:

| Kind | `code` is | Executor |
|---|---|---|
| `00` compute | Transformation bytecode | the expression evaluator |
| `01` decision | a [Decision](model.md) container | the decision driver |
| `02` map | a map container (`MAP_HEADER` and a predicate) | the bounded map driver |
| `03` guard | a bool program over the record | the expression evaluator; true passes the record on unchanged, false or unknown fails the stage (`GuardFailed`) |

Any other kind fails the load whole (`LowerError::BadKind`, the module's FAULT);
a stage is never run as a kind it does not declare. The kinds travel beside the
container rather than inside it, so a container read on its own is all compute.
Each kind is checked at load by its own scanner: an unknown opcode fails a
compute or guard stage and a malformed container fails a decision or map stage.
A stage whose kind is not declared is scanned as compute, so a decision body is
never admitted unchecked.

A decision stage has one input and one output, and the same decode, evaluate and
encode step a compute stage has; only the program format differs. A hand-built
graph can run a decision this way, inside a pipeline instance. The `.plan`
lowering gives each decision a module instance of its own instead; the [bytecode
document](bytecode.md#how-capability-is-added-instead-constrained-artefact-kinds)
gives the reasons.

A decision stage's body is copied through the lowering verbatim rather than
transcoded, and its arms carry their own cost bounds; see `DECISION_STAGE_COST`
in the [limit register](limit-register.md).

A map stage applies one predicate to every element of a repeated field (a field
number the frame carries more than once, each occurrence a nested message), at
most the declared `max` of them; more refuses the stage (`TooMany`). Whatever an
element is judged against travels in the element, so a producer pairs before the
stage. The predicate reads `(element, record)` and answers true, false or
unknown, and the driver counts the three into declared int fields, so "every
element holds" is `false == 0 && unknown == 0` in whatever follows. A map is
authored as a `.plan` `map` declaration, sealed as an Expression plus the
calling Stage's `MapSpec`, and lowered into the instance of the compute run
around it: a map does not branch, so it is a stage, not a module instance. Its
body is copied verbatim like a decision's; see `MAP_STAGE_COST`.

Source: `modules/common/pipeline_core.rs` (`run_map_stage`),
`modules/common/decision_core.rs`.

### Exchange roles

The pipeline meets the exchange contract in the role its wired ports choose:

- a provider (`request_in` and `response_out`) takes each request as a record
  and, with `ack`, answers it once that record's output is accepted downstream;
- an answering pipeline (`response_out` with `answer`) makes its result the
  response, and answers 500 for a record that fails;
- a requester (`request_out` and `response_in`) makes its result a request and
  each response a record;
- a relay passes an exchange on under its own id.

The parts of an exchange other than its body map to data fields; see
[connectors.md](connectors.md#the-pipeline-on-the-surface).

Source: `modules/common/exchange_core.rs`.

## The aggregation module

`app/aggregation` is the event-time engine: keyed lanes of window panes, a
watermark, corrections and an emit program, bounded and allocation-free.
[Semantics](semantics.md#9-aggregation) defines what it answers for a stream of
events; this section covers what it holds.

- **Lanes**: one per key held at once, at most the target's lane count. A key
  that finds every lane held is counted in `lane_overflows`, and a small refusal
  record keeps the time of its event, so a lane the key takes later answers
  absent for a window that may hold it.
- **Pane budget**: a lane holds `MAX_PANES` panes, and a definition needs
  `ceil((size + lateness + horizon) / step)` of them. One that needs more is
  refused at load. Panes the new watermark closes are finalised and reclaimed
  before an event is routed, so within the budget an event always finds its
  panes. A rolling window keeps its key's latest N events in the memory its
  panes would take.
- **Collection operators**: `Distinct`, `TopK` and `Quantile` fold a bounded
  sorted cell drawn from a fixed pool indexed by `(lane, pane)`, so a definition
  that uses only the fixed-size operators costs no cell memory. TopK stays exact
  while `k` is within the cell. A Distinct or Quantile cell that saturates is
  emitted absent and counted in `coll_overflows`, and a Count, Sum or Avg that
  leaves `i64` is emitted absent and counted in `arith_overflows`.
- **Answers**: the emit program runs over a synthesised `ctx` message. An answer
  larger than `EMIT_FRAME_MAX` goes out with its state absent, and one whose key
  alone is too large is not delivered (`outputs_failed`). Both are counted in
  `emit_failures`, and neither holds back the event or the state.
- **Refused events**: an event the engine cannot place changes nothing and is
  counted in `inputs_failed`.
- **Checkpoint**: the whole state as one record, resumed from through the
  `state` param. A definition whose lanes could hold more than one record
  carries is refused at load. The checkpoint names the definition it was taken
  under (window, lateness, correction horizon, trigger, key, event time and
  operators) and resumes no other, nor one that holds more lanes than the
  definition allows. It ends in a checksum, so a damaged one is refused and the
  instance faults rather than start empty; the checksum does not show who wrote
  it. It holds no input position: whoever replays the input after a restore must
  resume it after the last event the checkpoint took, or events count twice.

An instance can also put its checkpoints in a replicated log. With
`proposal_out` wired to clustor's consensus, it takes no event until its
starting state is committed, then proposes a checkpoint every `checkpoint_every`
events. One log entry carries at most 2,048 bytes, so a larger state faults at
the start and is later not proposed, counted in `proposals_refused`. The
instance does not learn whether a later proposal committed, and nothing reads
one back from the log: a restart resumes from the `state` param, which the
deployment supplies.

Source: `modules/common/agg_core.rs`, `modules/app/aggregation/mod.rs`.

## Param-driven execution

Because logic is a param, deployment is data. The compiler emits each artefact's
bytecode, `pack_core` packs the containers, and `graph_core` renders the graph
config. Changing the logic means a new param and no module rebuild, and for a
pipeline the change can be made on a running instance (see
[versioning.md](versioning.md)).

An engine takes its program as bytecode (`program`, or a pipeline's `versions`),
and every engine but `decision` also takes it as checked IR (`ir`). Checked IR
is the compiler's typed, flat form of a program before lowering. An engine given
IR lowers it to bytecode at load and derives each cost bound itself rather than
trusting one from a param, so a program that does not lower is refused at load
rather than when a record reaches it. `ADD_VERSION_IR` does the same for a
version added at run time.

`plan` is the 32-byte digest of the Plan the program came from, which `graph`
stamps on every pipeline, decision and aggregation instance. It changes nothing
the engine computes: the engine logs it at load (`[decision] init plan
sha256:…`), so a running instance names the Plan it runs. A `plan` param that is
not 32 bytes is a fault at load; an instance without one logs nothing.

Source: `modules/common/pack_core.rs`, `modules/common/lower_core.rs`,
`modules/common/plan_stamp_core.rs`.

## Record lifecycle and accounting

The steady-state modules share one framed-admission and pending-delivery
discipline (`io_core.rs`): a whole typed frame is admitted without consuming it
until it is complete, at most one record is in flight per step, and a blocked
output is retained and driven again when its ring drains, never dropped. The
expression and decision modules' step logic is a core that also builds
off-device (`expression_step_core.rs`, `decision_step_core.rs`), and each
module's `module_step` is a thin ABI adapter over it.

A module is stepped only when something wakes it. A step that moved a record
asks for the next pass, since bytes left unread on an input do not wake it
again; a step that moved nothing waits for a write to one of its inputs, the
drain of an output it found full, or a deadline it armed: a refused checkpoint
proposal's retry, and the telemetry snapshot while a consumer collects it. Each
module arms that wake once per step (`wake_core.rs`). `chronicle_compile`, a
source with no input, steps itself while it reads, compiles and writes, waits
on the FS provider's answer or a full output, and finishes `Done`.

Every record a module observes is classified into exactly one disposition by a
common accounting taxonomy (`accounting_core.rs`), and its identities hold by
construction:

```text
observed = admitted + rejected
admitted = succeeded + dropped + failed + in_flight
```

The 14 baseline instruments, plus each module's own (an operating-mode gauge,
failure-reason splits, work units), are published over Fluxor telemetry. Every
bound that shapes what a module admits is in the [limit
register](limit-register.md), and each module's ports and instruments are in the
[resource summary](resource-summary.md).

Source: `modules/common/io_core.rs`, `modules/common/accounting_core.rs`,
`modules/common/wake_core.rs`.

## Safety

The modules are `no_std` and never panic on malformed input; a panic would take
the module down. Every core uses checked slice access, `checked_*` and
`wrapping_*` arithmetic, and plain loops that avoid the formatting panic paths a
freestanding module cannot link. Malformed bytecode, frames, containers and
control messages return a structured error.

## Related documentation

- [model.md](model.md): the artefact model
- [../guides/codecs.md](../guides/codecs.md): encode and decode programs
- [connectors.md](connectors.md): provider modules and the exchange contract
- [versioning.md](versioning.md): multi-version pipelines and hot reload
