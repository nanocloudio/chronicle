# The Deterministic Processing Model

## Overview

Chronicle is a deterministic, declarative process engine. A process is defined
by a plan: a `.plan` document that compiles to a small set of content-addressed
artefacts, sealed together as one Plan. Each artefact is a canonical Protobuf
document whose identity is the sha256 of its own canonical bytes, with the
digest field cleared. Logic is checked once, ahead of time, and lowered to
bounded bytecode. The runtime runs that bytecode over a fixed field layout and
touches no clock, randomness, environment or I/O except through explicit
effects.

Three standards carry the model:

- Protobuf is the canonical type system.
- CEL, a checked subset of it, is the canonical pure-expression language.
- OCI is the canonical distribution format, and content digests are identity.

## The seven artefacts

| # | Artefact | Purpose | Proto |
|---|----------|---------|-------|
| 1 | Schema | a descriptor closure: portable types and structural compatibility | `schema.proto` |
| 2 | Expression | a pure scalar computation in checked CEL | `expression.proto` |
| 3 | Transformation | a typed input to a typed output message | `transformation.proto` |
| 4 | Decision | ordered rules choosing one result | `decision.proto` |
| 5 | Aggregation | stateful event-time computation: windows, watermarks, keyed lanes | `aggregation.proto` |
| 6 | Pipeline | artefacts and effects composed into a typed workflow | `pipeline.proto` |
| 7 | Plan | the immutable deployment and compatibility unit that bundles the others | `plan.proto` |

`.plan` authoring seals Expressions, Transformations, Decisions, Aggregations,
Pipelines and the Plan. It does not seal a Schema: a document's message types
are checked inline, where its bodies are compiled, and the Plan records no
schema reference.

Two further protos, `common.proto` and `resource.proto`, hold support types
that are not artefacts (see [Resources](#resources)). The Protobuf package is
`chronicle.v1`. A Plan is published to an OCI store as a manifest whose plan
layer is typed `application/vnd.nanocloud.chronicle.plan.v1+pb` and whose
artefact layers are typed `application/vnd.nanocloud.chronicle.artefact.v1+pb`.

A Chronicle plan is not a Fluxor owner plan. Fluxor uses the word for the
bounded binary plan its composer emits and its kernel applies (`FLXP` magic,
staged with `--plan <file>`, kept by the node agent as `current.plan`), which
says which owner holds which slot on one node. A Chronicle plan is a process
definition: `.plan` text that opens with `plan <name> {`, or the sealed
`chronicle.v1.Plan` it compiles to. A Chronicle plan lowers to a Fluxor graph,
and an owner plan places graphs on a node. Where both appear, "owner plan"
means Fluxor's.

## The build-time and run-time split

The model turns on where checking happens.

<p align="center">
  <img src="../diagrams/model.svg"
       alt="Build time: a .plan document goes through the compiler to canonical Protobuf artefacts identified by their digest, then to bounded bytecode packed into module params. Run time: generic engine modules load the params and run in a Fluxor graph beside provider modules other projects own. The sealed Plan is published to an OCI store by digest."
       width="920">
</p>

Type-checking and CEL-checking run once, at build time, and produce sealed
artefacts. The runtime never links `libprotobuf` or a CEL interpreter. One
generic module per kind runs any artefact of that kind: the compiler emits the
bytecode, [`pack_core`](../../modules/common/pack_core.rs) packs it into a
module param, and the module runs it, with no rebuild.
[`graph_core`](../../modules/common/graph_core.rs) renders the Fluxor graph
whose params are the compiled programs, so a `.plan` goes from source to a
running node in one chain. [Running Chronicle](../guides/running.md) walks
through it.

## Content-digest identity

Every artefact, and the Plan that bundles them, is identified by the sha256 of
its canonical serialisation. An OCI Plan is fetched by digest and verified byte
for byte, and a [pipeline version](versioning.md) is a tag bound to a digest of its
program, so
the same tag resolves to the same bytecode on every instance of a fleet. The
canonical encoder writes fields in field-number order and omits default values,
so equal content always produces equal bytes.

Source: `modules/common/artefact_core.rs`, `modules/common/pb_core.rs`.

## What determinism covers

Compute is deterministic by construction. An Expression, a Transformation, a
Decision, a map stage and an Aggregation's fold and emit are total functions of
their inputs. No program can reach a clock, randomness, the environment or I/O,
every program terminates (see [bytecode_policy.md](../bytecode_policy.md)), and
every number is an integer, so the same input yields the same bits on every
target.

A Pipeline adds effects, and the claim widens to match. A pipeline's output is
a function of its inputs and the responses its effects return. Chronicle does not
make an external system deterministic; it makes everything around one
deterministic, and it puts every interaction with the outside world in one
explicit place, the effect.

Delivery to an effect is at least once. A requester re-sends every exchange
still open when its provider's link comes back
([connectors.md](connectors.md#the-pipeline-on-the-surface)), so an effect may
run twice and must be idempotent or keyed. An Aggregation's output depends on
arrival order only through lateness, and each such case is counted rather than
hidden: data past the correction horizon is dropped (`late_drops`), and a late
correction that a collection operator cannot retract is refused
(`non_retractable_drops`).

## Where retries belong

Retries, timeouts, compensation and durability belong to the provider that owns
each effect, not to the pipeline. A device stage is pure compute: re-running one
that failed yields the same failure, and there is nothing to undo, because an
effect is a separate provider module wired into the graph. Implementing retry
or rollback in the stage executor would give a deployment the appearance of
durability with none of the mechanism.

The canonical Pipeline proto follows the same placement: it has no retry,
timeout, compensation or commit field. A requester holds no clock of its own;
its wait is bounded by its provider, which answers the exchange contract's
TIMEOUT outcome (504) for a backend that does not answer. A provider that
accepts records declares `stream.ordered_ack.sink`, and its acknowledgement
means what its `ack` fact says: Chronicle's pipeline declares `transport`
(handed on), so only a provider whose acknowledgement is durable makes a record
durable.

## The portable type subset

Protobuf is the canonical type system, and a device runs a defined subset of it:

- Scalars are `int`, `uint`, `bool`, `string` and `bytes`. Integers and
  booleans travel in the record frame as an 8-byte integer, strings and bytes
  as byte strings, and a message as a nested frame
  ([dataplane.md](dataplane.md#the-typed-record-frame)).
- Numbers are integers. A fractional quantity is a scaled integer whose scale
  the schema fixes (cents, thousandths, milliseconds). `double` and `float` are
  refused when the plan's message types are parsed (`UnsupportedType`).
- Field numbers `1..=239` are data. `240..=255` belong to the engines: `255` is
  the version selector, `254` the carry and `253` the exchange status.
- Repetition is a field that occurs more than once. A map stage quantifies over
  a repeated message field. There are no map or list values in the VM.

The toolchain checks a plan's message types against this subset when it parses
them, so a type the runtime cannot carry is refused when the plan is authored, not when it
runs.

## Resources

A Resource is a dependency contract. An effect references it like an artefact
(`ARTEFACT_KIND_RESOURCE`), but it holds no logic and is not one of the seven
artefacts. A pipeline names the
resources it needs (`resource orders_store required;`) and acts on them through
effects. A deployment binds each resource to a provider module and its
parameters. The contract is part of plan identity: the Plan records each
resource as a `ResourceBindingRequirement`, and activation refuses a plan whose
required resources are unbound. The binding is not part of plan identity,
because addresses, credentials and endpoints change without changing the plan.

`resource.proto` also defines a fuller `ResourceContract` (kind, typed
operations, protocol, security and delivery requirements). Activation resolves
a Plan's `resource_contracts` by reference where they are present, but no
toolchain path produces a `ResourceContract`: authoring seals each resource's
name and `required` flag only.

## What v1 seals and what it only defines

Each field of the canonical protos is in one of five classes. Most are in the
first; the table names the members of the others.

| Class | Fields |
|---|---|
| Sealed and run | compiled programs and their cost bounds; Decision rules and default; Aggregation window, lateness, watermark lateness and guard, operators and lane bounds; `MapSpec`; Pipeline stages, inputs and outputs; Plan artefact refs, binding requirements, entry points and signatures |
| Sealed, read by nothing | the source text beside each program; rule names; `Decision.explain`, always sealed true; Plan `Provenance` |
| Run, not sealed | `Stage.on_failure`, the stage table's failure route; record-frame fields `253` to `255` |
| Defined, read at activation where present | Plan `resource_contracts`, `dependencies` and `capabilities` |
| Defined, unused | the Schema artefact and `TypeRef.schema`; `ArtefactHeader` `documentation`, `annotations` and `compatibility`; `Rule.documentation`; `Operator.predicate` and `correction_horizon_ms`; `SessionWindow`; `Trigger.every_count` and `every_processing_ms`; `Watermark.overrides`; `CompiledExpression.checked_cel_ast`; `ResolvedActivation`; `ResourceContract`; `Pipeline.sources` |

A field in the last class is part of the v1 type namespace, but no toolchain
writes it and no runtime reads it, so it carries no behaviour.

A Plan's capabilities (`CapabilityRequirement`, such as
`expression.cel.strict.v1`) are what the plan needs of the runtime, checked at
activation. They are separate from a Fluxor module's capabilities, such as
`stream.ordered_ack.sink`, which a module declares and the build checks.

## One implementation

The runtime lives in `modules/common/*_core.rs`: `no_std`, allocation-free
sources that the `.fmod` modules `include!` verbatim. For the evaluator, the
staged pipeline, the wire codecs, the aggregation kernel, the version table and
every other core there is exactly one implementation, and it is the one a device
runs. No core comes from a cargo crate; a module links only Fluxor's SDK.

A program's meaning is the output its bytecode produces. A compiler or VM change
that alters the output of an existing program changes the meaning of programs
already deployed, and is a breaking change.

## Applications

An application that composes Chronicle's engines (a registry in front of an
object store, an identity provider routing typed operations) is its own Fluxor
project. It pins Chronicle's published engine modules by digest beside the
providers it composes, and builds nothing from this tree. Chronicle's
guarantees end at the contracts its engines expose: the record frame, the
params, and the exchange contract.

## Related documentation

- [dataplane.md](dataplane.md): the engine modules and the record frame
- [connectors.md](connectors.md): effects, providers and the exchange contract
- [versioning.md](versioning.md): content-digest versions across a fleet
- [../guides/authoring.md](../guides/authoring.md): writing a plan
