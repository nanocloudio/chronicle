# The Deterministic Processing Model

This document describes what Chronicle is made of: the artefacts a plan seals,
how they are identified, where checking happens, and what the determinism of a
plan covers. [semantics.md](semantics.md) defines what each artefact means.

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

| Artefact | Purpose | Proto |
|---|---|---|
| Schema | a descriptor closure: portable types and structural compatibility | `schema.proto` |
| Expression | a pure scalar computation in checked CEL | `expression.proto` |
| Transformation | a typed input to a typed output message | `transformation.proto` |
| Decision | ordered rules choosing one result | `decision.proto` |
| Aggregation | stateful event-time computation: windows, watermarks, keyed lanes | `aggregation.proto` |
| Pipeline | artefacts and effects composed into a typed workflow | `pipeline.proto` |
| Plan | the immutable deployment and compatibility unit that bundles the others | `plan.proto` |

`.plan` authoring seals all seven. A document's message types are checked
inline, where its bodies are compiled, and are also sealed as the plan's Schema:
a `FileDescriptorSet` that holds each message's name and each field's name,
number and type, and nothing else. Files are in package order, messages in name
order and fields in number order, so declaration order is not layout. The Plan
references the Schema like any other artefact, so a renumbered or retyped field
is a different Plan. `chronicle schema` prints the closure for any protobuf
reader, and `chronicle compat` compares two plans' Schemas.

Two further protos, `common.proto` and `resource.proto`, hold support types that
are not artefacts (see [Resources](#resources)). The Protobuf package is
`chronicle.v1`. A Plan is published to an OCI store as a manifest whose plan
layer is typed `application/vnd.nanocloud.chronicle.plan.v1+pb` and whose
artefact layers are typed `application/vnd.nanocloud.chronicle.artefact.v1+pb`.

Sealing and running are separate paths. `chronicle author` seals a document and
prints each artefact's digest; `chronicle graph` lowers the same document to a
Fluxor graph, whose engines load the programs that came of it. `graph` also
seals the document and stamps the Plan's digest on every engine instance as its
`plan` param; each engine logs it at load (`init plan sha256:…`), so a running
instance names the Plan it runs. The `@plan_compiler` build step's `param: plan`
gives the same digest. `graph` does not activate the Plan: a deployment that
wants the Plan's requirements checked runs `chronicle activate` on it first. No
command signs a Plan. Activation verifies signatures made elsewhere.

Source: `proto/chronicle/v1/`, `modules/common/artefact_core.rs`,
`modules/common/author_core.rs`, `modules/common/activation_core.rs`.

A Chronicle plan is not a Fluxor owner plan. Fluxor uses the word for the binary
plan that says which owner holds which slot on one node. A Chronicle plan is a
process definition: `.plan` text that opens with `plan <name> {`, or the sealed
`chronicle.v1.Plan` it compiles to. A Chronicle plan lowers to a Fluxor graph,
and an owner plan places graphs on a node. Where both appear, "owner plan" means
Fluxor's.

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

Source: `modules/common/pack_core.rs`, `modules/common/graph_core.rs`,
`modules/common/graph_lower_core.rs`.

## Content-digest identity

Every artefact, and the Plan that bundles them, is identified by the sha256 of
its canonical serialisation. An OCI Plan is fetched by digest and verified byte
for byte, and a [pipeline version](versioning.md) is a tag bound to a digest of
its program, so the same tag resolves to the same bytecode on every instance of
a fleet. The canonical encoder writes fields in field-number order and omits
default values, so equal content always produces equal bytes.

Source: `modules/common/artefact_core.rs`, `modules/common/pb_core.rs`.

## What determinism covers

Compute is deterministic by construction. An Expression, a Transformation, a
Decision, a map stage and an Aggregation's fold and emit are total functions of
their inputs. No program can reach a clock, randomness, the environment or I/O,
every program terminates (see [bytecode.md](bytecode.md)), and every number is
an integer, so the same input yields the same bits on every target whose
capacities hold it. The capacities differ by target: record size, string
scratch, lanes, panes, and answer size (see the [limit
register](limit-register.md)). A record past one is refused or answered absent,
and counted, so a smaller target may answer less, and never otherwise.

A Pipeline adds effects, and the claim widens to match. A pipeline's output is a
function of its inputs and the responses its effects return. Chronicle does not
make an external system deterministic; it makes everything around one
deterministic, and it puts every interaction with the outside world in one
explicit place, the effect.

Delivery to an effect is at least once. A requester re-sends every exchange
still open when its provider's link comes back
([connectors.md](connectors.md#the-pipeline-on-the-surface)), so an effect may
run twice and must be idempotent or keyed.

An Aggregation is a function of its events in the order they arrive: the same
stream replays to the same answers. Arrival order shows in three ways. An event
whose window has closed corrects it within the correction horizon and is dropped
past it (`late_drops`). A key that arrives while every lane is held is answered
absent (`lane_overflows`). A rolling window answers each event over the events
that have arrived by then, and does not revise an answer. Otherwise a window's
final value does not depend on the order its events came in, except that a
running total that leaves `int` on the way is emitted absent.
[Semantics](semantics.md#10-what-determinism-covers) states the guarantee
exactly.

Source: `modules/common/vm_core.rs`, `modules/common/agg_core.rs`.

## Where retries belong

Retries, timeouts, compensation and durability belong to the provider that owns
each effect, not to the pipeline. A device stage is pure compute: re-running one
that failed yields the same failure, and there is nothing to undo, because an
effect is a separate provider module wired into the graph. Implementing retry or
rollback in the stage executor would give a deployment the appearance of
durability with none of the mechanism.

The canonical Pipeline proto follows the same placement: it has no retry,
timeout, compensation or commit field. A requester holds no clock of its own;
its wait is bounded by its provider, which answers the exchange contract's
TIMEOUT outcome (504) for a backend that does not answer. A provider that
accepts records declares `stream.ordered_ack.sink`, and its acknowledgement
means what its `ack` fact says: Chronicle's pipeline declares `transport`
(handed on), so only a provider whose acknowledgement is durable makes a record
durable.

Source: `proto/chronicle/v1/pipeline.proto`, `modules/common/exchange_core.rs`.

## The portable type subset

Protobuf is the canonical type system, and a device runs a defined subset of it:

- Scalars are `int`, `uint`, `bool`, `string` and `bytes`. Integers and booleans
  travel in the record frame as an 8-byte integer, strings and bytes as byte
  strings, and a message as a nested frame
  ([engines.md](engines.md#the-typed-record-frame)).
- Numbers are integers. A fractional quantity is a scaled integer whose scale
  the schema fixes (cents, thousandths, milliseconds). `double` and `float` are
  refused when the plan's message types are parsed (`UnsupportedType`).
- Field numbers `1..=239` are data. `240..=255` belong to the engines: `255` is
  the version selector, `254` the carry and `253` the exchange status.
- Repetition is a field that occurs more than once. A map stage quantifies over
  a repeated message field. There are no map or list values in the VM.

The toolchain checks a plan's message types against this subset when it parses
them, so a type the runtime cannot carry is refused when the plan is authored,
not when it runs.

Source: `modules/common/plan_core.rs`.

## Resources

A Resource is a dependency contract. An effect references it like an artefact
(`ARTEFACT_KIND_RESOURCE`), but it holds no logic and is not one of the seven
artefacts. A pipeline names the resources it needs (`resource orders_store
required;`) and acts on them through effects. A deployment binds each resource
to a provider module and its parameters. The contract is part of plan identity:
the Plan records each resource as a `ResourceBindingRequirement`, and activation
refuses a plan whose required resources are unbound. The binding is not part of
plan identity, because addresses, credentials and endpoints change without
changing the plan.

A resource declared with a body also states what may be asked of it:

```
resource orders_store required {
  operation put PUT commerce.Order -> commerce.Order;
}
```

Authoring seals that as a `ResourceContract` artefact (its typed operations,
each with the exchange method it asks), and the Plan references it in
`resource_contracts`, so activation refuses the plan on a node that does not
hold it. Every effect names an operation of its resource's contract, which is
what types it; an effect on a resource without one is refused. When lowering, a
binding that leaves its method empty takes the operation's, and a binding that
states a different method is refused.

A plan may also depend on other plans. `import NAME @ sha256:<digest>;` pins
one, and the Plan records it in `dependencies`. Activation checks dependencies
before anything else it resolves, and refuses a plan whose dependencies the node
does not hold.

Source: `proto/chronicle/v1/resource.proto`,
`modules/common/activation_core.rs`.

## What a Plan seals

Each field of the canonical protos is in one of three classes. Most are in the
first; the table names the members of the others. No field is defined and
unused: a field nothing writes is removed, and the rest are numbered densely.

| Class | Fields |
|---|---|
| Sealed and run | compiled programs and their cost bounds; Transformation `requires` and `ensures` guards; Decision rules and default; Aggregation window and trigger, watermark lateness and correction horizon, operators with their filters, and the lane ceiling; `MapSpec`; Pipeline stages, their failure routes, inputs and outputs; Plan artefact refs, resource contracts, dependencies, binding requirements, capabilities, entry points and signatures; the Schema's closure; the Plan digest each engine is stamped with. A compiled program runs as the same source compiled again by `graph`, or as a param an operator passes; the Plan's own fields are read by `activate` and by `chronicle compat`, which also reads the Schema |
| Sealed, read by nothing | the source text beside each program; Plan `Provenance`; `ResourceContract` operations (activation checks that the node holds the contract; `graph` takes an effect's method from the document's own declaration of it) |
| Run, not sealed | record-frame fields `253` to `255` |

A field in the second class changes the digest, so it is part of what was
sealed, but no runtime behaviour depends on it.

A Plan's capabilities (`CapabilityRequirement`, such as
`expression.cel.strict.v1`) are what the plan needs of the runtime, checked at
activation. They are separate from a Fluxor module's capabilities, such as
`stream.ordered_ack.sink`, which a module declares and the build checks.

Source: `proto/chronicle/v1/plan.proto`, `modules/common/compat_core.rs`.

## One implementation

The runtime lives in `modules/common/*_core.rs`: `no_std`, allocation-free
sources that the `.fmod` modules `include!` verbatim. For the evaluator, the
staged pipeline, the wire codecs, the aggregation kernel, the version table and
every other core there is exactly one implementation, and it is the one a device
runs. No core comes from a cargo crate; a module links only Fluxor's SDK.

A program's meaning is defined by [semantics.md](semantics.md), and a change
that alters an existing program's output is a breaking change (see [correctness
obligations](bytecode.md#correctness-obligations)).

## Applications

An application that composes Chronicle's engines (a registry in front of an
object store, an identity provider routing typed operations) is its own Fluxor
project. It pins Chronicle's published engine modules by digest beside the
providers it composes, and builds nothing from this tree. Chronicle's guarantees
end at the contracts its engines expose: the record frame, the params, and the
exchange contract.

## Related documentation

- [semantics.md](semantics.md): what a plan means, normatively
- [engines.md](engines.md): the engine modules and the record frame
- [bytecode.md](bytecode.md): the VM and how capability is added to it
- [connectors.md](connectors.md): effects, providers and the exchange contract
- [versioning.md](versioning.md): content-digest versions across a fleet
- [../guides/authoring.md](../guides/authoring.md): writing a plan
