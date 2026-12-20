# Chronicle

Chronicle is a deterministic, declarative process engine built on Fluxor. You
write a plan: message types, CEL expressions, transformations, decisions,
aggregations and pipelines in one `.plan` document. Chronicle checks it once,
ahead of time, seals it as content-addressed Protobuf artefacts, and lowers it
to bounded bytecode that generic Fluxor modules run, on any Fluxor target, from
a microcontroller to a server.

<p align="center">
  <img src="docs/diagrams/model.svg"
       alt="Build time: a .plan document goes through the compiler to canonical Protobuf artefacts identified by their digest, then to bounded bytecode packed into module params. Run time: generic engine modules load the params and run in a Fluxor graph beside provider modules other projects own. The sealed Plan is published to an OCI store by digest."
       width="920">
</p>

## The idea

Most process engines interpret their logic at run time, with a type checker, an
expression interpreter and a Protobuf library on every node. Chronicle does that
work once, on the machine that authors the plan, and ships only its result: a
bytecode program per stage, carried as a module param.

- A device links neither a CEL interpreter nor `libprotobuf`. It runs bounded
  bytecode over a fixed field layout.
- The bytecode has no branch, loop or call into program code, so every program
  terminates and its cost is known before it runs.
- A program reaches no clock, randomness, environment, file system or network.
  The outside world is reached only through a pipeline's effects, so compute is
  deterministic and a pipeline's output is a function of its inputs and its
  effects' responses.
- Every artefact is identified by the sha256 of its canonical bytes, and a
  pipeline version tag is bound to one digest of its program, so every instance
  that holds a tag runs the same bytecode for it
  ([versioning.md](docs/architecture/versioning.md)).

One engine binary per kind runs any program of that kind. Changing the logic
means a new param, not a rebuild, and a pipeline can load a new version while it
runs.

## The artefacts

Each artefact has a canonical proto in `proto/chronicle/v1/`.

| Artefact | What it is |
|---|---|
| Schema | the plan's message types: names, field numbers and field types |
| Expression | a pure scalar computation in checked CEL |
| Transformation | a typed input to a typed output message |
| Decision | ordered rules choosing one result |
| Aggregation | stateful event-time computation: windows, watermarks, keyed lanes |
| Pipeline | artefacts and effects composed into a workflow |
| Plan | the deployment unit that bundles the others |

A `.plan` document seals all seven: its message types become the Plan's Schema.
`common.proto` and `resource.proto` hold support types that are not artefacts.
[The model](docs/architecture/model.md) explains each artefact and what a device
runs.

## The modules

Four of the modules are engines: each runs whatever program its params carry.

| Module | What it runs |
|---|---|
| `expression` | engine: one checked-CEL expression |
| `decision` | engine: a first-hit rule container |
| `pipeline` | engine: staged transformations, decisions and map stages, with wire codecs, multiple versions and the exchange contract |
| `aggregation` | engine: windows, watermarks, keyed lanes and corrections over event time |
| `sensor_intake` | an adapter from a sensor sample to a record |
| `chronicle_cli` | the toolchain applet: parse, author, graph, seal, verify, release |
| `chronicle_compile` | the `@plan_compiler` build step: a `.plan` in, one compiled program out |

The engines and `sensor_intake` build for every target class Fluxor has. The
toolchain needs a host: `chronicle_cli` builds for host targets, and
`chronicle_compile` runs where the build runs. No engine speaks a protocol.
Databases, brokers and HTTP are provider modules that lattice, quantum and wave
own, composed into a graph beside the engines; see
[connectors](docs/architecture/connectors.md).

## Quick start

Chronicle needs a Fluxor checkout beside it. Build and install the `fluxor`
command once:

```bash
make -C ../fluxor install
```

Then build the modules:

```bash
make build
```

[Running Chronicle](docs/guides/running.md) continues from here: it writes a
plan, compiles it with the toolchain applet, lowers it to a graph and sends the
graph a record.

## Repository layout

| Path | Contents |
|---|---|
| `modules/common/` | the device cores: evaluator, compiler, codecs, pipeline, aggregation, versioning, sealing |
| `modules/app/` | the engine modules and the `chronicle_cli` applet |
| `proto/chronicle/v1/` | the canonical artefact protos |
| `packaging/applet/chronicle/` | the applet package that `fluxor run chronicle` and `fluxor install chronicle` use |
| `docs/` | the documentation; [`docs/overview.md`](docs/overview.md) is the index |

Every core in `modules/common/` is `no_std` and allocation-free, and the modules
`include!` it verbatim. There is one implementation of each engine, and it is
the one a device runs.

## Build

| Command | What it does |
|---|---|
| `make build` | build the modules for every target in `fluxor.toml` |
| `make publish` | publish the modules and the applet to the local Fluxor store |
| `make clean` | remove build output |

The protos type-check as a set with `protoc`:

```bash
protoc -I proto --descriptor_set_out=/dev/null proto/chronicle/v1/*.proto
```

## Documentation

- [docs/overview.md](docs/overview.md): the index
- [docs/guides/running.md](docs/guides/running.md): from a plan to a running
  graph
- [docs/guides/authoring.md](docs/guides/authoring.md): the `.plan` language
- [docs/architecture/model.md](docs/architecture/model.md): the artefacts,
  identity and what determinism covers
- [docs/architecture/semantics.md](docs/architecture/semantics.md): what a plan
  means
