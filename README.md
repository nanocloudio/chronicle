# Chronicle

Chronicle is a deterministic, declarative process engine built on Fluxor. You
write a plan: message types, CEL expressions, transformations, decisions,
aggregations and pipelines in one `.plan` document. Chronicle checks it once,
ahead of time, seals it as content-addressed Protobuf artefacts, and lowers it
to bounded bytecode that generic Fluxor modules run, on targets from an RP2040
to a server.

<p align="center">
  <img src="docs/diagrams/model.svg"
       alt="Build time: a .plan document goes through the compiler to canonical Protobuf artefacts identified by their digest, then to bounded bytecode packed into module params. Run time: generic engine modules load the params and run in a Fluxor graph beside provider modules other projects own. The sealed Plan is published to an OCI store by digest."
       width="920">
</p>

Status: working. The protos in `proto/chronicle/v1/` are version 1.

## The idea

Most process engines interpret their logic at run time, with a type checker, an
expression interpreter and a Protobuf library on every node. Chronicle does
that work once, on the machine that authors the plan, and ships only its
result: a bytecode program per stage, carried as a module param.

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

| Artefact | What it is | Proto |
|---|---|---|
| Schema | a descriptor closure: portable types and structural compatibility | `schema.proto` |
| Expression | a pure scalar computation in checked CEL | `expression.proto` |
| Transformation | a typed input to a typed output message | `transformation.proto` |
| Decision | ordered rules choosing one result | `decision.proto` |
| Aggregation | stateful event-time computation: windows, watermarks, keyed lanes | `aggregation.proto` |
| Pipeline | artefacts and effects composed into a workflow | `pipeline.proto` |
| Plan | the deployment unit that bundles the others | `plan.proto` |

A `.plan` document seals every kind but Schema: its message types are checked
inline and not sealed as a Schema artefact. `common.proto` and `resource.proto`
hold support types that are not artefacts. [The model](docs/architecture/model.md)
explains each artefact and what a device runs.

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

The modules build for `bcm2712`, `rp2350`, `rp2040` and `linux`;
`chronicle_cli` builds for `bcm2712` and `linux`. No engine speaks a
protocol. Databases, brokers and HTTP are provider modules that lattice,
quantum and wave own, composed into a graph beside the engines; see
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
- [docs/guides/running.md](docs/guides/running.md): from a plan to a running graph
- [docs/architecture/model.md](docs/architecture/model.md): the artefacts, identity and what determinism covers
- [docs/guides/authoring.md](docs/guides/authoring.md): the `.plan` language
