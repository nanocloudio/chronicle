# Chronicle documentation

Chronicle is a deterministic, declarative process engine built on Fluxor. A
process is a plan: message types, expressions, transformations, decisions,
aggregations and pipelines in one `.plan` document. The plan is type-checked
once, ahead of time, sealed as content-addressed Protobuf artefacts, and lowered
to bounded bytecode that generic Fluxor modules run. A device links no CEL
interpreter and no `libprotobuf`, so the same artefacts run on a microcontroller
and on a server.

## Start here

- [guides/running.md](guides/running.md): build the modules, take a plan to a
  running graph, and send it a record
- [architecture/model.md](architecture/model.md): what Chronicle is made of, and
  what its determinism covers
- [guides/authoring.md](guides/authoring.md): the `.plan` language

## Architecture

How Chronicle works.

- [architecture/model.md](architecture/model.md): the artefacts, content-digest
  identity, the build-time and run-time split, determinism, the portable type
  subset, resources and what a Plan seals
- [architecture/semantics.md](architecture/semantics.md): what a plan means,
  normatively: values, records, expressions, stages, pipelines, effects and
  aggregations
- [architecture/engines.md](architecture/engines.md): the engine modules, the
  record frame, the stage table, and what each engine holds and counts
- [architecture/connectors.md](architecture/connectors.md): how effects bind to
  provider modules, and the exchange contract
- [architecture/versioning.md](architecture/versioning.md): several versions per
  pipeline, immutable tags, hot reload and release manifests
- [architecture/bytecode.md](architecture/bytecode.md): what the VM is for, why
  it cannot branch, how capability is added instead, and the pinned CEL builtin
  surface

Reference tables:

- [architecture/limit-register.md](architecture/limit-register.md): every
  capacity bound, its source and its failure mode
- [architecture/resource-summary.md](architecture/resource-summary.md): each
  module's ports, capacities, instruments and resident state per target,
  generated from the manifests and the built modules

## Guides

How to use Chronicle.

- [guides/running.md](guides/running.md): from a plan to a running graph on the
  `linux` target
- [guides/authoring.md](guides/authoring.md): the `.plan` language and the
  toolchain commands
- [guides/codecs.md](guides/codecs.md): the encode and decode programs at a
  pipeline's wire edges
- [guides/envoy.md](guides/envoy.md): how Envoy's service-mesh concepts map onto
  the artefacts
