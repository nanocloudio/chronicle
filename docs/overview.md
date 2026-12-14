# Chronicle Documentation

Chronicle is a deterministic, declarative process engine built on Fluxor. A
process is a plan: message types, expressions, transformations, decisions,
aggregations and pipelines in one `.plan` document. The plan is type-checked
once, ahead of time, sealed as content-addressed Protobuf artefacts, and
lowered to bounded bytecode that generic Fluxor modules run. A device links no
CEL interpreter and no `libprotobuf`, so the same artefacts run on a
microcontroller and on a server.

A program reaches no clock, randomness, environment, file system or network.
The outside world is reached only through a pipeline's effects, so compute is
deterministic and a pipeline's output is a function of its inputs and its
effects' responses.

## Start here

- [guides/running.md](guides/running.md): build the modules, take a plan to a running graph, and send it a record
- [architecture/model.md](architecture/model.md): the artefacts, identity, the build-time and run-time split, and what determinism covers
- [architecture/dataplane.md](architecture/dataplane.md): the engine modules, the record frame and what a pipeline does with a record

## Architecture

How the engine works. These are the authoritative references.

- [architecture/model.md](architecture/model.md): the Deterministic Processing Model: artefacts, identity, determinism, the portable type subset, resources, where retries belong, and what v1 seals
- [architecture/dataplane.md](architecture/dataplane.md): the engine modules, the typed record frame, staged pipelines, stage kinds, the aggregation engine and record accounting
- [architecture/connectors.md](architecture/connectors.md): how effects bind to provider modules, the exchange contract, and why protocols are not bytecode
- [architecture/versioning.md](architecture/versioning.md): several versions per pipeline, per-record selection, immutable tags, hot reload and release manifests
- [bytecode_policy.md](bytecode_policy.md): what the VM is for, why it cannot branch, absence, and the pinned CEL builtin surface
- [architecture/limit_register.md](architecture/limit_register.md): every capacity bound, its source and its failure mode
- [architecture/resource_summary.md](architecture/resource_summary.md): each module's ports, capacities, instruments and resident state per target, generated from the manifests and the built modules

## Guides

- [guides/running.md](guides/running.md): from a plan to a running graph on the `linux` target
- [guides/authoring.md](guides/authoring.md): the `.plan` language and the authoring commands
- [guides/wire-codec.md](guides/wire-codec.md): writing the encode and decode programs at a pipeline's wire edges
- [guides/envoy-mapping.md](guides/envoy-mapping.md): how Envoy's service-mesh concepts map onto the artefacts
