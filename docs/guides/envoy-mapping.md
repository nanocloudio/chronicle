# Mapping Envoy onto the artefacts

Envoy's data-plane concepts map onto Chronicle's artefacts and its Resource
model. The mapping is about semantics: the artefact model and executable
routing. It does not aim at wire-level parity with Envoy (xDS transport,
SDS and SPIFFE, HTTP/2 and HTTP/3 load balancing, outlier detection).

In the status column, *implemented* means a toolchain path produces it and an
engine runs it. *Defined* means a proto carries the type, but no toolchain path
produces it and no engine acts on it. *Not modelled* means no proto carries it.

| Envoy concept | Chronicle artefact | Status |
|---|---|---|
| Listener | a Resource (`RESOURCE_KIND_LISTENER`) bound to a pipeline's input | defined; a lowered graph wires a pipeline's input directly |
| Filter chain | Pipeline | implemented (the pipeline module) |
| Filter | a pipeline stage (`call`) | implemented |
| Route configuration | Decision, selecting the upstream cluster | implemented |
| Cluster | an upstream Resource (`RESOURCE_KIND_UPSTREAM`), an effect's target | effect implemented; `BINDING_KIND_ENVOY_CLUSTER` defined |
| Endpoint discovery (EDS) | a discovery Resource (`RESOURCE_KIND_DISCOVERY`) | defined |
| SDS | a secret-provider Resource (`RESOURCE_KIND_SECRET`) | defined |
| Health checks | a Resource lifecycle policy | not modelled |
| Retry | the provider that owns the effect | by design: a Pipeline carries no retry policy (see [where retries belong](../architecture/model.md#where-retries-belong)) |
| Circuit breaker | a Resource operational policy | not modelled |
| Rate limiting | Decision, Aggregation and Resource | Decision and Aggregation implemented |
| Access logging | a telemetry Resource (`RESOURCE_KIND_TELEMETRY`) | defined |
| xDS | Plan, distributed through OCI | the OCI Plan implemented; no xDS transport |

## A route

A route is a Decision whose result names the cluster; one effect passes it to
a cluster resource whose provider dispatches on it:

<p align="center">
  <img src="../diagrams/envoy-route.svg"
       alt="A request enters a route Decision: path_class == 1 chooses the API cluster, the default the web cluster. The result feeds the effect @clusters.dispatch(route), whose response is the response naming the cluster that served it."
       width="920">
</p>

```text
decision route(request: mesh.Request) -> mesh.Route {
  when request.path_class == 1 -> mesh.Route { cluster: 10 };
  default -> mesh.Route { cluster: 20 };
}
```

Rules are first-hit, so rule order is routing precedence and a more specific
route comes first. The route, the filter chain and the upstream selection are
the same artefacts used for any other processing; there is no separate proxy
abstraction.

## Related documentation

- [../architecture/model.md](../architecture/model.md): the artefact model and Resources
- [authoring.md](authoring.md): writing the mapped artefacts
