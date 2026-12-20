# Mapping Envoy onto the artefacts

This guide maps Envoy's data-plane concepts onto Chronicle's artefacts and
resources, for a reader who knows Envoy. The mapping is about meaning: what
plays the part of a listener, a filter chain or a route. It does not aim at
wire-level parity with Envoy (xDS transport, SDS and SPIFFE, HTTP/2 and HTTP/3
load balancing, outlier detection).

| Envoy concept | In Chronicle |
|---|---|
| Listener | the input a pipeline is wired to in the graph |
| Filter chain | a Pipeline |
| Filter | a pipeline stage (`call`) |
| Route configuration | a Decision whose result selects the upstream |
| Cluster | a resource an effect asks, bound to a provider module at deployment |
| Rate limiting | a Decision over an Aggregation's counts |
| xDS | a Plan, distributed by digest through an OCI store |

Some of Envoy's concerns are not part of a plan. They belong to the provider
bound to a resource, or to the platform that deploys the graph:

| Envoy concept | Where it belongs |
|---|---|
| Retry, timeouts | the provider that owns the effect (see [where retries belong](../architecture/model.md#where-retries-belong)) |
| Endpoint discovery, health checks, circuit breaking | the provider, which owns the connection to its backend |
| Secrets (SDS) | the deployment's binding for the resource |
| Access logging | the engines' telemetry instruments |

## A route

A route is a Decision whose result names the cluster; one effect passes it to a
cluster resource whose provider dispatches on it:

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

- [../architecture/model.md](../architecture/model.md): the artefact model and
  Resources
- [authoring.md](authoring.md): writing the mapped artefacts
