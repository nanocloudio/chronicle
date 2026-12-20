# Connectors

This document describes how a pipeline's effects reach the outside world: the
provider modules an effect binds to, how a binding is given, and the exchange
contract every provider speaks.

A connector is a provider module owned by the project that owns its protocol,
composed into a Chronicle graph as a module instance. Chronicle implements no
protocol: an effect in a pipeline lowers to a binding on a provider module,
pinned from the Fluxor OCI store and wired into the emitted graph. The pin
belongs to the project that composes the graph. The engines depend on no
provider, and an application pins Chronicle's published engines beside exactly
the providers it wires to them.

An effect can bind to any module that takes exchange requests on `request_in`
and answers on `response_out`:

| Protocol family | Owner | Modules |
|---|---|---|
| Redis, Postgres, MongoDB | lattice | `redis_client`, `pg_client`, `mongo_client` |
| Kafka, MQTT, AMQP | quantum | `kafka_client`, `kafka_sink`, `mqtt_sink`, `amqp_sink` |
| HTTP, S3, SMTP | wave | `http`, `s3`, `smtp` |

The table lists the client and sink providers an effect is meant to bind to. It
is not every module that speaks the exchange contract: some modules in those
projects take requests as front ends rather than reach a backend.

## Why not bytecode

Real protocols are stateful, take several round trips, and depend on what the
other side replies: SCRAM's client proof, MySQL's `caching_sha2` scramble,
Kafka's group-membership handshake, AMQP's channel negotiation. None of that is
a stateless codec, so Chronicle composes protocol modules, and
[bytecode.md](bytecode.md) keeps protocol logic out of the VM.

What the VM does own is framing a message at a pipeline's edge: encode and
decode programs (see [the codecs guide](../guides/codecs.md)). A program only
ever frames a body. The parts of an exchange around it (ids, methods, targets,
statuses) map to record fields and are written by the pipeline itself, because
framing them belongs to the contract rather than to the graph's author.

## How an effect binds

A `.plan` declares what a pipeline needs, never what serves it:

```text
resource orders_store required {
  operation put CALL commerce.PutRoute -> commerce.Stored raw;
}
...
effect stored = @orders_store.put(statement);
```

An endpoint in the document would pin a deployment into the source, so the
deployment answers separately, one binding per resource, and `chronicle graph
<plan_hex> <pipeline> [target] [bindings]` takes them:

```text
<resource>,<kind>,<provider>,<version>,<method>,<params>
```

```text
orders_store,pg,pg_client,0.1.0,CALL,authority=127.0.0.1:5432;user=app;database=orders
feed,mqtt,mqtt_sink,0.1.0,PUBLISH,authority=10.0.0.1:1883;keepalive_s=#60;topic=orders
```

The module name, the version tag it publishes under and the param names are the
provider's; Chronicle carries them and checks their shape. `<method>` is the
method each request asks: `PUBLISH` for a durable destination, an HTTP method
token, read through the exchange contract's HTTP binding, or `CALL` for a call
that names no method. Lattice's database clients take only `CALL` and refuse a
request that carries an HTTP method. An unknown word, or a method that opens a
session (`CONNECT`), refuses the binding. A value led by `#` is numeric and is
emitted unquoted, because a provider's integer param rejects a quoted number.
Bindings are joined by `|`, so `|`, `,`, `;` and `=` cannot appear inside a
value. The operation after the resource name (`.put` above) is recorded in the
sealed stage. It is one the resource's contract declares (see
[authoring.md](../guides/authoring.md#resource-contracts-and-imports)), and its
method is the one asked: `<method>` may be left empty to take it, and a binding
stating a different one is refused. No binding names a port: every provider
takes requests on `request_in` and answers on `response_out`.

The graph lowering
([`graph_lower_core.rs`](../../modules/common/graph_lower_core.rs)) turns each
binding into a `Connector`: the module instance's `type:`, its store pin
`<abi>/<provider>:<version>`, its method and its params. Each binding carries
its own version tag, because providers are released independently.
`graph_provider_pins` lists the pins a pipeline's graph needs: the module
artefacts the composing project's `fluxor.lock` must hold, which it holds by
declaring each provider's project under `[dependencies]` (`fluxor update` pins a
dependency's modules). [`graph_core.rs`](../../modules/common/graph_core.rs)
renders the wired graph, and `fluxor build --emit node` resolves its modules
from the OCI store into the node image a device pulls.

Source: `modules/common/graph_lower_core.rs` (`Connector`),
`modules/common/graph_core.rs`.

<p align="center">
  <img src="../diagrams/effect.svg"
       alt="A pipeline instance carrying an effect is a requester. Its result is a request on request_out to a provider's request_in; the provider answers on response_out to the requester's response_in. The requester keeps the carry beside the open exchange; each response becomes a record on result_out with the body, the status at field 253 and the carry at 254, for the next stage. The provider, from another project, speaks the protocol to its backend."
       width="920">
</p>

An effect is a request that the pipeline instance before it asks. That instance
becomes the requester (`method:` set, its `request_out` wired to the provider's
`request_in`, and the provider's `response_out` back to its `response_in`), and
each usable response continues the chain from its `result_out`. The provider
hangs off its requester; it is not a link in the record chain. Where no compute
instance is free to carry the effect (the pipeline starts with it, or it follows
a decision or another effect), the lowering places a pipeline instance with no
stages to carry it. A stage may follow any effect: after a query it reads the
rows, and after a publish it reads an empty response whose status is at field
253.

An exchange that ends without a usable response ends the chain there: one the
provider aborted, one past a size limit, or a successful one whose body does not
decode. It is counted in `answers_failed`, no record goes on, and a request
waiting further up the chain is not answered by it. A provider that refuses or
fails a request answers with a status, and that does go on.

An unbound resource is refused as a deployment error. The document is not at
fault for declining to name an endpoint.

Source: `modules/common/exchange_core.rs`.

### What a request's body is

A lowered requester sends its record as one [record
frame](engines.md#the-typed-record-frame), and reads the response's body as one.
Another pipeline takes that as it is, and a broker sink carries it as opaque
bytes. A provider that gives the body a meaning does not: `pg_client` takes the
text of one SQL statement and refuses a body holding a NUL byte, and answers
rows as text.

An operation such a provider serves is declared `raw`:

```text
message commerce.PutRoute { sql: string = 1; route: commerce.Route = 254; }
message commerce.Stored { text: string = 1; status: int = 253; route: commerce.Route = 254; }
...
operation put CALL commerce.PutRoute -> commerce.Stored raw;
```

The request's body is then the request type's one string or bytes field as it
stands, and the whole answer becomes the response type's. The plan builds the
body with the operators it has, and `chronicle graph` writes the requester's
`encode` and `response_decode` programs ([codecs.md](../guides/codecs.md))
itself. The word is sealed in the resource's contract.
[authoring.md](../guides/authoring.md#raw-operations) has the rules, and what a
plan building SQL must take care of.

A body with more structure than one field (a length before it, several fields,
part of an answer) still needs a program the graph's author writes into the
requester instance: the plan language has no word for that, and a binding
carries only the provider's params.

## The exchange contract

Every provider an effect can bind to speaks one contract, defined by Fluxor's
SDK: an HTTP server and its application routes, an HTTP or S3 client, a database
client, a broker sink, a pipeline. A requester opens an exchange under a 14-byte
id it chooses, and the provider echoes that id on every record of its response.

```text
record          [kind:u8][flags:u8][id:14] payload           one channel record
request HEAD    [op:u8][verb:u8][target_len:u16][meta_len:u16][peer_len:u16][resp_credit:u32]
                target | meta | peer | body…
response HEAD   [outcome:u8][detail:u16][meta_len:u16] meta | body…
BODY            body bytes, MORE set while more follow
ABORT · CREDIT · DATAGRAM · LINK (response direction, zero id: DOWN / UP)
```

A HEAD carries the first body bytes inline. A body longer than one record
follows in BODY records, past the inline bytes only on the receiver's credit.
`op` says what a request asks: CALL for a response, PUBLISH for a durable
destination to accept the body as one record (its target the ordering key), OPEN
for a session. `meta` is a run of key/value fields with lower-case keys; a
body's content type is the field `content-type`. Every response carries an
`outcome` class (OK, REFUSED, NOT_FOUND, BUSY, FAILED and others) that any
requester can act on. `verb` and `detail` belong to a binding: under the HTTP
binding, the verb is the request method and the detail the response status,
whose class is the outcome.

A provider that offers delivery terms declares them as a capability:

- `stream.ordered_ack.sink`: a destination that accepts records (an MQTT topic,
  a Kafka partition). A 200 means what the provider's `ack` fact says: `durable`
  for a provider that has made the record durable, or `transport` for one that
  has only handed it on, as a pipeline does.
- `stream.ordered_ack.exchange`: a destination that answers with data (an HTTP
  GET).

A consumer that only needs its requests answered requires the parent,
`stream.ordered_ack`, and accepts either. A provider that declares neither, as
the database clients do, answers all the same; a consumer that requires the
capability does not bind to it. The ports are the same for both, so a pipeline
publishing to Kafka and one calling an HTTP endpoint are the same wiring against
a different pin.

Two rules matter to a consumer:

- **Answered exactly once.** An exchange ends at a terminal response record (a
  HEAD or BODY without MORE) or an ABORT, and a provider ends every exchange it
  is asked.
- **LINK reports a change, not a precondition.** A provider whose backend link
  drops writes LINK DOWN and, on reconnecting, LINK UP. A requester does not
  wait for UP before its first request, and after an UP it re-issues every
  exchange it holds open without a response.

### Sizes

| Constant | Value | Bounds |
|---|---|---|
| `RECORD_MAX` | 8192 | one exchange record, header included |
| `PAYLOAD_MAX` | 8192 | a body collected whole |
| `KEY_MAX` | 512 | an ordering key (a publish's target) |

These are the contract's ceilings. A pipeline's own are smaller, and smaller
again on the tiny class: a record it makes of a response holds at most
`REC_BUF`, and its exchange records and bodies are bounded as the [limit
register](limit-register.md) gives. A tiny-class pipeline carries no
`response_decode` program (setting one is a load fault), so it takes responses
whose body is already a record.

A provider whose backend cannot accept the full ceiling declares the smaller
number as its `max_payload` capability fact, and the build checks it against the
producer's own `max_payload` fact, never against a port's `max_record`, which
frames a whole record rather than a payload. Exchange edges are mailbox edges,
and Fluxor gives every framed edge a buffer group of its own, so a graph never
declares one.

### The pipeline on the surface

`app/pipeline` meets the contract in the role its wired ports choose
([`exchange_core.rs`](../../modules/common/exchange_core.rs)), and it speaks the
HTTP binding: a method is the binding's verb and a status its detail. The
contract itself is protocol-neutral; the pipeline adopts HTTP's methods and
status codes as its one vocabulary, and reads a provider that speaks another
protocol through its outcome's canonical status (OK is 200, BUSY 503, TIMEOUT
504). A Kafka sink's acceptance therefore reaches a stage as 200, as an HTTP
origin's does. The pipeline's `request_in` declares the binding, so an HTTP
server's requests reach it.

The parts of an exchange other than its body (id, method, target, meta, status,
content type) map to data fields named by the `id_field`, `method_field`,
`target_field`, `meta_field`, `status_field` and `content_type_field` params, so
stages read and write them like any other field, and a codec only ever reads or
writes a body. The meta field holds the meta run as it is on the wire; a
response's meta is its content type followed by that run. On a record made from
a response, the status replaces any field 253 the body carried.

- **Provider** (`request_in` and `response_out`). Each request is collected
  whole, credit granted as it arrives. One past a bound is refused with 413 or
  503, never truncated. Its body becomes a record (through `decode`, or a body
  that is itself a record frame), with the mapped parts added. With `ack`
  (`stream.ordered_ack.sink`, `ack = "transport"`), the request is answered 200
  once its record's output is accepted downstream, and 500 when the record
  fails. Without `ack`, an instance downstream answers the request by its id;
  that is what lets an application pipeline be the destination of a CDC feed
  directly, acknowledging what it actually consumed. Either way, this instance
  never leaves a request waiting on its own account: one whose record fails here
  is answered 500 (503 when the record names a version this instance does not
  hold), and one whose stages set the mapped status field is answered here with
  that status and its body through `encode`, or empty. A stage refuses by saying
  how. Without `ack`, a record handed on to a later instance that holds no
  exchange, and that fails there, is not answered, and the requester's exchange
  stays open. A chain that must answer every request ends in `ack` or in an
  answering pipeline.
- **Answer** (`response_out` with `answer`). The result record is the response
  to the exchange its id field names: status and content type from the mapped
  fields (or 200 and the `content_type` param), body through `encode` or the
  record frame itself. The exchange is named by the record alone, so the id is
  read as the record is admitted. A record that fails before its response is
  written is answered 500 under that id (`requests_refused`), and its requester
  is never left waiting.
- **Requester** (`request_out` and `response_in`). The result record is a
  request this instance opens under an id of its own, with an `op` (1, CALL, by
  default; 2, PUBLISH) asking `method` unless a mapped field names one; a
  publish names none. The id is a counter tagged with the handle of the
  instance's own `request_out` in bytes 8 to 11, so several requesters may fan
  into one provider and its `response_out` fan back to all of them: each takes
  only its own responses and passes over the others' without counting them as
  faults. Its carry (field 254, [the frame](engines.md#the-typed-record-frame))
  stays in the instance. A carry longer than `KEY_BUF`
  is refused (`carry_refused`), never truncated. Each response becomes a record
  on `result_out`: the body through `response_decode` (without one, an empty
  body or one record frame), the carry restored at 254 and the status at 253. A
  2xx body is the response and must decode. Any other status's body is the
  provider's own, and when it does not decode the record carries the status and
  the carry alone, so the stages after it still answer at once. At most `WINDOW`
  exchanges are open at once, and a full window is backpressure: nothing is
  admitted until a response frees a place in the window. Exchanges open at a
  LINK DOWN are sent again after the LINK UP (`replayed`), and a request made
  while the link is down is held in the window and sent then too, since a
  provider drops what arrives before its UP. Delivery to a provider is therefore
  at least once: an exchange whose response was lost with the link runs again,
  so the effect behind it must be idempotent or keyed. The instance holds
  nothing of the request but its carry, so request, effect and decoded response
  are one instance.
- **Relay** (all four exchange ports). A request HEAD becomes a record, its
  stages rewrite it, and it leaves under the same id with its flags and inline
  body. Every other record of the exchange is forwarded untouched: requests one
  way, the provider's responses the other. A body of any length streams through,
  and the instance holds no exchange state beyond the HEAD it is rewriting. A
  request it cannot pass on is answered 500 (400 for a HEAD that does not
  parse), and one whose stages set the mapped status field is answered with that
  status and its body through `encode`, or empty. Every exchange the relay is
  asked is answered.
- **Response relay** (`response_in` and `response_out` only). Another instance's
  responses pass through, so several instances can answer one requester through
  its single `response_in`.

## Fixed-width binary providers

A provider whose requests and responses are fixed-width binary payloads, rather
than HTTP bodies, is asked the same way. The graph gives the requester instance
an `encode` program that writes each field at its width (`INT` for an integer,
`PAD` for a byte string zero-filled to a fixed slot and refused when longer) and
a `response_decode` program that reads the response back into a record; see
[codecs.md](../guides/codecs.md). Every pipeline of a plan that asks the same
provider may share it: their requesters fan into its `request_in`, and its
`response_out` fans back to all of them, each taking only its own responses by
its tag (a response for another requester is `Foreign`).

Source: `modules/common/ser_core.rs`, `modules/common/rd_core.rs`.

## Port vocabulary

| Port | Direction | Meaning |
|---|---|---|
| `request_in` → `response_out` | in, out | a provider: takes requests and answers each once |
| `request_out` → `response_in` | out, in | a requester: asks, and takes the responses |
| `net_in` / `net_out` | both | transport, to the platform's network provider |
| `message_out` | out | a subscribed stream |
| `status_out` | out | lifecycle, as a human-readable line (`TextPlain`) |

`request_*` ports carry `ExchangeRequest` records and `response_*` ports
`ExchangeResponse` records. `status_out` is a line for an operator, never a
response.

## Related documentation

- [../guides/codecs.md](../guides/codecs.md): encode and decode programs
- [bytecode.md](bytecode.md): why protocols are out of the VM's scope
- [engines.md](engines.md): the engine modules and their params
- [model.md](model.md): the artefact model, and where retries belong
