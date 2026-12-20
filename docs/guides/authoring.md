# Writing a plan

A plan is the declarative definition of a process: one `.plan` document holding
its type environment and its logic and orchestration artefacts. It compiles
deterministically to the sealed canonical artefacts and the `Plan` that bundles
them.

The document parser ([`plan_core.rs`](../../modules/common/plan_core.rs))
recognises only the structure. Every expression body is captured as a verbatim
source span and handed unchanged to the CEL compiler
([`celc_core.rs`](../../modules/common/celc_core.rs)), so a plan has exactly the
CEL-subset grammar, type checker and lowering of the engine, and the same source
always seals to the same digests.

## Example

```text
plan commerce.process_order {
  message commerce.Money { units: int = 1; }
  message commerce.Order { id: string = 1; customer_id: string = 2; total: commerce.Money = 3; }
  message commerce.NormalizedOrder { id: string = 1; total: int = 2; }
  message commerce.Route { kind: int = 1; order_id: string = 2; }
  message commerce.PutRoute { sql: string = 1; route: commerce.Route = 254; }
  message commerce.Stored { text: string = 1; status: int = 253; route: commerce.Route = 254; }
  message commerce.Ack { order_id: string = 1; route: int = 2; }

  enum AUTOMATIC = 0;
  enum MANUAL_REVIEW = 1;
  enum OK = 200;

  expression is_large(order: commerce.Order) -> bool {
    order.total.units >= 1000
  }
  expression was_stored(answer: commerce.Stored) -> bool {
    answer.status == OK
  }
  transformation normalize(order: commerce.Order) -> commerce.NormalizedOrder {
    commerce.NormalizedOrder { id: order.id, total: order.total.units }
  }
  decision route(order: commerce.NormalizedOrder) -> commerce.Route {
    when order.total >= 1000 -> commerce.Route { kind: MANUAL_REVIEW, order_id: order.id };
    default -> commerce.Route { kind: AUTOMATIC, order_id: order.id };
  }
  transformation put_route(route: commerce.Route) -> commerce.PutRoute {
    commerce.PutRoute {
      sql: "INSERT OR REPLACE INTO routes (order_id, kind) VALUES ('"
        + route.order_id.replace("'", "''") + "', " + string(route.kind) + ")",
      route: commerce.Route { kind: route.kind, order_id: route.order_id }
    }
  }
  transformation acknowledge(answer: commerce.Stored) -> commerce.Ack
    requires was_stored
  {
    commerce.Ack { order_id: answer.route.order_id, route: answer.route.kind }
  }

  resource orders_store required {
    operation put CALL commerce.PutRoute -> commerce.Stored raw;
  }

  pipeline process(order: commerce.Order) -> commerce.Ack {
    call normalized = normalize(order);
    call routed = route(normalized);
    call statement = put_route(routed);
    effect stored = @orders_store.put(statement);
    call ack = acknowledge(stored);
    return ack;
  }
  entry process = process;
}
```

A pipeline names no retry, timeout, compensation or commit point. Those belong
to the provider that owns each effect (see [where retries
belong](../architecture/model.md#where-retries-belong)): an effect is done when
its provider answers it. A provider that accepts records declares
`stream.ordered_ack.sink`, and its `ack` fact says whether its acknowledgement
means the record is durable or only handed on. Delivery to an effect is at least
once (a requester re-sends what was open when its provider's link drops), so
make effects idempotent or keyed.

Source: `modules/common/plan_core.rs`, `modules/common/author_core.rs`.

## Grammar

```
document      := 'plan' QNAME '{' decl* '}'
decl          := message | enumconst | expression | transformation
               | decision | aggregation | map | resource | pipeline | entry
               | import | provenance
message       := 'message' QNAME '{' field* '}'
field         := IDENT ':' type '=' INT ';'
enumconst     := 'enum' IDENT '=' INT ';'
expression    := 'expression' IDENT '(' IDENT ':' type ')' '->' type '{' EXPR '}'
transformation:= 'transformation' IDENT '(' IDENT ':' type ')' '->' type
                 ['requires' IDENT (',' IDENT)*] ['ensures' IDENT (',' IDENT)*]
                 '{' EXPR '}'
decision      := 'decision' IDENT '(' IDENT ':' type ')' '->' type '{' rule* '}'
rule          := 'when' EXPR '->' EXPR ';' | 'default' '->' EXPR ';'
resource      := 'resource' QNAME ['required'] (';' | '{' rclause* '}')
rclause       := 'operation' IDENT IDENT type '->' type ['raw'] ';'
import        := 'import' QNAME '@' 'sha256:' HEX64 ';'
pipeline      := 'pipeline' IDENT '(' IDENT ':' type ')' '->' type '{' stage* '}'
stage         := 'call' IDENT '=' QNAME '(' [IDENT (',' IDENT)*] ')' ['else' IDENT] ';'
               | 'effect' IDENT '=' '@' IDENT ['.' IDENT] '(' IDENT ')' ';'
               | 'return' IDENT ';'
entry         := 'entry' IDENT '=' IDENT ';'
aggregation   := 'aggregation' IDENT '(' IDENT ':' type ')' '->' type '{' aclause* '}'
aclause       := 'key' EXPR ';' | 'event_time' EXPR ';'
               | 'window' ('tumbling' INT | 'sliding' INT INT | 'rolling' INT 'events' INT) ';'
               | 'lateness' INT ';' | 'horizon' INT ';' | 'lanes' INT ';'
               | 'trigger' ('continuous' | 'count' INT | 'events' INT) ';'
               | 'operator' IDENT '=' opkind ['where' EXPR] ';' | 'emit' EXPR ';'
opkind        := 'count' | ('sum'|'avg'|'min'|'max'|'distinct') '(' EXPR ')'
               | ('topk'|'quantile') '(' INT ',' EXPR ')'
map           := 'map' IDENT '(' IDENT ':' type ')' '->' type '{' mclause* '}'
mclause       := 'over' IDENT '.' IDENT 'as' IDENT ':' type 'max' INT ';'
               | 'count' IDENT '.' IDENT ',' IDENT '.' IDENT ',' IDENT '.' IDENT ';'
               | 'when' EXPR ';'
provenance    := 'provenance' 'revision' STRING 'toolchain' STRING ';'
type          := 'int'|'uint'|'bool'|'string'|'bytes' | QNAME
EXPR          := <the CEL subset of celc_core, captured verbatim>
```

`//` line comments may appear between declarations and between clauses. An
expression body is CEL and is handed to the compiler as written, so a comment
inside one is a parse error.

The grammar does not show how often a clause may appear. The parser requires:

- exactly one `default` in a decision, and exactly one `return` in a pipeline;
- `window`, `key`, `event_time`, `lanes` and `emit` in an aggregation, each at
  most once, and every other aggregation clause except `operator` at most once;
- at least one `operation` in a resource body;
- exactly one each of `over`, `count` and `when` in a map;
- at most one `provenance`.

`author` and `graph` then refuse two shapes the grammar admits: a `call` with
more than one argument (`a call takes exactly one argument`), and a `call` to an
`expression`, since a stage calls a transformation, map, decision or
aggregation. An `effect` names a resource the document declares (`effect 's'
names resource 'r', which the document does not declare` otherwise).

A pipeline is a straight line. The first stage reads the pipeline's parameter,
each later stage reads the stage before it, and `return` names the last one,
because that is how `graph` wires it. `author` and `graph` refuse any other
shape, and check the types along the line:

- `stage 'b' reads 'r', and is handed 'a'; a pipeline is a straight line`;
- `pipeline 'process' returns 'a', and ends at 'b'; a pipeline is a straight
  line`;
- a stage is handed the type it reads, its target's input type or the request
  type of an effect's operation (`stage 'o' reads a t.Other, and 'd' is a
  t.In`);
- the last stage yields the pipeline's result type (`pipeline 'process' yields a
  t.In, and returns 'n', a t.Other`).

A stage yields its target's output type, and an effect its operation's response
type. A value a later stage needs travels in the records between: give the
message a field for it. (A failure route, below, is the one way past a stage.)

An effect's answer may hold less than its type. A publish answers with no body,
and a provider that refuses a request answers with a status alone, so the fields
of the response type are then absent. Read one with `has(...)` where that
matters.

An effect's `@name` is a plain identifier, so give a resource that a pipeline
asks a name without dots. A dotted one can only be declared.

An operation's second word is the exchange method it asks: `PUBLISH`, an HTTP
method that asks a call (`GET`, `HEAD`, `POST`, `PUT`, `PATCH`, `DELETE` or
`OPTIONS`; `CONNECT` opens a session and is refused), or `CALL`, a call that
names no method, which is what a database client takes. An import's digest is 64
lowercase hex digits (`expected `sha256:` and 64 lowercase hex digits`
otherwise).

A sliding window's step is at most its size, so no instant lies outside every
window (`a sliding window's step is at most its size`). How many steps a window
may span is the pane budget below, checked for the target.

A missing clause is `a required clause is missing`. The types `double` and
`float` are refused (`unsupported type (no double/float scalar)`), and a
declaration the grammar does not name is `unknown declaration` at its line and
column.

Source: `modules/common/plan_core.rs`.

## Types

A body is checked against the types its document declares, and one that does not
fit is refused with its place (`it is string where int is wanted for field
'total' at line 12 column 20`):

- a field takes a value of its declared type, and an `expression` or a
  construction yields the type it declares. `int` and `uint` stand for each
  other, and a `string` may fill a `bytes` field; nothing else converts
  (`string(x)` does, for text);
- a comparison is between two integers, two bools, or two strings or bytes
  (`operands of different kinds do not compare`);
- a `when`, a `where` and a guard are `bool`. A `bool` field stands as a
  condition by itself.

A `uint` past the largest `int` cannot cross a record, whose integers are
signed.

Source: `modules/common/celc_core.rs`.

## Decisions

A decision's rules take precedence in declaration order: the first whose `when`
holds wins, and the default answers when none does. A `when` that is unknown or
faults stops the decision, as the next section describes. A result with no
fields is no output, so a rule drops a record by constructing nothing.
[Semantics](../architecture/semantics.md#65-decision) gives every outcome and
the counter it is counted in.

## Absence, faults and `&&` / `||`

An expression meets two kinds of trouble at run time, and `&&` / `||` resolve
both the way CEL does: commutatively, whichever side it is on.

- Absence. A field the record does not carry is *unknown*, and so is anything
  computed from it (a comparison, arithmetic, a builtin). `has(x)` asks about
  presence without being undone by it.
- Faults. Integer division or remainder by zero, a result outside `int`
  (overflow), a value of the wrong type, selecting into something that is not a
  message.

`false && e` is `false` and `true || e` is `true` whatever `e` is (unknown or
faulted), and so are `e && false` and `e || true`. So a guard protects what it
guards, in either order. With `b.rate` at 0, the first of these is `false`
rather than a division fault, and the second is `true`:

```text
b.rate > 0 && b.used / b.rate > 10
b.rate == 0 || b.used / b.rate < 5
```

When the other side does not decide, the result is unknown if either side is
unknown (unknowns take precedence over faults), otherwise the fault (the left
operand's when both fault). A decision whose `when` ends unknown or faulted
decides nothing: it fails closed, with its reason (an absent field, or the
fault), and no later rule and no default fires. A fault anywhere else (under an
arithmetic or comparison operator with no `&&` / `||` above it, in a constructed
field, in a `cel.bind` value) is raised where it happens, unchanged.

Both operands are evaluated: there is no branching in the VM, so a guarded side
still costs its instructions (within the program's derived cost bound); it just
cannot fail the expression.
[Semantics](../architecture/semantics.md#45----and-has) gives the full tables.

Source: `modules/common/vm_core.rs`.

## Strings a decision builds

A string a program reads (a field, a literal, a `substring`, a `trim`) is
borrowed where it lies. A string it *builds* is written into the stage's scratch
arena: `+`, `lowerAscii` / `upperAscii`, `replace`, `reverse`, `base64`, and
every nested message a construction packs (`ctx: Ctx{ … }` becomes one frame
field, so it copies what it packs). The arena is `STAGE_SCRATCH_CAP`: 12288 B on
a host target (three 4096-byte records), and 512 B on a small or tiny one, where
it shares a 2 KiB stack. It is the same arena in the `decision` module, in a
pipeline's decision stage, and in `chronicle decide`, so a dry run and the
module agree on what fits.

What a run spends:

- A chain of `+` costs its result once. `"{\"items\":[" + doc + "]}"` writes the
  opening, the document and the close once each: every `+` whose left side is
  the string the previous `+` built extends it in place. A `+` whose left side
  is something else (a field, a literal, an older built string) copies that
  side.
- A predicate's strings are handed back once it has answered. Every arm's `when`
  up to the one that matches is evaluated, and none of what they built stays
  under the result, so concatenating in many conditions costs only the largest
  of them.
- A nested message copies its fields once more. A kilobyte document inside a
  context message costs about two kilobytes; inside a context inside a context,
  three.

So a result the size of a record (4096 B above the tiny class, the most a
`decision` module emits) fits with two levels of nesting around its strings.

Running out is a named fault, never a clipped string:

- On a record, building past the arena fails the run closed. The `decision`
  module counts it in `inputs_failed` and logs `[decision] failed closed at rule
  <i>: scratch arena overflow: the strings this branch builds pass
  STAGE_SCRATCH_CAP`; `chronicle decide <decision_hex> <record_hex>` prints
  `error: decision failed at rule <i>: scratch arena overflow: …` for the same
  record, and `chronicle eval` names a compute stage's overflow the same way. A
  result that builds within the arena but encodes past one record is a different
  bound, named as such: `error: result frame larger than a decision instance's
  record (REC_BUF 4096 B)` (the module counts it in `errors_encode`). - Before
  any record, a branch whose literals alone pass the arena, whatever the record
  holds and with every field taken as empty, can never complete, so it is
  refused where it is written. `chronicle author` and `chronicle graph` print
  `error: <decision>: rule <i> result builds at least <N> B of strings on any
  record; a stage's scratch arena (STAGE_SCRATCH_CAP) holds 12288 B` (`a branch`
  from `graph`, `program <k>` from `decision`), and an engine handed such a
  container refuses it at load: `[decision] FAULT: a branch builds more strings
  than STAGE_SCRATCH_CAP on any record`. This is a floor, not an estimate of the
  record-dependent part: what a branch builds from its fields is bounded by the
  record, and only a run can measure it. - `author` holds every body to the
  largest arena, since what it seals runs on any target. `graph` and the
  `@plan_compiler` step hold each program to the arena of the target they
  compile for, 512 B on a small or tiny target, whatever machine runs them:
  `error: <stage>: a program builds at least <N> B of strings on any record; a
  stage's scratch arena (STAGE_SCRATCH_CAP) holds 512 B`. An aggregation's key,
  time, selectors and filters have 128 B each on every target, and its `emit`
  the answer arena (`its arena holds <M> B`).

Source: `modules/common/vm_core.rs`, `modules/common/author_core.rs`
(`scratch_refused`).

## Guarantees

- Deterministic identity: identical source seals to identical plan and artefact
  digests.
- Fixed meaning: a parser or compiler change that alters the artefacts a
  document seals is a breaking change.
- Structured errors: parse errors carry a 1-based line and column, and reference
  and type errors are typed `PlanError` values, never panics. A body that does
  not compile is named with the compiler's reason and its place in the document:
  `error: compile failed for label (the body): unknown field 'nope' at line 12
  column 20` from `author`, and `error: decision 'route' did not compile (rule 1
  when): …` from `graph`. `compile`, `compile-source` and `compile-stages` say
  the same of a bare source: every refusal carries the byte it points at
  (`CelcFault`).

## Failure routes and guards

A `call` may name a later stage to continue from when it fails:

```
transformation price(o: t.Order) -> t.Order requires in_range {
  t.Order { id: o.id, amount: o.amount, tier: 1 }
}
pipeline process(o: t.Order) -> t.Order {
  call priced = price(o) else reviewed;
  call reviewed = review(priced);
  return reviewed;
}
```

A stage fails when its program faults, when a map stage meets more elements than
its maximum, or when a guard does not hold. With an `else`, the pipeline
continues at the stage it names, which is handed what the failed stage read, and
runs on from there; without one, the record fails. A route is sealed with the
pipeline (`Stage.on_failure`), and `author` and `graph` refuse one that cannot
hold:

- only a transformation or map stage takes one; a decision, an aggregation and
  an effect are each an instance of their own;
- it names a later stage, so a route never loops;
- no decision, aggregation or effect lies between the two, since a route is an
  index into one instance's stage table;
- the stage routed to reads the type the failed stage read;
- a transformation with `ensures` guards routes only where it yields the type it
  reads, since a failing `ensures` hands the route what it read: the
  transformation's output.

`requires` and `ensures` name `expression`s of the same document that yield a
bool: each `requires` takes the transformation's input type, each `ensures` its
output type. They are sealed as references to those Expressions, and lower to
guard stages (kind `03`) before and after the transformation's stage, in its
compute run. A guard that is false or unknown fails the call it guards, so it
takes the call's route. `examples/authoring/guarded_route.plan` holds the
example above.

Source: `modules/common/author_core.rs`, `modules/common/graph_lower_core.rs`.

## Resource contracts and imports

A resource with a body is a contract: the operations an effect may ask of it,
each with its exchange method and the types it carries. A body states at least
one `operation`.

```
import t.base @ sha256:5f0c7a3e1d2b4968a7c3e5f1d9b2a4c6e8f0a1b3c5d7e9f2a4b6c8d0e1f3a5b7;

resource orders_store required {
  operation put PUT t.Order -> t.Order;
}
pipeline process(o: t.Order) -> t.Order {
  call stamped = stamp(o);
  effect stored = @orders_store.put(stamped);
  return stored;
}
```

`author` seals the contract as a `ResourceContract` artefact, prints its digest
beside the others, and the Plan references it. It refuses an effect that names
no operation of the contract, an operation whose method is none of `PUBLISH`,
`CALL` and an HTTP method asking a call, and an operation declared twice;
`graph` refuses the same. An effect needs a contract: on a resource declared
without a body it is refused (`effect 's' asks resource 'store', which has no
contract; declare its operations`).

When `graph` binds the effect, a binding that leaves its method field empty
takes the operation's method, and one that states a different method is refused.

An operation's request and response types are messages the document declares
(`resource 'store' operation 'put' carries t.Nope, which the document does not
declare` otherwise), and an effect hands its operation the request type (see the
pipeline checks above).

### Raw operations

An operation ending in `raw` sends and reads a body that is not a record. A
database client takes the text of a statement and answers text:

```
message commerce.PutRoute { sql: string = 1; route: commerce.Route = 254; }
message commerce.Stored { text: string = 1; status: int = 253; route: commerce.Route = 254; }

operation put CALL commerce.PutRoute -> commerce.Stored raw;
```

The request's body is the request type's one `string` or `bytes` field, and the
whole answer becomes the response type's. Beside it a request type may declare
only the carry (254), and a response type the carry and the status (253). Any
other shape is refused (`resource 'orders_store' operation 'put' is raw, and
commerce.Route does not declare exactly one string or bytes field as the body`).
`graph` also refuses a raw operation for a tiny-class target, whose pipeline
holds no program to read the answer with.

A plan that builds SQL takes care of three things:

- **Quoting.** A value joined into a statement is part of the statement. Double
  the quotes in a string, `s.replace("'", "''")`, or a `'` in the data breaks
  the statement and lets whoever wrote the data add to it. An `int` through
  `string(n)` needs nothing.
- **The status.** A refusal's text arrives in the same field as an answer's.
  Check field 253 before reading it, as `acknowledge` does with its guard.
- **Running twice.** Delivery is at least once, so a statement should leave the
  same rows when it runs again. `INSERT OR REPLACE` is Lattice's form.

`pg_client` answers the first column of each row, one row a line, so a query for
several columns joins them in the SQL. `examples/authoring/process_order.plan`
is the example at the top of this guide.

An `import` pins another plan by digest. The Plan records it in `dependencies`,
and activation refuses the plan on a node that does not hold the plan it pins.
`examples/authoring/contract_store.plan` holds the example above.

Source: `modules/common/author_core.rs`, `modules/common/activation_core.rs`.

## Aggregation

The Aggregation artefact (deterministic event-time state) is authored via an
`aggregation { … }` block. `author` seals it as an Aggregation artefact
(`artefact_core.rs::encode_aggregation`); a pipeline stage that calls it (`call
t = customer_totals(order);`) becomes an `aggregation` instance in the graph
`graph` lowers, carrying the IR container the module loads
(`author_core.rs::agg_ir_container`):

```
aggregation customer_totals(order: commerce.Order) -> commerce.CustomerTotal {
  key order.customer_id;
  event_time order.created_at;
  window tumbling 100;          // or: window sliding <size> <step>;
                                // or: window rolling <size> events <n>;
  lateness 200;                 // watermark lateness allowance (ms)
  horizon 300;                  // correction horizon (ms): a late event within
                                // it folds into its closed window, if its key
                                // already has an event there, and the window
                                // emits a correction
  lanes 16;                     // keys held at once, at most the target's
                                // (128; 16 small, 4 tiny); a key
                                // that finds every lane held is answered
                                // absent
  trigger count 10;             // also emit the running partial every 10th
                                // event of a pane; omitted, a window emits
                                // at close, and for each correction
  operator order_count = count;
  operator gross_total = sum(order.total.units);
  operator big_orders = count where order.total.units >= 1000;
  // operator p90 = quantile(900, order.total.units);   // topk(k, …) likewise
  emit commerce.CustomerTotal { customer_id: ctx.key,
    order_count: ctx.state.order_count, gross_total: ctx.state.gross_total,
    window_start: ctx.window.start, window_end: ctx.window.end };
}
```

`key`, `event_time`, and operator selectors are checked over the input
parameter. The `emit` construction is checked over a synthesised emit context,
`ctx`: `ctx.key` (the partition key), `ctx.state.<operator>` (each operator's
output, in declaration order), `ctx.window.start` / `ctx.window.end`,
`ctx.window.phase` and `ctx.event`.

`ctx.window.phase` says what the answer is: `"partial"` (the window is still
open and may answer again), `"final"` (the watermark closed it) or
`"correction"` (a late event changed an answer already given). `ctx.event` is
the input event the answer is for, so an answer can carry the event's own fields
(`payment_id: ctx.event.payment_id`). A close and a periodic flush (`trigger
events N`) answer no one event: there `ctx.event` is absent, and so is every
field read from it.

Operator kinds: `count` (no selector), `sum`/`avg`/`min`/`max`/`distinct`
`(<selector>)`, and `topk`/`quantile` `(<n>, <selector>)`: `topk`'s `n` is the
number of largest values summed, 1..=65535; `quantile`'s is a permille,
0..=1000. An aggregation takes at most one of `distinct`, `topk` and `quantile`:
each window pane holds a single collection cell.

An operator's `where` filter is a bool over the input parameter: the operator
folds an event only when it is true. False and unknown (it read an absent field)
skip that operator alone; the others still fold the event. A window answers once
any event of its key arrives in it, even one every filter skips: there `count`,
`sum`, `distinct` and `topk` are 0, and `min`, `max`, `avg` and `quantile` are
null in `ctx.state`. A window no event of the key arrived in answers nothing.

An event whose window has already closed corrects that window when it is within
the `horizon` and its key already has an event there: every operator folds it,
and the window emits again. Any other event for a closed window is dropped and
counted (`late_drops`), as is every one when there is no `horizon`. The
watermark follows the latest event time seen, so one event far in the future
closes every window before it.

Types and sizes:

- `key` is an `int`, `uint`, `string` or `bytes`, and `ctx.key` has that type. A
  string or bytes key holds at most 48 bytes. - `event_time` and the selectors
  are integers. An event time is zero or more, and a window's end after it must
  fit an `int`. - A key, time, selector or filter may each build up to 128 bytes
  of strings. - `distinct` and `quantile` hold up to 16 values a window (4 on
  the tiny class); with more, the operator is absent. `topk` is exact while `k`
  is within that number. - An answer holds at most 256 bytes (128 on the small
  and tiny classes). A larger one goes out with its `ctx.state` absent, and one
  that is too large even then is not delivered. A field whose value faults is
  left absent. All three are counted in `emit_failures`.

An event whose key, time, selector or filter faults, or whose key, time or
selector reads an absent field, is refused whole: no operator folds it, and it
is counted in `inputs_failed`. A selector runs only on the events its filter
takes, so a field an event may lack is filtered on: `sum(o.tip) where
has(o.tip)`.

Each lane holds a fixed number of window panes (8; 4 on the tiny class). A lane
needs `ceil((size + lateness + horizon) / step)` of them at once (a tumbling
window's step is its size): the windows an event falls in, those still open
under the lateness allowance, and the closed ones kept for corrections. The
example needs 6. A definition that needs more is refused: by `chronicle author`
and `chronicle graph` for the target they compile for (`aggregation 'totals'
needs 9 window panes a key, (size + lateness + horizon) / step, and a lane holds
at most 8`, or `a lane on <target> holds 4` for a tiny-class target), and by the
engine when it loads one. Within the budget no event is ever short of a pane.

A lane belongs to a key while any window holding one of the key's events is open
or kept for corrections, and is released once they have all closed. A key that
finds every lane held is counted in `lane_overflows` and answered all the same:
each window its event falls in that has not closed emits at once, as a partial,
with every `ctx.state` field absent, so a consumer can tell an aggregate that
was not kept from one that was. A lane the key takes later answers absent for
every window that may hold an event it never folded. Read an aggregate with
`has(...)` where a missing one must not pass, as in `when !has(w.n) -> …`.

An instance's whole state is checkpointed as one record of at most 61,440 bytes
(40,960 on the small class, 4,096 on the tiny). A definition whose lanes could
hold more is refused the same way: 128 lanes of a tumbling window with no
lateness or horizon always fit, and of a sliding window of 8 panes with two
operators; more operators or a collection operator there means fewer lanes.

`window rolling <size> events <n>` answers each event once, over its key's
events in `(t - size, t]`, where `t` is the event's time: exact to the
millisecond, with no alignment and no step.

```
aggregation recent(p: payments.Payment) -> payments.Recent {
  key p.customer_id;
  event_time p.timestamp_ms;
  window rolling 60000 events 16;
  lanes 128;
  operator n = count;
  operator total = sum(p.amount_minor);
  emit payments.Recent { payment_id: ctx.event.payment_id,
    n: ctx.state.n, total: ctx.state.total };
}
```

A lane keeps its key's latest `n` events. When a window may have held an event
that was let go, the answer's `ctx.state` is absent; it is never a short count.
Choose `n` above the most events a rule needs to see: a rule that rejects on
more than three needs four or more, and a burst past `n` is answered absent,
which `when !has(w.n)` catches. A lane has room for `256 / (2 + operators other
than count)` events (48 in place of 256 on the tiny class), and the checkpoint
bound above covers `n` as well: 16 events of one sum fit 128 lanes, 64 events
fit 36.

The answer is over the events that have arrived. An event up to `lateness`
behind the latest one finds its key's history, and is answered over its own
window; one further behind may be answered absent. Answers already given are not
revised, so a rolling window takes no `horizon`, and no `trigger`. Its operators
are `count`, `sum`, `avg`, `min` and `max`.

`trigger` adds early emissions to the close emission, which always fires:
`continuous` emits the running partial of every window an event touches, `count
N` a pane's partial once N events have folded into it since its last emission,
and `events N` every live pane's partial on every Nth event the instance
ingests. All three count events, never wall-clock time, so the emissions are the
same on every replay.

Source: `modules/common/author_core.rs` (`agg_ir_container`),
`modules/common/agg_core.rs`.

## Wire edges

A plan has no declaration for the bytes at a pipeline's edges. The body of a
request built from a record, and of a response parsed back into one, are [encode
and decode programs](codecs.md) given as a `pipeline` instance's params, not
sealed artefacts. `chronicle graph` writes them only for a [raw
operation](#raw-operations); an effect on any other operation sends its record
as one record frame (see [what a request's body
is](../architecture/connectors.md#what-a-requests-body-is)).

## Authoring on device

The whole chain runs inside Fluxor. `chronicle_cli` is a module, so a node needs
no Rust toolchain and no Linux build host to take a document to a runnable
graph. From a checkout, `fluxor run chronicle -- <command>` runs it; once
installed, `fluxor exec chronicle -- <command>` does ([running.md](running.md)).

| command | what it does |
| --- | --- |
| `chronicle parse <plan_hex>` | parse a document and summarise its declarations |
| `chronicle author <plan_hex>` | compile and seal every artefact, printing `<name> <digest>` for each, `SCHEMA <digest>` for the message layouts, and `PLAN <digest>` last |
| `chronicle graph <plan_hex> <pipeline> <target> [bindings] [--stdio]` | lower a pipeline to graph YAML for a Fluxor target, binding each effect's resource from `[bindings]` (see [connectors.md](../architecture/connectors.md)), and stamp each engine with the Plan's digest as its `plan` param |
| `chronicle schema <plan_hex>` | the message layouts the Plan seals, as `FileDescriptorSet` hex |
| `chronicle compat <old_plan_hex> <new_plan_hex>` | whether the new plan can replace the old: `IDENTICAL`, `COMPATIBLE`, or `BREAKING` (an entry point gone, a capability newly required, or a message or field removed, renumbered or retyped) |
| `chronicle compile-source <schema> <param> <type> <source>` | type-check source handed over at runtime → `ir` hex |
| `chronicle compile-stages <schema> <param> <type> <src>…` | the same, as a chain → `ir` hex |
| `chronicle release <default_tag> <tag>:<prog_hex>…` | build the multi-version `versions` param |
| `chronicle release-ctl add\|default\|remove <tag> [hex]` | hot-reload control message for a live instance |
| `chronicle slot-verify <image_digest_hex> [abi_hex]` | stream-check a stored OTA slot image |

`graph` checks each program against the target's class and leaves the chain's
ends open for a larger graph to wire. `--stdio` wires them to standard input and
output instead, to run the pipeline on its own.

Two things it refuses rather than guesses. An `effect` stage names a resource
whose endpoint and credentials appear nowhere in the document, so without a
binding for it `graph` reports it instead of inventing one that would produce a
graph pointing at nothing. And `compile-stages` rejects a stage that does not
construct a message: the executor hands one stage's output frame to the next, so
a scalar has nothing to pass on: it would pack into a well-formed container and
fail inside the VM at runtime.

`compile-source` is the dynamic path, for source handed over at run time rather
than a document. A node holds a schema and type-checks source it has never seen,
emitting the same shippable checked IR the modules lower at load. The target
then proves it can run the result by lowering it.

Source: `modules/app/chronicle_cli/mod.rs`.

## Programs built from a plan

A graph written by hand, or by another project, gives an engine its program by
building it from the plan when the graph is built, rather than pasting hex that
`graph` printed:

```yaml
modules:
  - name: decision
    params:
      program:
        build: "@plan_compiler"
        from: ../plans/node_lease.plan
        params: { pipeline: renew, stage: decide }
```

This is Fluxor's build step on a blob param. `@plan_compiler` is a name the
project binds to Chronicle's `chronicle_compile` stack:

```toml
[uses.stacks]
plan_compiler = "chronicle_compile"
```

The step reads the plan, compiles the pipeline with every check `graph` applies,
and gives one program, the bytes `graph` writes into that param. Its params:

| param | meaning |
| --- | --- |
| `pipeline` | the pipeline, by name |
| `stage` | the stage, by its name in the pipeline (`call decide = …`). Left out, it is the one stage that carries `param`; when several do, the build is refused, naming them |
| `param` | which program: `program` (a decision), `ir` (an aggregation, or a compute run), `stage_kinds` (a compute run), `encode` or `response_decode` (an effect on a [raw operation](#raw-operations)), or `plan`, the 32-byte Plan digest `graph` stamps on every engine, for which `stage` plays no part. Left out, it is the stage's own program |
| `target` | the target the program is checked against, as `graph` checks it; left out, the graph's own target |

A transformation, a map and a guard share their compute run's `pipeline`
instance, so each of their stages names the run's `ir` and `stage_kinds`. Give
both from the same plan and pipeline. A run of transformations alone has an
all-compute `stage_kinds`, which `graph` leaves out, and the step gives as
zeros; the engine reads the two alike. An effect needs no binding here, since
none changes a program: the deployment still binds the provider in its graph.

A plan that does not compile fails the build, naming the plan and the reason.
Fluxor keeps each built program by the plan's bytes and the step's params, so an
unchanged plan is not compiled again. `examples/map_stage/linux.yaml` gives its
pipeline both programs and its `plan` stamp this way.

Source: `modules/app/chronicle_compile/mod.rs`,
`packaging/stack/chronicle_compile.yaml`.

## Scope

The language covers the artefact kinds with a builder (Expression,
Transformation, Decision, Aggregation, Pipeline with its map stages), resource
contracts, and the Plan that wraps them, with the document's message types
sealed as its Schema. Wire edges are pipeline params, not declarations (see
[above](#wire-edges)). [semantics.md](../architecture/semantics.md) defines what
each of them means.

## Related documentation

- [running.md](running.md): from a plan to a running graph
- [../architecture/model.md](../architecture/model.md): the artefact model and
  identity
- [../architecture/engines.md](../architecture/engines.md): how authored
  artefacts run on a device
- [../architecture/semantics.md](../architecture/semantics.md): what a plan
  means
- [codecs.md](codecs.md): encode and decode programs
