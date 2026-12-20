# Semantics

This document defines what a Chronicle plan means: the values its programs
compute, the records its stages pass, what a decision chooses, what an effect
sends and receives, and what an aggregation emits for a stream of events. It is
normative. Where another document or the code disagrees with it, this one holds
and the other is wrong.

The code is held to this document, not the other way round. A difference between
the two is a defect in the code.

It covers what a `.plan` document lowers to. What only a hand-written graph can
reach is outside it: a decision run inline as pipeline stage kind `01`, a status
or target named by a mapped field, and the `expression` module.

## 1. Notation

- `i64` is the set of 64-bit two's-complement integers, `B` the set of finite
  byte strings, `𝔹 = {true, false}`.
- `?` is *unknown*: the value of something read from a field the record does not
  carry, and of anything computed from it.
- `ε` ranges over *faults*. A fault is either *absorbable* (`DivByZero`,
  `Overflow`, `TypeError`, `NotAMessage`) or *fatal* (every other kind,
  [§4.9](#49-resource-faults)).
- `r.n` is the first field numbered `n` in record `r`, or `?` when there is
  none.
- A *refusal* is an outcome in which a stage, an instance or an effect produces
  nothing for an input, and counts it. Every refusal is named here, with the
  counter it is counted in.

## 2. Values

### 2.1 Static types

A body is checked against these types before it is sealed:

```
τ ::= int | uint | bool | string | bytes | M        (M a message the document declares)
```

There is no `double`, `float`, list, map, null, timestamp or duration type. A
document that declares a `double` or `float` field is refused.

Two relations decide what fits where:

- **fits(want, got)**: `got = want`; or both are messages with the same name; or
  `{want, got} ⊆ {int, uint}`; or `want = bytes` and `got = string`.
- **comparable(a, b)**: both are in `{int, uint}`; or both are in `{string,
  bytes}`; or both are `bool`.

### 2.2 Run-time values

At run time there are four kinds of value:

```
v ::= Int(i64) | Bool(𝔹) | Bytes(B) | Msg(record)
```

`string` and `bytes` are both `Bytes` at run time. They differ only in what the
checker allows. A `string` is not checked for UTF-8 on the way in, and indices
into it are byte offsets.

`int` and `uint` are both `Int`. A record carries a signed 64-bit integer, so a
`uint` past `2^63 − 1` cannot cross one. Arithmetic on `uint` operands is
arithmetic on `Int` (`3 − 5` is `−2`).

A message-typed field holds a nested record. Section 3 defines records.

Source: `modules/common/celc_core.rs`, `modules/common/vm_core.rs`.

## 3. Records

### 3.1 Form

A record is a finite sequence of fields, each a field number and a value:

```
r ::= ⟨(n₁, v₁), …, (nₖ, vₖ)⟩      1 ≤ nᵢ ≤ 255,  vᵢ ∈ Int ∪ Bytes ∪ Msg
```

`Bool` is not a field value: `true` and `false` cross a record as `Int(1)` and
`Int(0)`, and are read back as integers that a `bool` field's reader compares
with `0` ([§4.3](#43-names-and-fields)).

A field number may occur more than once. That is how a repeated field is
carried. Every read takes the first occurrence (`r.n`). The one construct that
reads them all is the map stage ([§6.4](#64-map-stage)).

A record never carries an absent field. Constructing a field from `?` leaves the
field out ([§4.7](#47-construction)), so the next reader sees it absent too.

### 3.2 Reserved numbers

Numbers `1..=239` are data. The engines own `240..=255`:

| Number | Type | Meaning |
|---|---|---|
| `255` | `string` or `bytes` | the version selector ([§7.2](#72-version-selection)) |
| `254` | message | the carry ([§8](#8-effects)) |
| `253` | `int` | the exchange status ([§8.3](#83-the-response-record)) |
| `240..=252` | — | refused in a message declaration |

A declaration may use `253`, `254` or `255` only at the type in this table.

### 3.3 The frame

A record crosses a channel as a frame:

```
frame ::= count:u8  field*count
field ::= number:u8  type:u8  len:u16 LE  payload[len]
type  ::= 0 (bytes) | 1 (i64, len = 8, little-endian) | 2 (message: payload is a frame)
```

A frame with any other type, a short payload, or a count past the target's field
table is refused where it is read (`BadFrame`, `TooManyFields`). The encoding
writes fields in the order a program constructed them. It is canonical for a
*field sequence*: decoding a frame and encoding the result gives the same bytes.
It is not canonical for a field *set*: the same fields in another order are
another frame.

Source: `modules/common/pipeline_core.rs`.

## 4. Expressions

### 4.1 Syntax

An expression body is a subset of CEL:

```
expr  ::= or
or    ::= and { "||" and }
and   ::= cmp { "&&" cmp }
cmp   ::= add [ ("==" | "!=" | "<" | "<=" | ">" | ">=") add ]
add   ::= mul { ("+" | "-") mul }
mul   ::= unary { ("*" | "/" | "%") unary }
unary ::= "!" unary | "-" INT | post
post  ::= prim { "." IDENT "(" args ")" }
prim  ::= INT | STRING | "true" | "false" | "(" expr ")"
        | IDENT "(" args ")"                      (has, size, int, string)
        | NS "." IDENT "(" args ")"               (NS ∈ {math, base64, cel})
        | PATH
        | QNAME "{" [ IDENT ":" expr { "," IDENT ":" expr } ] "}"
PATH  ::= IDENT { "." IDENT }                     (at most 8 segments)
args  ::= [ expr { "," expr } ]
INT   ::= [0-9]+                                  (decimal, fits i64)
STRING::= '"' { char | "\" char } '"'             (\n \r \t; any other escaped byte is itself)
```

Binary operators associate to the left. A comparison takes exactly two operands,
so `a < b < c` is refused. Unary minus applies to an integer literal only.
Nesting is at most 16 deep.

Refused, each where it is written: the conditional `?:`, `in`, list and map
literals, indexing, `null`, bytes literals, `uint` and fractional literals,
bitwise operator symbols (the `math.bit…` functions take their place),
comprehension macros, `matches`, and comments inside a body.

### 4.2 Scope

A name resolves, in order, to `true` or `false`; a `cel.bind` local, innermost
first; the body's parameter; an `enum` constant of the document (an `int`).
Anything else is refused. A dotted path starts at the parameter: a local or a
constant cannot be selected into.

| Body | In scope | Must yield |
|---|---|---|
| expression, transformation | its parameter | its declared result type |
| `requires` / `ensures` guard | an expression whose parameter is the guarded input / output type | `bool` |
| decision `when` | the decision's parameter | `bool` |
| decision result, `default` | the decision's parameter | the decision's result type |
| map `when` | the element, by the name its `over … as` clause gives it, then the map's parameter | `bool` |
| aggregation `key` | its parameter | `int`, `uint`, `string` or `bytes` |
| aggregation `event_time`, operator selector | its parameter | `int` |
| operator `where` | its parameter | `bool` |
| aggregation `emit` | `ctx` only ([§9.7](#97-the-answer)) | the aggregation's result type |

A body's parameter is a message. A `bool` field stands as a condition by itself.

### 4.3 Names and fields

Let `ρ` bind the parameter to a record. A path `p.f₁.….fₖ` reads field `f₁` of
`ρ(p)`, then `f₂` of that, and so on:

```
read(Msg(r), f)  = r.n(f)              (? if r has no field n(f))
read(?, f)       = ?                   (an absent parent has absent children)
read(v, f)       = NotAMessage         (v an Int, a Bool or Bytes)
```

A nested record that does not decode is also `NotAMessage` when selected into.
Bytes are never read as a message, whatever they hold.

Reading a `bool` field `x` is `x != 0`, so a `bool` field stands as a condition,
and is `?` when the field is absent.

### 4.4 Evaluation

`⟦e⟧ρ ∈ v ∪ {?} ∪ ε`. Every operand is evaluated: there is no branching
([bytecode.md](bytecode.md#the-fence-no-branches-no-loops-no-calls)). The rules
below are the whole of evaluation. A fatal fault ends evaluation at once,
whatever surrounds it.

**Strictness.** Every operator except `&&`, `||` and `has` is strict:

1. If an operand is an absorbable fault, the result is that fault (the leftmost,
   if several).
2. Otherwise, if an operand is `?`, the result is `?`.
3. Otherwise the operator's own rule applies.

So a fault takes precedence over absence everywhere except under `&&` and `||`:
`absent + 1/0` is `DivByZero`.

**Arithmetic** on `Int` operands (the checker admits only `int` and `uint`):

| | Result |
|---|---|
| `a + b`, `a − b`, `a * b` | the exact result if it lies in `i64`, otherwise `Overflow` |
| `a / b` | `DivByZero` if `b = 0`; otherwise the quotient rounded toward zero, `Overflow` for `i64::MIN / −1` |
| `a % b` | `DivByZero` if `b = 0`; otherwise the remainder with the sign of `a` (`i64::MIN % −1 = 0`) |
| `−INT` | the negated literal; `−9223372036854775808` cannot be written |

**String `+`** on two `string`s or `bytes` is their concatenation, typed
`string`.

**Comparison** of two values the checker found comparable:

- integers compare as integers;
- byte strings compare in unsigned lexicographic order, a proper prefix first,
  so a `string` and a `bytes` with the same bytes are equal;
- `false < true`.

### 4.5 `&&`, `||`, `!` and `has`

`&&` and `||` take the value a decisive side gives them, whatever the other side
is, the way CEL resolves logical operators over errors. `T`, `F`, `?` and `ε₁` /
`ε₂` (the left / right operand's fault):

| `a && b` | `T` | `F` | `?` | `ε₂` |
|---|---|---|---|---|
| **`T`** | `T` | `F` | `?` | `ε₂` |
| **`F`** | `F` | `F` | `F` | `F` |
| **`?`** | `?` | `F` | `?` | `?` |
| **`ε₁`** | `ε₁` | `F` | `?` | `ε₁` |

| `a \|\| b` | `T` | `F` | `?` | `ε₂` |
|---|---|---|---|---|
| **`T`** | `T` | `T` | `T` | `T` |
| **`F`** | `T` | `F` | `?` | `ε₂` |
| **`?`** | `T` | `?` | `?` | `?` |
| **`ε₁`** | `T` | `ε₁` | `?` | `ε₁` |

Both are commutative up to which fault is reported. When neither side decides,
`?` takes precedence over a fault, and the left fault over the right.

`!T = F`, `!F = T`, `!? = ?`, `!ε = ε`.

`has(p.f₁.….fₖ)` is `true` when the path reads a value and `false` when it reads
`?`. It is never `?`. It is `NotAMessage` when a step selects into a present
field that is not a message, exactly as the path would be. Its argument must be
a field path of at least one step under the parameter.

### 4.6 `cel.bind`

`⟦cel.bind(x, i, e)⟧ρ = ⟦e⟧ρ[x ↦ ⟦i⟧ρ]`. `x` is not in scope in `i`. A fault in
`i` is raised, not bound. At most 8 locals are live at once.

### 4.7 Construction

`⟦M{f₁: e₁, …, fₖ: eₖ}⟧ρ` is the record whose fields are `(n(fᵢ), ⟦eᵢ⟧ρ)`, in
source order, leaving out each `i` with `⟦eᵢ⟧ρ = ?`. Each `eᵢ` must fit its
field's declared type. A construction names each field at most once, and any
field it does not name is absent.

A fault in any `eᵢ` is the construction's result: a stage never emits a field
holding a fault. The aggregation's `emit` is the one exception
([§9.7](#97-the-answer)).

A construction nested as a field value is a present message even when every one
of its fields is absent: `Out{ctx: Ctx{id: r.missing}}` carries an empty `ctx`.

### 4.8 Builtins

All indices and lengths are byte offsets. `s`, `t` and `u` are byte strings;
`a`, `b` and `n` are integers. Every builtin is strict ([§4.4](#44-evaluation)).
A row's error is `TypeError` unless it says otherwise.

| Call | Result | Error |
|---|---|---|
| `size(s)`, `s.size()` | `|s|` | |
| `s.contains(t)` | `t` occurs in `s` (the empty `t` always does) | |
| `s.startsWith(t)`, `s.endsWith(t)` | prefix / suffix test | |
| `s.indexOf(t)` | the first offset of `t` in `s`, `0` for the empty `t`, `−1` if none | |
| `s.lastIndexOf(t)` | the last offset of `t` in `s`, `|s|` for the empty `t`, `−1` if none | |
| `s.charAt(a)` | the one byte at `a`, as a `string` | `a < 0` or `a ≥ |s|` |
| `s.substring(a)` | `s[a..]` | `a ∉ 0..=|s|` |
| `s.substring(a, b)` | `s[a..b]` | `a` or `b ∉ 0..=|s|`, or `a > b` |
| `s.trim()` | `s` without leading and trailing ASCII whitespace (space, `\t`, `\n`, `\r`, `\v`, `\f`) | |
| `s.reverse()` | for a `string`, its code points reversed, a byte that begins no well-formed sequence counting as one; for `bytes`, its bytes reversed | |
| `s.lowerAscii()`, `s.upperAscii()` | ASCII letters mapped, every other byte unchanged | |
| `s.replace(t, u)` | every non-overlapping `t`, from the left, replaced by `u` | `t` empty |
| `math.greatest(a, b)`, `math.least(a, b)` | the larger / smaller | |
| `math.abs(a)` | `|a|` | `Overflow` for `i64::MIN` |
| `math.sign(a)` | `−1`, `0` or `1` | |
| `math.bitAnd`, `bitOr`, `bitXor(a, b)` | the bitwise result on two's complement | |
| `math.bitShiftLeft(a, n)` | `a << n`, bits shifted out lost | `n ∉ 0..64` |
| `math.bitShiftRight(a, n)` | `a >> n`, sign-extending | `n ∉ 0..64` |
| `base64.encode(s)` | standard alphabet, `=` padded | |
| `base64.decode(s)` | the decoded bytes | `|s|` not a multiple of 4, a byte outside the alphabet, or `=` anywhere but the last one or two places |
| `int(x)` | an integer unchanged; a `string` or `bytes` matching `[+-]?[0-9]+` as its value | anything else, or a value outside `i64` |
| `string(x)` | an integer as decimal text; `true` / `false` as `"true"` / `"false"`; a `string` unchanged; `bytes` unchanged when they are valid UTF-8 | `bytes` that are not valid UTF-8 |

`base64.decode` does not check that the unused bits of the last character are
zero.

A builtin that writes a string (`+`, `reverse`, the case maps, `replace`,
`base64`, `string` of a non-string) writes into the stage's scratch arena
([§4.9](#49-resource-faults)).

### 4.9 Resource faults

Three faults come from a bound, not from the values, and are fatal: nothing
absorbs them.

- `CostExceeded`: a program dispatched more instructions than its cost bound.
  The bound is derived from the program when it is checked or loaded. A program
  without loops cannot pass it, so this fault marks a program that was not the
  one checked.
- `ScratchOverflow`: the strings a run builds passed the stage's scratch arena
  (`STAGE_SCRATCH_CAP`, see the [limit register](limit-register.md)). A program
  whose literals alone pass the arena on any record is refused when it is
  authored and when it is loaded.
- `BuildOverflow`: a construction passed the target's field table.

A record whose bytes or fields pass a target's capacity is refused before any
program reads it ([§6.1](#61-stage-results)). A smaller target may therefore
answer less than a larger one, never something else
([model.md](model.md#what-determinism-covers)).

### 4.10 Where this differs from CEL

- `bool` is ordered, `string` and `bytes` compare with each other, and `int` and
  `uint` compare and calculate with each other. `uint` arithmetic is signed.
- `bytes + bytes` is a `string`. `int(bytes)` is accepted.
- Indices and `size` are byte offsets. `charAt` returns one byte, and an index
  equal to the length is an error.
- `trim` trims ASCII whitespace only. `replace` takes no limit.
- A shift by 64 or more is an error, and `bitShiftRight` is arithmetic.
- `has` faults when it selects into a present non-message.

Source: `modules/common/celc_core.rs`, `modules/common/vm_core.rs`,
`modules/common/builtins_core.rs`.

## 5. Static meaning

`author` refuses, before anything is sealed, a document that breaks a rule of
[§4.1](#41-syntax) to [§4.8](#48-builtins), or any of these:

- a decision without exactly one `default`, a pipeline without exactly one
  `return`, or a clause given more often than
  [authoring.md](../guides/authoring.md#grammar) allows;
- a pipeline that is not a straight line, or whose stages do not hand each other
  the types they read;
- a failure route that a transformation or map does not carry, that names an
  earlier stage, that crosses a decision, aggregation or effect, or whose target
  reads a different type;
- an effect on a resource without a contract, or on an operation the contract
  does not declare;
- a declaration whose parameter is not a message the document declares;
- a construction that names a field twice;
- an aggregation whose panes or checkpoint cannot fit the target;
- a program whose literals alone pass its scratch arena on the target
  ([§4.9](#49-resource-faults)): `author` checks the largest target's arena, and
  `graph` its own target's.

A document that authors seals to the same digests on every run and every host.
The plan's meaning is the meaning of what it seals: the rest of this document.

Source: `modules/common/author_core.rs`, `modules/common/celc_core.rs`.

## 6. Stages

A stage is a partial function from a record to a record. Each stage below either
yields a record or fails with a reason.

### 6.1 Stage results

Before a stage runs, its input must decode within the target's field table and
record size. One that does not is refused (`BadFrame`, `TooManyFields`), not
failed: a failure route does not take it.

A stage *fails* when its program faults, when a guard does not hold, when a map
meets more elements than its maximum, or when its program does not construct a
record. A failure can take a route ([§7.3](#73-failure-routes)).

### 6.2 Transformation

`T(r) = ⟦body⟧[p ↦ r]` when that is a record, and a failure otherwise. Nothing
crosses that the body does not construct: the carry, the version selector and
every other field reach the output only when the body puts them there.

### 6.3 Guards

A transformation with `requires g₁, …, gₘ` and `ensures h₁, …, hₖ` is the
sequence

```
guard(g₁) ; … ; guard(gₘ) ; T ; guard(h₁) ; … ; guard(hₖ)
```

where `guard(g)(r) = r` if `⟦g⟧[p ↦ r] = true`, and a failure if it is `false`
or `?`. A guard that faults fails with its fault. A guard passes its input on
unchanged, byte for byte. At most four guards guard a transformation.

### 6.4 Map stage

A map over the repeated field `over` of record `r`, with maximum `m`, predicate
`q` and count fields `c_t`, `c_f`, `c_u`:

- Its elements are the occurrences of field `over` in `r`, in order.
- More than `m` occurrences fail the stage (`TooMany`) before any element is
  judged.
- Each element `e` is judged by `⟦q⟧[elem ↦ e, record ↦ r]`. `true`, `false` and
  `?` count toward `c_t`, `c_f` and `c_u`. A fault fails the stage.
- The result is `r` with every occurrence of `c_t`, `c_f` and `c_u` removed and
  the three counts appended, in that order. Every other field, the elements
  included, is kept.

No elements give three zero counts. "Every element holds" is `c_f == 0 && c_u ==
0`.

### 6.5 Decision

A decision with rules `(w₁, e₁), …, (wₖ, eₖ)` and default `d`, given record `r`
with `ρ = [p ↦ r]`:

```
D(r) = decide(1)
decide(i) = construct(d)                    if i > k
          = construct(eᵢ)                   if ⟦wᵢ⟧ρ = true
          = decide(i + 1)                   if ⟦wᵢ⟧ρ = false
          = undecided(i, absent)            if ⟦wᵢ⟧ρ = ?
          = undecided(i, ε)                 if ⟦wᵢ⟧ρ = ε
construct(e) = ⟦e⟧ρ if it is a record, else undecided(i, its fault)
```

Rules are tried in declaration order. The first rule whose `when` is `true`
wins.

<p align="center">
  <img src="../diagrams/decision.svg"
       alt="A record meets the rules in order. A when that is true chooses its result, a false one passes the record to the next rule, and after the last rule the default chooses. A chosen record is emitted, and an empty one dropped. A when that is unknown or faults fails the decision closed: no later rule and no default fires."
       width="920">
</p>

**A decision fails closed.** A `when` that is `?` or a fault stops the decision.
No later rule fires, and neither does the default, because the rule that could
not be decided may have been a refusal. The same holds when the chosen result
faults: nothing else is chosen in its place.

**An empty result is no output.** A decision that chooses a record with no
fields emits nothing. This is how a decision says "drop": its result constructs
no field. A result all of whose fields read absent fields is empty too, and so
is dropped.

A decision instance counts each outcome:

| Outcome | Emits | Counted in |
|---|---|---|
| rule `i` or the default chose a non-empty record | that record | `inputs_succeeded`; `last_rule` = `i`, or `no_match` for the default |
| it chose an empty record | nothing | `inputs_policy_dropped` |
| `undecided(i, absent)` | nothing | `inputs_failed`, `errors_absent` |
| `undecided(i, ε)` | nothing | `inputs_failed` |
| the result does not fit one record | nothing | `inputs_failed`, `errors_encode` |

A decision is never routed: it is an instance of its own.

Source: `modules/common/pipeline_core.rs`, `modules/common/decision_core.rs`.

## 7. Pipelines

### 7.1 Composition

A pipeline `s₁ ; s₂ ; … ; sₖ` maps its input `r` to `sₖ(…s₂(s₁(r)))`, where each
`sᵢ` is a stage ([§6](#6-stages)), an effect ([§8](#8-effects)) or an
aggregation ([§9](#9-aggregation)). `graph` lowers each decision, aggregation
and effect to an instance of its own and each run of transformations, maps and
guards between them to one `pipeline` instance. That partition does not change
the meaning.

A record that fails a stage with no route *fails*. Nothing goes on from it. It
is counted in its instance's `inputs_failed`, and if it arrived as a request,
that request is answered `500`. There is no error record.

### 7.2 Version selection

An instance may hold several versions of its stage table, each under a tag, and
a default ([versioning.md](versioning.md)). On each input record `r`:

- if `r.255` is absent or empty, the default version runs;
- otherwise the version whose tag equals `r.255` runs;
- if there is none, the record is refused, counted in `inputs_failed` and
  `unavailable`, and a request is answered `503`.

Each instance reads the selector from its own input. One downstream of a
decision or an effect sees a selector only if an upstream body constructed it or
carried it.

### 7.3 Failure routes

A stage `call x = f(a) else y;` routes its failures to `y`, a later stage of the
same instance that reads the same type. When `x` fails, `y` is handed what `x`
read, and the chain continues from `y`. The stages between `x` and `y` do not
run. For an `ensures` guard, what it read is the transformation's output, which
is why such a route needs an output of the type the transformation reads.

A refusal ([§6.1](#61-stage-results)) does not take a route. Routes go forward
only, so a walk of routes ends.

Source: `modules/common/pipeline_core.rs`, `modules/common/version_core.rs`,
`modules/common/graph_lower_core.rs`.

## 8. Effects

An effect `effect x = @res.op(a);` sends a request to the provider bound to
resource `res` and continues with a record made from its response.

### 8.1 The request

Let `r` be the record the effect is handed. The request asks the method of
operation `op` and carries:

- for an operation that is not `raw`: `r` without its carry (field 254);
- for a `raw` operation: the request type's one `string` or `bytes` field of
  `r`, as bytes. A body field that is absent refuses the request.

The carry `r.254` stays with the requester, beside the open exchange. It never
reaches the provider.

A request that cannot be built (an absent raw body, a carry past `KEY_BUF`, a
body past the exchange bound) fails `r`. No response record follows.

### 8.2 Delivery

An instance holds at most `WINDOW` exchanges open at once ([limit
register](limit-register.md)). With every slot open it reads no more input until
a response frees one. Nothing is lost.

Delivery is at least once. When the provider's link drops and comes back, the
requester sends again, unchanged and under the same id, every exchange still
open. A provider may therefore see a request twice, and an operation must be
idempotent or keyed for its effect to happen once.

The requester holds no clock. A provider that never answers holds its slot for
good. Bounding the wait is the provider's job: it answers `TIMEOUT` for a
backend that does not answer ([§8.4](#84-statuses)).

Responses become records in the order they arrive, not the order of the
requests. With `WINDOW` above 1, and a provider that answers out of order, the
records after an effect are in a different order from the records before it.

### 8.3 The response record

When a whole response arrives, with status `σ` and body `b`, the effect yields

```
body(b) \ {253, 254}  ⧺  ⟨(254, carry)⟩  ⧺  ⟨(253, σ)⟩
```

where `body(b)` decodes `b` as a record (the empty record for an empty body), or
for a `raw` operation is the record holding `b` in the response type's body
field. `(254, carry)` is present only when the request's carry was non-empty.

No field of the request record is in the response record except through the
carry. A value a later stage needs travels in field 254.

A provider that refuses answers a status with no body, so the response type's
other fields are absent. A non-2xx body that does not decode is taken as empty.
A 2xx body that does not decode yields nothing, counted in `answers_failed`.

These yield nothing, counted in `answers_failed`: an exchange the provider
aborts, a response past its size bound, a response for no open exchange, and a
response record that does not fit one record.

### 8.4 Statuses

Field 253 holds an HTTP status in `200..=599`. A provider names its outcome as
one of the exchange contract's classes, and its status is either one it states
or the class's own:

| Class | Status | Statuses that name it |
|---|---|---|
| `OK` | 200 | 2xx |
| `REFUSED` | 400 | 400, 405, 422, other 4xx |
| `DENIED` | 403 | 401, 403 |
| `NOT_FOUND` | 404 | 404, 410 |
| `CONFLICT` | 409 | 409, 412 |
| `TOO_LARGE` | 413 | 413 |
| `BUSY` | 503 | 429, 503 |
| `UNAVAILABLE` | 502 | 502 |
| `TIMEOUT` | 504 | 504 |
| `FAILED` | 500 | other 5xx |
| `OTHER` | 500 | 3xx |

A plan that must act only on a positive answer tests for it exactly (`status ==
404` for "not found"), never by exclusion. A `default` that acts covers every
status the rules above it did not name, `BUSY`, `TIMEOUT` and `FAILED` included.

Source: `modules/common/exchange_core.rs`.

## 9. Aggregation

An aggregation is a function from a sequence of events, in arrival order, to a
sequence of answers. It is deterministic: the same sequence yields the same
answers.

### 9.1 Placing an event

For each event `x`, in order:

1. Evaluate the key `k = ⟦key⟧x`, the time `t = ⟦event_time⟧x`, and for each
   operator its filter and, when the filter is `true`, its selector.
2. The event is *refused* if `k` is `?`, a fault, a `bool` or a message, or a
   string longer than 48 bytes; if `t` is `?`, a fault or negative, or `t +
   size` overflows; if a filter faults or is not a `bool`; or if a taken
   selector is `?` or a fault. A refused event changes nothing, emits nothing
   and is counted in `inputs_failed`.
3. A filter that is `false` or `?` skips that operator alone.

An event that is not refused is *placed*.

An `int` key and a `uint` key with the same value are one key, and so are a
`string` and `bytes` with the same bytes.

### 9.2 Windows

With `size` and `step` (`step = size` for a tumbling window), the windows are
`[w, w + size)` for every `w = j·step`, `j ≥ 0`. An event at time `t` belongs to
every window with `w ≤ t < w + size`: one for a tumbling window, up to `⌈size /
step⌉` for a sliding one.

### 9.3 The watermark

```
M = the largest event time of any placed event so far      (−∞ before the first)
W = M − lateness
```

`W` never goes back. A window `[w, w + size)` *closes* when `w + size ≤ W`.

Only an event moves the watermark. There is no clock, no idle timeout and no end
of stream: the last windows close when a later event moves `W` past them.

<p align="center">
  <img src="../diagrams/aggregation.svg"
       alt="One key's tumbling windows of 100 on an event-time axis. The latest event time M is 650 and the lateness 150, so the watermark W is 500: windows ending after it are open, and windows ending at or before it are final. With a correction horizon of 200, a late event at or after 300 corrects its window; one before 300 is dropped and counted in late_drops."
       width="920">
</p>

### 9.4 Panes and the empty window

A key's state for one window is a *pane*. A pane exists only from the first
placed event of that key in that window: placing the event creates it, even if
every operator's filter skips the event.

So, for a key and a window:

- **no event: no pane, and no answer.** An aggregation never emits a zero for a
  window nothing arrived in;
- **events, every one filtered out by an operator: a pane, and an answer**, in
  which that operator has its empty value (below).

### 9.5 Operators

Each operator folds the selector values its filter took into its pane. Over the
multiset `V` of those values (`n = |V|`):

| Operator | Value | Over no values |
|---|---|---|
| `count` | `n` | 0 |
| `sum(e)` | `Σ V` | 0 |
| `avg(e)` | `Σ V / n`, rounded toward zero | absent |
| `min(e)`, `max(e)` | `min V`, `max V` | absent |
| `distinct(e)` | the number of distinct values | 0 |
| `topk(k, e)` | the sum of the `k` largest values, with repeats; of all of them if `n < k` | 0 |
| `quantile(p, e)` | the value of rank `max(1, ⌈p·n / 1000⌉)` in `V` sorted ascending, repeats kept | absent |

An operator's value is *absent* also when:

- `count`, `sum` or `avg` left `i64` on the way, as the events arrived. A
  running total that overflows and comes back is still absent, so this one
  property depends on arrival order (`arith_overflows`);
- `distinct` or `quantile` met more values than its cell holds, or `topk` with
  `k` above the cell met a value past the cell's capacity (`coll_overflows`). A
  `topk` whose `k` is within the cell is exact for any number of values;
- the key's lane was refused ([§9.8](#98-lanes)).

### 9.6 Answers

On each placed event, in this order:

1. **Finals.** Every pane whose window the new watermark closes answers with
   phase `"final"`, ordered by window start, then by lane.
2. **The event's windows**, latest start first. For each window of `t`:
   - not closed: the event folds into the pane. Under `trigger continuous` the
     pane then answers, phase `"partial"`; under `trigger count N` it answers
     once `N` events have folded into it since its last such answer;
   - closed, the key has a pane there, and `t ≥ W − horizon`: the event folds
     into it and the pane answers again, phase `"correction"`;
   - closed otherwise: the event is dropped from that window (`late_drops`,
     counted once per window).
3. **Periodic answers.** Under `trigger events N`, once the instance's `N`-th,
   `2N`-th, … placed event has folded, every open pane answers, phase
   `"partial"`. The count runs over every key.

A final answer for every pane always fires, whatever the trigger. A final pane
is kept for corrections until its window ends at or below `W − horizon`.

### 9.7 The answer

An answer is `⟦emit⟧[ctx ↦ c]`, where

| `c` field | Value |
|---|---|
| `ctx.key` | the key (an `int`, or `bytes` for a string key) |
| `ctx.state.<op>` | each operator's value ([§9.5](#95-operators)), absent where that table says |
| `ctx.window.start`, `.end` | `w`, `w + size` |
| `ctx.window.phase` | `"partial"`, `"final"` or `"correction"` |
| `ctx.event` | the event the answer is for; absent for a final and for an `events N` answer |

Every `ctx.state` field is an `int`. Unlike a stage, `emit` leaves out a field
whose value faults and still answers, counted in `emit_failures`. An answer past
the target's answer size goes out with every `ctx.state` field absent, and one
that does not fit even then is not delivered. Both are counted in
`emit_failures`.

### 9.8 Lanes

A *lane* holds one key's panes. At most `lanes` keys hold one at once. A key
takes a lane on its first placed event, and gives it up once every pane it holds
has closed and passed the correction horizon.

A key that finds every lane held is counted in `lane_overflows`. Its event is
answered at once, with phase `"partial"`, for each of its windows that is not
closed, with every `ctx.state` field absent. The instance also remembers, in a
small table keyed by a hash of the key, the latest time a key was refused. A
lane the key takes later answers every window starting at or before that time
with its state absent, since such a window may hold an event that was not
folded. A hash collision can only add absent answers.

So an aggregate is either exact or absent, never short. `when !has(w.n) -> …`
catches each case.

### 9.9 Rolling windows

`window rolling size events n` answers each placed event once, phase `"final"`,
over its key's events with times in `(t − size, t]`. `ctx.window.start = t −
size + 1` and `ctx.window.end = t + 1`.

A lane keeps its key's latest `n` events, by event time. When it is full, the
event with the smallest time is let go; on a tie with the new event, the new
event is the one let go. An answer over a window that may have held an event
that was let go has every `ctx.state` field absent. A key's first event in a
fresh lane that is older than the watermark is answered absent, since its window
may hold events from before the lane. Answers already given are never revised,
so a rolling window takes no `horizon` and no `trigger`, and its operators are
`count`, `sum`, `avg`, `min` and `max`.

### 9.10 What order changes

A window's final answer is a function of the multiset of events placed in it
before it closed, except that a `sum` or `avg` overflow depends on their order.
Arrival order decides which events those are: an event after its window closed
corrects it or is dropped ([§9.6](#96-answers)), a key that finds the lanes full
is answered absent ([§9.8](#98-lanes)), and a rolling window answers over the
events that have arrived. Across keys, finals that close together come in lane
order, which follows the order keys took lanes.

### 9.11 Checkpoints

An instance's state can be saved as one record and resumed from. A resumed
instance continues exactly as the uninterrupted one would have, given the same
events after the checkpoint. A checkpoint resumes only under the definition it
was taken under, and refuses a damaged or foreign one. It holds no input
position: the deployment resumes the input after the last event the checkpoint
took.

Source: `modules/common/agg_core.rs`.

## 10. What determinism covers

Putting the sections together:

- **Compute.** An expression, a transformation, a guard, a map and a decision
  are total functions of their input record. Each yields a record, `?`, or a
  named failure, and nothing else ([§4](#4-expressions)–[§6](#6-stages)).
- **Pipelines.** A pipeline's output records are a function of its input records
  and the responses its effects return, except for their order after an effect
  with more than one exchange open ([§8.2](#82-delivery)).
- **Aggregations.** An aggregation's answers are a function of its events in
  arrival order ([§9](#9-aggregation)).
- **Capacities.** A target's capacities may refuse an input or answer it absent,
  and count it. They never change a value ([§4.9](#49-resource-faults)).

Some consequences a proof about a plan can use directly:

1. A record never carries a value computed from an absent field as if it were
   present. It carries the field absent, and a reader's comparison with it is
   `?` ([§3.1](#31-form), [§4.4](#44-evaluation)).
2. A decision whose `when` meets an absent field or a fault chooses nothing
   ([§6.5](#65-decision)).
3. A decision acts on a status only when a rule tests for it, or when its
   `default` acts ([§8.4](#84-statuses)).
4. An aggregation emits nothing for a window no event arrived in
   ([§9.4](#94-panes-and-the-empty-window)), and an aggregate it does emit is
   exact or absent ([§9.8](#98-lanes)).
5. An effect may run more than once for one record ([§8.2](#82-delivery)).

The guarantees end at the provider. Whether a status is true is the provider's
responsibility. A proof that rests on "a `404` means the object is gone" assumes
it of the provider that answered.

## Related documentation

- [model.md](model.md): the artefacts, identity and what determinism covers
- [engines.md](engines.md): the engine modules that run these semantics
- [connectors.md](connectors.md): the exchange contract an effect meets
- [bytecode.md](bytecode.md): the VM these programs run on
- [../guides/authoring.md](../guides/authoring.md): writing a plan
