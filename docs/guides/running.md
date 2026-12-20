# Running Chronicle

This guide takes a plan from source to a running graph on the `linux` target:
write a `.plan` document, compile and seal it with the toolchain applet, lower
one of its pipelines to a Fluxor graph, and send the graph a record.

Run every command from the root of a Chronicle checkout. The `fluxor` command
finds the project's modules and the Linux target from there.

## Build

Build and install the `fluxor` command once, from a Fluxor checkout beside this
one, then build Chronicle's modules:

```bash
make -C ../fluxor install
make build
```

## Write a plan

The plan below declares three message types, one transformation and a pipeline
that runs it. The transformation copies an order's id and adds 10 to its total.

```bash
mkdir -p /tmp/chronicle-run
cat > /tmp/chronicle-run/orders.plan <<'EOF'
plan commerce.orders {
  message commerce.Money { units: int = 1; }
  message commerce.Order { id: string = 1; customer_id: string = 2; total: commerce.Money = 3; }
  message commerce.Charged { id: string = 1; total: int = 2; }

  transformation charge(order: commerce.Order) -> commerce.Charged {
    commerce.Charged { id: order.id, total: order.total.units + 10 }
  }

  pipeline process(order: commerce.Order) -> commerce.Charged {
    call charged = charge(order);
    return charged;
  }
  entry process = process;
}
EOF
PLAN=$(xxd -p /tmp/chronicle-run/orders.plan | tr -d '\n')
```

The applet takes a document as hex, so `PLAN` holds the file's bytes in hex.

## Compile and seal it

`fluxor run chronicle` runs the toolchain applet from this checkout; arguments
after `--` go to the applet. `author` compiles every body in the document, seals
each artefact and the Plan that bundles them, and prints their digests, the
message types' Schema first and the Plan last:

```bash
fluxor run chronicle -- author "$PLAN" 2>/dev/null
```

```text
SCHEMA cfa56c0f062c3fdcd608cecab6192f291054d5e7d2d1aa8932bde411b9f6e8c1
charge dc41e0d0b88e2992f6759cfbb5f5b290951ebd65189a6f00a96bc49731f03f9e
process babe2a03cc4f00ebaaff091621aaf502e6a3cd0b531335d21bba410c79c341ef
PLAN 6f906c9efcd55e0612711bb31a59463a2aaa2506f29a22552925e0077ef396dc
```

The digests are a function of the document alone: the same source seals to the
same digests on any machine. Fluxor's log goes to standard error, which
`2>/dev/null` discards.

## Lower a pipeline to a graph

`graph` compiles the named pipeline and writes the Fluxor graph that runs it.
`--stdio` wires the pipeline between standard input and standard output:

```bash
fluxor run chronicle -- graph "$PLAN" process linux --stdio 2>/dev/null > /tmp/chronicle-run/orders.yaml
cat /tmp/chronicle-run/orders.yaml
```

```yaml
target: linux
tick_us: 1000

platform:
  cli: {}

modules:
  - name: pipeline
    params:
      ir: {hex: "01ff27000500010100000012010000000500020300000001000000010a000000000000000f120200000013"}
      plan: {hex: "6f906c9efcd55e0612711bb31a59463a2aaa2506f29a22552925e0077ef396dc"}

wiring:
  - from: cli_in.stdin_out
    to: pipeline.record_in
  - from: pipeline.result_out
    to: cli_out.bytes_in
```

The `ir` param is the compiled pipeline, and `plan` is the digest of the Plan it
came from, which the engine logs when it loads. The `pipeline` module is the
same binary for every pipeline; only its params change. Without `--stdio`, the
chain's ends are left open for a larger graph to wire.

## Send it a record

The pipeline reads and writes typed record frames:

<p align="center">
  <img src="../diagrams/record-frame.svg"
       alt="A frame is a count byte followed by that many fields, each a field number, a type, a 16-bit little-endian length and the payload. Type 0 is a byte string, 1 an 8-byte little-endian integer, 2 a nested message whose payload is itself a frame."
       width="920">
</p>

This `commerce.Order` has id `ord-1`, customer `cust-9` and a nested `Money`
whose `units` is 250 (`0xfa`):

```bash
printf '\x03\x01\x00\x05\x00ord-1\x02\x00\x06\x00cust-9\x03\x02\x0d\x00\x01\x01\x01\x08\x00\xfa\x00\x00\x00\x00\x00\x00\x00' \
  | timeout 5 fluxor run /tmp/chronicle-run/orders.yaml 2>/dev/null | xxd
```

```text
00000000: 0201 0005 006f 7264 2d31 0201 0800 0401  .....ord-1......
00000010: 0000 0000 0000                           ......
```

The response is a `commerce.Charged` frame with two fields: field 1, the string
`ord-1`, and field 2, the integer `0x104` (260). The graph keeps running after
its input ends; `timeout` stops it, as Ctrl-C does when you run it by hand.

## Check a record without a graph

`eval` runs a record through an `ir` container inside the applet, with no graph.
It takes the container and the record as hex, and prints the result frame as
hex:

```bash
fluxor run chronicle -- eval \
  01ff27000500010100000012010000000500020300000001000000010a000000000000000f120200000013 \
  03010005006f72642d3102000600637573742d3903020d000101010800fa00000000000000 2>/dev/null
```

```text
02010005006f72642d31020108000401000000000000
```

It is the frame the graph wrote.

## Install the applet

`fluxor run chronicle` needs this checkout. To use the applet anywhere, publish
it to the local Fluxor store and install it, then call it with `fluxor exec`:

```bash
make publish
fluxor install chronicle
fluxor exec chronicle -- author "$PLAN"
```

`fluxor exec chronicle -- help` prints every command the applet takes. [Writing
a plan](authoring.md#authoring-on-device) describes the authoring commands.

## Related documentation

- [authoring.md](authoring.md): the whole `.plan` language
- [../architecture/engines.md](../architecture/engines.md): what the engines do
  with a record
- [../architecture/connectors.md](../architecture/connectors.md): binding a
  pipeline's effects to databases, brokers and HTTP
