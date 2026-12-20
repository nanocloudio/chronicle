# Wire codecs

Chronicle carries two kinds of byte-level program beside the expression
evaluator. An encode program, written in the `ser` opcodes, builds a byte string
from a record; a decode program, written in the `rd` opcodes, parses bytes back
into a record. They run inside the generic `pipeline` module as its `encode`,
`decode` and `response_decode` params. Each is bytecode in a `blob` param
(`encode: {hex: "…"}` in a graph), like every other program param, so framing
between a record and the wire is data, not a build.

Source: `modules/common/ser_core.rs`, `modules/common/rd_core.rs`.

## Scope: framing, not protocols

These VMs frame a message. They do not speak a protocol: no handshake, no state
that depends on a reply, no round trips.
[bytecode.md](../architecture/bytecode.md) keeps protocol logic out of the VM;
it lives in compiled per-protocol modules owned by the project that owns the
protocol (wave for HTTP, S3 and SMTP, quantum for the brokers, lattice for the
databases), and Chronicle composes those as module instances.

## Authoring a program

A resource operation a plan declares `raw` needs no program written: `chronicle
graph` writes both ([authoring.md](authoring.md#raw-operations)). Otherwise
there is no template language. An `encode` or `decode` program is assembled from
the opcode constants below and written into its param as hex (`{hex: "…"}`); the
packer hands the module the bytes. A requester that sends a record's body field
as the body of an exchange request has an `encode` program, and one that reads
the response's body back into a field has a `response_decode` program. Regions
nest, so one `encode` can put a u32 length around a CRC-32C around a
varint-length header and turn each record into a binary envelope; a richer
envelope is the same params with more opcodes, and nothing in the engine
changes.

For example, this encode program writes a 4-byte big-endian length, then field 1
of the record (a string) as raw bytes. Given a record whose field 1 is `ord-1`,
it writes `00 00 00 05 6f 72 64 2d 31`:

```text
64              RGN_BEGIN
01 00           LOAD_PARAM 0      the record
02 01 00 00 00  GET_FIELD 1
61              VAL
65 04 00 00     RGN_LEN           width 4, big-endian (0), delta 0
68              FINISH
```

As a param it is `encode: {hex: "6401000201000000616504000068"}`.

## Encode programs (`ser`): record to bytes

A program is terminated by `ser::FINISH`.

| opcode | operands | effect |
|---|---|---|
| `LIT` | `len:u16`, bytes | append a literal |
| `VAL` | — | pop a value → append (bytes raw, int decimal, bool `0`/`1`) |
| `INT` | `width:u8`, `endian:u8` | pop an int → append as a binary integer |
| `LEN` | — | pop bytes/str → push `Int(byte length)` |
| `PAD` | `width:u16` | pop bytes/str → append it, then zeros up to `width` bytes; longer than `width` is refused (`Overflow`), never clipped. Fits a fixed-width slot such as a zone name, a zero-padded record, or an all-zero slot from an empty value |
| `RGN_BEGIN` | — | open a region; the matching closer frames it |
| `RGN_LEN` | `width:u8`, `endian:u8`, `delta:i8` | close: prepend a fixed-width length |
| `RGN_VARINT` | — | close: prepend an unsigned varint length |
| `RGN_CRC` | — | close: prepend the region's CRC-32C (4 bytes, big-endian) |
| `FINISH` | — | terminate |

Values reach the stack the same way the expression VM loads them
(`LOAD_PARAM`/`GET_FIELD`), so a codec inherits the evaluator's field access
without a second mechanism. The evaluator's constants and integer arithmetic are
available too.

A value an encode program writes must be there: `VAL`, `INT`, `PAD` or `LEN` of
an absent field fails the record.

Source: `modules/common/ser_core.rs`.

## Decode programs (`rd`): bytes to record

A program is terminated by `op::FINISH_MSG`. `PUSH_STR` (a constant),
`STORE_LOCAL` and `LOAD_LOCAL` are the evaluator's and work here too.

| opcode | operands | effect |
|---|---|---|
| `SKIP` | `n:u16` | advance the cursor |
| `LIT` | `len:u16`, bytes | expect a literal (else a structured error) |
| `UNTIL` | `byte:u8` | read up to a delimiter |
| `UNTIL_OPT` | `byte:u8` | as `UNTIL`, but a missing delimiter yields the remainder and an exhausted cursor yields empty |
| `SEEK` | `len:u16`, bytes | advance past a multi-byte sequence |
| `TAKE` | `n:u16` | read `n` bytes |
| `TAKEN` | — | read `Int(top-of-stack)` bytes |
| `REST` | — | read to end of input |
| `INT` | `width:u8`, `endian:u8` | read a binary integer |
| `DECINT` | — | read ASCII decimal digits |
| `H2MSG` | — | walk HTTP/2 frames to DATA; push its gRPC message |
| `PBFIELD` | `n:u32` | pop a protobuf message, push field `n` (absent → null) |
| `FIELD` | `n:u8` | pop a Chronicle record frame, push field `n` (absent → null) |
| `JSONAT` | — | pop a path, pop a document, push the value there (absent → null): the path is data. A string comes back as it is written in the document, its escapes undecoded |
| `JSONDEF` | — | pop raw, pop a path, pop a document, push it with `"key":raw` inserted where the path (`k` or `parent.k`) has nothing; built in scratch |
| `PCTDEC` | — | pop a value, push it URL-decoded as a query string is (`%XX`, `+` → space); built in scratch |
| `BEFORE` | `len:u16`, bytes | pop a value, push the part before the first occurrence (the whole value if absent) |
| `AFTER` | `len:u16`, bytes | pop a value, push the part after the first occurrence (empty if absent) |
| `PART` | `delim:u8`, `index:u8` | pop a value, push its index-th part |
| `HDR` | `len:u16`, name | pop an HTTP header block, push that header's trimmed value (empty if absent) |
| `COALESCE` | — | pop b, pop a, push a if non-empty else b |
| `CAT` | `n:u8` | pop n values, push their concatenation; built in scratch |
| `HEX` | — | pop a value, push it as lowercase hex; built in scratch |
| `DROP` | `n:u16` | pop a value, push it without its first n bytes |
| `GATE` | — | pop cond, pop value, push value if cond is non-empty else empty |
| `PARTB` | `delim:u8`, `open:u8`, `close:u8`, `index:u8` | as `PART`, but a delimiter between `open` and `close` does not split; distinct brackets nest, equal ones toggle as quotes do |
| `PBJSON` | — | pop a descriptor, pop a protobuf message, push the message as JSON built in scratch, with fields named and typed by the descriptor; null when the message does not decode or the descriptor is malformed |
| `SET_FIELD` | `n:u32` | pop a value into a record field |
| `FINISH_MSG` | — | terminate |

### Raw-stream framing (`record_in`)

On a `pipeline`'s `record_in`, `decode` reads a raw byte STREAM: a channel read
may carry several records, or part of one. The instance holds bytes across reads
and frames records out of them (`rd_core::rd_frame`), so the records decoded are
the same, in the same order, however the stream was cut:

- **The program frames** (default). A record is exactly the bytes the program's
  reads advance over; what follows stays held for the next record. A read past
  the held bytes (`TAKE`, `TAKEN`, `INT`, `LIT` or `SKIP` short, `UNTIL` or
  `SEEK` not finding their bytes, an HTTP/2 frame not all there) means the
  record is incomplete: it waits for the next read and is decoded again from its
  start. A stream codec therefore ends each record on something that must be
  there: a length, a delimiter or a literal. `REST`, `UNTIL_OPT` and a final
  `DECINT` are tolerant of the end and end the record where the held bytes end,
  which suits a datagram edge, never a stream.
- **`decode_len: N`** declares fixed-width records: every record is exactly `N`
  bytes, it waits until all `N` are held, and the program reads within them.
  Bytes it leaves unread are still that record's (padding, a field the plan does
  not use). `N` past the record buffer, or without `decode`, is a configuration
  fault.

What is not a record is dropped and counted, never passed on and never silently
lost:

| condition | rule | counted |
|---|---|---|
| fixed-width record the program refuses | its `N` bytes dropped whole, so the next stays aligned | admitted, `inputs_failed` |
| a byte no record starts with (the program fails other than by running short, or reads nothing) | that byte dropped, decoding resumes at the next (resync); at most 64 bytes a step | a run of them up to the next record is ONE `inputs_rejected`; its bytes in `resync_bytes` |
| held bytes fill the record buffer and still do not complete a record | all of them dropped; what follows is resynchronised on in the same run | `over_bound`, and the run as above |
| a record that builds more fields than the table holds | refused as malformed (above) | also `over_bound` |

Resynchronising is only as good as what the program checks: a codec that starts
each record with a literal (a magic, a version byte) finds the next record after
garbage; a bare length prefix reads garbage as a length.

`PBJSON` reads the descriptor's `pbk` kinds (string, integer, bool, bytes as
base64, message, map, timestamp, wrapper and tagged union, each with repeated
and omit-when-default flags), skips unknown fields and leaves absent ones out. A
document that does not fit the scratch arena, or nests deeper than
`PBJ_MAX_FRAMES` (16), is `ScratchOverflow`, never null and never a truncated
document, and the work it does counts against the program's cost bound
(`CostExceeded`).

Both VMs are bounded and never panic: malformed input returns a structured
error.

Source: `modules/common/rd_core.rs` (`rd_frame`).

## Related documentation

- [../architecture/bytecode.md](../architecture/bytecode.md): what the VM may
  and may not become
- [../architecture/connectors.md](../architecture/connectors.md): how effects
  bind to provider modules
- [authoring.md](authoring.md): the `.plan` document and the compute artefacts
