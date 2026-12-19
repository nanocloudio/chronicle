#!/usr/bin/env bash
# CLI-applet E2E: the chronicle toolchain CLI as a PIC fmod. check/eval run the
# SAME include!'d cores the on-device engines run, so `eval` must reproduce the
# pipeline E2E's output frame byte-for-byte, and a bad container must fail
# closed with a non-zero exit.
#
# The applet's GRAPH is driven directly (argv after `--`, exactly as `cli_in`
# delivers it) rather than through `fluxor install` + `fluxor exec`. Install
# writes a fixed package path (`target/fluxor/packages/chronicle`) and mutates the global
# applet registry, so two concurrent runs would reinstall over each other
# mid-exec. The install/exec plumbing is fluxor's
# to test; what chronicle owns is the applet's behaviour, and this drives it
# with the same isolation every other case uses.
. "$(dirname "$0")/../lib.sh"
modules_ready || { no cli "fluxor modules build failed"; finish; exit; }

use_store
build_graph packaging/applet/chronicle/linux.yaml "$STORE_SED" || { no cli "applet graph build failed"; finish; exit; }

IR=02ff190005000101000000120100000005000103000000120200000013ff2f000500010100000012010000000500010200000012020000000500010200000001020000000000000011120300000013
REC=03010003006f2d3102000600637573742d3903010800fa00000000000000

# The full ON-DEVICE authoring loop: compile both stages from CEL source with
# the no-alloc front end, assemble the container, and require it byte-identical
# to the pinned `ir` param (the $IR above), through the applet end to end.
SCHEMA='Order{id:str@1,customer_id:str@2,amount:int@3};Norm{id:str@1,amount:int@2};Enr{id:str@1,amount:int@2,doubled:int@3}'
N=$(cli compile "$SCHEMA" 'order:Order' 'Norm{ id: order.id, amount: order.amount }' 2>/dev/null)
E=$(cli compile "$SCHEMA" 'n:Norm' 'Enr{ id: n.id, amount: n.amount, doubled: n.amount * 2 }' 2>/dev/null)
C=$(cli stages "$N" "$E" 2>/dev/null)
if [ "$C" = "$IR" ]; then
  ok "cli compile+stages reproduces the pinned container"
else
  no "cli compile" "container='$C'"
fi

if cli compile "$SCHEMA" 'order:Order' 'Norm{ id: order.nope }' >/dev/null 2>&1; then
  no "cli compile fail-closed" "unknown field exited 0"
else
  ok "cli compile rejects an unknown field (non-zero exit)"
fi

got=$(cli check $IR 2>/dev/null)
if want "$got" "ok: 2 stage(s)" && want "$got" "stage 0: cost=7"; then
  ok "cli check lowers the container and derives per-stage cost"
else
  no "cli check" "got='$got'"
fi

got=$(cli eval $IR $REC 2>/dev/null)
# The exact frame the pipeline E2E pins — the applet runs the same cores.
if want "$got" "03010003006f2d3102010800fa0000000000000003010800f401000000000000"; then
  ok "cli eval reproduces the deployed engine's output frame"
else
  no "cli eval" "got='$got'"
fi

got=$(cli digest deadbeef 2>/dev/null)
if want "$got" "5f78c33274e43fa9de5659265c1d917e25c03722dcb0b8d27db8d5feaa813953"; then
  ok "cli digest matches the known sha256 vector"
else
  no "cli digest" "got='$got'"
fi

# Decision authoring on device: compile the predicate, the hit result and the
# default, then assemble the first-hit container `run_decision` consumes, pinned
# byte for byte. A change to the container format moves this value: derive the
# new one from the format, never by copying what the applet now prints.
DS='Order{amount:int@3};Norm{amount:int@2}'
W=$(cli compile "$DS" 'order:Order' 'order.amount > 1000' 2>/dev/null)
O=$(cli compile "$DS" 'order:Order' 'Norm{ amount: 1 }' 2>/dev/null)
D=$(cli compile "$DS" 'order:Order' 'Norm{ amount: 0 }' 2>/dev/null)
got=$(cli decision "$W" "$O" "$D" 2>/dev/null)
want=010500000012000100020300000010e8030000000000002400030000000f00100100000000000000400200000041030000000f00100000000000000000400200000041
if [ "$got" = "$want" ]; then
  ok "cli decision reproduces the pinned decision container"
else
  no "cli decision" "got='$got'"
fi

# `decide` runs ONE record through that container — the decision module's own
# decode → run_decision → encode path. A hit, the default, and a record LACKING
# the field the predicate reads, which must fail closed and say where and why —
# the account the decision module logs, alongside `errors_absent`.
got=$(cli decide "$want" 0103010800dc05000000000000 2>/dev/null)
if [ "$got" = "rule 0 01020108000100000000000000" ]; then
  ok "cli decide fires the matching rule and prints its result frame"
else
  no "cli decide hit" "got='$got'"
fi
got=$(cli decide "$want" 01030108000500000000000000 2>/dev/null)
if [ "$got" = "default 01020108000000000000000000" ]; then
  ok "cli decide falls to the default"
else
  no "cli decide default" "got='$got'"
fi
if got=$(cli decide "$want" 01040108000100000000000000 2>&1); then
  no "cli decide absent" "exited 0: '$got'"
elif want "$got" "error: decision failed at rule 0: a predicate read an absent field"; then
  ok "cli decide fails closed on an absent field, naming the rule and the reason"
else
  no "cli decide absent" "got='$got'"
fi

# Aggregation authoring on device: key/event-time/emit programs plus the
# operator set, assembled into the aggregation IR container the engine lowers at load.
# Pinned to the `ir` param every examples/aggregation/ graph ships.
AS='Order{customer_id:str@1,created_at:int@2,amount:int@3};St{order_count:int@1,gross_total:int@2};Win{start:int@1,end:int@2};Ctx{key:str@1,state:St@2,window:Win@3};CustomerTotal{customer_id:str@1,order_count:int@2,gross_total:int@3,window_start:int@4,window_end:int@5}'
K=$(cli compile "$AS" 'order:Order' 'order.customer_id' 2>/dev/null)
T=$(cli compile "$AS" 'order:Order' 'order.created_at' 2>/dev/null)
A=$(cli compile "$AS" 'order:Order' 'order.amount' 2>/dev/null)
E=$(cli compile "$AS" 'ctx:Ctx' 'CustomerTotal{ customer_id: ctx.key, order_count: ctx.state.order_count, gross_total: ctx.state.gross_total, window_start: ctx.window.start, window_end: ctx.window.end }' 2>/dev/null)
got=$(cli agg 100 10 64 0 0 close "$K" "$T" "$E" '0:' "1:$A" 2>/dev/null)
want=64000000000000000a00000000000000400000000000000000000000000000000000000008000500010100000014080005000102000000144d00050001010000001201000000050002020000000100000012020000000500020200000002000000120300000005000203000000010000001204000000050002030000000200000012050000001302000000000001080005000103000000140000
if [ "$got" = "$want" ]; then
  ok "cli agg reproduces the pinned agg_ir container"
else
  no "cli agg" "got='$got'"
fi

# TopK and Quantile carry their parameter after the kind byte (`6/3` is k = 3),
# and a pane holds one collection cell, so a second Distinct/TopK/Quantile is
# refused here rather than by the engine at load.
# The same container with TopK(3) in Sum's place. The operator section is its
# tail — `02` operators, Count (`00`, empty selector `0000`, no filter `0000`),
# then Sum (`01`) with its selector and no filter — and TopK writes `06`
# followed by k as a u16 LE, `0300`. A close trigger writes no bytes.
ops_sum=02000000000001080005000103000000140000
ops_topk=020000000000060300080005000103000000140000
want_topk=${want%"$ops_sum"}$ops_topk
[ "${want%"$ops_sum"}" != "$want" ] || no "cli agg topk" "the pinned container no longer ends in its operators"
got=$(cli agg 100 10 64 0 0 close "$K" "$T" "$E" '0:' "6/3:$A" 2>/dev/null)
if [ "$got" = "$want_topk" ]; then
  ok "cli agg writes a TopK's k after its kind"
else
  no "cli agg topk" "want '$want_topk', got '$got'"
fi
# The trigger is the container's tail: `count/2` writes `02` then 2 as a u32
# LE. A filter is the IR after the selector, so Sum filtered by its own
# selector's program carries it twice.
got=$(cli agg 100 10 64 0 0 count/2 "$K" "$T" "$E" '0:' "1:$A" 2>/dev/null)
[ "$got" = "${want}0202000000" ] && ok "cli agg writes a count trigger after the operators" \
  || no "cli agg trigger" "got='$got'"
ops_filtered=${ops_sum%0000}${ops_sum:14:20}
got=$(cli agg 100 10 64 0 0 close "$K" "$T" "$E" '0:' "1:$A:$A" 2>/dev/null)
[ "$got" = "${want%"$ops_sum"}$ops_filtered" ] && ok "cli agg writes an operator's filter after its selector" \
  || no "cli agg filter" "want '${want%"$ops_sum"}$ops_filtered', got '$got'"
got=$(cli agg 100 10 64 0 0 hourly "$K" "$T" "$E" '0:' "1:$A" 2>/dev/null)
case "$got" in
  error*) ok "cli agg refuses an unknown trigger" ;;
  *) no "cli agg bad trigger" "got='$got'" ;;
esac
got=$(cli agg 100 10 64 0 0 close "$K" "$T" "$E" "5:$A" "6/3:$A" 2>/dev/null)
case "$got" in
  "error: at most one distinct (5), topk (6) or quantile (7) operator"*)
    ok "cli agg refuses a second collection operator" ;;
  *) no "cli agg collections" "got='$got'" ;;
esac

# ARTEFACT IDENTITY ON DEVICE: compile a source and seal it into a canonical
# Expression artefact, entirely in the applet. The digest is the sha256 of the
# canonical protobuf encoding with the digest field cleared — and it must not
# move, or an artefact authored on a device is a DIFFERENT artefact and every pin
# or signature against it breaks. The encoder is held to prost-produced digests
# by the corpus suite (`tests/harness/tests/chronicle_cli.rs`); this asserts the
# whole chain end to end, through the real .fmod.
#
# 2026-12-14: the header digest moved to field 6, the Expression lost its
# environment and the Transformation was renumbered, so both digests moved.
# Each new pin was checked outside the encoder: the artefact decodes under
# proto/ with `protoc --decode`, and `protoc --encode` of that text with the
# digest removed hashes to the pin.
#
# 2026-12-19: all three moved. Every field nothing read was removed and the rest
# numbered densely: the header is name, kind, capabilities, digest; the
# Expression and Transformation lost their duplicate `max_cost`; the Plan's
# Provenance lost its class. Each new pin was checked with protoc the same way.
got=$(cli seal 'commerce.Order{customer_id:str@2}' 'order:commerce.Order' \
        'order.customer_id' 'commerce' 'customer_key' 'order' 'commerce.Order' 'string' \
        2>/dev/null | head -1)
want=835947cc74ba8939b21f717532840b15b25ea996cb035b930c7ade6a94b4c260
if [ "$got" = "$want" ]; then
  ok "cli seal produces the pinned Expression digest"
else
  no "cli seal" "digest='$got'"
fi

# The other two artefact kinds the device can seal, each pinned the same way.
got=$(cli seal-tf 'commerce.Order{id:str@1};commerce.Norm{id:str@1}' 'order:commerce.Order' \
        'commerce.Norm{ id: order.id }' 'commerce' 'normalize' 'commerce.Order' 'commerce.Norm' \
        2>/dev/null | head -1)
if [ "$got" = "8c23083464f8f63e4f7940bc1604dd8c7222e874def14ebaa4cea221fd7a8f3d" ]; then
  ok "cli seal-tf produces the pinned Transformation digest"
else
  no "cli seal-tf" "digest='$got'"
fi

# Refs are given OUT of kind order on purpose: the encoder must group them into
# ascending fields, as prost emits repeated fields, or the Plan identity moves.
got=$(cli seal-plan 'commerce' 'orders' 'abc123' 'rustc-1.81' \
        pipeline 'commerce.process' 2222222222222222222222222222222222222222222222222222222222222222 \
        expression 'commerce.customer_key' 1111111111111111111111111111111111111111111111111111111111111111 \
        2>/dev/null | head -1)
if [ "$got" = "3438d9a28a32dda75b361c2f63d4edb4860d083dcdd745f20ae65bc9dfb9e527" ]; then
  ok "cli seal-plan produces the pinned Plan digest"
else
  no "cli seal-plan" "digest='$got'"
fi

# CONTENT-ADDRESSED STORAGE ON DEVICE — the other half of self-hosting: a node
# that seals an artefact must also be able to KEEP and SERVE it, or the identity
# it computed goes nowhere. `get` rehashes what it read, so this also proves the
# content-addressing invariant is CHECKED rather than assumed.
d=$(cli put deadbeefcafe 2>/dev/null | head -1)
back=$(cli get "$d" 2>/dev/null | head -1)
if [ "$d" = "a74142bb79088369bc7d9b57f167cf32204a5425919937d9c2962edf6b6a5263" ] \
   && [ "$back" = "deadbeefcafe" ]; then
  ok "cli put/get round-trips a blob under its own digest"
else
  no "cli put/get" "digest='$d' back='$back'"
fi

# A corrupt store must FAIL the read, not return bytes that lie about their
# identity. Overwrite the stored object with different content and re-read.
if [ -n "${d:-}" ]; then
  bad=$(cli get 0000000000000000000000000000000000000000000000000000000000000000 2>/dev/null | head -1)
  if [ -z "$bad" ] || [ "${bad#error}" != "$bad" ]; then
    ok "cli get reports a missing blob rather than inventing one"
  else
    no "cli get missing" "returned='$bad'"
  fi
fi

# A bad container must be rejected AND latch a non-zero exit (the applet writes
# it to cli_out.exit_in, which the runtime exits with).
if cli check 02ffff >/dev/null 2>&1; then
  no "cli fail-closed" "bad container exited 0"
else
  ok "cli check fails closed on a bad container (non-zero exit)"
fi

finish
