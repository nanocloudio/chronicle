#!/usr/bin/env bash
# AUTHORING END TO END ON DEVICE — a `.plan` document in, sealed artefacts out:
#
#   chronicle author <plan_hex>   -> "<name> <digest>" per artefact
#
# Every step runs on device: parse the document (`plan_core`), assemble the
# type environment from its own declarations (`plan_lower_core`), compile each
# body (`celc_core`), lower it, and seal it (`artefact_core`). No host is
# involved. Every digest is pinned below: sealing is content-addressed, so a
# change to parsing, lowering or encoding that alters one byte fails here rather
# than silently giving a deployed artefact a new address.
. "$(dirname "$0")/../lib.sh"
modules_ready || { no author "fluxor modules build failed"; finish; exit; }

build_graph packaging/applet/chronicle/linux.yaml || { no author "cli build"; finish; exit; }
cli() { run_text "" 10 -- "$@"; }
hex_of() { python3 -c 'import sys;print(open(sys.argv[1],"rb").read().hex())' "$1"; }

DOC=$(hex_of examples/authoring/process_order.plan)

# The document declares `is_large`; sealing it must yield a 64-char digest.
# (The first line is the SCHEMA its messages seal to; `is_large` follows.)
got=$(cli author "$DOC" 2>/dev/null | sed -n 2p)
name=${got%% *}
digest=${got##* }
if [ "$name" = "is_large" ] && [ ${#digest} -eq 64 ]; then
  ok "device authors a sealed artefact straight from the document"
else
  no author "unexpected first line: '$got'"
fi

# Authoring is DETERMINISTIC — the same source must seal to the same identity,
# or a digest could not be a pin.
again=$(cli author "$DOC" 2>/dev/null | sed -n 2p)
[ "$again" = "$got" ] && ok "authoring the same document twice is deterministic" \
  || no author "second run differed: '$again' vs '$got'"

# The digest must match what `seal` produces for the same expression compiled
# by hand — i.e. `author` is doing the real thing, not printing a placeholder.
hand=$(cli seal 'commerce.Money{units:int@1};commerce.Order{id:str@1,customer_id:str@2,total:commerce.Money@3};commerce.NormalizedOrder{id:str@1,total:int@2};commerce.Route{kind:int@1,order_id:str@2};commerce.Ack{order_id:str@1,route:int@2};AUTOMATIC=0;MANUAL_REVIEW=1' \
  'order:commerce.Order' 'order.total.units >= 1000' commerce is_large order commerce.Order bool 2>/dev/null | head -1)
if [ "$hand" = "$digest" ]; then
  ok "authored digest equals the hand-sealed one (same identity, fewer steps)"
else
  no author "author=$digest hand=$hand"
fi

# EVERY declared artefact kind is sealed, not just expressions: the document's
# messages as its Schema, then expressions, transformations, a decision, a
# pipeline and a resource contract, one of every kind it uses.
names=$(cli author "$DOC" 2>/dev/null | awk '{print $1}' | tr '\n' ' ')
lines=$(cli author "$DOC" 2>/dev/null | grep -c .)
if [ "$names" = "SCHEMA is_large was_stored normalize put_route acknowledge route process orders_store PLAN " ]; then
  ok "every kind is sealed, then the PLAN that contains them"
else
  no author "got '$names'"
fi

# Each line must carry a distinct 64-char digest — distinct artefacts cannot
# share an identity.
uniq=$(cli author "$DOC" 2>/dev/null | awk '{print $2}' | sort -u | grep -c .)
if [ "$uniq" = "$lines" ]; then
  ok "each artefact seals to its own distinct digest"
else
  no author "$lines artefacts but only $uniq distinct digests"
fi

# Aggregations seal too, including the `emit` expression — which reads a
# SYNTHESIZED context (operator state + window bounds) that appears nowhere in
# the document, so sealing one exercises the whole lowering path.
agg=$(cli author "$(hex_of examples/authoring/customer_totals.plan)" 2>/dev/null | sed -n 2p)
aggname=${agg%% *}
aggdigest=${agg##* }
# 2026-12-15: customer_totals.plan's lateness went from 2000 to 200, so a lane
# needs no more window panes than the engine holds; that sealed watermark
# value is the only change behind this pin and PINNED_AGG_PLAN below.
PINNED_AGG=f25ca4cc78cbdaaec5e21e84075a10f9374e76132e025f6965f51fee9b2f2f67
if [ "$aggname" = "customer_totals" ] && [ "$aggdigest" = "$PINNED_AGG" ]; then
  ok "the aggregation digest matches its pinned digest (emit context included)"
else
  no author "aggregation: dev=$aggdigest want=$PINNED_AGG"
fi

# THE claim: a digest the device authors must equal the one the HOST toolchain
# produces for the same source — not merely "a digest" but THE digest, the
# identity every pin, signature and registry entry is made against.
#
# Every kind in this document is pinned. Each artefact kind seals a
# DIFFERENT field set — its own capability string, and per-kind metadata like
# rule names and stage target kinds — so a kind matching is
# a real statement about the whole path, not a coincidence.
#
# A pinned digest changes only when sealing is meant to change. Regenerate it
# from `chronicle author <plan_hex>` and review the difference before pinning.
#
# 2026-12-14: every pin moved. The header digest went to field 6; the
# Expression lost its environment, the Transformation was renumbered and the
# Decision lost `explain`; a Plan now lists its artefacts' capabilities
# (field 11); customer_totals.plan dropped `guard`. The expression pin equals
# the `seal` digest above, which protoc reproduces independently (cli.sh).
#
# 2026-12-15: the route, pipeline and PLAN pins moved. process_order.plan's
# pipeline became the straight line the graph wires (route reads the normalized
# order, the effect stores the route and its answer is returned), and
# orders_store gained the contract every effect needs.
#
# 2026-12-17: the PLAN pin moved alone. orders_store's `put` asks CALL, the
# method a database client takes, where it asked POST. Later that day the
# pipeline pin moved with it: `put` became `raw`, so the plan builds the SQL the
# store is asked (`put_route`) and reads its answer (`acknowledge`).
#
# 2026-12-19: every pin moved. Every field nothing read was removed and the
# rest numbered densely (the header, the Expression's and Transformation's
# duplicate `max_cost`, rule names, the resource kind, the Provenance class,
# the Aggregation's state and warn_lanes), and the document's messages are now
# sealed as a Schema the Plan references. The encoders are held to prost by the
# corpus suite; the Schema's closure equals protoc's descriptor (author.rs).
PINNED_SCHEMA=f432c965d004dec0f95eb88a167e948c57a61c389c7dde90cd559ae82a2785a5
PINNED_IS_LARGE=e1b4cc884f60ab3d874aa4885471b9fad868c30d438c9b37dde9ce4bc18b4d82
PINNED_NORMALIZE=e94ef52100633c0c32f6a2cfdec1562058612c6a82b4792d83216f75fc1fd6a6
PINNED_ROUTE=36037dbeaef842ed0a7999c37229365f5c6712286b4b078c747f827fce8f3798

dev_all=$(cli author "$DOC" 2>/dev/null)
dev_is_large=$(echo "$dev_all" | awk '$1=="is_large"{print $2}')
dev_normalize=$(echo "$dev_all" | awk '$1=="normalize"{print $2}')
dev_route=$(echo "$dev_all" | awk '$1=="route"{print $2}')
dev_schema=$(echo "$dev_all" | awk '$1=="SCHEMA"{print $2}')

[ "$dev_schema" = "$PINNED_SCHEMA" ] \
  && ok "the schema digest matches its pinned digest" \
  || no author "schema: dev=$dev_schema want=$PINNED_SCHEMA"

if [ "$dev_is_large" = "$PINNED_IS_LARGE" ]; then
  ok "the expression digest matches its pinned digest"
else
  no author "expr=$dev_is_large want=$PINNED_IS_LARGE"
fi

# Per-kind, so the state is never summarised into something misleading.
[ "$dev_normalize" = "$PINNED_NORMALIZE" ] \
  && ok "the transformation digest matches its pinned digest" \
  || no author "transformation: dev=$dev_normalize want=$PINNED_NORMALIZE"

[ "$dev_route" = "$PINNED_ROUTE" ] \
  && ok "the decision digest matches its pinned digest" \
  || no author "decision: dev=$dev_route want=$PINNED_ROUTE"

dev_process=$(echo "$dev_all" | awk '$1=="process"{print $2}')
PINNED_PROCESS_D=b768321a8bc535271da7b9ce2341f9aa829e479d202cfa1d2fa5674af55702d5
[ "$dev_process" = "$PINNED_PROCESS_D" ] \
  && ok "the pipeline digest matches its pinned digest" \
  || no author "pipeline: dev=$dev_process want=$PINNED_PROCESS_D"

# The PLAN is the deployment unit: refs to every contained artefact, the
# resource bindings the deployment must satisfy, and the entry points. Pinning
# it means one document always seals to one plan, so a registry reference to
# that plan stays valid.
PINNED_PLAN=6484c922b76e54d7e29f340cb55fdc794d0d54806ee03854edc0cad8d680a220
dev_plan=$(echo "$dev_all" | awk '$1=="PLAN"{print $2}')
[ "$dev_plan" = "$PINNED_PLAN" ] \
  && ok "the sealed PLAN digest matches its pinned digest" \
  || no author "plan: dev=$dev_plan want=$PINNED_PLAN"

# ...and for the aggregation document too, whose plan contains an Aggregation
# ref rather than a pipeline — a different ref field in the sealed encoding.
PINNED_AGG_PLAN=21a87b08f467652a93b9378e5f91b18b71380078a689000ce947a4c28e13a278
dev_agg_plan=$(cli author "$(hex_of examples/authoring/customer_totals.plan)" 2>/dev/null | awk '$1=="PLAN"{print $2}')
[ "$dev_agg_plan" = "$PINNED_AGG_PLAN" ] \
  && ok "the aggregation plan digest matches its pinned digest" \
  || no author "agg plan: dev=$dev_agg_plan want=$PINNED_AGG_PLAN"

# A run of compute stages lowers to ONE pipeline instance, which runs at most eight
# stages, so `author` refuses the pipeline `graph` could not lower. A run of
# exactly eight is the control: without it the refusal could be a bound set low.
# A stage calling a plain expression is refused too: it yields a value, not a
# record.
chain_doc() { # <compute stages> [expression stage] -> the document as hex
  python3 - "$@" <<'PY2'
import sys
n = int(sys.argv[1])
calls = "    call s0 = normalize(order);\n" + "".join(
    f"    call s{i} = surcharge(s{i - 1});\n" for i in range(1, n))
if len(sys.argv) > 2:
    calls += f"    call big = is_big(s{n - 1});\n"
last = "big" if len(sys.argv) > 2 else f"s{n - 1}"
doc = f"""plan t.chain {{
  message t.Order {{ id: string = 1; total: int = 2; }}
  transformation normalize(order: t.Order) -> t.Order {{ t.Order {{ id: order.id, total: order.total }} }}
  transformation surcharge(o: t.Order) -> t.Order {{ t.Order {{ id: o.id, total: o.total + 1 }} }}
  expression is_big(o: t.Order) -> bool {{ o.total > 100 }}
  pipeline p(order: t.Order) -> t.Order {{
{calls}    return {last};
  }}
  entry p = p;
}}"""
print(doc.encode().hex())
PY2
}
at=$(cli author "$(chain_doc 8)" 2>/dev/null)
over=$(cli author "$(chain_doc 9)" 2>/dev/null | head -1)
if printf '%s\n' "$at" | grep -q '^p ' \
   && [ "$over" = "error: a pipeline instance runs at most 8 consecutive compute or map stages" ]; then
  ok "a compute run of eight stages authors and a ninth is refused"
else
  no author "compute run: at-limit '$(printf '%s' "$at" | head -1)', over-limit '$over'"
fi
expr=$(cli author "$(chain_doc 2 expression)" 2>/dev/null | head -1)
case "$expr" in
  "error: stage calls expression 'is_big'"*) ok "a stage calling a plain expression is refused" ;;
  *) no author "expression stage: '$expr'" ;;
esac

# A malformed document still reports a position rather than crashing.
BAD=$(printf 'plan a.b {\n  nonsense foo;\n}' | python3 -c 'import sys;print(sys.stdin.buffer.read().hex())')
got=$(cli author "$BAD" 2>/dev/null | head -1)
case "$got" in
  *"at line 2"*) ok "a malformed document reports its position" ;;
  *) no author "bad document: '$got'" ;;
esac

finish
