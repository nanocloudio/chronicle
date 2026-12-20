#!/usr/bin/env bash
# AUTHORING TO RUNNABLE GRAPH, ENTIRELY ON DEVICE — a `.plan` document in, the
# graph YAML a fluxor runtime boots out:
#
#   chronicle graph <plan_hex> <pipeline> [target] [bindings]
#
# `tools/e2e/author.sh` proves a device can SEAL a document's artefacts; this
# proves it can DEPLOY one — resolve the named pipeline, compile each stage
# against the document's own schema (`registry_core`), pack the results into the
# params a module loads (`pack_core`), and lower the whole thing to graph YAML
# (`graph_lower_core`), each effect bound to the provider its binding names.
#
# Nothing here shells out to cargo. The entire chain runs inside a `.fmod`.
. "$(dirname "$0")/../lib.sh"
modules_ready || { no graph "fluxor modules build failed"; finish; exit; }

build_graph packaging/applet/chronicle/linux.yaml || { no graph "cli build"; finish; exit; }
cli() { run_text "" 10 -- "$@"; }
hex_of() { python3 -c 'import sys;print(open(sys.argv[1],"rb").read().hex())' "$1"; }

DOC=$(hex_of examples/authoring/compute_only.plan)

# The whole point: source to a bootable graph, no host in the loop.
got=$(cli graph "$DOC" process linux 2>/dev/null)
case "$got" in
  target:*) ok "device lowers a document's pipeline to graph YAML" ;;
  *) no graph "expected a graph document, got: '$(printf '%s' "$got" | head -1)'" ;;
esac

# A compute run must COLLAPSE into one pipeline instance — the policy that keeps
# pure compute off the wire. Two nodes here would mean serializing between
# stages that never needed to leave the module.
n_nodes=$(printf '%s\n' "$got" | grep -c '^  - name: ')
[ "$n_nodes" = "1" ] && ok "consecutive compute stages collapse into one node" \
  || no graph "expected 1 module node, got $n_nodes"

# The stages must actually be IN there as a packed container, not a placeholder.
printf '%s\n' "$got" | grep -q 'ir: {hex: "[0-9a-f][0-9a-f]*"}' \
  && ok "the node carries the compiled stage IR container" \
  || no graph "no stage_ir param in the emitted graph"

# Deterministic: a graph is content-addressed like the bytecode it carries, so
# the same document must lower to the same bytes.
again=$(cli graph "$DOC" process linux 2>/dev/null)
[ "$again" = "$got" ] && ok "lowering the same document twice is deterministic" \
  || no graph "second lowering differed"

# The shape is chosen apart from the target: without --stdio the chain's ends
# are left open for a surrounding graph, even on linux.
printf '%s\n' "$got" | grep -q 'cli_in' \
  && no graph "a graph without --stdio should not bracket with cli" \
  || ok "a graph without --stdio leaves the chain ends open"

# ...and --stdio wires them to the platform's standard input and output.
host=$(cli graph "$DOC" process linux --stdio 2>/dev/null)
printf '%s\n' "$host" | grep -q 'cli_in.stdin_out' \
  && ok "--stdio brackets the chain with cli" \
  || no graph "--stdio did not emit cli edges"

# Fail-closed, not fail-plausible: a document declares WHAT it needs
# (`resource orders_store required`) and never what serves it, so a binding
# cannot be invented. Emitting a graph that points at nothing would be worse
# than refusing.
eff=$(hex_of examples/authoring/process_order.plan)
out=$(cli graph "$eff" process linux 2>/dev/null)
case "$out" in
  *"has no binding"*)
    ok "an unbound resource is refused rather than guessed" ;;
  *) no graph "expected an unbound-resource refusal, got: '$(printf '%s' "$out" | head -1)'" ;;
esac

# ...and the other half: SUPPLY the binding and the same document lowers. This
# is the deployment's answer to the document's question, and the whole reason
# `resource` is a declaration rather than an endpoint literal. The module and
# param names are the PROVIDER's and the method the exchange contract's, so
# binding a different destination is this string changing, not chronicle
# changing.
BIND='orders_store,pg,pg_client,0.1.0,CALL,authority=127.0.0.1:5432;user=app;database=orders'
out=$(cli graph "$eff" process bcm2712 "$BIND" 2>/dev/null)
case "$out" in
  *"type: pg_client"*)
    if printf '%s' "$out" | grep -q 'authority: "127.0.0.1:5432"' &&
       printf '%s' "$out" | grep -q 'to: pg.request_in' &&
       printf '%s' "$out" | grep -q 'op: 1$' &&
       printf '%s' "$out" | grep -q 'method: 0$' &&
       printf '%s' "$out" | grep -q 'encode: {hex: "010002010000006168"}' &&
       printf '%s' "$out" | grep -q 'response_decode: {hex: "78400100000041"}'; then
      ok "a bound resource lowers to its provider, its exchange, its raw bodies and its params"
    else
      no graph "bound effect lowered without the provider's params/exchange: $(printf '%s' "$out" | head -3)"
    fi ;;
  *) no graph "expected a lowered pg_client node, got: '$(printf '%s' "$out" | head -2)'" ;;
esac

# A numeric param is emitted UNQUOTED: a provider's u32 decoder rejects
# `"250"`, and which params are numeric is the provider's fact.
BIND_NUM='orders_store,pg,pg_client,0.1.0,,keepalive_s=#250;database=orders'
out=$(cli graph "$eff" process bcm2712 "$BIND_NUM" 2>/dev/null)
case "$out" in
  *"keepalive_s: 250"*) ok "a numeric param is emitted unquoted" ;;
  *) no graph "expected an unquoted keepalive_s, got: '$(printf '%s' "$out" | grep keepalive_s | head -1)'" ;;
esac

# A decision splits the compute run, so the graph gets a SECOND pipeline instance
# whose name does not imply its module type: without `type: pipeline` fluxor
# would look for a module named `pipeline2` and refuse the graph.
SPLIT=$(hex_of examples/authoring/split_pipeline.plan)
split_yaml=$E2E_GEN/split-$E2E_RUN.yaml
cli graph "$SPLIT" process linux --stdio > "$split_yaml" 2>/dev/null

grep -q '^  - name: pipeline2$' "$split_yaml" \
  && ok "a decision splits the compute run into two pipeline instances" \
  || no graph "expected a pipeline2 node in the split graph"

grep -A1 '^  - name: pipeline2$' "$split_yaml" | grep -q '^    type: pipeline$' \
  && ok "a repeated node names its module type explicitly" \
  || no graph "pipeline2 has no 'type: pipeline' — fluxor cannot resolve it"

# The real assertion: the generated graph LOADS. A graph that renders but does
# not boot is the failure this whole path exists to prevent, and only actually
# running it can tell the difference.
out=$(timeout -k 2 20 "$FLX" run "$split_yaml" </dev/null 2>&1)
rc=$?
if printf '%s' "$out" | grep -q 'not found'; then
  no graph "fluxor refused the authored graph: $(printf '%s' "$out" | head -1)"
elif [ $rc -eq 124 ] || [ $rc -eq 137 ]; then
  ok "the authored graph loads and runs in fluxor"
else
  no graph "unexpected exit $rc: $(printf '%s' "$out" | head -1)"
fi

# THE EMBEDDED GRAPH MUST ACTUALLY BUILD. An embedded compute-only graph has an
# empty platform AND empty wiring, and both were being emitted as bare keys —
# `platform:` parses as null ("must be a mapping") and `wiring` is required
# outright. The graph rendered perfectly and fluxor refused every one of them.
# Rendering is not the test; building is.
emb_yaml=$E2E_GEN/embedded-$E2E_RUN.yaml
emb_bin=$E2E_GEN/embedded-$E2E_RUN.bin
cli graph "$DOC" process bcm2712 > "$emb_yaml" 2>/dev/null
if "$FLX" build --emit node --output "$emb_bin" --epoch 3 --target bcm2712 "$emb_yaml" >/dev/null 2>&1; then
  ok "a device-authored embedded graph builds an OTA slot image"
else
  no graph "fluxor refused the authored embedded graph: $("$FLX" build --emit node --output "$emb_bin" --epoch 3 --target bcm2712 "$emb_yaml" 2>&1 | head -1)"
fi

# Empty sections must be explicit empty collections, never bare keys.
grep -q '^platform: {}$' "$emb_yaml" \
  && ok "an empty platform is an explicit empty mapping" \
  || no graph "empty platform is not 'platform: {}'"
grep -q '^wiring: \[\]$' "$emb_yaml" \
  && ok "an empty wiring is an explicit empty list" \
  || no graph "empty wiring is not 'wiring: []'"

# A pipeline the document does not declare is a structured error.
out=$(cli graph "$DOC" nosuch linux 2>/dev/null)
case "$out" in
  *"no pipeline named 'nosuch'"*) ok "an unknown pipeline is a structured error" ;;
  *) no graph "expected an unknown-pipeline error, got: '$(printf '%s' "$out" | head -1)'" ;;
esac

finish
