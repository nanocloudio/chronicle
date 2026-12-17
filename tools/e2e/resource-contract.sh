#!/usr/bin/env bash
# A RESOURCE CONTRACT AND A PLAN DEPENDENCY, through the real CLI.
#
# examples/authoring/contract_store.plan gives `orders_store` a contract and
# imports another plan by digest. `chronicle author` must seal the contract as
# an artefact of its own; `chronicle graph` must take an effect's method from
# the contract when the binding leaves it empty, and refuse a binding that
# asks another.
. "$(dirname "$0")/../lib.sh"
modules_ready || { no resource-contract "fluxor modules build failed"; finish; exit; }

build_graph packaging/applet/chronicle/linux.yaml || { no resource-contract "cli build"; finish; exit; }
cli() { run_text "" 10 -- "$@"; }
hex_of() { python3 -c 'import sys;print(open(sys.argv[1],"rb").read().hex())' "$1"; }
DOC=$(hex_of examples/authoring/contract_store.plan)

out=$(cli author "$DOC" 2>/dev/null)
printf '%s\n' "$out" | grep -Eq '^orders_store [0-9a-f]{64}$' \
  && ok "the contract is sealed as an artefact of its own" \
  || no resource-contract "author printed no orders_store digest: $(printf '%s' "$out" | head -3)"
printf '%s\n' "$out" | grep -Eq '^PLAN [0-9a-f]{64}$' \
  && ok "the plan carrying the contract and the import seals" \
  || no resource-contract "author printed no PLAN digest: $(printf '%s' "$out" | tail -1)"

# PUT is the HTTP binding's method 4; the empty method field is the contract's.
out=$(cli graph "$DOC" process bcm2712 'orders_store,api,http,0.1.0,,mode=#1;authority=127.0.0.1:8080' 2>/dev/null)
printf '%s' "$out" | grep -q 'type: http' && printf '%s' "$out" | grep -q 'method: 4' \
  && ok "an empty binding method takes the contract operation's" \
  || no resource-contract "expected method 4 from the contract: $(printf '%s' "$out" | grep -m1 -E 'method|error')"

out=$(cli graph "$DOC" process bcm2712 'orders_store,api,http,0.1.0,POST,mode=#1;authority=127.0.0.1:8080' 2>/dev/null)
case "$out" in
  *"asks a different method from its contract's operation 'put'"*)
    ok "a binding asking another method than the contract is refused" ;;
  *) no resource-contract "expected a method refusal, got: '$(printf '%s' "$out" | head -1)'" ;;
esac

finish
