#!/usr/bin/env bash
# A GUARD AND A FAILURE ROUTE, from a `.plan` to the running graph.
#
# examples/authoring/guarded_route.plan gives `price` a `requires` guard and
# its call an `else` route. `chronicle graph` lowers the guard to a guard stage
# before `price`, both routed to `review`, all in one pipeline instance. An
# order the guard refuses must reach `review` as it arrived — not fail the
# record, and not be priced.
. "$(dirname "$0")/../lib.sh"
modules_ready || { no guarded-route "fluxor modules build failed"; finish; exit; }

build_graph packaging/applet/chronicle/linux.yaml || { no guarded-route "cli build"; finish; exit; }
hex_of() { python3 -c 'import sys;print(open(sys.argv[1],"rb").read().hex())' "$1"; }
DOC=$(hex_of examples/authoring/guarded_route.plan)
yaml=$E2E_GEN/guarded-route-$E2E_RUN.yaml
mkdir -p "$E2E_GEN"
run_text "" 10 -- graph "$DOC" process linux --stdio > "$yaml" 2>/dev/null
grep -q '^target:' "$yaml" || { no guarded-route "the plan did not lower: $(head -1 "$yaml")"; finish; exit; }
grep -q 'stage_kinds: {hex: "030000"}' "$yaml" \
  && ok "the guard lowers to a guard stage before the call, in one instance" \
  || no guarded-route "stage kinds: $(grep stage_kinds "$yaml")"
build_graph "$yaml" || { no guarded-route "graph build"; finish; exit; }

# {1: "a", 2: amount, 3: tier} as a record frame.
i64() { python3 -c 'import sys,struct;print(struct.pack("<q",int(sys.argv[1])).hex())' "$1"; }
rec() { echo "03010001006102010800$(i64 "$1")03010800$(i64 "$2")"; }

# amount, the tier the record must leave with, what the case proves.
check() {
  local got want
  got=$(run_hex "$(rec "$1" 0)" 6)
  want=$(rec "$1" "$2")
  [ "$got" = "$want" ] && ok "$3" || no guarded-route "$3: got '$got', want '$want'"
}
check 50 11 "amount 50 holds the guard: priced (tier 1), then reviewed (+10)"
check 0 10 "amount 0 fails the guard: routed to review as it arrived (tier 0 + 10)"
check 20000 10 "amount 20000 fails the guard: routed to review, never priced"

finish
