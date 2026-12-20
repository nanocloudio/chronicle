#!/usr/bin/env bash
# AN AGGREGATION FROM A `.plan` TO THE RUNNING GRAPH: the document states the
# window, the operators, a `where` filter and the trigger; `chronicle graph`
# compiles the aggregation into the IR container the `aggregation` module
# loads, and nothing is assembled by hand.
#
# examples/authoring/windowed_totals.plan is tools/e2e/aggregation.sh's
# customer totals ([0,100) tumbling, count and sum) with the sum filtered to
# orders under 500. The same five events must emit the same three panes, but
# alice's 999 in [100,200) is counted and not summed:
#   alice [0,100)   count=2 sum=300
#   bob   [0,100)   count=1 sum=50
#   alice [100,200) count=1 sum=0
. "$(dirname "$0")/../lib.sh"
modules_ready || { no plan-aggregation "fluxor modules build failed"; finish; exit; }

hex_of() { python3 -c 'import sys;print(open(sys.argv[1],"rb").read().hex())' "$1"; }
mkdir -p "$E2E_GEN"

# Lower a document with the CLI applet (its entry `totals`, or $3), then build the graph it emits. Each
# build replaces the image `run_text` runs, so the applet is rebuilt first.
lower() {
  local yaml=$E2E_GEN/plan-agg-$1-$E2E_RUN.yaml
  build_graph packaging/applet/chronicle/linux.yaml || { no plan-aggregation "cli build"; return 1; }
  printf '%s' "$2" > "$yaml.plan"
  run_text "" 10 -- graph "$(hex_of "$yaml.plan")" "${3:-totals}" linux --stdio > "$yaml" 2>/dev/null
  grep -q '^target:' "$yaml" || { no plan-aggregation "$1 did not lower: $(head -1 "$yaml")"; return 1; }
  build_graph "$yaml" || { no plan-aggregation "$1 graph build"; return 1; }
}

# The events and the unfiltered emissions are aggregation.sh's.
IN=0301000500616c696365020108000a000000000000000301080064000000000000000301000500616c69636502010800140000000000000003010800c8000000000000000301000300626f62020108001e000000000000000301080032000000000000000301000500616c69636502010800960000000000000003010800e7030000000000000301000300626f62020108000401000000000000030108000500000000000000
WANT=0501000500616c696365020108000200000000000000030108002c010000000000000401080000000000000000000501080064000000000000000501000300626f620201080001000000000000000301080032000000000000000401080000000000000000000501080064000000000000000501000500616c69636502010800010000000000000003010800000000000000000004010800640000000000000005010800c800000000000000

DOC=$(cat examples/authoring/windowed_totals.plan)
if lower filtered "$DOC"; then
  got=$(run_hex $IN 6)
  [ "$got" = "$WANT" ] && ok "a plan's aggregation runs, its where filter skipping the sum it fails" \
    || no plan-aggregation "filtered: got=$got"
fi

# Without the filter it is aggregation.sh's engine exactly: 999 is summed.
UNFILTERED=${WANT%03010800000000000000000004010800640000000000000005010800c800000000000000}03010800e70300000000000004010800640000000000000005010800c800000000000000
if lower unfiltered "${DOC/ where order.amount < 500/}"; then
  got=$(run_hex $IN 6)
  [ "$got" = "$UNFILTERED" ] && ok "without the filter the plan's aggregation matches the hand-built engine" \
    || no plan-aggregation "unfiltered: got=$got"
fi

# A count trigger fires early: every second event of a pane emits its
# running partial, and the close emission still follows. alice's [0,100)
# pane reaches two events and emits count=2 sum=300 before its close does.
if lower count "${DOC/    lanes 64;/    lanes 64;
    trigger count 2;}"; then
  got=$(run_hex $IN 6)
  first=0501000500616c696365020108000200000000000000030108002c01000000000000040108000000000000000000050108006400000000000000
  case "$got" in
    "$first$first"*) ok "a plan's count trigger emits the running partial before the close" ;;
    *) no plan-aggregation "count trigger: got=$got" ;;
  esac
fi

# A rolling window answers every event once, over the 60 s up to it, with the
# event's own id. The fourth payment, 59.999 s after the first, is refused; the
# fifth, at 60.001 s, has only the last three in its window and itself, so it is
# refused too; the sixth, a minute on, is alone and passes.
if lower rolling "$(cat examples/authoring/rolling_rule.plan)" screen; then
  events=$(python3 - <<'PY'
import struct
def s(n, v): b = v.encode(); return bytes([n, 0]) + struct.pack("<H", len(b)) + b
def i(n, v): return bytes([n, 1, 8, 0]) + struct.pack("<q", v)
for k, t in enumerate([0, 10, 20, 59999, 60001, 120002]):
    print((bytes([4]) + s(1, f"p{k}") + s(2, "alice") + i(3, 100) + i(4, t)).hex(), end="")
PY
)
  got=$(run_hex "$events" 6 | python3 -c '
import struct, sys
b, p = bytes.fromhex(sys.stdin.read().strip()), 0
while p < len(b):
    n, p, out = b[p], p + 1, []
    for _ in range(n):
        ty, ln = b[p + 1], struct.unpack("<H", b[p + 2:p + 4])[0]
        v = b[p + 4:p + 4 + ln]; p += 4 + ln
        out.append(v.decode() if ty == 0 else str(struct.unpack("<q", v)[0]))
    print(":".join(out), end=" ")')
  want="p0:1:approve p1:2:approve p2:3:approve p3:4:reject p4:4:reject p5:1:approve "
  [ "$got" = "$want" ] && ok "a plan's rolling window answers each event once, exactly and by its id" \
    || no plan-aggregation "rolling: got=$got"
fi

finish
