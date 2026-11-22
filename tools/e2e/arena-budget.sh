#!/usr/bin/env bash
# ARENA ADMISSION — a graph whose state does not fit its arena is refused, to
# the byte, before anything runs.
#
# `limit_register.md` says of the state arena: "Exhaustion is refused at module
# load, not at the allocation that overruns." The build holds the graph to the
# same carve rule the loader applies, so a graph over its packaging-time
# `capacity:` envelope is refused when its node image is built and never
# reaches the loader at all.
#
# The envelope is everything the kernel carves from the state arena: the
# natives it instantiates (`cli_in`, `cli_out`, 72 B each), which carve first,
# then the modules (`sensor_intake` 328, `decision` 24,776). The two graphs
# differ by ONE BYTE of envelope:
#   fits  — 25,248 B, exactly that sum. Must build, load and decide.
#   tight — 25,247 B. The build must refuse it, over by 1 B, and write nothing.
#
# A module's carve is its state size plus a 4-byte canary, 8-byte aligned. The
# last check holds the build's state-arena table for `fits` to the state figure
# `pack` recorded in each `.fmod` (whole 64-byte units, 24,768 and 320) plus
# the 8 bytes the carve adds, the natives to 72, and the envelope to the
# table's total — so none of 24,776 / 328 / 72 / 25,248 is taken on trust.
. "$(dirname "$0")/../lib.sh"
modules_ready || { no arena "fluxor modules build failed"; finish; exit; }

le64() {
  local v=$1 out="" i
  for i in 0 1 2 3 4 5 6 7; do out+=$(printf '%02x' $(((v >> (8 * i)) & 0xff))); done
  printf '%s' "$out"
}
sample() { printf '010000fd07000000%s%s' "$(le64 0)" "$(le64 "$1")"; }

run_one() {
  local g=$1
  build_graph "examples/arena_budget/$g.yaml" >/dev/null 2>&1 || return 1
  printf '%s' "$(sample 23500)" | xxd -r -p \
    | timeout -k 2 8 "$FL_BIN" --image "$IMG" 2>"$E2E_GEN/$g.err" \
    | xxd -p | tr -d '\n'
}

fits=$(run_one fits)
if [ "$fits" = "01010108006400000000000000" ]; then
  ok "arena admission: a graph sized to its exact need loads and decides"
else
  no arena "graph at its exact need produced '$fits', expected the decided outcome"
fi

# Build a graph's node image; prints the build's output (the state-arena
# table, or the refusal).
build_node() { # <graph>
  "$FLX" build --emit node --output "$E2E_GEN/$1.node" "examples/arena_budget/$1.yaml" 2>&1
}

tight_out=$(build_node tight)
tight_rc=$?
if [ "$tight_rc" -eq 0 ]; then
  no arena "one byte under the need still built"
elif ! want "$tight_out" "over by 1 B"; then
  no arena "the build refused the graph one byte under the need, but not by 1 B: $(printf '%s' "$tight_out" | grep -i 'error' | head -1)"
elif [ -e "$E2E_GEN/tight.node" ]; then
  no arena "the build refused the graph one byte under the need, but still wrote its image"
else
  ok "arena admission: one byte under the need is refused by the build, over by 1 B"
fi

# THE TABLE IS THE RECORDED FIGURES' OWN. The build charges each module
# `align8(state + 4)`; `pack` records the state rounded up to 64 bytes, which
# for these two modules is already 8-aligned with 4 spare, so the carve is the
# recorded figure + 8. The natives are charged the state their vtables take.
fits_out=$(build_node fits)
row() { printf '%s\n' "$fits_out" | sed -n '/^State arena/,/^  total/p' \
  | awk -v n="$1" '$1 == n { print $2; exit }'; }
recorded() { "$FLX" inspect "target/fluxor/aarch64/modules/$1.fmod" 2>/dev/null \
  | grep -oE 'state: [0-9]+' | grep -oE '[0-9]+'; }
dec_rec=$(recorded decision)
si_rec=$(recorded sensor_intake)
dec=$(row decision)
si=$(row sensor_intake)
ci_in=$(row cli_in)
ci_out=$(row cli_out)
total=$(row total)
fits_cap=$(grep -oE 'state_arena: [0-9]+' examples/arena_budget/fits.yaml | grep -oE '[0-9]+')
if [ -z "$dec" ] || [ -z "$si" ] || [ -z "$ci_in" ] || [ -z "$ci_out" ] || [ -z "$total" ] \
   || [ -z "$dec_rec" ] || [ -z "$si_rec" ]; then
  no arena "missing a figure: decision='$dec' sensor_intake='$si' cli_in='$ci_in' cli_out='$ci_out' total='$total' recorded decision='$dec_rec' sensor_intake='$si_rec'"
elif [ "$dec" -ne $((dec_rec + 8)) ]; then
  no arena "the build charges decision $dec B, not its recorded $dec_rec + 8"
elif [ "$si" -ne $((si_rec + 8)) ]; then
  no arena "the build charges sensor_intake $si B, not its recorded $si_rec + 8"
elif [ "$ci_in" -ne 72 ] || [ "$ci_out" -ne 72 ]; then
  no arena "the build charges the natives cli_in $ci_in B and cli_out $ci_out B, not 72 each"
elif [ "$fits_cap" -ne "$total" ]; then
  no arena "fits.yaml sizes the envelope at $fits_cap B, but the build charges $total"
else
  ok "arena admission: the build charges recorded state + 8 ($dec, $si) and natives 72 each, and fits = $total"
fi

finish
