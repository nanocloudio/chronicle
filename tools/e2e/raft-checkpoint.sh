#!/usr/bin/env bash
# The aggregation module behind a raft commit: it takes no event until its own
# checkpoint is committed by clustor's consensus, and runs once it is.
. "$(dirname "$0")/../lib.sh"
modules_ready || { no raft "fluxor modules build failed"; finish; exit; }

# One alice event of 100, in the window [0,100).
EV=0301000500616c696365020108000a00000000000000030108006400000000000000
build_graph examples/aggregation/raft_checkpoint.yaml || { no raft "build"; finish; exit; }

# Each run starts an empty log in a directory of its own.
run() { # <events hex> <secs>
  local dir
  dir=$(mktemp -d "$_root/$E2E_GEN/raft.XXXXXX")
  (cd "$dir" && printf '%s' "$1" | xxd -r -p \
    | timeout -k 2 "$2" "$FL_BIN" --image "$_root/$IMG" 2>"$_root/$E2E_GEN/raft.err" \
    | xxd -p | tr -d '\n')
}
count() { command grep -ac "$1" "$_root/$E2E_GEN/raft.err"; }

out=$(run "$EV$EV" 8)
proposed=$(count 'checkpoint proposed to raft')
if [ "$(count 'barrier crossed: activated')" = 1 ] && [ "$proposed" = 1 ]; then
  ok "one proposal commits, and activates the module"
else
  no activate "proposals $proposed, $(tail -2 "$_root/$E2E_GEN/raft.err")"
fi
# count 1 sum 100, then count 2 sum 200.
case $out in
  *6400000000000000*c800000000000000*) ok "the events held behind it are then answered" ;;
  *) no answers "got [$out]" ;;
esac

# Without the commit stream nothing is proven committed, so nothing runs.
build_graph examples/aggregation/raft_checkpoint.yaml \
  '/from: consensus.committed_entries/,+1d' || { no unwired "build"; finish; exit; }
out=$(run "$EV" 5)
if [ -z "$out" ] && [ "$(count 'checkpoint assigned a log index')" -ge 1 ]; then
  ok "an entry never seen committed activates nothing"
else
  no unwired "got [$out]"
fi

# Ongoing checkpoints: one proposed for every second event, with a commit stream
# that goes on being read.
build_graph examples/aggregation/raft_checkpoint.yaml \
  's|^      ir: |      checkpoint_every: 2\n      ir: |' || { no ongoing "build"; finish; exit; }
evs=
for _ in $(seq 40); do evs=$evs$EV; done
out=$(run "$evs" 10)
proposed=$(count 'checkpoint proposed to raft')
last=$(printf '%016x' 4000 | fold -w2 | tac | tr -d '\n')
if [ "$proposed" -ge 15 ] && [[ $out == *$last* ]]; then
  ok "$proposed checkpoints go to the log while 40 events are answered"
else
  no ongoing "proposals $proposed, got [${out: -120}]"
fi
finish
