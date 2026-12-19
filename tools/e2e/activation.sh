#!/usr/bin/env bash
# PLAN ACTIVATION without a Linux toolchain — a device deciding whether a
# verified plan can actually RUN here:
#
#   chronicle activate <plan_hex> <key_hex> <caps> <artefacts> <plans> <bindings>
#
# Verification answers "is this genuine?"; activation answers "can I run it?".
# An authentic plan may still reference artefacts this node lacks, depend on an
# absent plan, need an unsupported capability, or require an unbound resource.
# Refusing HERE beats failing later, mid-traffic.
#
# The ORDER assertions are the interesting ones. Protobuf serializes these in
# ascending field number — artefacts(2..8), bindings(9), dependencies(10),
# capabilities(11) — which is NOT the sequence order. A node that reported
# failures in wire order would name a different first cause than the check
# sequence does, so the last two checks below pin the sequence, not just the
# refusal.
#
# The fixtures are pinned; a change to the Plan encoding needs them derived
# anew from the format, not copied from what the applet now prints.
#
# 2026-12-14: the header digest moved from field 7 to field 6, so the Plan's
# `3a2a` (field 7, 42 bytes) became `322a`. The digest is computed with that
# field cleared, so neither it nor the signature over it moved.
#
# 2026-12-19: the protos lost their unused fields (header `content_digest` went
# to field 4, `Provenance.provenance_class` was removed), so the digest and the
# signature moved. The old fixture was decoded by prost under the new protos,
# which drops the removed fields, re-encoded, its digest recomputed and signed
# with ed25519-dalek by a reproducible key: Ed25519 seed sha256("chronicle
# fixture signer"), the harness's FIX_KEY.
. "$(dirname "$0")/../lib.sh"
modules_ready || { no activation "fluxor modules build failed"; finish; exit; }

KEY=12da7d5ce67e81c3083709a707c5673198041a4fc9294b587e1a08426ff3dc6d
PLAN=0a490a190a08636f6d6d65726365120d6f72646572735f6d6f64756c651007222a0a0673686132353612204edabcdd786e507fa18a351819ad059bbbf8ccfdf768e4d8c409a4379f0bc7883a490a190a08636f6d6d65726365120d70726f636573735f6f7264657210061a2a0a06736861323536122002020202020202020202020202020202020202020202020202020202020202024a1d0a190a097265736f7572636573120c6f72646572735f73746f7265100152470a170a08636f6d6d65726365120b626173655f6d6f64756c6510071a2a0a06736861323536122003030303030303030303030303030303030303030303030303030303030303035a150a13706970656c696e652e656666656374732e76316a150a067265762d3432120b756e69666965642d302e31726d0a0765643235353139124091efeaea4ae8cd73bc84f35d16e0388c81e55739a3cf34a911b4c84a413b709aebb18b127d558e66d379cd07ad226f2d850176d6095a245498d31dbe86f135011a2012da7d5ce67e81c3083709a707c5673198041a4fc9294b587e1a08426ff3dc6d
PIPE=0202020202020202020202020202020202020202020202020202020202020202
DEP=0303030303030303030303030303030303030303030303030303030303030303
CAP=pipeline.effects.v1
BIND=resources.orders_store

build_graph packaging/applet/chronicle/linux.yaml || { no activation "cli build"; finish; exit; }

# Everything present -> activates, and reports what it resolved.
got=$(cli activate "$PLAN" "$KEY" "$CAP" "$PIPE" "$DEP" "$BIND" 2>/dev/null | head -1)
case "$got" in
  "ok: activate deps=1 artefacts=1 caps=1 bindings=1") ok "activation resolves deps, artefacts, capabilities and bindings" ;;
  *) no activation "full node did not activate: '$got'" ;;
esac

# Each check refuses on its own.
got=$(cli activate "$PLAN" "$KEY" "$CAP" "$PIPE" - "$BIND" 2>/dev/null | head -1)
case "$got" in
  *"missing dependency"*) ok "activation refuses a missing dependency" ;;
  *) no activation "missing dependency not caught: '$got'" ;;
esac

got=$(cli activate "$PLAN" "$KEY" "$CAP" - "$DEP" "$BIND" 2>/dev/null | head -1)
case "$got" in
  *"unresolved artefact"*) ok "activation refuses an unresolved artefact" ;;
  *) no activation "unresolved artefact not caught: '$got'" ;;
esac

got=$(cli activate "$PLAN" "$KEY" - "$PIPE" "$DEP" "$BIND" 2>/dev/null | head -1)
case "$got" in
  *"capability unsupported"*) ok "activation refuses an unsupported capability" ;;
  *) no activation "capability not caught: '$got'" ;;
esac

got=$(cli activate "$PLAN" "$KEY" "$CAP" "$PIPE" "$DEP" - 2>/dev/null | head -1)
case "$got" in
  *"missing binding"*) ok "activation refuses a missing binding" ;;
  *) no activation "binding not caught: '$got'" ;;
esac

# Authenticity is settled first: an untrusted key must report verification,
# never a downstream resolution failure, even with an empty node.
got=$(cli activate "$PLAN" "$PIPE" - - - - 2>/dev/null | head -1)
case "$got" in
  *"not verified"*) ok "activation settles authenticity before reading contents" ;;
  *) no activation "an unverified plan was inspected: '$got'" ;;
esac

# ORDER: dependencies (field 10) are checked before artefacts (field 2..8),
# so a node missing BOTH must report the dependency — wire order would not.
got=$(cli activate "$PLAN" "$KEY" "$CAP" - - "$BIND" 2>/dev/null | head -1)
case "$got" in
  *"missing dependency"*) ok "sequence order wins: dependency before artefact" ;;
  *) no activation "wire order leaked into the reported cause: '$got'" ;;
esac

# ORDER: capabilities (field 11) are checked before bindings (field 9).
got=$(cli activate "$PLAN" "$KEY" - "$PIPE" "$DEP" - 2>/dev/null | head -1)
case "$got" in
  *"capability unsupported"*) ok "sequence order wins: capability before binding" ;;
  *) no activation "wire order leaked into the reported cause: '$got'" ;;
esac

finish
