#!/usr/bin/env bash
# PLAN VERIFICATION without a Linux toolchain — a device deciding whether to
# ACCEPT a plan, not merely author one:
#
#   chronicle verify <plan_hex> <trusted_pubkey_hex>...
#
# Two checks, both on device: the digest is RECOMPUTED from the plan's own
# bytes and compared to the one it carries, then an ed25519 signature over that
# digest must verify under a trusted key. The crypto is the fluxor SDK's — the
# repo set's single crypto owner — composed here, not reimplemented.
#
# The assertions that matter are the REJECTIONS. Accepting a good plan proves
# little; refusing a tampered body and an untrusted signer is the whole point,
# so each is checked to fail for its own distinct reason.
#
# The fixtures are pinned: a signed Plan and its key. They depend on the
# encoder and the signing key, so a change to either needs them derived anew
# from the format, not copied from what the applet now prints.
#
# 2026-12-14: the header digest moved from field 7 to field 6, so each Plan's
# `3a2a` (field 7, 42 bytes) became `322a`. The digest is computed with that
# field cleared, so neither it nor the signatures over it moved.
#
# 2026-12-19: the protos lost their unused fields (header `content_digest`
# went to field 4, `Provenance.provenance_class` and
# `CapabilityRequirement.optional` were removed), so the digest and every
# signature moved. These are the harness's FIX_KEY, FIX_GOOD, FIX_UNTRUSTED and
# FIX_TAMPERED, derived by prost and ed25519-dalek (fixtures.rs says how); the
# signer key is now reproducible, Ed25519 seed sha256("chronicle fixture
# signer"). TAMPERED adds a required capability, "sneaky".
. "$(dirname "$0")/../lib.sh"
modules_ready || { no verify "fluxor modules build failed"; finish; exit; }

KEY=12da7d5ce67e81c3083709a707c5673198041a4fc9294b587e1a08426ff3dc6d
GOOD=0a490a190a08636f6d6d65726365120d6f72646572735f6d6f64756c651007222a0a067368613235361220f31eef97b45132af0335d7fe6311169c8581ce22e9d3a2e35e6b40dd97d234606a150a067265762d3432120b756e69666965642d302e31726d0a07656432353531391240e261ad5ea873e55de0a6a71dcf65d56096d787657397ed607cf8d424f7aa70c7e4afa1e1c1c8abb8724938e936dcacec66995a1473c681f175b84ea85dac7a021a2012da7d5ce67e81c3083709a707c5673198041a4fc9294b587e1a08426ff3dc6d
UNTRUSTED=0a490a190a08636f6d6d65726365120d6f72646572735f6d6f64756c651007222a0a067368613235361220f31eef97b45132af0335d7fe6311169c8581ce22e9d3a2e35e6b40dd97d234606a150a067265762d3432120b756e69666965642d302e31726d0a076564323535313912400621d3fe805b92fbc1a8d9bd9506132112448d38d9c8b851a579fa3e0f4714c415fac35bac668b295dbf0948a296b983bcf142785be035c1fc85bc0ffa8a9f031a2035795d852f7da8e7fa11015c4f7602bf63943c0f84bf03fcbd7f6c2875ae519d
TAMPERED=0a490a190a08636f6d6d65726365120d6f72646572735f6d6f64756c651007222a0a067368613235361220f31eef97b45132af0335d7fe6311169c8581ce22e9d3a2e35e6b40dd97d234605a080a06736e65616b796a150a067265762d3432120b756e69666965642d302e31726d0a07656432353531391240e261ad5ea873e55de0a6a71dcf65d56096d787657397ed607cf8d424f7aa70c7e4afa1e1c1c8abb8724938e936dcacec66995a1473c681f175b84ea85dac7a021a2012da7d5ce67e81c3083709a707c5673198041a4fc9294b587e1a08426ff3dc6d

build_graph packaging/applet/chronicle/linux.yaml || { no verify "cli build"; finish; exit; }

got=$(cli verify "$GOOD" "$KEY" 2>/dev/null | head -1)
case "$got" in
  ok:*) ok "verify accepts a plan signed by a trusted key" ;;
  *) no verify "good plan rejected: '$got'" ;;
esac

# Tampered body: caught by RECOMPUTATION, not by the signature — the signature
# here is still the genuine one over the original digest.
got=$(cli verify "$TAMPERED" "$KEY" 2>/dev/null | head -1)
case "$got" in
  *"digest mismatch"*) ok "verify rejects a tampered body as a digest mismatch" ;;
  *) no verify "tampered plan not caught by digest: '$got'" ;;
esac

# Valid signature, unknown signer.
got=$(cli verify "$UNTRUSTED" "$KEY" 2>/dev/null | head -1)
case "$got" in
  *"trusted signer"*) ok "verify rejects a valid signature from an untrusted signer" ;;
  *) no verify "untrusted signer not caught: '$got'" ;;
esac

# Trusting nobody accepts nothing.
if cli verify "$GOOD" 2>/dev/null | head -1 | grep -q '^error'; then
  ok "verify with no trusted keys accepts nothing"
else
  no verify "an empty trust set accepted a plan"
fi

# Junk is a clean structured error, not a crash.
got=$(cli verify ffffffffff "$KEY" 2>/dev/null | head -1)
case "$got" in
  error:*) ok "verify fails closed on malformed input" ;;
  *) no verify "junk did not produce a structured error: '$got'" ;;
esac

finish
