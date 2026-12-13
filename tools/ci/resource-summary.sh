#!/usr/bin/env bash
# Resource-summary generator + freshness gate.
# Compose-time admission needs a per-module resource summary: the record
# capacities, channel buffers, instrument count and declared hardware target of
# every shipping module, in one place, kept in lockstep with the manifests. This
# GENERATES docs/architecture/resource_summary.md from the manifests and, in CI
# (`--check`), fails if the committed doc is stale — so the summary a deployment
# reads is always the one the modules actually declare.
set -u
here="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$here" || exit 1
DOC="docs/architecture/resource_summary.md"
mode="${1:---check}"

gen() {
  cat <<'HDR'
# Module resource summary

Generated from the module manifests (`modules/app/*/manifest.toml`); do not edit
it by hand. Compose-time admission reads these per-module declarations to decide
whether a target can host a graph. The constants behind these capacities, and
each module's memory and step budget, are in
[`limit_register.md`](limit_register.md). Each module emits the 14 baseline
accounting instruments plus its own; the Instruments column counts both.

A capacity written `4096 (thumbv6m 512)` is declared per target: the first figure
is the default and each parenthesised pair overrides it for that target, resolved
when the module is packed. An engine whose record buffer is keyed on the state
arena declares the matching ceiling here, so the advertised contract and the
buffer behind it are one number on every target.

| Module | Target | Port | Dir | max_record (B) | buffer (B) | Instruments |
|---|---|---|---|---|---|---|
HDR
  for man in modules/app/*/manifest.toml; do
    m=$(basename "$(dirname "$man")")
    tgt=$(grep -oE 'hardware_targets *= *\[[^]]*\]' "$man" | grep -oE '"[a-z0-9_]+"' | tr -d '"' | paste -sd, -)
    # instrument count = entries in the metrics array
    nmet=$(awk '/metrics *= *\[/{g=1} g{n+=gsub(/"[^"]+"/,"&")} g&&/\]/{print n; exit}' "$man")
    # each port: name, direction, max_record, buffer_size.
    #
    # A capacity is either flat (`max_record = 4096`) or a per-target table
    # (`max_record = { default = 4096, rp2040 = 512 }`), which fluxor resolves at
    # pack time for the silicon being packed. `cap()` renders the table as its
    # default followed by the overrides, so a reader sees every target's real
    # ceiling; stripping non-digits would run the numbers together into one
    # meaningless integer.
    awk -v mod="$m" -v tgt="$tgt" -v nm="$nmet" '
      function cap(line,   body, n, parts, i, kv, k, v, def, extra) {
        if (line !~ /\{/) { gsub(/[^0-9]/, "", line); return line }
        body = line; sub(/^[^{]*\{/, "", body); sub(/\}.*$/, "", body)
        n = split(body, parts, ",")
        def = ""; extra = ""
        for (i = 1; i <= n; i++) {
          if (split(parts[i], kv, "=") != 2) continue
          k = kv[1]; v = kv[2]
          gsub(/[^a-z0-9_]/, "", k); gsub(/[^0-9]/, "", v)
          if (k == "default") def = v
          else extra = extra (extra == "" ? "" : ", ") k " " v
        }
        if (def == "") def = "—"
        return (extra == "") ? def : def " (" extra ")"
      }
      /\[\[ports\]\]/{inport=1; name=dir=mr=bs=""}
      inport&&/name *=/{gsub(/.*= *"|".*/,""); name=$0}
      inport&&/direction *=/{gsub(/.*= *"|".*/,""); dir=$0}
      inport&&/max_record *=/{mr=cap($0)}
      inport&&/buffer_size *=/{bs=cap($0)
        printf "| %s | %s | %s | %s | %s | %s | %s |\n", mod, tgt, name, dir, mr, bs, nm; inport=0}
    ' "$man"
  done
  echo ""
  echo "Steady-state modules also declare a per-step budget of one record plus"
  echo "pending-output drain, and report \`work_units\` (VM instructions, stages or"
  echo "emissions consumed)."
  echo ""
  cat <<'SHDR'
## Resident state, per target

Measured from the built modules, not declared: each `.fmod` carries the size of
its state, which `pack` reads from the SDK's `declare_module_state_bytes!`
static. Compose-time admission charges this figure against the target's state
arena, so a module that grows says so in the same change. Figures are bytes.

A dash means the module has not been built for that target; `n/a` means the
module does not declare it.

| Module | bcm2712 | rp2350 | rp2040 |
|---|---:|---:|---:|
SHDR
  for man in modules/app/*/manifest.toml; do
    m=$(basename "$(dirname "$man")")
    row="| $m |"
    for t in bcm2712 rp2350 rp2040; do
      if ! grep -qE "hardware_targets *= *\[[^]]*\"$t\"" "$man"; then
        row="$row n/a |"; continue
      fi
      case "$t" in bcm2712) shelf=aarch64 ;; rp2350) shelf=thumbv8m ;; rp2040) shelf=thumbv6m ;; esac
      f="target/fluxor/$shelf/modules/$m.fmod"
      if [ -f "$f" ]; then
        v=$(fluxor inspect "$f" 2>/dev/null | grep -oE 'state: [0-9]+' | grep -oE '[0-9]+' | sed -E ':a;s/^([0-9]+)([0-9]{3})/\1,\2/;ta')
        row="$row ${v:-0} |"
      else
        row="$row — |"
      fi
    done
    echo "$row"
  done
  echo ""
  echo "State arena for reference: rp2040 64 KiB, rp2350 240 KiB, bcm2712 960 MiB."
  echo "A deployment may declare a lower capacity for itself, in which case the"
  echo "lower of the two binds at load."
}

if [ "$mode" = "--check" ]; then
  tmp=$(mktemp)
  gen > "$tmp"
  if ! diff -q "$tmp" "$DOC" >/dev/null 2>&1; then
    echo "  FAIL  resource-summary: $DOC is stale — run tools/ci/resource-summary.sh"
    diff "$DOC" "$tmp" 2>/dev/null | head -20
    rm -f "$tmp"; exit 1
  fi
  rm -f "$tmp"
  echo "  PASS  resource-summary: $DOC matches the manifests"
else
  mkdir -p "$(dirname "$DOC")"
  gen > "$DOC"
  echo "  wrote $DOC"
fi
