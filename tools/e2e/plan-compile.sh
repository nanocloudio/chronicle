#!/usr/bin/env bash
# PLAN COMPILE, as a build step: a graph gives a module its program by building
# it from a `.plan` through `@plan_compiler`, which Chronicle's own stack fills
# (packaging/stack/chronicle_compile.yaml, the chronicle_compile module).
#
#   * a graph whose programs are build steps builds, under FLUXOR_ASSET_CACHE
#     verify, so the step writes the same bytes on every run
#   * its image is the one the same graph builds with the programs `chronicle
#     graph` writes pasted in as hex, byte for byte
#   * a plan that does not compile fails the build, naming the plan, and
#     leaves no image
#   * a stage the pipeline does not have fails it, naming the stages it has
#
# The harness holds every program of every example plan to `graph`'s
# (tests/harness/tests/author.rs, `build_step`); this holds the step itself.
. "$(dirname "$0")/../lib.sh"
modules_ready || { no compile "fluxor modules build failed"; finish; exit; }

mkdir -p "$E2E_GEN"
PLAN=$PWD/examples/map_stage/selector.plan

# build_steps <yaml> <log>: build it with every step run again and held to the
# bytes the cache holds for it.
build_steps() {
  rm -f "target/linux/$(basename "$1" .yaml)/node.img"
  FLUXOR_ASSET_CACHE=refresh timeout 300 "$FLX" build "$1" </dev/null >"$2.refresh" 2>&1 &&
    FLUXOR_ASSET_CACHE=verify timeout 300 "$FLX" build "$1" </dev/null >"$2" 2>&1
}

yaml=$E2E_GEN/compiled-$E2E_RUN.yaml
sed "s|from: selector.plan|from: $PLAN|" examples/map_stage/linux.yaml >"$yaml"
if build_steps "$yaml" "$E2E_GEN/build.log" && [ -s "target/linux/compiled-$E2E_RUN/node.img" ]; then
  ok "a graph whose programs are build steps builds, the same bytes run after run"
else
  no compile "the graph did not build: $(grep -iE 'error|refus|differ' "$E2E_GEN/build.log" "$E2E_GEN/build.log.refresh" | head -3)"
fi

# The same graph with the programs `chronicle graph` writes pasted in: its
# image must be the built one, byte for byte.
if build_graph packaging/applet/chronicle/linux.yaml >/dev/null; then
  SRC=$(xxd -p "$PLAN" | tr -d '\n')
  want=$(cli graph "$SRC" select linux)
  hex_of() { printf '%s\n' "$want" | grep -oE "^      $1: \{hex: \"[0-9a-f]+\"\}" | grep -oE '[0-9a-f]{2,}'; }
  pasted=$E2E_GEN/pasted-$E2E_RUN.yaml
  python3 -I - examples/map_stage/linux.yaml "$pasted" "$(hex_of ir)" "$(hex_of stage_kinds)" "$(hex_of plan)" <<'PY'
import re, sys
src, out, ir, kinds, plan = sys.argv[1:6]
g = open(src).read()
for param, hexs in (("ir", ir), ("stage_kinds", kinds), ("plan", plan)):
    g = re.sub(r"      %s:\n        build:.*\n        from:.*\n        params:.*\n" % param,
               '      %s: {hex: "%s"}\n' % (param, hexs), g)
open(out, "w").write(g)
PY
  # Both images are named after their graph: build each under one name.
  cp "$E2E_GEN/compiled-$E2E_RUN.yaml" "$E2E_GEN/same-$E2E_RUN.yaml"
  timeout 300 "$FLX" build "$E2E_GEN/same-$E2E_RUN.yaml" </dev/null >/dev/null 2>&1
  built=$(sha256sum "target/linux/same-$E2E_RUN/node.img" 2>/dev/null | cut -d' ' -f1)
  rm -rf "target/linux/same-$E2E_RUN"
  cp "$pasted" "$E2E_GEN/same-$E2E_RUN.yaml"
  timeout 300 "$FLX" build "$E2E_GEN/same-$E2E_RUN.yaml" </dev/null >/dev/null 2>&1
  pasted_img=$(sha256sum "target/linux/same-$E2E_RUN/node.img" 2>/dev/null | cut -d' ' -f1)
  if [ -n "$built" ] && [ "$built" = "$pasted_img" ] && ! grep -q "build:" "$pasted"; then
    ok "the image is the one \`chronicle graph\`'s programs make, byte for byte"
  else
    no compile "built image ${built:-none} against pasted ${pasted_img:-none}"
  fi

  # The running instance names the Plan it runs: the digest `chronicle author`
  # prints for the same document, logged at load from its `plan` param.
  sealed=$(cli author "$SRC" | sed -n 's/^PLAN //p')
  logged=$(timeout -k 2 3 "$FL_BIN" --image "target/linux/compiled-$E2E_RUN/node.img" </dev/null 2>&1 >/dev/null \
    | grep -a -o '\[pipeline\] init plan sha256:[0-9a-f]*' | sed 's/.*sha256://')
  if [ -n "$sealed" ] && [ "$logged" = "$sealed" ]; then
    ok "the instance logs the Plan \`chronicle author\` seals for the same document"
  else
    no compile "logged plan '${logged:-none}' against sealed '${sealed:-none}'"
  fi
else
  no compile "cli graph build"
fi

# A plan that does not compile: the build fails, naming the plan and why.
bad=$E2E_GEN/broken.plan
sed 's/call v = verdict(m);/call v = verdikt(m);/' "$PLAN" >"$bad"
yaml=$E2E_GEN/broken-$E2E_RUN.yaml
sed "s|from: selector.plan|from: $PWD/$bad|" examples/map_stage/linux.yaml >"$yaml"
if timeout 300 "$FLX" build "$yaml" </dev/null >"$E2E_GEN/broken.log" 2>&1; then
  no compile "a plan that does not compile built"
elif grep -qF "$PWD/$bad: error: unknown artefact 'verdikt'" "$E2E_GEN/broken.log" &&
  [ ! -e "target/linux/broken-$E2E_RUN/node.img" ]; then
  ok "a plan that does not compile fails the build, naming the plan, and leaves no image"
else
  no compile "the refusal: $(grep -i error "$E2E_GEN/broken.log" | head -2)"
fi

# A stage the pipeline does not have.
yaml=$E2E_GEN/nostage-$E2E_RUN.yaml
sed -e "s|from: selector.plan|from: $PLAN|" -e 's/stage: m, param: stage_kinds/stage: k, param: stage_kinds/' \
  examples/map_stage/linux.yaml >"$yaml"
if timeout 300 "$FLX" build "$yaml" </dev/null >"$E2E_GEN/nostage.log" 2>&1; then
  no compile "a stage the pipeline does not have built"
elif grep -qF "error: pipeline 'select' has no stage named 'k'; its stages: m, v" "$E2E_GEN/nostage.log"; then
  ok "a stage the pipeline does not have fails the build, naming the stages it has"
else
  no compile "the refusal: $(grep -i error "$E2E_GEN/nostage.log" | head -2)"
fi
# A target that is not a target class: the stack refuses it before running.
yaml=$E2E_GEN/notarget-$E2E_RUN.yaml
sed -e "s|from: selector.plan|from: $PLAN|" -e 's/stage: m, param: ir/stage: m, param: ir, target: pico/' \
  examples/map_stage/linux.yaml >"$yaml"
if timeout 300 "$FLX" build "$yaml" </dev/null >"$E2E_GEN/notarget.log" 2>&1; then
  no compile "a target that is not a target class built"
elif grep -qF "param 'target' = \"pico\" is not one of its values: linux, bcm2712, rp2350, rp2040" "$E2E_GEN/notarget.log"; then
  ok "a target that is not a target class fails the build, naming it"
else
  no compile "the refusal: $(grep -i error "$E2E_GEN/notarget.log" | head -2)"
fi
rm -rf target/linux/compiled-"$E2E_RUN" target/linux/broken-"$E2E_RUN" target/linux/nostage-"$E2E_RUN" \
  target/linux/notarget-"$E2E_RUN" target/linux/same-"$E2E_RUN"
finish
