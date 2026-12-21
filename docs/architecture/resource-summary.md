# Module resource summary

Generated from the module manifests (`modules/app/*/manifest.toml`); do not edit
it by hand. Compose-time admission reads these per-module declarations to decide
whether a target can host a graph. The constants behind these capacities are
in [`limit-register.md`](limit-register.md). Each engine emits the 14 baseline
accounting instruments plus its own, and the Instruments column counts both;
`chronicle_cli` and `sensor_intake` declare themselves exempt from observability
and leave it blank.

A capacity written `4096 (thumbv6m 512)` is declared per target: the first figure
is the default and each parenthesised pair overrides it for that target, resolved
when the module is packed. An engine whose record buffer is keyed on the state
arena declares the matching ceiling here, so the advertised contract and the
buffer behind it are one number on every target.

| Module | Target | Port | Dir | max_record (B) | buffer (B) | Instruments |
|---|---|---|---|---|---|---|
| aggregation | bcm2712,rp2350,rp2040,linux | record_in | input | 4096 (thumbv8m 1024, thumbv6m 512) | 4096 (thumbv8m 1024, thumbv6m 512) | 27 |
| aggregation | bcm2712,rp2350,rp2040,linux | result_out | output | 4096 (thumbv8m 1024, thumbv6m 512) | 4098 (thumbv8m 1026, thumbv6m 514) | 27 |
| aggregation | bcm2712,rp2350,rp2040,linux | barrier_in | input |  | 4096 | 27 |
| aggregation | bcm2712,rp2350,rp2040,linux | checkpoint_out | output | 61440 (thumbv8m 40960, thumbv6m 4096) | 61442 (thumbv8m 40962, thumbv6m 4098) | 27 |
| aggregation | bcm2712,rp2350,rp2040,linux | proposal_out | output | 2051 | 2053 | 27 |
| aggregation | bcm2712,rp2350,rp2040,linux | assigned_in | input | 64 | 256 | 27 |
| aggregation | bcm2712,rp2350,rp2040,linux | leader_in | input | 64 | 256 | 27 |
| chronicle_cli | bcm2712,linux | args | input |  | 131328 |  |
| chronicle_cli | bcm2712,linux | stdout | output | 36864 | 40960 |  |
| chronicle_cli | bcm2712,linux | exit | output | 4 | 16 |  |
| chronicle_compile | process | output | output | 4096 | 4098 |  |
| chronicle_compile | process | diagnostics | output | 4096 | 4098 |  |
| decision | bcm2712,rp2040,rp2350,linux | record_in | input | 4096 (thumbv6m 512) | 4096 (thumbv6m 512) | 22 |
| decision | bcm2712,rp2040,rp2350,linux | result_out | output | 4096 (thumbv6m 512) | 4098 (thumbv6m 514) | 22 |
| expression | bcm2712,rp2040,rp2350,linux | record_in | input | 4096 (thumbv6m 512) | 4096 (thumbv6m 512) | 17 |
| expression | bcm2712,rp2040,rp2350,linux | result_out | output | 4096 (thumbv6m 512) | 4098 (thumbv6m 514) | 17 |
| pipeline | bcm2712,rp2350,rp2040,linux | record_in | input | 4096 (thumbv6m 512) | 4096 (thumbv6m 512) | 32 |
| pipeline | bcm2712,rp2350,rp2040,linux | result_out | output | 4096 (thumbv6m 512) | 4098 (thumbv6m 514) | 32 |
| pipeline | bcm2712,rp2350,rp2040,linux | request_out | output | 8192 (thumbv6m 1024) | 16384 (thumbv6m 2048) | 32 |
| pipeline | bcm2712,rp2350,rp2040,linux | response_in | input | 8192 (thumbv6m 1024) | 16384 (thumbv6m 2048) | 32 |
| pipeline | bcm2712,rp2350,rp2040,linux | request_in | input | 8192 (thumbv6m 1024) | 16384 (thumbv6m 2048) | 32 |
| pipeline | bcm2712,rp2350,rp2040,linux | response_out | output | 8192 (thumbv6m 1024) | 16384 (thumbv6m 2048) | 32 |
| pipeline | bcm2712,rp2350,rp2040,linux | control | ctrl_input | 4096 | 4096 | 32 |
| sensor_intake | bcm2712,rp2350,rp2040,linux | sample | input | 24 | 240 |  |
| sensor_intake | bcm2712,rp2350,rp2040,linux | record_out | output | 96 | 960 |  |

The engines report `work_units` (VM instructions, stages or emissions
consumed).

## Resident state, per target

Measured from the built modules, not declared: each `.fmod` carries the size of
its state, which `pack` reads from the SDK's `declare_module_state_bytes!`
static. Compose-time admission charges this figure against the target's state
arena, so a module that grows says so in the same change. Figures are bytes.

A dash means the module has not been built for that target; `n/a` means the
module does not declare that target.

| Module | bcm2712 | rp2350 | rp2040 |
|---|---:|---:|---:|
| aggregation | 899,648 | 116,928 | 13,632 |
| chronicle_cli | 484,160 | n/a | n/a |
| chronicle_compile | n/a | n/a | n/a |
| decision | 24,832 | 24,832 | 7,424 |
| expression | 9,408 | 9,408 | 2,240 |
| pipeline | 279,936 | 145,664 | 29,760 |
| sensor_intake | 320 | 256 | 256 |

## Related documentation

- [limit-register.md](limit-register.md): the constants behind these capacities, and what happens at each
- [engines.md](engines.md): what each engine module does
