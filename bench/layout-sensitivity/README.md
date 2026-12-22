# Layout sensitivity

A guest is one binary: the application, FluxOS, and the libraries they use,
placed by the linker. Changing any of them moves FluxOS's code and statics. Two
statics that land in one cache line, or a hot loop that lands across a
fetch-block boundary, can make a result depend on that placement rather than on
the change being measured.

`run.sh` makes the placement a variable. It links memcached and x264 at several
layouts, using the FluxOS linker-script offsets (`FLUXOS_LAYOUT_TEXT_PAD`,
`FLUXOS_LAYOUT_DATA_PAD`, `FLUXOS_LAYOUT_BSS_PAD`; see
[FluxOS](../../hyperflux/hyperflux-fluxos/AGENTS.md)). It then runs the
memcached + x264 colocation for each layout, rotating their order between
repetitions. The default layouts move data and BSS by every multiple of 8 bytes
within a 64-byte line and code by multiples of 16 bytes.

```bash
HF_TESTBED=chameleon X264_CONNECTIONS=8 X264_WORKERS=8 \
  bench/layout-sensitivity/run.sh --rates 40000,100000 --reps 3
```

`summarize.py` writes `summary.tsv` (one row per run) and prints, for each rate
and metric:

- the range of the per-layout medians;
- the share of the variance that lies between layouts, after removing each
  repetition's median, with a permutation p-value (layout labels shuffled
  within each repetition).

Judge a layout effect by the p-value, not by the range: with a few repetitions,
the medians of noisy runs always spread out somewhat. A layout effect that a
sweep suggests is worth confirming with two layouts and more repetitions. A
FluxOS change meant to remove such a dependency, such as padding hot shared
state to its own cache line, should remove the effect without moving the
median. Run it on an otherwise idle host,
under the same conditions as the measurement it qualifies.
