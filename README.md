# dec25-dip-rebound-press

[![make.fun · u-anhtan7d123-pump-fun-6h-paper-sprint-dec-25-192eb899](https://make.fun/badge/u-anhtan7d123-pump-fun-6h-paper-sprint-dec-25-192eb899.svg)](https://make.fun/bounty/u-anhtan7d123-pump-fun-6h-paper-sprint-dec-25-192eb899?utm_source=github&utm_medium=readme&utm_campaign=u-anhtan7d123-pump-fun-6h-paper-sprint-dec-25-192eb899)

A deterministic pump.fun paper-trading bot for the make.fun replay harness
(`agent-fun/replay/v2`). It never snipes launches: it waits for a coin that
has already proven it can pull a crowd, buys only after a real dip below the
peak while fresh buy flow from many distinct buyers is returning, presses in
small clips while that flow persists, banks slices at staged multiples, and
recycles capital with a trailing stop, a hard stop, a flow-flip exit and a
time stop. At most five positions are held at once.

No clock, no randomness, no network, no files: the same event stream always
produces the same action log.

## Run

The harness speaks newline-delimited JSON on stdin/stdout:

```sh
node main.ts
```

Local grading with the competition kit:

```sh
node cli/makefun.mjs grade-local --kit . --bot <this repo> --driver process
```
