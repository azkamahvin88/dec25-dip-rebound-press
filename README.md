# dec25-dip-rebound-press

[![make.fun · u-anhtan7d123-pump-fun-6h-paper-sprint-dec-25-192eb899](https://make.fun/badge/u-anhtan7d123-pump-fun-6h-paper-sprint-dec-25-192eb899.svg)](https://make.fun/bounty/u-anhtan7d123-pump-fun-6h-paper-sprint-dec-25-192eb899?utm_source=github&utm_medium=readme&utm_campaign=u-anhtan7d123-pump-fun-6h-paper-sprint-dec-25-192eb899)
[![rank](https://make.fun/badge/u-anhtan7d123-pump-fun-6h-paper-sprint-dec-25-192eb899/azkamahvin88/dec25-dip-rebound-press/rank.svg)](https://make.fun/bounty/u-anhtan7d123-pump-fun-6h-paper-sprint-dec-25-192eb899/leaderboard?utm_source=github&utm_medium=readme&utm_campaign=u-anhtan7d123-pump-fun-6h-paper-sprint-dec-25-192eb899)
[![reward](https://make.fun/badge/u-anhtan7d123-pump-fun-6h-paper-sprint-dec-25-192eb899/azkamahvin88/dec25-dip-rebound-press/reward.svg)](https://make.fun/bounty/u-anhtan7d123-pump-fun-6h-paper-sprint-dec-25-192eb899?utm_source=github&utm_medium=readme&utm_campaign=u-anhtan7d123-pump-fun-6h-paper-sprint-dec-25-192eb899)

A deterministic pump.fun paper-trading bot for the make.fun replay harness
(`agent-fun/replay/v2`). It never snipes launches: it waits for a coin that
has already proven it can pull a crowd and is still trading near its peak,
buys only while fresh buy flow from many distinct buyers is returning
without a vertical chase, presses in clips while that flow persists, banks
most of a position at the first real multiple, and recycles capital with a
trailing stop, a hard stop, a flow-flip exit and a time stop. At most five
positions are held at once.

Dev-window grade (local, process driver): net PnL +0.264 SOL, 226 fills
over 26 coins, 32 round trips, win rate 43.75%, max drawdown 14.59%,
guardrails met. That is a small positive on one frozen window, not a
promise about the final window.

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
