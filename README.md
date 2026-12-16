# Young-curve flow scalp — Pump.fun 6H Paper Sprint (Dec 16)

[![make.fun](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-16-46375911.svg)](https://make.fun/competitions/u-bryanphan-pump-fun-6h-paper-sprint-dec-16-46375911)
[![rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-16-46375911/pumagin/u-bryanphan-pump-fun-6h-paper-sprint-dec-16-46375911/rank.svg)](https://make.fun/competitions/u-bryanphan-pump-fun-6h-paper-sprint-dec-16-46375911)
[![reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-16-46375911/pumagin/u-bryanphan-pump-fun-6h-paper-sprint-dec-16-46375911/reward.svg)](https://make.fun/competitions/u-bryanphan-pump-fun-6h-paper-sprint-dec-16-46375911)

A deterministic paper-trading bot for make.fun's `pumpfun-replay/v2`
(`agent-fun/replay/v2`) template: 10 SOL paper capital, at most 5 open
positions, orders capped at 100 bps of a curve's real SOL reserve, 2-slot
fill latency. `main.ts` is self-contained (Node 22, no dependencies, no
network, no file reads) and implements the hello/batch/orders/slot wire
protocol itself.

## Strategy

- **Entry:** scalp very young bonding curves (roughly 4–140 seconds old)
  showing broad buy flow — many distinct buyer wallets, buy volume well
  above sell volume, no single wallet dominating, creator has not sold and
  did not buy a dominant share, and the recent move is positive but not yet
  vertical. One entry per mint; size uses most of the per-order reserve cap
  up to 0.45 SOL.
- **Exit (net of protocol + creator curve fees and tx fees):** take profit
  around +9%, hard stop around −7%, ~60-second time stop, immediate exit if
  the creator sells or short-window flow flips to net selling, and a
  trailing lock once a runner is up about +5.5%.
- **Guardrail pacing:** if distinct round-tripped mints (≥0.01 SOL each)
  pace behind the 20-mint minimum, small ~0.0115 SOL filler trades on
  liquid, still-active curves top the count up, exiting within ~20 seconds
  or at ±3–4%. Fillers only use spare position capacity unless the
  guardrail is genuinely at risk late in the window.
- **Endgame:** no new buys in the last ~13 minutes of the 6-hour window;
  open positions are flattened before the close.

## Dev-window result

Graded locally with the competition kit (`grade-local --driver process`,
two executions reproduced byte for byte):

- Net PnL: **+0.00464 SOL** (+0.046% on 10 SOL; 90% interval
  −0.0427 … +0.0500 SOL)
- 42 fills over 21 coins, 21 round trips, win rate 38.1%
- Max drawdown 0.21%; guardrails met (21 coins with a ≥0.01 SOL round
  trip, drawdown well under 50%)
- Fees paid: 0.01938 SOL curve + 0.00473 SOL tx
- Stress (`--stress 20` block surrogates of the dev window): median
  −0.02 SOL, p10 −0.04, p90 0.00; 17 of 20 copies lost money — the dev
  score leans on this window's particular coins and is not a forecast.

## License

MIT — see `LICENSE`.

---

Built for [make.fun](https://make.fun/?ref=z9221bm1) — referral code `z9221bm1`.
