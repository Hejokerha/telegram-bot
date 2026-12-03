# TRADING TIME — Single Pair Intelligence v1

Independent research, adaptive strategy selection and Telegram **paper signals**
for **USD/BRL (OTC), M1 only**, minimum observed payout **85%**.
No financial execution API, copy dispatch, martingale, or execution enable switch
exists in this module. A future financial execution feature requires a separate
implementation and activation.

## Location and integration

- Backend/bot: existing `main.py`, base commit `080bf5d`.
- Package: `single_pair_intelligence/`, standard library only (Python 3.10+).
- Quote hook runs only after a real `quotes/stream` tick is accepted.
- OHLC hooks capture completed `history/load` and owner-extension M1 responses.
- Worker `single_pair_intelligence` runs every two seconds independently on the
  web application's event loop, using a sender-only Telegram client. It never
  calls `getUpdates` or starts a second polling Application, and does not wait
  for the legacy polling bot's initialization or conflict recovery.
- SQLite working archive, configuration, forecasts, signals and outbox are SPI-owned.
  Durable Firebase state is isolated under `single_pair_intelligence_v1`.
- No Octopus/Firebase strategy state, copy bus, existing channel, or extension
  execution code is modified. New market-data history requests reuse the existing
  subscription queue and its existing throttle; SPI never reads the shared socket.
- Admins see status through `/spi` and authenticated backend endpoints.

The active unpacked Chrome extension found in Chrome's configuration is
`Downloads/TRADING_TIME_COPY_v1_15_2_VIP_LEADER_SYNC_UNPACKED`, manifest version
`1.0.47`, description `v1.15.6`. Its existing display-symbol map agrees with the
backend: **USD/BRL (OTC) = BRLUSD_otc**. This is a platform alias, not a request
to invert prices or reverse trade direction. Extension files remain unchanged.

## Data identity and quality

The feed must identify `BRLUSD_otc` by the live instrument name `USD/BRL (OTC)`.
A reverse display name, unknown symbol, missing metadata, stale quotes or payout
below 85% blocks new forecasts/signals. Quotes must be at most 3 seconds old;
instrument metadata at most 120 seconds old. Capture continues during low payouts.

Historical M1 support is present in the current backend (`history/load` with
`period=60` and a one-hour offset), along with the owner-extension OHLC ingestion
endpoint. Only already-completed official OHLC snapshots enter the SPI archive.
The existing shared live cache is small (~200–240 bars); SPI retains validated
closed candles independently and uses at most the latest 60,000 for its lab.

Live candles are rebuilt from SPI's own accepted quote-tick buffer: first quote
within two seconds of the minute, last quote in its final three seconds, at least
12 observations and no internal gap over five seconds. Partial reconnect minutes
and checkpoints from other strategies do not become trusted full OHLC bars.
Gaps are reported; they are never filled by invented candles. Validated bars are
frozen rather than silently rewritten after a model has consumed them.

**Current verification boundary:** the source paths and alias were verified and
the parsers/quality guards were exercised offline. No local running bot or local
Quotex session environment was present during implementation. Actual current
USD/BRL availability, received history depth, payout and streaming continuity
must be observed through `/spi status` after deployment on the existing server.
No claim of a deep downloaded history or successful live deployment is made.

## Strategies, adaptation and statistical gates

Four fixed, versioned strategy families: trend pullback, range rejection,
20-bar breakout, and moderate trend momentum. A causal 40-bar feature window
classifies trend up/down, range or unusually volatile conditions. Parameters are
fixed in code; there is no unrestricted parameter search or silent auto-tuning.

Every backtest uses a 60/40 chronological development/holdout split, at least
300 non-tie development signals spanning at least seven days and 200 holdout signals
spanning at least seven days **for the same strategy/regime cohort**. Both Wilson lower bounds
must exceed `1/1.85 + .02` (~56.05%). The family error budget is 1%, conservatively
spent over strategy/regime comparisons, repeated hourly labs, and sequential
forward looks. Positive serial correlations at lags 1–10 reduce the effective
sample size; the development/holdout/forward phases additionally require effective
counts of 200/150/80 respectively and at least 60% positive net-return days. This
is an approximation under dependence, not an independence guarantee.
Historical returns assume a fixed 85% payout because historical
payout metadata has not been verified; reports explicitly label that assumption.

On first historical qualification the cohort's proof and cutoff are frozen.
At least 100 additional non-tie forward shadow results spanning at least seven days,
strictly after that cutoff, must independently clear the conservative bound.
Previously recorded forward results cannot be recycled as new independent proof.
At least 95% of settled forward observations must have valid boundary/payout evidence;
otherwise missing-data selection cannot qualify a cohort.
The current historical gate must also still pass; a stale report (>2 hours), data
gap, or four current forward losses suspends selection. Shadow observation
continues during suspension so evidence can recover without chasing stakes.
Among qualifying strategies matching the current regime, select the greatest
minimum of frozen historical and independent forward lower bounds.

These are evidence gates under modelling assumptions, **not proof of permanent
profitability or a calibrated probability for the next candle**. Empty candidate
sets and long periods without publication are legitimate outcomes. Short positive
runs do not bypass thresholds. At least 14 distinct days are needed just for the
historical phase; forward qualification starts only afterward and may take much
longer, or never succeed.

## Timing, publication and paper results

At seconds 2–10 of minute `B`, features include only closed candles ending at `B`.
The signal targets entry at `B+60` and expiry at `B+120`. Thus the historical lab
uses feature candle `i`, announcement minute `i+1`, and target candle `i+2`.
This one-minute publication lead is included in the backtest; the last unfinished
candle cannot be used to predict its own earlier entry. No signals are published
with less than 15 seconds remaining before entry. The channel message clearly
states exact UTC+3 date/time, direction, duration, payout, strategy, reason and
paper-only status. There are no martingale follow-ups.

One durable signal claim per target minute prevents duplicate publications.
Telegram sends are bounded to ten seconds. A timeout or a crash after send is
recorded as ambiguous and **not retried automatically**, because the Bot API
does not provide an exactly-once idempotency key. Late acknowledgements are not
treated as valid published results. Pending signal/result delivery claims survive
restarts without automatic duplicate sends. Result publication uses the original
signal's channel, even if the configured destination later changes.

Paper entry is the earliest accepted live tick in the first two seconds after
the target boundary; expiry is the latest accepted tick in the final two seconds
before the expiry boundary. The sampled entry payout must also be at least 85%
and observed within three seconds of entry. These are **boundary-tick simulations**,
not broker fills. Missing evidence is unresolved after a three-minute grace period,
excluded from wins/losses and reported separately. Equality is a tie with zero
simulated P&L; actual broker tie rules are not being asserted.

Metrics include wins, losses, ties, win rate, net unit return using entry payout,
unresolved results, unknown delivery, current/max loss streak, gaps, archive
coverage, historical cohorts and separate forward evidence. Tick/payout evidence
is retained for 24 hours; closed candles, reports and signal results persist.

## Deployment and admin operation

1. Deploy the changed `main.py` and new package with the existing bot release.
   Do not start a second polling bot with the same Telegram token.
2. The existing Firebase credentials are reused server-side for the isolated
   `single_pair_intelligence_v1` namespace. A 90-second renewable lease admits
   one SPI writer during rolling deployment. SQLite is the local working cache;
   candles, forecasts and configuration checkpoint to Firebase every minute.
   Signal publication and result delivery are durably claimed BEFORE sending.
   After ephemeral disk replacement, state restores before new decisions.
   No paid disk or additional credentials are required. `SPI_DB_PATH` optionally
   changes the local working-cache location. Failure to restore/acquire the
   durable store blocks the SPI worker, while other strategies remain independent.
3. Keep `SPI_COLLECT_ENABLED=1` (default). Existing Quotex session configuration
   is reused inside the server; no cookie or token is copied to Telegram/Chrome.
4. The owner-provided channel `-1005646475146` is in `deployment.json`.
   On startup the bot resolves the destination, verifies its post permission,
   rejects any existing channel identity, then persists the link. The bot must
   already be an administrator of this channel. `/spi channel -100...` can
   configure a different destination later, after pending signals settle.
5. Run `/spi status` and verify identity, freshness, payout, history and increasing
   archive size. This is the required live data check before declaring readiness.
6. `/spi start` enables qualified paper publishing; `/spi stop` suspends new
   publication while archive/shadow collection and pending settlement continue.
   `/spi lab` shows the last laboratory report; `/spi results` shows recent signals.

The first authorized production boot sends one durably deduplicated activation
notice to the verified channel. It is not a forecast. Thereafter only statistically
qualified paper signals are published. No real orders are placed.
Setting `SPI_COLLECT_ENABLED=0` disables the complete SPI scheduler, including
settlement; use `/spi stop` to pause only publication.

Read-only admin endpoints:

- `GET /api/admin/single-pair-intelligence`, existing `X-TTCopy-Secret` authentication.
- `GET /api/mobile/admin/single-pair-intelligence`, existing bearer session plus
  admin role check. Responses are JSON; existing mobile UI need not change.

Offline CLI (does not start Telegram or connect to Quotex):

```text
python -m single_pair_intelligence --db /var/data/spi/intelligence.sqlite3 status
python -m single_pair_intelligence --db /var/data/spi/intelligence.sqlite3 lab
python -m single_pair_intelligence --db /var/data/spi/intelligence.sqlite3 export --output spi_m1.csv
python -m unittest discover -s tests -p test_single_pair_intelligence.py
```

`lab` respects the one-hour evidence-update interval. Do not delete/reset the
database to manufacture fresh test results or reset the statistical error budget.
