# JEV // CRYPTO ACTIVE v3

## Laya book bot

`run_laya_bot.py` is a separate process from the Jev scout. It pages every open binary market until Kalshi's cursor is empty, then sends only the quotes that changed since the last sweep through one local Laya batch. Open positions are sold from the live bid and never wait on another model call. A position is sold at whatever bid nets a profit after both taker fees, at the stop, or when the hold window ends.

Install Laya in this environment (`python -m pip install laya`), then:

```bash
source .venv/bin/activate
python run_laya_bot.py --loop --interval 1
```

The first run downloads a checkpoint. Later sweeps reuse it. Unarmed runs log the orders they would send and do not hit the exchange. Live orders still require `ENABLE_LIVE_TRADING=I_UNDERSTAND` and `AUTOBOT_ARM=I_ACCEPT_REAL_MONEY_RISK`. Laya's confidence is not a measured trading edge. The dashboard reads `data/laya_status.json` at `/api/laya`.

## All-market scout (forward testing)

The dashboard now has an **ALL MARKETS** panel backed by a separate scout. It pages through Kalshi's open binary markets, including sports, weather, economics, commodities, and crypto. It skips provisional/combo contracts, thin books, wide spreads, and missing settlement rules. Its watchlist is a rotating top 64 across series, so a busy series cannot consume every live-book subscription. This is exchange-wide discovery, not simultaneous live analysis of every listing.

Run it in another terminal with `source .venv/bin/activate && python run_universal_shadow.py --loop --interval 3 --enable-jev`. Omit `--enable-jev` to scan and label without paid model calls. The status file is `data/universal_status.json`; the dashboard reads it through `/api/universal`. The scout makes **no orders** and cannot spend trading capital. When enabled, it limits itself to six Jev calls per hour and reserves each call in the live bot's shared Jev budget before calling the provider; the saved rolling 24-hour cost cap still applies. The shared budget blocks scout Jev calls while the live bot is set to `price_only` (NO JEV), even though the scout itself remains read-only. The separate `--allow-price-only-shadow-jev` option is available only if the user wants those scout calls despite that mode; it is not enabled in the installed service.

On this Mac, `ops/com.jevcodex.universal-shadow.plist` is installed as a user LaunchAgent so the shadow scout restarts after process failure or login. Its logs are `data/universal-scout.out.log` and `data/universal-scout.err.log`. The dashboard marks a report stale when updates stop; a saved `connected` flag is not proof the process is still alive.

Decision flow: paginated open-market scan → marketable bid/ask and depth → 30 seconds of fresh, sequence-checked executable bid history → known market-specific taker fee and two-leg net exit math → exact contract rules and source → fresh event-specific data → Jev's YES/NO/WAIT and target-first/stop-first/timeout probabilities → independent future bid-path label. A book-only baseline is labeled even where no event feed exists, but that baseline cannot authorize real-money orders. The 60-second shadow path includes slippage and both fees, requires enough displayed bid size for the modeled exit, censors broken or insufficient-depth paths, and requires at least 100 independent positive forward labels for a series/side before promotion can even be considered. Older price-only labels remain in the ledger but are excluded from promotion.

The all-market scout does **not** make sports or other new-market purchases. The separate live crypto bot and optional Laya trader have independent controls; the dashboard shows their current state. Kalshi's event live-data endpoint covers some event types but does not provide all causal information for every listed market. For game, spread, and full-game total contracts, the scout now uses the official related-event milestone to retrieve timestamped play-by-play score updates when supported. It rejects pregame, unsupported, ambiguous, or stale game data. Other categories may need external source feeds. Missing event data, event-triggered early closes, unknown fee formulas, or unproven realized edge are explicit blocks. A low ask, a model's confidence, and a shadow result do not guarantee a fill or profit. Even a forward-positive series needs a separate controlled execution rollout and measured actual fills before being trusted with money.

## Price Only mode (no Jev calls)

Restart the dashboard server to load this mode. Then select **PRICE ONLY · NO JEV** under Profit Mode and apply the live limits. There is no buy ceiling. This mode buys a YES or NO contract when that side's ask is above 90¢. It does not apply a peak, dip, chart-window, spread, or depth filter. It sells when the executable bid reaches 98¢, not as soon as the trade shows a profit. The book must be fresh, and the spread and visible depth must pass execution checks. It never calls Jev or the quantitative forecast for its own scans or entries. The dashboard's Jev controls are hidden while this mode is selected; historical Jev charges remain in the ledger.

A bid under the entry price is held, including near expiry, unless half or more of the stake is gone or the bid falls below 5¢. Both of those are cashed out immediately. New entries stop after the pot-kill percent you set (default 10% of allotted capital). The mode allows one open position per market, up to nine at once, within the dollar allocation. Set the contract field to a whole number, or to max to buy as many as fit in half the allotment. Buys and profitable cash-outs in different markets run together, and each one is written to the journal. Kalshi trading fees still apply. A low contract price alone does not predict a later higher bid.

Production-only Kalshi automation for BTC, ETH, SOL, XRP, DOGE, BNB, HYPE, NEAR, and ZEC with two distinct entry engines:

1. **Settlement edge** — compares modeled probability of the actual Kalshi outcome with the executable YES/NO ask.
2. **Swing / buy-low-sell-higher** — looks for a short-horizon contract-price move that can be exited before settlement.

Forecasts can be wrong and trading can lose money. This version corrects contract payoff modeling, refreshes Jev decisions and compares estimated net value within the configured capital limits.

## Adaptive Best-EV mode

**ADAPTIVE BEST-EV** is the recommended strategy selector. It evaluates settlement and short-path opportunities together instead of suppressing settlement decisions whenever short-path mode is selected. Every analyzed side is published to the dashboard as an explicit `BUY` or `WAIT` decision with its first causal blocker, so a zero-order interval is no longer presented as a zero-decision interval.

Settlement forecasts now include the live Kalshi midpoint as a market prior. The prior receives more weight when Jev says wait, setup quality is weak, or Jev and the quantitative ensemble disagree. This reduces false “huge edge” readings caused by treating the model as informed while treating the prediction market itself as irrelevant.

Short-path Jev requests now return a coherent target / stop / timeout distribution for every policy. The dedicated NOUL target-hit probability remains authoritative; the three-way answer divides the remaining probability between stop and timeout. Timeout is valued at the executable bid rather than being mislabeled as a full stop loss. Adaptive mode still applies a five-point target-probability haircut and requires at least the configured swing value floor after the spread and both batch fee legs.

The CF 5 Hz stream is resampled to one observation per UTC second only for settlement-window averaging. This prevents five observed ticks per second from being mixed with one simulated future tick per second and overweighting the observed portion of the final-minute settlement average.

## Nine-asset market surface

One asset registry now controls discovery, CF Benchmarks index selection, exact-feed subscriptions, runtime enable/disable switches, model state, and dashboard reporting. The supported RTIs are `BRTI`, `ETHUSD_RTI`, `SOLUSD_RTI`, `XRPUSD_RTI`, `DOGEUSD_RTI`, `BNBUSD_RTI`, `HYPEUSD_RTI`, `NEARUSD_RTI`, and `ZECUSD_RTI`.

Every enabled asset receives the same calculation path: exact RTI history, one-second settlement resampling, asset-specific volatility and momentum features, Coinbase/Kraken comparison data, Kalshi book/trade microstructure, settlement Monte Carlo, Jev decisions, fee math, and final live-book revalidation. Adaptive discovery reserves one liquid 15-minute contract for each enabled asset before spending the remaining 12-market analysis budget on the best threshold/range opportunities across the whole portfolio. This equalizes methodology and data class; it does not imply equal predictive accuracy or liquidity across coins.

## Corrected contract pricing and maximum expected net mode

Range contracts are now priced as `floor <= settlement <= cap`, not as an above-only bet. Less-than and strict/inclusive threshold contracts use their actual payoff direction. Unsupported or incomplete strike definitions are excluded. Jev receives the exchange's contract rules and both range bounds. Older cached decisions are invalidated.

The **MAXIMUM EXPECTED NET** selector compares the configured multi-asset analysis surface and ranks affordable orders by quantity times estimated net edge, including an exit-fee reserve for settlement trades. This is a heuristic based on forecasts, not a globally optimal portfolio or guaranteed profit. It preserves your allocation, per-trade and position limits. It requires real Jev decisions; synthetic quant-only swing forecasts cannot authorize entries.

Jev hourly and daily defaults are unlimited (`0`). There is no per-scan model-call quota. Snapshots expire after 30 seconds in maximum-net mode or at most 60 seconds in standard mode, and also refresh after material spot/quote moves or changed swing settings. Expiry is never extended without a new request. Provider availability, timeouts and rate limits still apply. API usage is logged separately; modeled trade net and trading P&L exclude model-service charges.

Swing questions use runtime targets, stops and horizon. Entry barriers are saved with the position, price-extreme targets are clipped to executable prices, and swing EV includes both fee legs. Barrier probabilities and stops are estimates: gaps, slippage and timeout exits can exceed the modeled loss.

Entries revalidate current quotes and signals before execution. Spread plus round-trip fees must leave room before the stop. Re-entry waits 20 minutes after a loss and two minutes after any profitable exit. Exit monitoring runs independently of slow Jev scans; live fair-value exits require a fresh corrected forecast. Cash is refreshed after fills and allocation includes already committed capital instead of subtracting it twice.

Fast Swing and Adaptive rank qualifying entries by conservative modeled net dollars per minute, then expected net dollars, edge, and lower entry ask. They compare results that arrive within a 150 ms arbitration window so one fast result cannot consume the allocation just before a stronger parallel result, while the two-second signal-age and final live-book checks still apply. “Modeled per minute” is a ranking heuristic, not a measured return rate.

Position management runs on its own worker and checks fast/adaptive positions every 250 ms when the live book is available. Different positions can submit reduce-only IOC exits concurrently; duplicate exit attempts for the same ledger position remain serialized and revalidated. Fast positions can also use the configured trailing-profit lock before their full target is reached.

Verification: `python -m pip install pytest && python -m pytest -q`. Tests are offline and cannot place production trades. Passing tests verifies these behaviors, not profitability. Review settings and start manually after reloading the site.

## Data stack

Priority order:

1. **CF Benchmarks 5Hz WebSocket through Kalshi** — the exact mapped RTI for each of the nine supported assets.
2. **CF Benchmarks REST passthrough through Kalshi** for official index history when the account has the required entitlement.
3. Kalshi event live-data crypto series.
4. Coinbase + Kraken as explicit proxies only when exact RTI data is unavailable.

The Kalshi WebSocket stream also exposes the CF 60-second average / final-minute average on the per-second channel; those values are included in the model state when available.

Contract quotes and trades use Kalshi's authenticated `ticker`, `trade`, and `orderbook_delta` WebSocket channels. Exchange `ts_ms` is retained separately from the local nanosecond receipt clock. Order-book sequence gaps force a reconnect and new snapshot. Fast Swing waits for at least 25 fresh CF 5 Hz points and cannot enter from a proxy reference price, REST-sampled contract book, or sequence-incomplete book.

## Jev state

Each Jev snapshot receives:

- exact/proxy price-source quality
- threshold distance
- 5s / 15s / 30s / 60s / 5m returns
- volatility, RSI, slope, fast-vs-slow trend
- Coinbase + Kraken price, dispersion, spread and book imbalance
- Kalshi YES/NO bid/ask, visible depth, spread, volume, open interest
- recent Kalshi trade momentum
- quantitative settlement ensemble P05/P50/P95 and P(YES)
- time remaining
- four Fast Swing executable-bid paths at 10, 20, 30, and 60 seconds (capped by market close)
- Kalshi exchange event milliseconds, local receipt nanoseconds, book sequence, and taker-flow imbalance

One request asks Jev for:

- settlement P(YES)
- settlement directional action
- regime classification
- setup quality
- data reliability
- adverse-move risk
- P(YES/NO reaches each quick, configured, and breakout target before its own stop and timeout)
- target-first / stop-first / timeout-inside probability distributions for every path
- short-horizon swing action

Jev is a decision layer, not the arithmetic engine. Fees, sizing, settlement Monte Carlo, edge, exits and risk are deterministic code.

## Active entry logic

### Settlement mode

An entry can happen when:

- executable quote exists
- spread / depth / timing are sane
- model fair probability exceeds the ask by enough after fees and uncertainty penalties
- evidence is not completely unusable

Jev `wait`, weak setup quality, or model disagreement now reduce the effective edge instead of silently vetoing every trade.

A 40% fair-value YES at 20¢ can now qualify. A 60% YES at 70¢ does not.

### Swing mode

Swing mode is intended for "buy low, cash out higher" behavior before settlement. It requires:

- positive fair-value cushion vs ask
- manageable spread
- Jev short-horizon path probability above the configured threshold
- positive estimated path EV after a round-trip taker-fee estimate
- non-extreme data risk

Default path definition:

- target: contract executable bid reaches the configured entry ask + target (default 12 points)
- stop barrier: the configured entry ask - stop (default 5 points)
- horizon: configured max hold, capped by the pre-expiry exit window
- max hold: 240 seconds

These are configurable in the UI and `.env`.

## Automatic exits

Open positions are marked using the executable bid, not last trade.

The bot exits for:

- configured net take-profit
- trailing-profit lock
- stop loss
- swing timeout
- swing signal fade while already profitable
- fair value reached while profitable
- pre-expiry safety exit

Exits are sent as reduce-only orders.

## Real-money capital boundary

The UI lets you cap total bot exposure using either a fixed USD amount or percentage of available Kalshi cash. It also limits premium per trade and number of simultaneous positions.

## Setup

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

Configure:

```text
OPENROUTER_API_KEY=...
KALSHI_API_KEY_ID=...
KALSHI_PRIVATE_KEY_PATH=/absolute/path/to/key.pem

ENABLE_LIVE_TRADING=I_UNDERSTAND
AUTOBOT_ARM=I_ACCEPT_REAL_MONEY_RISK
```

Run:

```bash
python web_app.py
```

Open:

```text
http://127.0.0.1:8090
```

Then use the explicit live start phrase:

```text
START LIVE CRYPTO
```

## Important defaults

```text
MIN_ROBUST_EDGE=0.035
FIFTEEN_MAX_SECONDS_TO_CLOSE=895
THRESHOLD_MAX_SECONDS_TO_CLOSE=3600

ENABLE_SWING_STRATEGY=true
SWING_MIN_EDGE=0.025
SWING_MIN_PROBABILITY=0.60
SWING_TARGET_MOVE=0.12
SWING_STOP_MOVE=0.05
SWING_MAX_HOLD_SECONDS=240
```

Do not lower these simply to force trades. A bot that trades for the sake of activity can lose faster than one that waits.

## Tests

The project includes regression tests for:

- price-relative value (40% fair at 20¢ is not rejected because it is under 50%)
- 30-minute threshold eligibility
- swing entries independent of the settlement gate
- visible blocker diagnostics
- live entry SQL with strategy fields
- partial exits
- reduce-only order mapping
- allocation limits and persistent kill logic

## Sep 26, 2026 live-order routing fix

Crypto markets are now routed with the market's own `exchange_index` on every V2 order write. The bot resolves and caches the index from the live market object before submitting `/portfolio/events/orders`. Kalshi 400 responses now include the exchange error `code`, `message`, `details`, and sanitized order-routing metadata in the journal instead of only showing `400 Bad Request`.

If a candidate says `READY` and an order still fails, read the next `LOOP_ERROR` line. It will now show the actual Kalshi reason, for example a routing, balance, price, or market-state error.

## Sep 27, 2026 parallel scan and quick-exit fix

Scanning, entry arbitration, and position management no longer share one scheduling loop. Market analyses still fan out in parallel. Fast results receive a short comparison window and are ranked by modeled capital velocity before order submission. Exit checks continue while discovery or Jev analysis is running, and each open position has its own exit lock so unrelated exits are not forced through one global queue.

Exit triggers now read the executable order book directly. A failed book read cannot fall back to a market-summary bid for a live exit decision. Entry orders remain IOC, exits remain reduce-only IOC, and all existing signal-age, quote-age, fee, spread, depth, allocation, cooldown, and loss controls still apply.

## Follow-up loss audit

The first five closed trades after the range fix returned +$0.08 and -$2.98, net -$2.90 excluding open marks and model-service costs. The ranking is an unvalidated model score, not an empirically established expected return. More Jev calls did not establish profitability.

Crypto forecasting and pre-close exits now use `close_time`, never the later expected payout or expiration timestamp. New entries persist their complete analysis for subsequent audit. Startup recovers management of existing positions with entries disabled; it does not place new entry orders automatically.

## Experimental Fast Swing

Fast Swing disables settlement entries and analyzes one liquid 15-minute contract for every enabled asset, then the best liquid threshold or range contracts within the configured analysis budget. It analyzes tracked markets once on startup. Later discovery cycles analyze only new markets; material live book or exact CF changes queue affected tracked markets. A prior Jev WAIT with negative modeled path value needs a book repricing proportional to the shortfall (at least four cents) or a ten-basis-point CF move; a BUY reacts to one cent or two basis points. Depth-only churn wakes exits without buying another Jev opinion. In one typed Jev request it compares 10-, 20-, 30-, and 60-second target-first, stop-first, and timeout paths for both sides. Targets cover rounded one-contract entry and exit fees, slippage reserve, and at least one cent of net gain. Code computes the fee-adjusted path value and orders only on an explicit Jev BUY with positive estimated net path value; the separate swing probability floor does not apply in Fast Swing. The configured global and per-market Jev spacing do not apply in Fast Swing; `JEV_FAST_PARALLELISM` defaults to 8. Configured spending caps, provider 429 backoff, and Kalshi API rate governance still apply. A market nearing close uses a shorter horizon.

Each new Jev answer retains its exact quote, sequence, stream generation, CF timestamp, and snapshot ID. A changed quote during inference or before submission invalidates the entry. The bot stores every answer, including declined opportunities, then labels its subsequent executable bid path as target, stop, timeout, or censored. Calibration uses independently timed historical paths by asset, regime, side, and horizon after at least 30 usable examples. It lowers optimistic target estimates and raises stop risk; repeated opinions about one book do not increase the sample count. Rankings also use observed IOC fill rates and exit slippage. A background exchange-fill lookup reconciles charged fees where available, while fee estimates remain the fallback. These measurements need time and enough observations before they affect ranking.

Discovery prefunds the relevant exchange shards before an entry signal. Execution never waits for a transfer in Fast Swing; an underfunded shard causes the entry to be skipped. Live book changes wake the exit worker immediately, with a 250 ms scheduled fallback, and stops never require another Jev answer. The local Kalshi governor permits a short burst at its configured conservative rate and uses separate write buckets for explicitly routed shards. The two-second signal-age, live CF/book, fee, spread, depth, allocation, cooldown, and position controls still apply.

Jev sees actual executable prices, the holding horizon, target/stop bids and estimated entry fee. Input timestamps and reference prices are retained instead of marking an old input fresh when the response arrives. API latency is recorded. SCAN NOW runs a read-only preview, even while entries are paused or the engine is stopped. It cannot submit new orders. Existing open positions continue their management rules.

This remains an experimental path-probability strategy, not a proven profitable system. Exchange events have millisecond timestamps, but Jev inference and Internet order routing are not deterministic submillisecond execution. Stops are not guaranteed fills. Modeled EV separately prices target-first, stop-first, and timeout-inside paths at executable estimates; real gaps and timeout losses can still be worse. Unlimited Jev calls do not remove provider latency or exchange rate limits.

Adaptive mode fixes the former “all non-target paths are full stop losses” shortcut, but its probabilities remain model estimates rather than a guarantee. Kalshi notes that fees can differ by market; the executor uses the configured general event-contract fee coefficient and conservative rounding, so market-specific fee overrides should still be reviewed.


### Jev Supported mode (stored as `jev_direct`)

Choose **JEV SUPPORTED · LOCAL SCOUT**, set the capital ceiling, and apply the settings.
The existing live-start control remains required. This code update does not activate trading.

The memory-only scout examines all tracked crypto contracts before remote inference. It rejects stale books/references, wide spreads, insufficient depth/capital, inadequate time/history, falling short-term bids and observed upside that cannot cover fees and slippage. It shortlists at most two markets by observed net upside per second. This is a heuristic ranking, not calibrated EV. Saved pacing selects at most one market per scan; other eligible work is deferred. Paid analysis pauses while a position is open.

Jev receives the existing full market state (exact payoff and settlement rules, CF reference timestamps, multi-exchange context, quantitative ensemble and features), plus up to 60 recent quote samples and quantity-aware target/stop/timeout costs. It answers one policy, and must explicitly support the side. Missing choices, scores or terminal-outcome distributions fail closed. Jev cannot authorize a side rejected by the scout. API limits and spending ceilings are preserved.

The dashboard shows the shortlist and exclusion reasons. No news feed is connected; that missing evidence is stated in the Jev input. Shadow forecasts are retained for the existing calibration logic, which uses matching history when sufficient samples exist. There is no claim of positive out-of-sample performance. Exact quote-bound forecasts keep their existing short lifetime; they are not reused for 10–30 seconds as if they were quote-independent regime judgments.

Strategy settings are hidden in this mode and enforced on the server: one position, 20% of allocated capital per entry, at most ten contracts, an eight-cent target (raised if estimated fees require it), a four-cent stop and at most 60 seconds holding time. Trailing exits remain active. New entries stop after the pot-kill percent you set (default 10% of allotted capital); liquidity and gaps can cause larger losses. Model charges are reported separately from trading P&L.

A fresh explicit Jev buy, positive modeled value after estimated costs, fresh feeds, and executable depth remain required. Entries use the existing price-limited IOC execution; a quote change can prevent a fill. Ambiguous entry exceptions pause entries and require exchange reconciliation before resuming. Direct logs the entry outcome. Exits require the process and feeds to remain running; they are not exchange-hosted stop orders.

Profitability has not been established. Automated tests use simulated exchange responses, not live funds. Buying below the current ask cannot guarantee an immediate fill; see [Kalshi limit order execution](https://help.kalshi.com/en/articles/13823813-limit-order-purchase).


### September 27 latency and fee review

Price Only preserves the final quote change in a fast burst and refreshes quiet
markets at least once per scheduled one-second scan (subject to scan duration).
The dashboard corrects snapshot-based countdowns, redraws the current chart after
status updates, rejects obsolete chart-window responses, and recovers from stuck
read requests. Market discovery requests cannot overlap in the same browser.

The general taker estimate uses Kalshi's July 7, 2026 formula: round fee plus
position cost upward to $0.0001, replacing whole-cent rounding. This matches
sampled recorded exchange fill fees; both entry and exit fees still count.
Series-specific multipliers and execution prices can affect actual charges.
Source: https://kalshi.com/docs/kalshi-fee-schedule.pdf

Backend changes require a server restart. Historical ledger estimates are not
rewritten. This review did not restart the active trading process or change its
live controls. Verification: 195 automated tests passed; JavaScript syntax checked.


Jev Supported validation: 217 automated tests passed, including shortlist limits,
stale/missing inputs, both exit fees, incomplete Jev answers, WAIT behavior,
side-specific scout rejection, and preservation of the full model context.
JavaScript syntax also passed. Tests used mocks and temporary ledgers, without
live orders or paid model calls. Restart the backend to load this implementation;
refresh the dashboard afterward. No runtime mode or live-entry control was changed
by this implementation. Existing Price Only positions retain their original exit
policy; selecting another entry mode does not retroactively change those positions.
