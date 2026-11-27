# LIVE RUNBOOK — JEV // CRYPTO ACTIVE v2

1. Put production Kalshi credentials and OpenRouter key in `.env`.
2. Confirm `ENABLE_LIVE_TRADING=I_UNDERSTAND` and `AUTOBOT_ARM=I_ACCEPT_REAL_MONEY_RISK`.
3. `pip install -r requirements.txt` (v2 adds `websockets`).
4. Start `python web_app.py` and open `http://127.0.0.1:8090`.
5. Set the capital boundary. With a small account, keep it small enough that a few losing exits cannot materially damage the account.
6. Keep **BUY LOW / SELL HIGH** enabled if you want short-horizon swing entries in addition to settlement-value entries.
7. Click Apply Live Limits.
8. Start using `START LIVE CRYPTO`.
9. Read each market card's blocker line. `READY · SETTLEMENT YES` or `READY · SWING NO` means it has reached the executable candidate layer. A blocker explains exactly why not.
10. The bot can still make zero trades if no opportunity has positive modeled value after estimated friction. Do not lower gates purely to create activity.

The exact CF Benchmarks stream is preferred. If the account is not entitled to the CF REST passthrough or WebSocket feed, the UI will explicitly show Kalshi live-data or a Coinbase/Kraken proxy instead.


## Streaming swing pipeline (September 27 update)

Adaptive prioritizes qualifying short-horizon swing paths, with settlement as fallback. Fast Swing remains swing-only. It analyzes tracked markets once on startup, then requests new Jev analysis only for a newly discovered market or a material Kalshi book or exact CF stream move. A prior WAIT with negative modeled path value needs a book repricing proportional to the shortfall (at least four cents) or a ten-basis-point CF move; a prior BUY reacts to one cent or two basis points. Depth-only changes wake exits but do not trigger paid analysis. The discovery cycle itself makes no repeat paid call for the same markets. Jev questions cover 10, 20, 30, and 60 seconds, with target bids high enough to clear estimated fees and slippage. Model capacity is reserved before collecting inputs. Fast Swing removes the configured global and per-market Jev call spacing and defaults to eight concurrent requests via `JEV_FAST_PARALLELISM`; configured cost/call caps and provider 429 backoff remain active. The two-second execution signal expiry is unchanged.

For the assumed unlimited Jev allowance, set the dashboard's rolling Jev USD cap to `0` and any hourly/daily call caps to `0`. Existing saved limits do not change when code is updated. Keep Economy screening on if you still want to omit clearly untradable markets before paying for analysis.

Execution never calls Jev. It refreshes quantitative inputs with the cached model and rechecks the live book, fee-positive value, cash on the market's shard, depth and signal age before submission. Fast Swing prefunds tracked shards in the background; a signal is skipped if cash is not ready. Exits wake on book changes and have a 0.25-second scheduled fallback in fast/adaptive mode; network delays can lengthen this. IOC orders and exchange rate limits remain in force.

The Sep 27 scheduler update moves exits to a dedicated worker and uses a 0.25-second fast/adaptive check interval. Position checks use the executable book directly. Separate positions may submit reduce-only IOC exits concurrently, while duplicate attempts for one position are serialized and rechecked against the ledger. Scan work continues in parallel.

Fast/adaptive candidates are ranked by conservative modeled net dollars per minute, followed by total modeled net, edge, and lower ask. Results completed within 150 ms are compared before entry; slower analyses continue in the background. Fast Swing records shadow book paths for traded and declined Jev forecasts, calibrates after 30 independent examples per condition, and discounts historical IOC misses, exit slippage, and excess exchange charged fees where reconciled. This ranking does not establish the fastest or best realized profit, and no trade is forced when every fee-adjusted candidate is negative.

Jev receives observed 15/60/300-second reference-price stretch/recovery and executable YES/NO book ranges. Those observations are not calibrated profit probabilities. Swing EV deducts estimated entry/exit fees and `SWING_SLIPPAGE_RESERVE` (default $0.005 per contract); actual gaps can exceed this reserve. Existing budgets and loss settings are preserved, including the existing 90% capital-loss kill threshold. No loss limit was relaxed.

The dashboard polls without overlapping requests every second. `/api/live` reads only in-memory feeds; it does not call Jev or REST. Price charts have timestamp axes, hover values and 1/5/15/30-minute windows; missing observations remain gaps. P&L uses timestamp spacing and 5-minute/1-hour/24-hour/all-available windows. Historical model probabilities stay labeled as snapshots, separately from live ticks and quotes. Available history is limited by feed retention and server uptime.

Verification uses temporary databases and mocked orders. The ready-before-slow-market, preview-no-entry, pre-input capacity, expired-signal, slippage-veto, and timestamp-window tests are included in the regression suite. Live preview is read-only; passing these tests does not establish profitable performance or the claimed 200x speedup. Keep entries paused until evaluating out-of-sample results and choosing live risk limits yourself.

## OpenRouter cost controls

Outside Fast Swing, paid Jev requests use the configured global and per-contract spacing. Economy mode skips held contracts, full entry capacity, re-entry cooldowns, stale live inputs, unaffordable asks and unusably wide books. The two-second execution freshness requirement is preserved: skipped refreshes are explicitly deferred and cannot become entry signals. Fewer model calls can reduce trading opportunities; exits and charts do not wait on paid inference.

The dashboard's USD allowance defaults to $0.25 over a rolling 24-hour window, beginning when these controls are first installed. Historical spend remains in the day/hour totals, but does not consume the initial forward-looking allowance. The activation timestamp persists across restarts and is not reset when limits are edited. Call caps remain optional and separate. The former unlimited shortcut is now an Economy preset.

The allowance is a local estimate, not an OpenRouter account-level billing limit. Before each request, the bot records an attempt and reserves the configured price of 32,768 input tokens. Successful usage replaces that reservation with provider-reported cost, or a token-based estimate. Unconfirmed/failed requests keep the conservative reservation; they cannot retry for free or evade the cap by restarting. Rate changes or charges above the reservation can exceed the estimate; other apps using the same key are outside this ledger. Set a dedicated key's spending limit at OpenRouter for a provider-enforced account boundary.

Manual model analysis now uses the same spending checks. The dashboard displays estimated/reported model cost and trading P&L separately, plus their combined daily result. Regression tests cover parallel reservations, persisted unknown charges, pacing, exact zero provider cost, held-contract filtering and deferred-signal rejection.

## Opportunity routing and exhausted model budgets

Adaptive can enable **LOCAL VALUE · NO API CALL**. This is a separate, unvalidated quantitative settlement-value strategy with early profit exits, not a Jev scalp forecast. It runs fresh local calculations even after the paid allowance is exhausted. It requires a connected exact reference, sequence-checked quotes newer than one second, a quantitative snapshot newer than two seconds, sufficient history, narrow spreads, entry and exit depth, and agreement among three forecast components. It uses the lower of the blended forecast and weakest component, deducts estimated round-trip fees, spread, slippage and a three-point heuristic uncertainty reserve, and requires at least six cents net edge per contract and five cents per order. These heuristics are not empirical confidence bounds and do not prove profitability.

The local path does not impersonate Jev or reuse stale paid approvals. The final order path recomputes local eligibility after funding/sizing and fails if price, depth or freshness changes. Existing allocation, stop, cooldown and position controls remain applicable. This is opt-in for existing installations through the new checkbox; this workspace's requested broader-opportunity configuration enables it without starting live entries.

Paid analysis remains capped by configured call and cost allowances; call spacing is disabled in Fast Swing. Fast Swing screens held contracts, full entry capacity, cooldowns, stale streams, unaffordable asks, and wide books before paying Jev, regardless of the economy preference. When optional local value is enabled in Adaptive, economy screening also requires at least five cents of potential upside after trading costs and at least ten times the maximum-context Jev cost reservation before requesting a forecast. This is only a screen for whether analysis is worth buying, not a promise of that return. Markets are prioritized by recent screening value, with oldest-attempt tie breaking. Already-qualifying local opportunities incur no Jev call.

Budget status now reports exhaustion and the earliest rolling-window release. Identical scan journal entries are throttled to once per minute. All evaluated decision rows remain visible, and 15-minute contracts are identified correctly when exchange metadata omits their series ticker. This workspace evaluates up to 24 eligible contracts and includes hourly/range discovery. Coverage does not imply liquidity or an executable trade on every market.
