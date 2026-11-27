"""Local value screening. Forecast disagreement is not empirical calibration."""
from __future__ import annotations
import math
from typing import Any
from .risk import estimated_taker_fee


def number(value: Any, default: float = float('nan')) -> float:
    try:
        n = float(value)
        return n if math.isfinite(n) else default
    except (TypeError, ValueError):
        return default


def local_value_rows(a: dict, *, now: float, budget: float, max_qty: int,
                     min_edge: float, min_net: float, fee_coeff: float,
                     slippage: float, min_ask: float, max_ask: float,
                     min_seconds: float, max_seconds: float) -> list[dict]:
    """Evaluate both sides with current data, weakest ensemble component and costs.

    This is settlement-value estimation with early exits, NOT a probability of
    reaching a scalp target. It never creates or impersonates a Jev forecast.
    """
    price, book = a.get('price') or {}, a.get('market') or {}
    forecast = a.get('forecast') or {}
    components = [number(x) for x in (forecast.get('model_probabilities') or {}).values()]
    common = []
    if (len(components) < 3 or any(not 0 <= p <= 1 for p in components)
            or max(components, default=1)-min(components, default=0) > .15):
        common.append('Local ensemble is missing or disagrees by more than 15 points')
    if not price.get('exact_cf_live') or price.get('proxy') or not price.get('cf_stream_connected'):
        common.append('Local value requires a connected exact CF reference')
    if not 0 <= number(price.get('cf_stream_age_seconds')) <= 2 or not -1 <= number(price.get('cf_source_age_seconds')) <= 2:
        common.append('Local reference timestamp is stale or missing')
    if not 0 <= now-number(a.get('created_ts')) <= 2:
        common.append('Local quantitative snapshot is older than two seconds')
    if number(price.get('points'), 0) < 120 or number((a.get('features') or {}).get('coverage_300s'), 0) < 60:
        common.append('Local value needs at least 60 seconds and 120 reference observations')
    if (not book.get('book_consistent') or not book.get('market_stream_connected')
            or book.get('quote_source') != 'kalshi_ws_orderbook'
            or not 0 <= number(book.get('quote_event_age_ms')) <= 1000):
        common.append('Local value requires a fresh sequence-checked live book')
    if not min_seconds <= number(a.get('seconds_to_expiry')) <= max_seconds:
        common.append('Outside the entry time window')
    if not math.isfinite(budget) or budget <= 0:
        common.append('No entry capital available')
    rows = []
    for side in ('yes','no'):
        blockers = list(common)
        ask, bid = number(book.get(side+'_ask')), number(book.get(side+'_bid'))
        probs = components if side == 'yes' else [1-p for p in components]
        blended = number(a.get('model_p_above'))
        if side == 'no':
            blended = 1-blended
        fair = min([blended]+probs) if probs and math.isfinite(blended) else float('nan')
        if not min_ask <= ask <= max_ask or not 0 <= bid <= ask:
            blockers.append('No usable two-sided price')
        if not 0 <= ask-bid <= .02+1e-9:
            blockers.append('Local value requires a spread no wider than two cents')
        depth = min(number(book.get(side+'_ask_size'),0), number(book.get(side+'_bid_size'),0))
        qty = max(0, min(max_qty, int(depth)))
        while qty and (not math.isfinite(ask) or qty*ask+estimated_taker_fee(qty,ask,fee_coeff) > budget-.02):
            qty -= 1
        if qty < 1:
            blockers.append('Cannot afford one contract with visible entry and exit depth')
        net = None
        if qty and math.isfinite(fair) and 0 <= fair <= 1 and math.isfinite(ask):
            # Three-point uncertainty haircut is a heuristic, not a confidence interval.
            net = fair-ask-(estimated_taker_fee(qty,ask,fee_coeff)+estimated_taker_fee(qty,fair,fee_coeff))/qty-max(0,ask-bid)*.5-max(0,slippage)-.03
        if net is None or net < min_edge:
            blockers.append(f'Local net edge below {min_edge*100:.1f} cents per contract after costs and uncertainty')
        if net is None or qty*net < min_net:
            blockers.append(f'Local estimated net below ${min_net:.2f}')
        rows.append({'side':side,'ask':ask if math.isfinite(ask) else None,'bid':bid if math.isfinite(bid) else None,
                     'fair':fair if math.isfinite(fair) else None,'net_edge':net,'qty':qty,
                     'expected_net':qty*net if net is not None else None,'depth':depth,'blockers':blockers})
    return rows
