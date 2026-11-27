"""Memory-only shortlist for Jev. Scores measure observed upside, not probability or EV."""
from __future__ import annotations

import math
from .opportunities import number
from .risk import estimated_taker_fee


def scout_sides(book, features, reference, *, budget, max_qty, fee_coeff,
                slippage, min_ask, max_ask, seconds_left, min_seconds,
                target_move=.08, stop_move=.04, horizon=60):
    common = []
    if not math.isfinite(budget) or budget <= 0:
        common.append('No valid entry capital available')
    if (book.get('quote_source') != 'kalshi_ws_orderbook'
            or not book.get('book_consistent') or not book.get('market_stream_connected')
            or not 0 <= number(book.get('quote_event_age_ms')) <= 1000):
        common.append('Fresh sequence-checked Kalshi book required')
    reference_fresh = reference.get('cf_stream_connected') and any(
        0 <= number(reference.get(f'cf{suffix}_stream_age_seconds')) <= 2
        and -1 <= number(reference.get(f'cf{suffix}_source_age_seconds')) <= 2
        for suffix in ('', '_5hz'))
    if not reference_fresh:
        common.append('Fresh exact CF reference required')
    if not math.isfinite(seconds_left) or seconds_left < max(min_seconds, horizon+20):
        common.append('Insufficient time for the exit policy')
    result = []
    for side in ('yes', 'no'):
        reasons = list(common)
        ask, bid = number(book.get(side+'_ask')), number(book.get(side+'_bid'))
        valid = min_ask <= ask <= max_ask and 0 <= bid <= ask <= 1
        if not valid or not 0 <= ask-bid <= .02+1e-9:
            reasons.append('Two-sided spread must be at most 2 cents')
        depth = min(number(book.get(side+'_ask_size'), 0), number(book.get(side+'_bid_size'), 0))
        qty = max(0, min(max_qty, int(depth))) if math.isfinite(depth) else 0
        while qty and (not valid or qty*ask+estimated_taker_fee(qty, ask, fee_coeff) > budget-.02):
            qty -= 1
        if qty < 1:
            reasons.append('Insufficient capital or entry/exit depth')
        prefix = f'kalshi_{side}_'
        coverage = number(features.get(prefix+'60s_coverage'), 0)
        high = number(features.get(prefix+'60s_bid_high'))
        rebound = number(features.get(prefix+'15s_rebound'), 0)
        change = number(features.get(prefix+'15s_bid_change'))
        if coverage < 30 or not math.isfinite(high):
            reasons.append('At least 30 seconds of contract-price history required')
        if not math.isfinite(change) or change < 0 or rebound <= 0:
            reasons.append('No recent recovery; a low price alone is not a setup')
        economics = execution_costs(book, side, qty, fee_coeff, slippage, target_move, stop_move)
        observed_net = None
        if valid and qty and math.isfinite(high):
            exit_price = min(.99, high)
            observed_net = (exit_price-ask-slippage
                            -(estimated_taker_fee(qty,ask,fee_coeff)
                              +estimated_taker_fee(qty,exit_price,fee_coeff))/qty)
        if observed_net is None or observed_net <= 0:
            reasons.append('Observed upside does not cover round-trip fees and slippage')
        if not economics or economics['target_net_per_contract'] <= 0:
            reasons.append('Proposed target does not clear execution costs')
        result.append({'side':side, 'ask':ask if math.isfinite(ask) else None,
                       'bid':bid if math.isfinite(bid) else None, 'qty':qty,
                       'blockers':reasons, 'observed_net_per_contract':observed_net,
                       'score':max(0, observed_net or 0)*qty/max(1,horizon) if not reasons else 0,
                       'economics':economics})
    return result


def execution_costs(book, side, qty, fee_coeff, slippage, target_move, stop_move):
    ask, bid = number(book.get(side+'_ask')), number(book.get(side+'_bid'))
    if qty < 1 or not 0 <= bid <= ask <= 1:
        return None
    target, stop = min(.99, ask+target_move), max(.01, ask-stop_move)
    entry_fee = estimated_taker_fee(qty, ask, fee_coeff)/qty
    def net(exit_bid):
        return exit_bid-ask-entry_fee-estimated_taker_fee(qty,exit_bid,fee_coeff)/qty-slippage
    return {'quantity':qty, 'entry_ask':ask, 'current_exit_bid':bid,
            'target_bid':target, 'stop_bid':stop,
            'entry_fee_per_contract':entry_fee, 'slippage_per_contract':slippage,
            'target_net_per_contract':net(target), 'stop_net_per_contract':net(stop),
            'timeout_net_per_contract':net(bid),
            'timeout_assumption':'Current executable bid, not a forecast of future price',
            'fee_assumption':'General taker schedule; actual fills and series fees can differ'}
