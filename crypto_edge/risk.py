from __future__ import annotations

from decimal import Decimal, ROUND_CEILING
from typing import Any


def estimated_taker_fee(contracts: float, price: float, coeff: float = 0.07) -> float:
    """General taker estimate, using July 2026 centicent cost rounding.

    Kalshi rounds fee + position cost up to $0.0001, not a whole cent.
    Actual fills and series multipliers can still differ from this estimate.
    """
    contracts = max(0.0, float(contracts))
    price = min(1.0, max(0.0, float(price)))
    count, p, rate = map(lambda v: Decimal(str(v)), (contracts, price, coeff))
    premium = count * p
    raw = rate * premium * (1 - p)
    if raw <= 0:
        return 0.0
    return float((premium + raw).quantize(Decimal("0.0001"), rounding=ROUND_CEILING) - premium)


def gate(
    *,
    side_probability: float,
    ask: float | None,
    quant_probability: float,
    jev_probability: float,
    spread: float | None,
    data_proxy: bool,
    data_age_seconds: float,
    setup_quality: float | None,
    reliability_score: float | None,
    fee_coeff: float = 0.07,
    min_edge: float = 0.06,
) -> dict[str, Any]:
    if ask is None:
        return {"pass": False, "label": "NO QUOTE", "robust_edge": None, "raw_edge": None}
    ask = float(ask)
    side_probability = min(1.0, max(0.0, float(side_probability)))
    raw = side_probability - ask
    fee_per_contract = estimated_taker_fee(1.0, ask, fee_coeff)
    spread_penalty = max(0.0, float(spread or 0.0) * 0.50)
    disagreement_penalty = abs(float(quant_probability) - float(jev_probability)) * 0.35
    proxy_penalty = 0.012 if data_proxy else 0.0
    stale_penalty = min(0.03, max(0.0, float(data_age_seconds) - 5.0) / 1000.0)
    quality_penalty = 0.0
    if setup_quality is not None:
        quality_penalty += max(0.0, 2.0 - float(setup_quality)) * 0.0075
    if reliability_score is not None:
        quality_penalty += max(0.0, 2.0 - float(reliability_score)) * 0.01
    robust = raw - fee_per_contract - spread_penalty - disagreement_penalty - proxy_penalty - stale_penalty - quality_penalty

    if robust >= max(min_edge + 0.06, 0.14):
        label = "HIGH EDGE"
    elif robust >= max(min_edge + 0.025, 0.09):
        label = "MODEL EDGE"
    elif robust >= min_edge:
        label = "PASS"
    elif robust >= 0:
        label = "WATCH"
    else:
        label = "PASS / OVERPRICED"
    return {
        "pass": robust >= min_edge,
        "label": label,
        "raw_edge": raw,
        "robust_edge": robust,
        "fee_per_contract_est": fee_per_contract,
        "spread_penalty": spread_penalty,
        "disagreement_penalty": disagreement_penalty,
        "proxy_penalty": proxy_penalty,
        "stale_penalty": stale_penalty,
        "quality_penalty": quality_penalty,
    }
