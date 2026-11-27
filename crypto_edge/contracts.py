"""Resolve the actual YES payoff before asking either model to price it."""
import math


def contract_terms(market):
    kind = market.get("strike_type")
    if kind not in {"between", "greater", "greater_or_equal", "less", "less_or_equal"}:
        raise ValueError(f"Unsupported or missing strike_type: {kind!r}")
    key = "cap_strike" if kind in {"less", "less_or_equal"} else "floor_strike"
    threshold = float(market[key])
    cap = float(market["cap_strike"]) if kind == "between" else None
    if not math.isfinite(threshold) or threshold <= 0:
        raise ValueError("Invalid contract strike")
    if cap is not None and (not math.isfinite(cap) or cap <= threshold):
        raise ValueError("Invalid contract range")
    return {"strike_type": kind, "threshold": threshold, "cap_strike": cap}


def yes_payoff(values, threshold, strike_type="greater_or_equal", cap_strike=None):
    if strike_type == "between":
        if cap_strike is None or cap_strike <= threshold:
            raise ValueError("Range contract requires an upper bound")
        return (values >= threshold) & (values <= cap_strike)
    if strike_type == "greater":
        return values > threshold
    if strike_type == "greater_or_equal":
        return values >= threshold
    if strike_type == "less":
        return values < threshold
    if strike_type == "less_or_equal":
        return values <= threshold
    raise ValueError(f"Unsupported strike_type: {strike_type!r}")
