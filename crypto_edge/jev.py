from __future__ import annotations

from typing import Any
import requests
import math
import threading
import time

from .config import SETTINGS, Settings


class JevCrypto:
    endpoint = "https://openrouter.ai/api/alpha/decisions"

    def __init__(self, settings: Settings = SETTINGS, timeout: float | None = None):
        self.settings = settings
        self.timeout = max(1.0, float(timeout if timeout is not None else settings.jev_timeout_seconds))
        self._rate_lock = threading.Lock()
        self._backoff_until = 0.0

    def _post(self, payload: dict[str, Any]):
        """Honor provider 429s without queuing an already stale fast signal."""
        headers = {
            "Authorization": f"Bearer {self.settings.openrouter_api_key}",
            "Content-Type": "application/json",
            "X-Title": "JEV Crypto Autopilot",
        }
        for attempt in range(3):
            with self._rate_lock:
                wait = max(0.0, self._backoff_until-time.monotonic())
            if wait > 1.0:
                raise RuntimeError("Jev provider rate limit deferred this signal")
            if wait:
                time.sleep(wait)
            response = requests.post(self.endpoint, headers=headers, json=payload, timeout=self.timeout)
            if getattr(response, "status_code", 200) != 429:
                response.raise_for_status()
                return response
            retry_after = response.headers.get("Retry-After") if hasattr(response, "headers") else None
            try:
                delay = max(0.0, float(retry_after)) if retry_after else .2*(2**attempt)
            except (TypeError, ValueError):
                delay = .2*(2**attempt)
            with self._rate_lock:
                self._backoff_until = max(self._backoff_until, time.monotonic()+delay)
            if attempt == 2 or delay > 1.0:
                raise RuntimeError("Jev provider rate limit deferred this signal")
        raise RuntimeError("Jev provider did not accept the decision request")

    def analyze(self, state: dict[str, Any]) -> dict[str, Any]:
        if not self.settings.openrouter_api_key:
            raise RuntimeError("OPENROUTER_API_KEY is not configured")
        questions = {
            "settles_above": {
                "type": "noul",
                "instructions": (
                    "Will this exact Kalshi crypto contract settle YES under the supplied contract_terms and settlement_rule? For between contracts YES requires BOTH bounds, not merely exceeding the lower strike. For less contracts the direction reverses. "
                    "Use the quantitative ensemble, current RTI/proxy state, exchange dispersion, order-book features, momentum, volatility, seconds remaining, and recent Kalshi market state. "
                    "Do not treat the current Kalshi price as truth and do not assume certainty."
                ),
            },
            "preferred_action": {
                "type": "choice",
                "instructions": (
                    "Which action is best supported by the supplied evidence right now? Evaluate the actual YES payoff, executable asks, fees, and uncertainty. Prefer waiting when neither side has positive net value."
                ),
                "criteria": {
                    "buy_yes": "The actual YES outcome offers positive net value at the supplied ask",
                    "buy_no": "The actual NO outcome offers positive net value at the supplied ask",
                    "wait": "Evidence is too balanced, unstable, stale or shock-prone to prefer either side",
                },
            },
            "yes_swing_wins": {
                "type": "noul",
                "instructions": (
                    "Using EXACTLY swing_contract.horizon_seconds, target_move_probability_points and stop_move_probability_points, will the executable YES bid reach entry YES ask plus target (clipped to 0.99) before entry ask minus stop (clipped to 0.01), before the horizon and before market close? Treat timeout without reaching target as failure. Account for range-contract prices being non-monotonic in spot. Use the supplied asset's exact RTI, momentum, volatility, Kalshi trade momentum, spread, order-book imbalance, threshold distance, and time remaining. This is a short-horizon contract-price path question, not a settlement question."
                ),
            },
            "no_swing_wins": {
                "type": "noul",
                "instructions": (
                    "Using EXACTLY swing_contract.horizon_seconds, target_move_probability_points and stop_move_probability_points, will the executable NO bid reach entry NO ask plus target (clipped to 0.99) before entry ask minus stop (clipped to 0.01), before the horizon and before market close? Treat timeout without reaching target as failure. Account for range-contract prices being non-monotonic in spot. Use the supplied asset's exact RTI, momentum, volatility, Kalshi trade momentum, spread, order-book imbalance, threshold distance, and time remaining. This is a short-horizon contract-price path question, not a settlement question."
                ),
            },
            "yes_swing_outcome": {
                "type": "choice",
                "instructions": (
                    "For the exact configured swing_contract and executable YES entry, classify the most likely terminal path. "
                    "Use probabilities across all three outcomes; they are used for fee-adjusted expected P&L, not as a directional slogan."
                ),
                "criteria": {
                    "target_first": "The target bid is reached before the stop and timeout",
                    "stop_first": "The stop bid is reached before the target and timeout",
                    "timeout_inside": "Neither barrier is reached before the exact horizon or market close",
                },
            },
            "no_swing_outcome": {
                "type": "choice",
                "instructions": (
                    "For the exact configured swing_contract and executable NO entry, classify the most likely terminal path. "
                    "Use probabilities across all three outcomes; they are used for fee-adjusted expected P&L, not as a directional slogan."
                ),
                "criteria": {
                    "target_first": "The target bid is reached before the stop and timeout",
                    "stop_first": "The stop bid is reached before the target and timeout",
                    "timeout_inside": "Neither barrier is reached before the exact horizon or market close",
                },
            },
            "scalp_action": {
                "type": "choice",
                "instructions": "Choose the best buy-low/sell-higher contract-price action over the exact supplied horizons. Use range_position, zscore, recovery and pullback across 15/60/300-second windows, coverage, live book depth and trade momentum to distinguish a recovering dip from a continuing decline. A low price alone is not an edge. Require a plausible executable exit above round-trip fees and slippage; do not confuse spot direction with range-contract direction. Code independently checks quotes, fees, spread and risk.",
                "criteria": {
                    "buy_yes": "YES contract price is more likely to rise enough to support an early profitable exit",
                    "buy_no": "NO contract price is more likely to rise enough to support an early profitable exit",
                    "wait": "No clean short-horizon buy-low/sell-higher setup is present",
                },
            },
            "market_regime": {
                "type": "choice",
                "instructions": "Classify the supplied crypto asset's short-horizon regime from its exact RTI, multi-exchange, and momentum evidence.",
                "criteria": {
                    "trend_up": "Persistent upward short-horizon trend",
                    "trend_down": "Persistent downward short-horizon trend",
                    "mean_reverting": "Recent move looks stretched and likely to mean-revert",
                    "chop": "Range-bound/noisy with weak directional persistence",
                    "shock": "Unusually unstable or discontinuous regime where normal short-horizon assumptions are unreliable",
                },
            },
            "setup_quality": {
                "type": "score",
                "instructions": "Rate how clean and decision-useful the directional setup is, independent of Kalshi price.",
                "criteria": [
                    "Very poor / conflicting",
                    "Weak",
                    "Mixed",
                    "Strong",
                    "Very strong / unusually coherent",
                ],
            },
            "data_reliability": {
                "type": "score",
                "instructions": "Rate the reliability of the supplied market state for this settlement forecast, considering RTI-vs-proxy source quality, freshness, cross-exchange agreement and data completeness.",
                "criteria": [
                    "Very unreliable",
                    "Weak",
                    "Adequate",
                    "Strong",
                    "Very strong",
                ],
            },
            "adverse_move_risk": {
                "type": "score",
                "instructions": "Rate the risk that a sudden adverse short-horizon move makes the current directional forecast fail before settlement.",
                "criteria": [
                    "Low",
                    "Below average",
                    "Normal",
                    "Elevated",
                    "Extreme",
                ],
            },
        }
        if state.get("execution_mode") == "jev_direct":
            questions["scalp_action"]["instructions"] += (
                " Use entry_verification.costs_by_side, the recent executable quote path, exact settlement rules, "
                "CF timestamps, multi-exchange agreement and quantitative uncertainty together. "
                "The scout's observed upside is historical evidence, not a probability or a promise of recovery. "
                "A side with missing costs is not tradable. Evaluate stop and timeout losses as well as target upside. "
                "Missing news is unknown risk; do not infer news from price changes. "
                "Prefer WAIT for conflicting, incomplete or shock-prone evidence. Your confidence is not measured trading accuracy."
            )
        policies = []
        for row in state.get("swing_policies") or []:
            if not isinstance(row, dict) or len(policies) >= 4:
                continue
            policy_id = str(row.get("id") or "").strip().lower()
            if not policy_id or policy_id == "configured":
                continue
            policies.append(row)
            for side in ("yes", "no"):
                questions[f"{policy_id}_{side}_swing_wins"] = {
                    "type": "noul",
                    "instructions": (
                        f"For the swing_policies entry id={policy_id}, will the executable {side.upper()} bid reach "
                        "that policy's entry ask plus target before entry ask minus stop, before its exact horizon "
                        "and market close? Timeout is failure. Use the live sequence-checked Kalshi book, ts_ms "
                        "trades, underlying momentum, volatility, imbalance and contract payoff geometry."
                    ),
                }
                questions[f"{policy_id}_{side}_swing_outcome"] = {
                    "type": "choice",
                    "instructions": (
                        f"For swing_policies id={policy_id} and the executable {side.upper()} entry, classify the terminal path. "
                        "Return probabilities across target_first, stop_first, and timeout_inside using that policy's exact barriers and horizon."
                    ),
                    "criteria": {
                        "target_first": "The policy target bid is reached before its stop and timeout",
                        "stop_first": "The policy stop bid is reached before its target and timeout",
                        "timeout_inside": "Neither policy barrier is reached before its horizon or market close",
                    },
                }
        response = self._post({"model": self.settings.jev_model, "state": state, "questions": questions})
        data = response.json()
        answers = data.get("answers") or {}
        if state.get("execution_mode") == "jev_direct":
            # A malformed answer must not become a plausible trade through defaults.
            for name in ("preferred_action", "scalp_action", "market_regime"):
                answer = answers.get(name) or {}
                if answer.get("choice") not in questions[name]["criteria"]:
                    raise ValueError(f"Jev returned missing or invalid choice for {name}")
            for name in ("setup_quality", "data_reliability", "adverse_move_risk"):
                value = float((answers.get(name) or {}).get("score", float("nan")))
                if not math.isfinite(value) or not 0 <= value <= 4:
                    raise ValueError(f"Jev returned missing or invalid score for {name}")
            for name in ("yes_swing_outcome", "no_swing_outcome"):
                probabilities = (answers.get(name) or {}).get("probabilities") or {}
                values = [float(probabilities.get(key, float("nan")))
                          for key in ("target_first", "stop_first", "timeout_inside")]
                if any(not math.isfinite(v) or not 0 <= v <= 1 for v in values) or abs(sum(values)-1) > .01:
                    raise ValueError(f"Jev returned incomplete outcome probabilities for {name}")
        probability_questions = ["settles_above", "yes_swing_wins", "no_swing_wins"] + [
            f"{str(p['id']).lower()}_{side}_swing_wins" for p in policies for side in ("yes", "no")
        ]
        for name in probability_questions:
            value = float((answers.get(name) or {}).get("noul", float("nan")))
            if not math.isfinite(value) or not 0 <= value <= 1:
                raise ValueError(f"Jev returned invalid probability for {name}")
        swing_probabilities = {
            "configured": {
                "yes": float((answers.get("yes_swing_wins") or {}).get("noul", 0.5)),
                "no": float((answers.get("no_swing_wins") or {}).get("noul", 0.5)),
            }
        }
        for p in policies:
            policy_id = str(p["id"]).lower()
            swing_probabilities[policy_id] = {
                side: float((answers.get(f"{policy_id}_{side}_swing_wins") or {}).get("noul", 0.5))
                for side in ("yes", "no")
            }

        def outcome_probabilities(question: str, fallback_target: float) -> dict[str, float]:
            raw = (answers.get(question) or {}).get("probabilities") or {}
            try:
                values = {
                    "target": max(0.0, float(raw.get("target_first", 0.0))),
                    "stop": max(0.0, float(raw.get("stop_first", 0.0))),
                    "timeout": max(0.0, float(raw.get("timeout_inside", 0.0))),
                }
            except (TypeError, ValueError):
                values = {"target": 0.0, "stop": 0.0, "timeout": 0.0}
            total = sum(values.values())
            if total <= 0:
                # Backward-compatible conservative fallback for providers/tests
                # that have not returned the new outcome distribution yet.
                target = min(1.0, max(0.0, float(fallback_target)))
                return {"target": target, "stop": 1.0 - target, "timeout": 0.0, "source": "binary_fallback"}
            return {**{k: v / total for k, v in values.items()}, "source": "jev_choice_distribution"}

        swing_outcomes = {
            "configured": {
                side: outcome_probabilities(
                    f"{side}_swing_outcome", swing_probabilities["configured"][side]
                )
                for side in ("yes", "no")
            }
        }
        for p in policies:
            policy_id = str(p["id"]).lower()
            swing_outcomes[policy_id] = {
                side: outcome_probabilities(
                    f"{policy_id}_{side}_swing_outcome", swing_probabilities[policy_id][side]
                )
                for side in ("yes", "no")
            }
        return {
            "model": data.get("model") or self.settings.jev_model,
            "id": data.get("id"),
            "usage": data.get("usage") or {},
            "p_above": float((answers.get("settles_above") or {}).get("noul", 0.5)),
            "preferred_action": (answers.get("preferred_action") or {}).get("choice"),
            "yes_swing_probability": float((answers.get("yes_swing_wins") or {}).get("noul", 0.5)),
            "no_swing_probability": float((answers.get("no_swing_wins") or {}).get("noul", 0.5)),
            "swing_probabilities": swing_probabilities,
            "swing_outcomes": swing_outcomes,
            "scalp_action": (answers.get("scalp_action") or {}).get("choice"),
            "scalp_probabilities": (answers.get("scalp_action") or {}).get("probabilities") or {},
            "action_probabilities": (answers.get("preferred_action") or {}).get("probabilities") or {},
            "action_confidence": (answers.get("preferred_action") or {}).get("confidence"),
            "regime": (answers.get("market_regime") or {}).get("choice"),
            "regime_probabilities": (answers.get("market_regime") or {}).get("probabilities") or {},
            "regime_confidence": (answers.get("market_regime") or {}).get("confidence"),
            "setup_quality": (answers.get("setup_quality") or {}).get("score"),
            "setup_probabilities": (answers.get("setup_quality") or {}).get("probabilities") or {},
            "data_reliability": (answers.get("data_reliability") or {}).get("score"),
            "reliability_probabilities": (answers.get("data_reliability") or {}).get("probabilities") or {},
            "adverse_move_risk": (answers.get("adverse_move_risk") or {}).get("score"),
            "risk_probabilities": (answers.get("adverse_move_risk") or {}).get("probabilities") or {},
            "raw_answers": answers,
        }
