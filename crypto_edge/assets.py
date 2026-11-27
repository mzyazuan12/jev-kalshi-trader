from __future__ import annotations

import re
from typing import Any


# One registry drives market discovery, CF Benchmarks subscriptions, runtime
# controls, and UI/API reporting.  Every listed asset has a live Kalshi 15-minute
# series and an authenticated CF Benchmarks RTI passthrough as of 2026-09-27.
SUPPORTED_ASSETS: tuple[str, ...] = (
    "BTC",
    "ETH",
    "SOL",
    "XRP",
    "DOGE",
    "BNB",
    "HYPE",
    "NEAR",
    "ZEC",
)

CF_INDEX_BY_ASSET: dict[str, str] = {
    "BTC": "BRTI",
    "ETH": "ETHUSD_RTI",
    "SOL": "SOLUSD_RTI",
    "XRP": "XRPUSD_RTI",
    "DOGE": "DOGEUSD_RTI",
    "BNB": "BNBUSD_RTI",
    "HYPE": "HYPEUSD_RTI",
    "NEAR": "NEARUSD_RTI",
    "ZEC": "ZECUSD_RTI",
}
ASSET_BY_CF_INDEX: dict[str, str] = {index: asset for asset, index in CF_INDEX_BY_ASSET.items()}

DEFAULT_CRYPTO_SERIES: tuple[str, ...] = (
    # The common 15-minute surface is available for all supported assets.
    "KXBTC15M", "KXETH15M", "KXSOL15M", "KXXRP15M", "KXDOGE15M",
    "KXBNB15M", "KXHYPE15M", "KXNEAR15M", "KXZEC15M",
    # Hourly/range families currently returned by the public Kalshi API.
    "KXBTC", "KXBTCD", "KXETH", "KXETHD", "KXSOLD",
    "KXXRP", "KXXRPD", "KXDOGE", "KXDOGED", "KXBNB", "KXBNBD",
    "KXHYPE", "KXHYPED",
)

_ALIASES: dict[str, tuple[str, ...]] = {
    "BTC": ("BTC", "BITCOIN"),
    "ETH": ("ETH", "ETHEREUM", "ETHER"),
    "SOL": ("SOL", "SOLANA"),
    "XRP": ("XRP", "RIPPLE"),
    "DOGE": ("DOGE", "DOGECOIN"),
    "BNB": ("BNB", "BINANCE COIN"),
    "HYPE": ("HYPE", "HYPERLIQUID"),
    "NEAR": ("NEAR", "NEAR PROTOCOL"),
    "ZEC": ("ZEC", "ZCASH", "Z-CASH"),
}


def asset_setting_key(asset: str) -> str:
    asset = str(asset).upper()
    if asset not in SUPPORTED_ASSETS:
        raise ValueError(f"Unsupported crypto asset: {asset}")
    return f"enable_{asset.lower()}"


def asset_of_market(market: dict[str, Any]) -> str | None:
    fields = ("ticker", "event_ticker", "series_ticker", "title", "subtitle")
    text = " ".join(str(market.get(key) or "") for key in fields).upper()
    compact = re.sub(r"[^A-Z0-9]", "", text)

    # Kalshi tickers are the strongest unambiguous signal.
    ticker = str(market.get("ticker") or market.get("event_ticker") or "").upper()
    for asset in sorted(SUPPORTED_ASSETS, key=len, reverse=True):
        if ticker.startswith(f"KX{asset}"):
            return asset

    for asset in SUPPORTED_ASSETS:
        for alias in _ALIASES[asset]:
            alias_compact = re.sub(r"[^A-Z0-9]", "", alias)
            if re.search(rf"(?<![A-Z0-9]){re.escape(alias)}(?![A-Z0-9])", text):
                return asset
            if compact.startswith(f"KX{alias_compact}"):
                return asset
    return None
