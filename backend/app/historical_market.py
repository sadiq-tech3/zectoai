"""Bounded GeckoTerminal pool OHLCV tool and descriptive technical metrics."""
from collections import deque
import asyncio
from datetime import datetime, timezone
import math
import threading
import time

import httpx
import numpy as np
import pandas as pd
from scipy.stats import spearmanr
import statsmodels.api as sm


BASE_URL = "https://api.geckoterminal.com/api/v2"
NETWORKS = {"ethereum": "eth", "bsc": "bsc", "base": "base", "solana": "solana"}
CALLS_PER_MINUTE = 8
CACHE_SECONDS = 15 * 60
_LOCK = threading.Lock()
_CALL_TIMES: deque[float] = deque()
_CACHE: dict[tuple[str, str, str], tuple[float, dict]] = {}
_FETCH_LOCK = asyncio.Lock()


def _allow_request(now: float) -> bool:
    with _LOCK:
        while _CALL_TIMES and now - _CALL_TIMES[0] >= 60:
            _CALL_TIMES.popleft()
        if len(_CALL_TIMES) >= CALLS_PER_MINUTE:
            return False
        _CALL_TIMES.append(now)
        return True


def _finite(value) -> float | None:
    try:
        result = float(value)
        return result if math.isfinite(result) and abs(result) <= 1e100 else None
    except (TypeError, ValueError, OverflowError):
        return None


def _metrics(rows: list[list], token_address: str) -> dict:
    valid = []
    for row in rows[:1000]:
        if not isinstance(row, list) or len(row) < 6:
            continue
        stamp = _finite(row[0])
        opened, high, low, close, volume = (_finite(item) for item in row[1:6])
        if stamp is None or min(opened or 0, high or 0, low or 0, close or 0) <= 0 or volume is None or volume < 0:
            continue
        if high < max(opened, close, low) or low > min(opened, close):
            continue
        valid.append((int(stamp), opened, high, low, close, volume))
    valid.sort(key=lambda item: item[0])
    if not valid:
        raise ValueError("GeckoTerminal returned no valid OHLCV candles")

    frame = pd.DataFrame(valid, columns=("timestamp", "open", "high", "low", "close", "volume"))
    close = frame["close"].astype("float64")
    daily_returns = close.pct_change().replace([np.inf, -np.inf], np.nan).dropna()
    recent_high_index = int(frame["high"].idxmax())
    latest_close = float(close.iloc[-1])

    delta = close.diff()
    gain = delta.clip(lower=0).ewm(alpha=1 / 14, min_periods=14, adjust=False).mean()
    loss = (-delta.clip(upper=0)).ewm(alpha=1 / 14, min_periods=14, adjust=False).mean()
    relative = gain / loss.replace(0, np.nan)
    rsi = 100 - (100 / (1 + relative))
    if len(loss.dropna()) and float(loss.dropna().iloc[-1]) == 0:
        rsi.iloc[-1] = 100.0

    prior_close = close.shift(1)
    true_range = pd.concat((frame["high"] - frame["low"],
                            (frame["high"] - prior_close).abs(),
                            (frame["low"] - prior_close).abs()), axis=1).max(axis=1)
    atr14 = true_range.rolling(14, min_periods=14).mean()
    ema20 = close.ewm(span=20, min_periods=20, adjust=False).mean()
    ema50 = close.ewm(span=50, min_periods=50, adjust=False).mean()

    facts = {
        "historical_provider": "GeckoTerminal Public API v2",
        "historical_token_address": token_address,
        "historical_candle_interval": "1 day",
        "historical_candle_count": int(len(frame)),
        "historical_coverage_start": datetime.fromtimestamp(int(frame.timestamp.iloc[0]), timezone.utc).isoformat(),
        "historical_coverage_end": datetime.fromtimestamp(int(frame.timestamp.iloc[-1]), timezone.utc).isoformat(),
        "historical_high_in_window_usd": float(frame.high.iloc[recent_high_index]),
        "historical_high_in_window_at": datetime.fromtimestamp(int(frame.timestamp.iloc[recent_high_index]), timezone.utc).isoformat(),
        "historical_latest_close_usd": latest_close,
        "historical_lookback_high_is_ath": False,
        "historical_source_retrieved_at": datetime.now(timezone.utc).isoformat(),
    }
    if len(daily_returns) >= 20:
        facts["realized_volatility_20d_annualized_pct"] = float(daily_returns.tail(20).std(ddof=1) * math.sqrt(365) * 100)
    if pd.notna(rsi.iloc[-1]):
        facts["rsi_14"] = float(rsi.iloc[-1])
    if pd.notna(atr14.iloc[-1]) and latest_close > 0:
        facts["atr_14_pct"] = float(atr14.iloc[-1] / latest_close * 100)
    if pd.notna(ema20.iloc[-1]):
        facts["ema_20_usd"] = float(ema20.iloc[-1])
    if pd.notna(ema50.iloc[-1]):
        facts["ema_50_usd"] = float(ema50.iloc[-1])
        facts["ema_20_vs_50_pct"] = float((ema20.iloc[-1] / ema50.iloc[-1] - 1) * 100)
    window = frame.tail(20)
    facts["support_20d_observed_low_usd"] = float(window.low.min())
    facts["resistance_20d_observed_high_usd"] = float(window.high.max())
    if len(frame) >= 20:
        x = np.arange(len(frame), dtype="float64")
        model = sm.OLS(np.log(close.to_numpy()), sm.add_constant(x)).fit(
            cov_type="HAC", cov_kwds={"maxlags": min(5, len(frame) - 1)},
        )
        facts["log_price_trend_slope_pct_per_day"] = float(np.expm1(model.params[1]) * 100)
        facts["log_price_trend_slope_ci95_pct_per_day"] = [
            float(np.expm1(value) * 100) for value in model.conf_int(alpha=0.05)[1]
        ]
        facts["trend_regression_r_squared_descriptive"] = float(model.rsquared)
    paired = pd.concat((daily_returns.abs().rename("absolute_return"),
                        frame.volume.pct_change().replace([np.inf, -np.inf], np.nan).rename("volume_change")), axis=1).dropna()
    if len(paired) >= 20 and paired.volume_change.nunique() > 1:
        result = spearmanr(paired.absolute_return, paired.volume_change)
        if math.isfinite(float(result.statistic)):
            facts["absolute_return_volume_change_spearman"] = float(result.statistic)
            facts["absolute_return_volume_change_sample_count"] = int(len(paired))
    return facts


async def fetch_historical_metrics(client: httpx.AsyncClient, fields: dict) -> dict:
    chain = str(fields.get("chain") or "").lower()
    network = NETWORKS.get(chain)
    pool = str(fields.get("pair_address") or "").strip()
    token = str(fields.get("token_address") or "").strip()
    if not network or not pool or not token:
        raise ValueError("Exact supported chain, pair and token addresses are required")
    key = (network, pool.lower() if network != "solana" else pool,
           token.lower() if network != "solana" else token)
    cached = _CACHE.get(key)
    if cached and cached[0] > time.monotonic():
        return dict(cached[1])
    async with _FETCH_LOCK:
        now = time.monotonic()
        cached = _CACHE.get(key)
        if cached and cached[0] > now:
            return dict(cached[1])
        if not _allow_request(now):
            raise RuntimeError("GeckoTerminal public request budget is temporarily exhausted")
        response = await client.get(
            f"{BASE_URL}/networks/{network}/pools/{pool}/ohlcv/day",
            params={"aggregate": 1, "limit": 180, "currency": "usd", "token": token},
            headers={"Accept": "application/json;version=20230203", "User-Agent": "Zecto/1.0 market research"},
        )
        if response.status_code == 429:
            raise RuntimeError("GeckoTerminal rate limit reached")
        response.raise_for_status()
        payload = response.json()
        rows = (((payload.get("data") or {}).get("attributes") or {}).get("ohlcv_list")) if isinstance(payload, dict) else None
        if not isinstance(rows, list):
            raise ValueError("GeckoTerminal returned an invalid OHLCV response")
        result = _metrics(rows, token)
        _CACHE[key] = (time.monotonic() + CACHE_SECONDS, result)
        if len(_CACHE) > 512:
            expired = [item for item, (deadline, _) in _CACHE.items() if deadline <= time.monotonic()]
            for item in expired:
                _CACHE.pop(item, None)
        return dict(result)
