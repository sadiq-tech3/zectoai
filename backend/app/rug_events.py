"""Conservative, process-local rolling market-change signals; never confirms rug pulls."""
from collections import defaultdict, deque
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import threading
import time


WINDOW_SECONDS = 60 * 60
MIN_SAMPLE_GAP_SECONDS = 60
MAX_PAIRS = 1024
_LOCK = threading.Lock()
_SAMPLES: dict[tuple[str, str], deque[tuple[float, Decimal, Decimal]]] = defaultdict(deque)


def _positive_decimal(value) -> Decimal | None:
    try:
        result = Decimal(str(value))
        return result if result.is_finite() and result > 0 else None
    except (InvalidOperation, ValueError, TypeError):
        return None


def observe_market_sample(observation: dict, *, now: float | None = None) -> dict:
    """Compare a current pair sample to the oldest usable sample from the last hour."""
    chain = str(observation.get("chain") or "").lower()
    pair = str(observation.get("pair_address") or "").strip()
    token = str(observation.get("token_address") or "").strip()
    price = _positive_decimal(observation.get("price_usd"))
    liquidity = _positive_decimal(observation.get("liquidity_usd"))
    if not chain or not pair or not token or price is None or liquidity is None:
        return {"rug_event_status": "unavailable", "rug_event_confirmed": False,
                "rug_event_missing_inputs": [key for key, value in (
                    ("chain", chain), ("pair_address", pair), ("token_address", token),
                    ("price_usd", price), ("liquidity_usd", liquidity)) if not value],
                "rug_event_provider": "DexScreener repeated pair observations"}

    current_time = time.monotonic() if now is None else now
    key = (chain, pair.lower())
    with _LOCK:
        samples = _SAMPLES[key]
        while samples and current_time - samples[0][0] > WINDOW_SECONDS:
            samples.popleft()
        baseline = next((sample for sample in samples
                         if current_time - sample[0] >= MIN_SAMPLE_GAP_SECONDS), None)
        samples.append((current_time, price, liquidity))
        if len(samples) > 24:
            while len(samples) > 24:
                samples.popleft()
        if len(_SAMPLES) > MAX_PAIRS:
            oldest = sorted(_SAMPLES, key=lambda item: _SAMPLES[item][-1][0] if _SAMPLES[item] else float("-inf"))
            for stale_key in oldest[:len(_SAMPLES) - MAX_PAIRS]:
                if stale_key != key:
                    _SAMPLES.pop(stale_key, None)

    result = {"rug_event_status": "monitoring", "rug_event_confirmed": False,
              "rug_event_provider": "DexScreener repeated pair observations",
              "rug_event_observed_at": datetime.now(timezone.utc).isoformat(),
              "rug_event_window_seconds": WINDOW_SECONDS,
              "rug_event_samples_in_window": len(samples),
              "rug_event_limitation": "Process-local rolling coverage; restarts reset history, and pool metrics do not prove intent or chain-level liquidity ownership."}
    if baseline is None:
        result["rug_event_missing_inputs"] = ["a repeat observation at least 60 seconds apart"]
        return result

    baseline_price, baseline_liquidity = baseline[1], baseline[2]
    liquidity_drop = (1 - liquidity / baseline_liquidity) * Decimal(100)
    price_drop = (1 - price / baseline_price) * Decimal(100)
    result.update({
        "rug_event_baseline_liquidity_usd": str(baseline_liquidity),
        "rug_event_current_liquidity_usd": str(liquidity),
        "rug_event_liquidity_drop_pct": str(liquidity_drop.quantize(Decimal("0.01"))),
        "rug_event_price_drop_pct": str(price_drop.quantize(Decimal("0.01"))),
        "rug_event_baseline_age_seconds": int(current_time - baseline[0]),
        "rug_event_missing_inputs": [],
    })
    if liquidity_drop >= Decimal("80") and price_drop >= Decimal("50"):
        result["rug_event_status"] = "suspected_liquidity_pull"
        result["rug_event_limitation"] = (
            "Suspected signal only: simultaneous provider-reported pool liquidity and price drops exceeded thresholds. "
            "This is not a confirmed rug pull; provider error, migration, market stress, or other causes remain possible."
        )
    elif liquidity_drop >= Decimal("50"):
        result["rug_event_status"] = "liquidity_withdrawal_signal"
    elif price_drop >= Decimal("50"):
        result["rug_event_status"] = "price_crash_signal"
    return result
