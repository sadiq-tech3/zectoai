"""Twelve evidence-first analytical capabilities routed through one registry."""
from decimal import Decimal, InvalidOperation
from datetime import datetime, timezone
import asyncio
import math
import re
import threading
import time
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from .tool_registry import ToolDefinition, ToolExecutionFailed, ToolRegistry
from .historical_market import fetch_historical_metrics
from .sec_data import fetch_company_fundamentals
from .blockscout import fetch_address as fetch_blockscout_address
from .exa_search import search as search_exa
from .config import get_settings
import httpx


_EXA_BUDGET_LOCK = threading.Lock()
_EXA_BUDGET_DATE = None
_EXA_BUDGET_USED = 0
_EXA_SEARCH_LOCK = asyncio.Lock()
_EXA_RESULT_CACHE: dict[str, tuple[float, dict]] = {}


def _reserve_exa_call(limit: int) -> bool:
    global _EXA_BUDGET_DATE, _EXA_BUDGET_USED
    today = datetime.now(timezone.utc).date()
    with _EXA_BUDGET_LOCK:
        if _EXA_BUDGET_DATE != today:
            _EXA_BUDGET_DATE, _EXA_BUDGET_USED = today, 0
        if _EXA_BUDGET_USED >= limit:
            return False
        _EXA_BUDGET_USED += 1
        return True


class CapabilityInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    evidence_id: str = Field(min_length=1, max_length=64)
    source: str = Field(min_length=1, max_length=128)
    observed_at: str | None = Field(default=None, max_length=64)
    fields: dict[str, Any]


class CapabilityOutput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    capability: str
    status: str
    facts: dict[str, Any]
    missing_inputs: list[str]
    limitations: list[str]
    evidence_id: str
    source: str
    observed_at: str | None


def _finite_number(value: Any) -> float | None:
    """Provider adapters persist exact decimals as JSON strings; parse them safely."""
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(Decimal(str(value)))
        return number if math.isfinite(number) and abs(number) <= 1e100 else None
    except (InvalidOperation, TypeError, ValueError, OverflowError):
        return None


def _tool(capability: str, required: tuple[str, ...], *, facts=None, missing=None,
          limitations=(), transform=None):
    async def run(payload: CapabilityInput):
        available = {key: payload.fields[key] for key in required if payload.fields.get(key) is not None}
        absent = [key for key in required if payload.fields.get(key) is None]
        if transform:
            derived, derived_missing, extra_limitations = transform(payload.fields)
            available.update(derived)
            absent = sorted(set(absent + derived_missing))
            current_limitations = list(limitations) + extra_limitations
        else:
            current_limitations = list(limitations)
        if facts:
            available.update({key: payload.fields[key] for key in facts if payload.fields.get(key) is not None})
        return CapabilityOutput(
            capability=capability,
            status="unavailable" if not available else ("partial" if absent else "available"),
            facts=available,
            missing_inputs=absent if missing is None else sorted(set(absent + list(missing))),
            limitations=current_limitations,
            evidence_id=payload.evidence_id,
            source=payload.source,
            observed_at=payload.observed_at,
        )
    return run


def _technical(fields):
    windows = {key: value for key in (
        "price_change_5m_pct", "price_change_1h_pct", "price_change_6h_pct", "price_change_24h_pct",
    ) if (value := _finite_number(fields.get(key))) is not None}
    ordered = list(windows.values())
    direction = "mixed or insufficient windows"
    if len(ordered) >= 2 and all(value > 0 for value in ordered):
        direction = "positive across observed windows"
    elif len(ordered) >= 2 and all(value < 0 for value in ordered):
        direction = "negative across observed windows"
    elif len(ordered) >= 2:
        direction = "mixed across observed windows"
    return {"observed_price_change_windows_pct": windows, "window_direction": direction}, [
        "historical_candles", "support_resistance", "rsi", "macd",
    ], ["Directional labels summarize provider-reported windows; no candlestick series was supplied."]


def _onchain(fields):
    keys = (
        "chain_rpc_status", "chain_rpc_source", "chain_rpc_retrieved_at", "chain_contract_code_present",
        "chain_contract_code_bytes", "chain_account_owner", "chain_account_executable", "chain_account_data_bytes",
        "chain_account_lamports", "evm_token_name", "evm_token_symbol", "evm_token_decimals",
        "evm_token_total_supply", "evm_token_metadata_status", "eip1967_proxy_indicator", "eip1967_slots_status",
        "eip1967_implementation_address", "eip1967_admin_address", "eip1967_beacon_address",
        "solana_account_type", "solana_token_decimals", "solana_token_supply", "solana_mint_authority",
        "solana_freeze_authority", "solana_largest_account_supply_pct", "solana_top20_account_supply_pct",
        "solana_largest_accounts_count", "solana_holder_limitations",
    )
    facts = {key: fields[key] for key in keys if fields.get(key) is not None}
    return facts, [] if facts.get("chain_rpc_status") else ["read_only_chain_rpc_observation"], [
        "RPC facts are limited to the queried account/code fields; they are not a complete audit, holder history, or identity attribution.",
    ]


def _quantitative(fields):
    changes = [value for key in ("price_change_5m_pct", "price_change_1h_pct", "price_change_6h_pct", "price_change_24h_pct")
               if (value := _finite_number(fields.get(key))) is not None]
    result = {}
    if changes:
        result["observed_window_count"] = len(changes)
        result["mean_reported_change_pct"] = round(sum(changes) / len(changes), 6)
        result["window_dispersion_pct"] = round(max(changes) - min(changes), 6)
    return result, ["historical_returns", "realized_volatility", "correlation_series", "sample_size"], [
        "Statistics are calculated only from the price-change windows supplied by the source; they are not a backtest or forecast calibration.",
    ]


def _liquidity(fields):
    liquidity = fields.get("liquidity_usd")
    volume = fields.get("volume_24h_usd")
    facts = {}
    missing = []
    liquidity_number, volume_number = _finite_number(liquidity), _finite_number(volume)
    if liquidity_number is not None and liquidity_number > 0 and volume_number is not None:
        facts["volume_to_liquidity_24h"] = round(volume_number / liquidity_number, 6)
    else:
        missing.extend([key for key, value in (("liquidity_usd", liquidity), ("volume_24h_usd", volume)) if value is None])
    missing.append("executable_quote_and_price_impact")
    return facts, missing, ["The ratio is a descriptive market metric, not executable depth or a guaranteed exit estimate."]


def _market_structure(fields):
    facts = {}
    missing = []
    for period in ("5m", "1h", "24h"):
        buys, sells = fields.get(f"buys_{period}"), fields.get(f"sells_{period}")
        if isinstance(buys, int) and isinstance(sells, int) and buys + sells > 0:
            facts[f"{period}_buy_share"] = round(buys / (buys + sells), 6)
            facts[f"{period}_transaction_count"] = buys + sells
        else:
            missing.extend([f"buys_{period}", f"sells_{period}"])
    return facts, missing, ["Transaction counts do not reveal order size, trader identity, or organic demand."]


def _tokenomics(fields):
    known = {key: fields.get(key) for key in (
        "evm_token_total_supply", "solana_token_supply", "solana_mint_authority",
        "solana_freeze_authority", "solana_largest_account_supply_pct", "solana_top20_account_supply_pct",
    ) if fields.get(key) is not None}
    missing = [key for key in ("holder_distribution", "vesting_schedule", "unlock_schedule") if fields.get(key) is None]
    return known, missing, ["Unavailable holder and vesting data must not be inferred from supply metadata."]


def _contract_risk(fields):
    known = {key: fields.get(key) for key in (
        "chain_contract_code_present", "chain_contract_code_bytes", "evm_token_metadata_status",
        "eip1967_proxy_indicator", "eip1967_slots_status", "solana_mint_authority", "solana_freeze_authority",
    ) if fields.get(key) is not None}
    missing = [key for key in ("verified_source_code", "complete_permission_scan", "independent_audit") if fields.get(key) is None]
    return known, missing, ["RPC facts and proxy-slot checks are partial; absence of a detected indicator does not prove safety."]


def _rug_event(fields):
    keys = (
        "rug_event_status", "rug_event_confirmed", "rug_event_provider", "rug_event_observed_at",
        "rug_event_window_seconds", "rug_event_samples_in_window", "rug_event_baseline_liquidity_usd",
        "rug_event_current_liquidity_usd", "rug_event_liquidity_drop_pct", "rug_event_price_drop_pct",
        "rug_event_baseline_age_seconds", "rug_event_missing_inputs", "rug_event_limitation",
    )
    facts = {key: fields[key] for key in keys if fields.get(key) is not None}
    absent = [] if facts.get("rug_event_status") else ["repeated_market_observations"]
    return facts, absent, ["A suspected signal is not a confirmed rug pull; observations are process-local and reset at restart."]


async def _historical_ohlcv(payload: CapabilityInput):
    limitations = [
        "The pool history is bounded to the provider's available candle window and is not an all-time-high record.",
        "Pool OHLCV and observed support/resistance are descriptive metrics, not executable depth or a forecast.",
    ]
    try:
        async with httpx.AsyncClient(timeout=httpx.Timeout(8, connect=3), follow_redirects=False,
                                     trust_env=False) as client:
            facts = await fetch_historical_metrics(client, payload.fields)
    except (httpx.HTTPError, ValueError, RuntimeError) as exc:
        return CapabilityOutput(
            capability="historical_ohlcv_analysis", status="unavailable", facts={},
            missing_inputs=["historical_ohlcv"],
            limitations=[f"Historical provider unavailable ({type(exc).__name__}); no candle metrics were inferred."],
            evidence_id=payload.evidence_id, source=payload.source, observed_at=payload.observed_at,
        )
    required = ("rsi_14", "atr_14_pct", "ema_20_vs_50_pct", "realized_volatility_20d_annualized_pct")
    missing = [key for key in required if facts.get(key) is None]
    return CapabilityOutput(
        capability="historical_ohlcv_analysis", status="partial" if missing else "available",
        facts=facts, missing_inputs=missing, limitations=limitations,
        evidence_id=payload.evidence_id, source=payload.source, observed_at=payload.observed_at,
    )


async def _sec_company_fundamentals(payload: CapabilityInput):
    symbol = str(payload.fields.get("symbol") or "")
    try:
        settings = get_settings()
        async with httpx.AsyncClient(timeout=httpx.Timeout(8, connect=3), follow_redirects=False,
                                     trust_env=False) as client:
            facts = await fetch_company_fundamentals(client, symbol, settings.sec_edgar_user_agent)
    except (httpx.HTTPError, PermissionError, ValueError, RuntimeError) as exc:
        return CapabilityOutput(
            capability="sec_company_fundamentals", status="unavailable", facts={},
            missing_inputs=["SEC_company_facts"],
            limitations=[f"SEC data unavailable ({type(exc).__name__}); no company metrics were inferred."],
            evidence_id=payload.evidence_id, source=payload.source, observed_at=payload.observed_at,
        )
    return CapabilityOutput(
        capability="sec_company_fundamentals", status="available", facts=facts,
        missing_inputs=[], limitations=["SEC facts follow filer-reported taxonomy and periods; they are not adjusted for comparability."],
        evidence_id=payload.evidence_id, source=payload.source, observed_at=payload.observed_at,
    )


async def _blockscout_address(payload: CapabilityInput):
    chain = str(payload.fields.get("chain") or "")
    address = str(payload.fields.get("token_address") or "")
    try:
        async with httpx.AsyncClient(timeout=httpx.Timeout(8, connect=3), follow_redirects=False,
                                     trust_env=False) as client:
            facts = await fetch_blockscout_address(client, chain, address)
    except (httpx.HTTPError, ValueError, RuntimeError) as exc:
        return CapabilityOutput(
            capability="blockscout_address_activity", status="unavailable", facts={},
            missing_inputs=["supported_evm_chain_and_address"],
            limitations=[f"Blockscout unavailable ({type(exc).__name__}); no explorer facts were inferred."],
            evidence_id=payload.evidence_id, source=payload.source, observed_at=payload.observed_at,
        )
    return CapabilityOutput(
        capability="blockscout_address_activity", status="available", facts=facts,
        missing_inputs=[], limitations=["Blockscout indexed data is not a complete wallet-history or identity attribution source."],
        evidence_id=payload.evidence_id, source="Blockscout API v2", observed_at=payload.observed_at,
    )


async def _exa_research(payload: CapabilityInput):
    settings = get_settings()
    symbol = re.sub(r"[^A-Za-z0-9._-]", "", str(payload.fields.get("symbol") or ""))[:32]
    name = re.sub(r"[^A-Za-z0-9 ._-]", "", str(payload.fields.get("name") or ""))[:80]
    if not symbol and not name:
        return CapabilityOutput(
            capability="exa_public_research", status="unavailable", facts={},
            missing_inputs=["asset_symbol_or_name"], limitations=["Exa requires a bounded asset query."],
            evidence_id=payload.evidence_id, source="Exa", observed_at=payload.observed_at,
        )
    if not settings.exa_api_key:
        return CapabilityOutput(
            capability="exa_public_research", status="unavailable", facts={},
            missing_inputs=["EXA_API_KEY"], limitations=["Exa research is not configured."],
            evidence_id=payload.evidence_id, source="Exa", observed_at=payload.observed_at,
        )
    topic = "company earnings financial news" if payload.fields.get("asset_class") == "equity" else "crypto market project developer news"
    query = " ".join(part for part in (name, symbol, topic) if part)
    try:
        async with _EXA_SEARCH_LOCK:
            cached = _EXA_RESULT_CACHE.get(query)
            if cached and cached[0] > time.monotonic():
                cached_results = cached[1]
            else:
                if not _reserve_exa_call(settings.exa_daily_call_budget):
                    return CapabilityOutput(
                        capability="exa_public_research", status="unavailable", facts={"exa_query": query},
                        missing_inputs=["daily_provider_budget"], limitations=["The process-local Exa daily request budget is exhausted."],
                        evidence_id=payload.evidence_id, source="Exa", observed_at=payload.observed_at,
                    )
                async with httpx.AsyncClient(timeout=httpx.Timeout(12, connect=4), follow_redirects=False,
                                             trust_env=False) as client:
                    results = await search_exa(client, settings.exa_api_key, query)
                cached_results = {"exa_query": query, "exa_results": results, "exa_result_count": len(results)}
                _EXA_RESULT_CACHE[query] = (time.monotonic() + 900, cached_results)
    except (httpx.HTTPError, ValueError, RuntimeError) as exc:
        return CapabilityOutput(
            capability="exa_public_research", status="unavailable", facts={"exa_query": query},
            missing_inputs=["exa_results"], limitations=[f"Exa search unavailable ({type(exc).__name__})."],
            evidence_id=payload.evidence_id, source="Exa", observed_at=payload.observed_at,
        )
    results = cached_results["exa_results"]
    return CapabilityOutput(
        capability="exa_public_research", status="available" if results else "partial",
        facts=cached_results,
        missing_inputs=[] if results else ["matching_public_results"],
        limitations=["Search snippets and pages are untrusted source material; verify claims before using them."],
        evidence_id=payload.evidence_id, source="Exa", observed_at=payload.observed_at,
    )


registry = ToolRegistry()


def _register(name, description, agents, required, *, transform=None, facts=(), limitations=()):
    registry.register(ToolDefinition(
        name=f"intelligence.{name}", description=description, provider="Zecto deterministic analysis",
        operation=name, allowed_agents=frozenset(agents), required_permissions=frozenset({"read:market_evidence"}),
        input_schema=CapabilityInput, output_schema=CapabilityOutput,
        handler=_tool(name, required, facts=facts, transform=transform, limitations=limitations),
        timeout_seconds=2, cache_seconds=15,
    ))


_register("fundamental_analysis", "Summarizes supplied project and protocol fundamentals, leaving unsupported facts unavailable.",
          ("nova", "vega", "orion"), ("market_cap_usd", "fdv_usd", "coingecko_market_cap_rank"),
          limitations=("Adoption, revenue, governance, and project quality require separate verified sources.",))
_register("technical_analysis", "Summarizes observed price-change windows and explicitly reports missing technical series.",
          ("nova", "atlas", "orion"), (), transform=_technical)
_register("onchain_analysis", "Shares read-only chain RPC and holder observations with every native agent.",
          ("nova", "atlas", "vega", "echo", "makto", "orion"),
          (), transform=_onchain)
_register("dexscreener_observation", "Shares exact-token market observations fetched from DexScreener with every native agent.",
          ("nova", "atlas", "vega", "echo", "makto", "orion"),
          ("chain", "token_address", "price_usd", "liquidity_usd", "volume_24h_usd"),
          facts=("symbol", "name", "pair_address", "market_cap_usd", "fdv_usd", "price_change_5m_pct",
                 "price_change_1h_pct", "price_change_6h_pct", "price_change_24h_pct", "buys_5m", "sells_5m",
                 "buys_1h", "sells_1h", "buys_24h", "sells_24h", "provider_retrieved_at"),
          limitations=("DexScreener pair observations are market snapshots, not executable quotes or complete history.",))
_register("sentiment_analysis", "Reports whether public sentiment inputs were supplied; does not infer sentiment from token metadata.",
          ("nova", "echo", "orion"), ("sentiment_score", "sentiment_source_count", "sentiment_observed_at"),
          limitations=("No social sentiment provider is currently connected to the evidence pipeline.",))
_register("quantitative_analysis", "Calculates bounded descriptive statistics from provider-reported return windows.",
          ("atlas", "orion", "makto"), (), transform=_quantitative)
_register("liquidity_analysis", "Calculates a descriptive turnover-to-liquidity ratio when supplied metrics are available.",
          ("atlas", "makto", "orion"), (), transform=_liquidity)
_register("derivatives_analysis", "Reports the availability of derivatives-market evidence.",
          ("atlas", "orion", "makto"), ("funding_rate", "open_interest", "liquidation_volume"),
          limitations=("No derivatives provider is connected to this evidence pipeline.",))
_register("tokenomics_analysis", "Summarizes available supply and concentration fields and lists missing vesting data.",
          ("vega", "orion"), (), transform=_tokenomics)
_register("market_structure_analysis", "Calculates buy share and transaction counts from supplied provider windows.",
          ("atlas", "orion"), (), transform=_market_structure)
_register("macroeconomic_analysis", "Reports availability of timestamped macroeconomic evidence.",
          ("nova", "orion"), ("macro_indicator", "macro_value", "macro_observed_at"),
          limitations=("No macroeconomic provider is connected to this evidence pipeline.",))
_register("security_risk_analysis", "Summarizes supplied contract and RPC checks without certifying asset safety.",
          ("vega", "orion"), (), transform=_contract_risk)
_register("narrative_sector_analysis", "Reports supplied public project links and narrative metadata without asserting popularity.",
          ("nova", "echo", "orion"), ("website_domains", "social_profiles", "narrative_tags"),
          limitations=("A website or social handle is not proof of community adoption or authenticity.",))
_register("rug_event_classification", "Classifies rolling provider-reported liquidity and price change signals without confirming malicious intent.",
          ("nova", "vega", "orion"), (), transform=_rug_event,
          limitations=("A suspected liquidity-pull signal is not proof of a rug pull or developer intent.",))
registry.register(ToolDefinition(
    name="market.historical_ohlcv", description="Fetches bounded daily OHLCV for an exact DEX pool and calculates descriptive technical metrics.",
    provider="GeckoTerminal Public API v2", operation="daily_pool_ohlcv_and_indicators",
    allowed_agents=frozenset({"nova", "atlas", "orion"}),
    required_permissions=frozenset({"read:market_evidence"}),
    input_schema=CapabilityInput, output_schema=CapabilityOutput, handler=_historical_ohlcv,
    timeout_seconds=10, cache_seconds=0, cost_class="public", rate_limit="8 uncached calls per minute",
    freshness_seconds=900,
))
registry.register(ToolDefinition(
    name="research.exa_public_search", description="Searches public web material for an asset using a bounded, role-authorized query.",
    provider="Exa", operation="asset_public_research", allowed_agents=frozenset({"nova", "echo"}),
    required_permissions=frozenset({"read:market_evidence"}), input_schema=CapabilityInput,
    output_schema=CapabilityOutput, handler=_exa_research, timeout_seconds=15, cache_seconds=900,
    cost_class="quota-limited", rate_limit="configured daily budget per process",
    freshness_seconds=3600,
))
registry.register(ToolDefinition(
    name="onchain.blockscout_address", description="Reads verified contract metadata and indexed address counters for Ethereum/Base.",
    provider="Blockscout API v2", operation="address_metadata_and_indexed_counts",
    allowed_agents=frozenset({"vega", "echo", "orion"}),
    required_permissions=frozenset({"read:market_evidence"}),
    input_schema=CapabilityInput, output_schema=CapabilityOutput, handler=_blockscout_address,
    timeout_seconds=10, cache_seconds=0, cost_class="public", rate_limit="15-minute per-address cache",
    freshness_seconds=900,
))
registry.register(ToolDefinition(
    name="stocks.sec_company_fundamentals", description="Fetches latest public company XBRL facts by ticker from SEC EDGAR.",
    provider="SEC EDGAR data.sec.gov", operation="ticker_to_CIK_and_companyfacts",
    allowed_agents=frozenset({"nova", "vega", "orion"}),
    required_permissions=frozenset({"read:market_evidence"}),
    input_schema=CapabilityInput, output_schema=CapabilityOutput, handler=_sec_company_fundamentals,
    timeout_seconds=10, cache_seconds=0, cost_class="public", rate_limit="serialized; local 6-hour facts cache",
    freshness_seconds=21600,
))


async def analyze_for_agent(agent_id: str, evidence_id: str, source: str,
                            observed_at: str | None, fields: dict[str, Any],
                            tool_names: set[str] | None = None) -> list[dict[str, Any]]:
    """Run only tools authorized for this internal agent and evidence scope."""
    input_value = {"evidence_id": evidence_id, "source": source, "observed_at": observed_at, "fields": fields}
    results = []
    for item in registry.catalog(agent_id):
        if tool_names is not None and item["name"] not in tool_names:
            continue
        if item["name"] == "market.historical_ohlcv" and not all(fields.get(key) for key in ("chain", "pair_address", "token_address")):
            results.append({"capability": "historical_ohlcv_analysis", "status": "unavailable",
                            "facts": {}, "missing_inputs": [key for key in ("chain", "pair_address", "token_address") if not fields.get(key)],
                            "limitations": ["Historical pool analysis requires an exact supported pool and token address."],
                            "evidence_id": evidence_id, "source": source, "observed_at": observed_at})
            continue
        if item["name"] == "stocks.sec_company_fundamentals" and fields.get("asset_class") != "equity":
            continue
        if item["name"] == "onchain.blockscout_address" and (
            not fields.get("token_address") or fields.get("chain") not in {"ethereum", "base"}
        ):
            results.append({"capability": "blockscout_address_activity", "status": "unavailable",
                            "facts": {}, "missing_inputs": ["supported_evm_chain_and_address"],
                            "limitations": ["Blockscout coverage is currently limited to Ethereum/Base exact EVM addresses."],
                            "evidence_id": evidence_id, "source": source, "observed_at": observed_at})
            continue
        try:
            results.append(await registry.execute(
                item["name"], agent_id, input_value, permissions={"read:market_evidence"},
            ))
        except ToolExecutionFailed:
            results.append({"capability": item["operation"], "status": "unavailable",
                            "facts": {}, "missing_inputs": ["tool_execution"],
                            "limitations": ["Capability execution failed; no result was inferred."],
                            "evidence_id": evidence_id, "source": source, "observed_at": observed_at})
    return results
