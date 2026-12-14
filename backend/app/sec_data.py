"""Public SEC company-ticker and XBRL facts adapter; requires a real contact User-Agent."""
import asyncio
import re
import time

import httpx


TICKERS_URL = "https://www.sec.gov/files/company_tickers.json"
FACTS_URL = "https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json"
_TICKER_MAP: tuple[float, dict[str, str]] | None = None
_FACT_CACHE: dict[str, tuple[float, dict]] = {}
_SEC_LOCK = asyncio.Lock()
_USER_AGENT_RE = re.compile(r"^[A-Za-z0-9 ._()/+-]{8,180}[^@\s]+@[^@\s]+\.[^@\s]+$")


def valid_sec_user_agent(value: str | None) -> bool:
    return bool(value and "example.com" not in value.lower() and _USER_AGENT_RE.fullmatch(value.strip()))


def _ticker_map(payload: object) -> dict[str, str]:
    if not isinstance(payload, dict):
        raise ValueError("SEC ticker directory returned an invalid document")
    result = {}
    for row in payload.values():
        if not isinstance(row, dict):
            continue
        ticker, cik = str(row.get("ticker") or "").upper(), row.get("cik_str")
        if re.fullmatch(r"[A-Z0-9.^_-]{1,15}", ticker) and isinstance(cik, int) and cik > 0:
            result[ticker] = f"{cik:010d}"
    if not result:
        raise ValueError("SEC ticker directory contained no usable entries")
    return result


def _latest(facts: dict, tags: tuple[str, ...], *, duration: str, units: tuple[str, ...] = ("USD",)) -> dict | None:
    candidates = []
    for tag in tags:
        record = facts.get(tag)
        if not isinstance(record, dict):
            continue
        unit_map = record.get("units") or {}
        for unit in units:
            for value in unit_map.get(unit, []):
                if not isinstance(value, dict) or value.get("form") not in {"10-K", "10-Q", "20-F", "40-F"}:
                    continue
                start = value.get("start")
                if duration == "instant" and start:
                    continue
                if duration == "duration" and not start:
                    continue
                candidates.append((str(value.get("end") or ""), str(value.get("filed") or ""), value, unit))
    if not candidates:
        return None
    _, _, value, unit = max(candidates, key=lambda row: (row[0], row[1]))
    try:
        number = float(value.get("val"))
    except (TypeError, ValueError, OverflowError):
        return None
    if not (number == number and abs(number) < 1e100):
        return None
    return {"value": number, "unit": unit, "period_start": value.get("start"),
            "period_end": value.get("end"), "form": value.get("form"), "filed_at": value.get("filed")}


def normalize_companyfacts(body: object) -> dict:
    if not isinstance(body, dict) or not isinstance(body.get("facts"), dict):
        raise ValueError("SEC companyfacts response was invalid")
    us_gaap = (body.get("facts") or {}).get("us-gaap") or {}
    if not isinstance(us_gaap, dict):
        raise ValueError("SEC companyfacts response had no US-GAAP facts")
    specifications = {
        "revenue": (("RevenueFromContractWithCustomerExcludingAssessedTax", "Revenues", "SalesRevenueNet"), "duration", ("USD",)),
        "net_income": (("NetIncomeLoss", "ProfitLoss"), "duration", ("USD",)),
        "total_assets": (("Assets",), "instant", ("USD",)),
        "total_liabilities": (("Liabilities",), "instant", ("USD",)),
        "cash_and_equivalents": (("CashAndCashEquivalentsAtCarryingValue", "CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents"), "instant", ("USD",)),
        "diluted_eps": (("EarningsPerShareDiluted",), "duration", ("USD / shares", "USD/shares")),
    }
    result = {}
    for name, (tags, kind, units) in specifications.items():
        fact = _latest(us_gaap, tags, duration=kind, units=units)
        if fact:
            result[f"sec_{name}"] = fact
    if not result:
        raise ValueError("SEC companyfacts contained no supported comparable metrics")
    result.update({"sec_cik": str(body.get("cik") or ""),
                   "sec_company_name": str(body.get("entityName") or "")[:200]})
    return result


async def fetch_company_fundamentals(client: httpx.AsyncClient, symbol: str, user_agent: str | None) -> dict:
    global _TICKER_MAP
    ticker = symbol.strip().upper()
    if not re.fullmatch(r"[A-Z0-9.^_-]{1,15}", ticker):
        raise ValueError("Invalid stock ticker")
    if not valid_sec_user_agent(user_agent):
        raise PermissionError("SEC EDGAR requires an operator contact in SEC_EDGAR_USER_AGENT")
    headers = {"User-Agent": user_agent.strip(), "Accept-Encoding": "gzip, deflate", "Accept": "application/json"}
    now = time.monotonic()
    async with _SEC_LOCK:
        if _TICKER_MAP is None or _TICKER_MAP[0] <= now:
            response = await client.get(TICKERS_URL, headers=headers)
            response.raise_for_status()
            _TICKER_MAP = (time.monotonic() + 24 * 60 * 60, _ticker_map(response.json()))
        cik = _TICKER_MAP[1].get(ticker)
        if not cik:
            raise ValueError("Ticker was not found in the SEC company directory")
        cached = _FACT_CACHE.get(cik)
        if cached and cached[0] > time.monotonic():
            return dict(cached[1])
        await asyncio.sleep(0.12)
        response = await client.get(FACTS_URL.format(cik=cik), headers=headers)
        response.raise_for_status()
        facts = normalize_companyfacts(response.json())
        facts["sec_cik"] = cik
        facts["sec_source"] = "SEC EDGAR companyfacts"
        facts["sec_retrieved_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        _FACT_CACHE[cik] = (time.monotonic() + 6 * 60 * 60, facts)
        return dict(facts)
