"""Read-only Blockscout API v2 adapter for supported public instances."""
from datetime import datetime, timezone
import re
import time

import httpx


INSTANCES = {
    "ethereum": "https://eth.blockscout.com/api/v2",
    "base": "https://base.blockscout.com/api/v2",
}
_CACHE: dict[tuple[str, str], tuple[float, dict]] = {}


def _normalize(payload: object, counters: object, chain: str, address: str) -> dict:
    if not isinstance(payload, dict):
        raise ValueError("Blockscout returned an invalid address response")
    counts = counters if isinstance(counters, dict) else {}
    def count(name: str) -> int | None:
        value = counts.get(name)
        if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
            return value
        if isinstance(value, str) and value.isdecimal():
            return int(value)
        return None
    transactions = count("transactions_count")
    transfers = count("token_transfers_count")
    return {
        "blockscout_chain": chain,
        "blockscout_address": address,
        "blockscout_is_contract": bool(payload.get("is_contract")),
        "blockscout_contract_verified": bool(payload.get("is_verified")),
        "blockscout_contract_name": str(payload.get("name") or "")[:160],
        "blockscout_proxy_type": str(payload.get("proxy_type") or "")[:80] or None,
        "blockscout_creation_tx_hash": str(payload.get("creation_transaction_hash") or "")[:80] or None,
        "blockscout_indexed_transaction_count": transactions,
        "blockscout_indexed_token_transfer_count": transfers,
        "blockscout_provider": "Blockscout API v2",
        "blockscout_retrieved_at": datetime.now(timezone.utc).isoformat(),
    }


async def fetch_address(client: httpx.AsyncClient, chain: str, address: str) -> dict:
    network = chain.strip().lower()
    base = INSTANCES.get(network)
    if not base or not re.fullmatch(r"0x[a-fA-F0-9]{40}", address):
        raise ValueError("Blockscout supports exact Ethereum/Base EVM addresses only")
    key = (network, address.lower())
    cached = _CACHE.get(key)
    if cached and cached[0] > time.monotonic():
        return dict(cached[1])
    response = await client.get(f"{base}/addresses/{address}")
    response.raise_for_status()
    count_response = await client.get(f"{base}/addresses/{address}/counters")
    count_response.raise_for_status()
    facts = _normalize(response.json(), count_response.json(), network, address)
    _CACHE[key] = (time.monotonic() + 15 * 60, facts)
    if len(_CACHE) > 1024:
        now = time.monotonic()
        for item in [item for item, (until, _) in _CACHE.items() if until <= now]:
            _CACHE.pop(item, None)
    return dict(facts)
