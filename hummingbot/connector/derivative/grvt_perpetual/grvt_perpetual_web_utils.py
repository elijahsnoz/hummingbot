from typing import Any, Callable, Dict, Optional

import hummingbot.connector.derivative.grvt_perpetual.grvt_perpetual_constants as CONSTANTS
from hummingbot.connector.time_synchronizer import TimeSynchronizer
from hummingbot.core.api_throttler.async_throttler import AsyncThrottler
from hummingbot.core.web_assistant.auth import AuthBase
from hummingbot.core.web_assistant.connections.data_types import RESTRequest
from hummingbot.core.web_assistant.rest_pre_processors import RESTPreProcessorBase
from hummingbot.core.web_assistant.web_assistants_factory import WebAssistantsFactory


class GrvtPerpetualRESTPreProcessor(RESTPreProcessorBase):

    async def pre_process(self, request: RESTRequest) -> RESTRequest:
        if request.headers is None:
            request.headers = {}
        request.headers["Content-Type"] = "application/json"  # type: ignore
        return request


def public_rest_url(path_url: str, domain: str = CONSTANTS.DOMAIN) -> str:
    """Build URL for public (market data) endpoints."""
    if domain == CONSTANTS.DOMAIN:
        base_url = CONSTANTS.MARKET_DATA_BASE_URL
    else:
        base_url = CONSTANTS.TESTNET_MARKET_DATA_BASE_URL
    return base_url + path_url


def private_rest_url(path_url: str, domain: str = CONSTANTS.DOMAIN) -> str:
    """Build URL for private (trading) endpoints."""
    if domain == CONSTANTS.DOMAIN:
        base_url = CONSTANTS.PERPETUAL_BASE_URL
    else:
        base_url = CONSTANTS.TESTNET_BASE_URL
    return base_url + path_url


def auth_url(domain: str = CONSTANTS.DOMAIN) -> str:
    """Build URL for authentication endpoint."""
    if domain == CONSTANTS.DOMAIN:
        return CONSTANTS.AUTH_BASE_URL
    else:
        return CONSTANTS.TESTNET_AUTH_BASE_URL


def wss_url(domain: str = CONSTANTS.DOMAIN) -> str:
    """Build WebSocket URL for public market data streams."""
    if domain == CONSTANTS.DOMAIN:
        return CONSTANTS.PERPETUAL_WS_URL
    else:
        return CONSTANTS.TESTNET_WS_URL


def trade_wss_url(domain: str = CONSTANTS.DOMAIN) -> str:
    """Build WebSocket URL for private trading streams."""
    if domain == CONSTANTS.DOMAIN:
        return CONSTANTS.PERPETUAL_TRADE_WS_URL
    else:
        return CONSTANTS.TESTNET_TRADE_WS_URL


def build_api_factory(
        throttler: Optional[AsyncThrottler] = None,
        time_synchronizer: Optional[TimeSynchronizer] = None,
        domain: str = CONSTANTS.DOMAIN,
        time_provider: Optional[Callable] = None,
        auth: Optional[AuthBase] = None) -> WebAssistantsFactory:
    throttler = throttler or create_throttler()
    api_factory = WebAssistantsFactory(
        throttler=throttler,
        auth=auth,
        rest_pre_processors=[
            GrvtPerpetualRESTPreProcessor(),
        ])
    return api_factory


def build_api_factory_without_time_synchronizer_pre_processor(throttler: AsyncThrottler) -> WebAssistantsFactory:
    api_factory = WebAssistantsFactory(
        throttler=throttler,
        rest_pre_processors=[GrvtPerpetualRESTPreProcessor()])
    return api_factory


def create_throttler() -> AsyncThrottler:
    return AsyncThrottler(CONSTANTS.RATE_LIMITS)


def is_exchange_information_valid(rule: Dict[str, Any]) -> bool:
    """
    Verifies if a trading pair is enabled to operate with based on its exchange information.

    GRVT instruments for perpetuals follow the pattern: BTC_USDT_Perp
    """
    if rule.get("kind") == "PERPETUAL" and rule.get("is_active", False):
        return True
    return False


def convert_to_exchange_trading_pair(trading_pair: str) -> str:
    """
    Converts a hummingbot trading pair (BASE-QUOTE) to GRVT instrument format (BASE_QUOTE_Perp).
    """
    base, quote = trading_pair.split("-")
    return f"{base}_{quote}_Perp"


def convert_from_exchange_trading_pair(exchange_symbol: str) -> str:
    """
    Converts a GRVT instrument (BASE_QUOTE_Perp) to hummingbot trading pair (BASE-QUOTE).
    """
    parts = exchange_symbol.split("_")
    if len(parts) >= 3 and parts[-1] == "Perp":
        base = parts[0]
        quote = parts[1]
        return f"{base}-{quote}"
    return exchange_symbol
