import asyncio
import json
import logging
from typing import Dict, Optional

import aiohttp

import hummingbot.connector.derivative.grvt_perpetual.grvt_perpetual_constants as CONSTANTS
from hummingbot.connector.time_synchronizer import TimeSynchronizer
from hummingbot.core.web_assistant.auth import AuthBase
from hummingbot.core.web_assistant.connections.data_types import RESTRequest, WSRequest

logger = logging.getLogger(__name__)


class GrvtPerpetualAuth(AuthBase):
    """
    Auth class required by GRVT Perpetual API.

    GRVT uses API key authentication via session cookies.
    The authentication flow is:
    1. POST to /auth/api_key/login with {"api_key": "<your_key>"}
    2. Receive a session cookie (gravity=<token>) and X-Grvt-Account-Id header
    3. Use cookie and header in all authenticated requests

    The login is performed lazily on the first authenticated request.
    """

    def __init__(self, api_key: str, sub_account_id: str, time_provider: TimeSynchronizer):
        self._api_key: str = api_key
        self._sub_account_id: str = sub_account_id
        self._time_provider: TimeSynchronizer = time_provider
        self._session_cookie: Optional[str] = None
        self._account_id: Optional[str] = None
        self._login_lock: asyncio.Lock = asyncio.Lock()
        self._authenticated: bool = False

    @property
    def sub_account_id(self) -> str:
        return self._sub_account_id

    @property
    def session_cookie(self) -> Optional[str]:
        return self._session_cookie

    @property
    def account_id(self) -> Optional[str]:
        return self._account_id

    def set_session_cookie(self, cookie: str):
        self._session_cookie = cookie

    def set_account_id(self, account_id: str):
        self._account_id = account_id

    async def _login(self):
        """
        Performs the API key login to obtain session cookie and account ID.
        Called lazily on the first authenticated request.
        """
        if self._authenticated:
            return

        async with self._login_lock:
            if self._authenticated:
                return
            try:
                auth_url = CONSTANTS.AUTH_BASE_URL
                payload = json.dumps({
                    "api_key": self._api_key,
                })
                headers = {
                    "Content-Type": "application/json",
                    "Cookie": "rm=true;",
                }
                async with aiohttp.ClientSession() as session:
                    async with session.post(auth_url, data=payload, headers=headers) as response:
                        response_json = await response.json()
                        # Extract session cookie from response headers
                        cookie_header = response.headers.get("Set-Cookie", "")
                        if cookie_header:
                            self._session_cookie = cookie_header
                        elif "cookie" in response_json:
                            self._session_cookie = response_json["cookie"]
                        # Extract account id from response headers or body
                        account_id = response.headers.get("X-Grvt-Account-Id", "")
                        if not account_id:
                            account_id = response_json.get("account_id", response_json.get("x_grvt_account_id", ""))
                        if account_id:
                            self._account_id = account_id
                        self._authenticated = True
                        logger.info("Successfully authenticated with GRVT API")
            except Exception as e:
                logger.error(f"Error authenticating with GRVT: {e}")
                raise

    async def rest_authenticate(self, request: RESTRequest) -> RESTRequest:
        """
        Adds authentication headers and cookies to REST requests.
        Performs login on first call if not yet authenticated.
        """
        if not self._authenticated:
            await self._login()

        headers = dict(request.headers) if request.headers else {}

        headers["Content-Type"] = "application/json"

        if self._session_cookie:
            headers["Cookie"] = self._session_cookie
        if self._account_id:
            headers["X-Grvt-Account-Id"] = self._account_id

        request.headers = headers
        return request

    async def ws_authenticate(self, request: WSRequest) -> WSRequest:
        """
        Adds authentication to WebSocket requests via headers.
        """
        if not self._authenticated:
            await self._login()
        return request

    def header_for_authentication(self) -> Dict[str, str]:
        """
        Returns headers needed for authenticated requests.
        """
        headers = {
            "Content-Type": "application/json",
        }
        if self._session_cookie:
            headers["Cookie"] = self._session_cookie
        if self._account_id:
            headers["X-Grvt-Account-Id"] = self._account_id
        return headers

    def ws_headers_for_authentication(self) -> Dict[str, str]:
        """
        Returns headers needed for authenticated WebSocket connections.
        """
        headers = {}
        if self._session_cookie:
            headers["Cookie"] = self._session_cookie
        if self._account_id:
            headers["X-Grvt-Account-Id"] = self._account_id
        return headers

    def get_auth_login_body(self) -> str:
        """
        Returns the JSON body for the authentication login request.
        """
        return json.dumps({"api_key": self._api_key})
