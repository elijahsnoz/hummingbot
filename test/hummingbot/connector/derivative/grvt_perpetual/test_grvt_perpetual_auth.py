from test.isolated_asyncio_wrapper_test_case import IsolatedAsyncioWrapperTestCase
from unittest.mock import AsyncMock, patch

import hummingbot.connector.derivative.grvt_perpetual.grvt_perpetual_constants as CONSTANTS
from hummingbot.connector.derivative.grvt_perpetual.grvt_perpetual_auth import GrvtPerpetualAuth
from hummingbot.connector.time_synchronizer import TimeSynchronizer
from hummingbot.core.web_assistant.connections.data_types import RESTMethod, RESTRequest


class GrvtPerpetualAuthUnitTests(IsolatedAsyncioWrapperTestCase):

    def setUp(self) -> None:
        super().setUp()
        self.api_key = "testApiKey"
        self.sub_account_id = "testSubAccountId"
        self.time_synchronizer = TimeSynchronizer()
        self.time_synchronizer.add_time_offset_ms_sample(0)

        self.auth = GrvtPerpetualAuth(
            api_key=self.api_key,
            sub_account_id=self.sub_account_id,
            time_provider=self.time_synchronizer,
        )

    def test_sub_account_id(self):
        self.assertEqual(self.sub_account_id, self.auth.sub_account_id)

    def test_session_cookie_initially_none(self):
        self.assertIsNone(self.auth.session_cookie)

    def test_account_id_initially_none(self):
        self.assertIsNone(self.auth.account_id)

    def test_set_session_cookie(self):
        test_cookie = "gravity=test_session_token"
        self.auth.set_session_cookie(test_cookie)
        self.assertEqual(test_cookie, self.auth.session_cookie)

    def test_set_account_id(self):
        test_account_id = "0xabc123"
        self.auth.set_account_id(test_account_id)
        self.assertEqual(test_account_id, self.auth.account_id)

    async def test_rest_authenticate_adds_headers(self):
        self.auth.set_session_cookie("gravity=test_token")
        self.auth.set_account_id("0xabc123")
        self.auth._authenticated = True

        request = RESTRequest(method=RESTMethod.POST, url="https://test.grvt.io/full/v1/create_order")
        request.headers = {}
        authenticated_request = await self.auth.rest_authenticate(request)

        self.assertIn("Content-Type", authenticated_request.headers)
        self.assertEqual("application/json", authenticated_request.headers["Content-Type"])
        self.assertIn("Cookie", authenticated_request.headers)
        self.assertEqual("gravity=test_token", authenticated_request.headers["Cookie"])
        self.assertIn("X-Grvt-Account-Id", authenticated_request.headers)
        self.assertEqual("0xabc123", authenticated_request.headers["X-Grvt-Account-Id"])
        self.assertIn("X-Grvt-Subaccount-Id", authenticated_request.headers)
        self.assertEqual(self.sub_account_id, authenticated_request.headers["X-Grvt-Subaccount-Id"])

    async def test_rest_authenticate_without_cookie(self):
        self.auth._authenticated = True
        request = RESTRequest(method=RESTMethod.POST, url="https://test.grvt.io/full/v1/create_order")
        request.headers = {}
        authenticated_request = await self.auth.rest_authenticate(request)

        self.assertIn("Content-Type", authenticated_request.headers)
        self.assertNotIn("Cookie", authenticated_request.headers)
        self.assertNotIn("X-Grvt-Account-Id", authenticated_request.headers)
        self.assertEqual(self.sub_account_id, authenticated_request.headers["X-Grvt-Subaccount-Id"])

    async def test_rest_authenticate_calls_login_when_not_authenticated(self):
        request = RESTRequest(method=RESTMethod.POST, url="https://test.grvt.io/full/v1/create_order")
        request.headers = {}
        with patch.object(self.auth, "_login", new_callable=AsyncMock) as login_mock:
            await self.auth.rest_authenticate(request)

        login_mock.assert_awaited_once()

    def test_header_for_authentication(self):
        self.auth.set_session_cookie("gravity=test_token")
        self.auth.set_account_id("0xabc123")

        headers = self.auth.header_for_authentication()

        self.assertEqual("application/json", headers["Content-Type"])
        self.assertEqual("gravity=test_token", headers["Cookie"])
        self.assertEqual("0xabc123", headers["X-Grvt-Account-Id"])
        self.assertEqual(self.sub_account_id, headers["X-Grvt-Subaccount-Id"])

    def test_ws_headers_for_authentication(self):
        self.auth.set_session_cookie("gravity=test_token")
        self.auth.set_account_id("0xabc123")

        headers = self.auth.ws_headers_for_authentication()

        self.assertEqual("gravity=test_token", headers["Cookie"])
        self.assertEqual("0xabc123", headers["X-Grvt-Account-Id"])
        self.assertEqual(self.sub_account_id, headers["X-Grvt-Subaccount-Id"])

    def test_extract_session_cookie_from_set_cookie(self):
        cookie_header = "gravity=test_token; Path=/; HttpOnly"
        cookie = self.auth._extract_session_cookie(cookie_header, {})
        self.assertEqual("gravity=test_token", cookie)

    def test_extract_session_cookie_from_response_json(self):
        cookie = self.auth._extract_session_cookie("", {"cookie": "gravity=json_token; Path=/"})
        self.assertEqual("gravity=json_token", cookie)

    def test_initializes_with_testnet_domain(self):
        testnet_auth = GrvtPerpetualAuth(
            api_key=self.api_key,
            sub_account_id=self.sub_account_id,
            time_provider=self.time_synchronizer,
            domain=CONSTANTS.TESTNET_DOMAIN,
        )
        self.assertEqual(CONSTANTS.TESTNET_DOMAIN, testnet_auth._domain)

    def test_get_auth_login_body(self):
        body = self.auth.get_auth_login_body()
        self.assertIn(self.api_key, body)
        self.assertIn("api_key", body)
