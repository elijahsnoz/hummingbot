from test.isolated_asyncio_wrapper_test_case import IsolatedAsyncioWrapperTestCase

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

        request = RESTRequest(method=RESTMethod.POST, url="https://test.grvt.io/full/v1/create_order")
        request.headers = {}
        authenticated_request = await self.auth.rest_authenticate(request)

        self.assertIn("Content-Type", authenticated_request.headers)
        self.assertEqual("application/json", authenticated_request.headers["Content-Type"])
        self.assertIn("Cookie", authenticated_request.headers)
        self.assertEqual("gravity=test_token", authenticated_request.headers["Cookie"])
        self.assertIn("X-Grvt-Account-Id", authenticated_request.headers)
        self.assertEqual("0xabc123", authenticated_request.headers["X-Grvt-Account-Id"])

    async def test_rest_authenticate_without_cookie(self):
        request = RESTRequest(method=RESTMethod.POST, url="https://test.grvt.io/full/v1/create_order")
        request.headers = {}
        authenticated_request = await self.auth.rest_authenticate(request)

        self.assertIn("Content-Type", authenticated_request.headers)
        self.assertNotIn("Cookie", authenticated_request.headers)
        self.assertNotIn("X-Grvt-Account-Id", authenticated_request.headers)

    def test_header_for_authentication(self):
        self.auth.set_session_cookie("gravity=test_token")
        self.auth.set_account_id("0xabc123")

        headers = self.auth.header_for_authentication()

        self.assertEqual("application/json", headers["Content-Type"])
        self.assertEqual("gravity=test_token", headers["Cookie"])
        self.assertEqual("0xabc123", headers["X-Grvt-Account-Id"])

    def test_ws_headers_for_authentication(self):
        self.auth.set_session_cookie("gravity=test_token")
        self.auth.set_account_id("0xabc123")

        headers = self.auth.ws_headers_for_authentication()

        self.assertEqual("gravity=test_token", headers["Cookie"])
        self.assertEqual("0xabc123", headers["X-Grvt-Account-Id"])

    def test_get_auth_login_body(self):
        body = self.auth.get_auth_login_body()
        self.assertIn(self.api_key, body)
        self.assertIn("api_key", body)
