import asyncio
from test.isolated_asyncio_wrapper_test_case import IsolatedAsyncioWrapperTestCase
from typing import Optional
from unittest.mock import AsyncMock, patch

import ujson

import hummingbot.connector.derivative.grvt_perpetual.grvt_perpetual_constants as CONSTANTS
from hummingbot.connector.derivative.grvt_perpetual import grvt_perpetual_web_utils as web_utils
from hummingbot.connector.derivative.grvt_perpetual.grvt_perpetual_auth import GrvtPerpetualAuth
from hummingbot.connector.derivative.grvt_perpetual.grvt_perpetual_derivative import GrvtPerpetualDerivative
from hummingbot.connector.derivative.grvt_perpetual.grvt_perpetual_user_stream_data_source import (
    GrvtPerpetualUserStreamDataSource,
)
from hummingbot.connector.test_support.network_mocking_assistant import NetworkMockingAssistant
from hummingbot.connector.time_synchronizer import TimeSynchronizer
from hummingbot.core.api_throttler.async_throttler import AsyncThrottler


class GrvtPerpetualUserStreamDataSourceUnitTests(IsolatedAsyncioWrapperTestCase):
    # the level is required to receive logs from the data source logger
    level = 0

    @classmethod
    def setUpClass(cls) -> None:
        super().setUpClass()
        cls.base_asset = "BTC"
        cls.quote_asset = "USDT"
        cls.trading_pair = f"{cls.base_asset}-{cls.quote_asset}"
        cls.ex_trading_pair = f"{cls.base_asset}_{cls.quote_asset}_Perp"
        cls.domain = CONSTANTS.TESTNET_DOMAIN

        cls.api_key = "TEST_API_KEY"
        cls.sub_account_id = "0x1234567890abcdef"

    async def asyncSetUp(self) -> None:
        self.log_records = []
        self.listening_task: Optional[asyncio.Task] = None
        self.mocking_assistant = NetworkMockingAssistant(self.local_event_loop)

        self.emulated_time = 1640001112.223
        self.connector = GrvtPerpetualDerivative(
            grvt_perpetual_api_key=self.api_key,
            grvt_perpetual_sub_account_id=self.sub_account_id,
            domain=self.domain,
            trading_pairs=[self.trading_pair],
        )

        self.time_synchronizer = TimeSynchronizer()
        self.time_synchronizer.add_time_offset_ms_sample(0)

        self.auth = GrvtPerpetualAuth(
            api_key=self.api_key,
            sub_account_id=self.sub_account_id,
            time_provider=self.time_synchronizer)
        self.auth.set_session_cookie("gravity=test_session_cookie")
        self.auth.set_account_id("test_account_id")

        self.throttler = AsyncThrottler(rate_limits=CONSTANTS.RATE_LIMITS)
        api_factory = web_utils.build_api_factory(auth=self.auth)
        self.data_source = GrvtPerpetualUserStreamDataSource(
            auth=self.auth,
            domain=self.domain,
            api_factory=api_factory,
            connector=self.connector,
        )

        self.data_source.logger().setLevel(1)
        self.data_source.logger().addHandler(self)

        self.mock_done_event = asyncio.Event()
        self.resume_test_event = asyncio.Event()

    def tearDown(self) -> None:
        self.listening_task and self.listening_task.cancel()
        super().tearDown()

    def handle(self, record):
        self.log_records.append(record)

    def _is_logged(self, log_level: str, message: str) -> bool:
        return any(record.levelname == log_level and record.getMessage() == message for record in self.log_records)

    def _raise_exception(self, exception_class):
        raise exception_class

    def _mock_responses_done_callback(self, *_, **__):
        self.mock_done_event.set()

    def _create_exception_and_unlock_test_with_event(self, exception):
        self.resume_test_event.set()
        raise exception

    def _create_return_value_and_unlock_test_with_event(self, value):
        self.resume_test_event.set()
        return value

    def _simulate_order_update_event(self):
        resp = {
            "stream": CONSTANTS.WS_ORDER_STREAM,
            "selector": self.sub_account_id,
            "feed": {
                "order_id": "12345",
                "sub_account_id": self.sub_account_id,
                "metadata": {
                    "client_order_id": "TEST_OID1",
                    "create_time": "1591274595442000000",
                },
                "state": "OPEN",
                "legs": [{
                    "instrument": self.ex_trading_pair,
                    "size": "2",
                    "is_buying_asset": False,
                    "limit_price": "9103.1",
                }],
            }
        }
        return ujson.dumps(resp)

    def _simulate_fill_update_event(self):
        resp = {
            "stream": CONSTANTS.WS_FILL_STREAM,
            "selector": self.sub_account_id,
            "feed": {
                "order_id": "12345",
                "client_order_id": "TEST_OID1",
                "trade_id": "67890",
                "fill_price": "10000",
                "fill_size": "0.5",
                "fee": "5.0",
                "instrument": self.ex_trading_pair,
                "event_time": "1591274595442000000",
            }
        }
        return ujson.dumps(resp)

    def _simulate_position_update_event(self):
        resp = {
            "stream": CONSTANTS.WS_POSITION_STREAM,
            "selector": self.sub_account_id,
            "feed": {
                "instrument": self.ex_trading_pair,
                "size": "1.5",
                "entry_price": "9500",
                "unrealized_pnl": "750.0",
                "leverage": "10",
            }
        }
        return ujson.dumps(resp)

    def time(self):
        return self.emulated_time

    def test_last_recv_time(self):
        self.assertEqual(0, self.data_source.last_recv_time)

    # ---- WS Connection Tests ----

    @patch("aiohttp.ClientSession.ws_connect", new_callable=AsyncMock)
    async def test_create_websocket_connection_log_exception(self, mock_ws):
        mock_ws.side_effect = lambda *arg, **kwars: self._create_exception_and_unlock_test_with_event(
            Exception("TEST ERROR."))

        msg_queue = asyncio.Queue()
        self.listening_task = self.local_event_loop.create_task(
            self.data_source.listen_for_user_stream(msg_queue)
        )

        await self.resume_test_event.wait()

        self.assertTrue(
            self._is_logged("ERROR",
                            "Unexpected error while listening to user stream. Retrying after 5 seconds..."))

    # ---- Subscription Tests ----

    async def test_subscribe_channels_sends_order_fill_position_subscriptions(self):
        mock_ws = AsyncMock()
        await self.data_source._subscribe_channels(mock_ws)

        # Should send 3 subscription messages: order, fill, position
        self.assertEqual(3, mock_ws.send.call_count)

        # Verify each call was made with proper JSONRPC structure
        call_args_list = mock_ws.send.call_args_list
        streams_subscribed = []
        for call_args in call_args_list:
            payload = call_args[0][0]
            # WSJSONRequest wraps the payload
            if hasattr(payload, 'payload'):
                data = payload.payload
            else:
                data = payload
            self.assertEqual("2.0", data.get("jsonrpc"))
            self.assertEqual("subscribe", data.get("method"))
            stream = data.get("params", {}).get("stream", "")
            streams_subscribed.append(stream)
            selectors = data.get("params", {}).get("selectors", [])
            self.assertIn(self.sub_account_id, selectors)

        self.assertIn(CONSTANTS.WS_ORDER_STREAM, streams_subscribed)
        self.assertIn(CONSTANTS.WS_FILL_STREAM, streams_subscribed)
        self.assertIn(CONSTANTS.WS_POSITION_STREAM, streams_subscribed)

    async def test_subscribe_channels_raises_cancel_exception(self):
        mock_ws = AsyncMock()
        mock_ws.send.side_effect = asyncio.CancelledError

        with self.assertRaises(asyncio.CancelledError):
            await self.data_source._subscribe_channels(mock_ws)

    async def test_subscribe_channels_raises_exception_and_logs_error(self):
        mock_ws = AsyncMock()
        mock_ws.send.side_effect = Exception("Test Error")

        with self.assertRaises(Exception):
            await self.data_source._subscribe_channels(mock_ws)

        self.assertTrue(
            self._is_logged("ERROR", "Unexpected error subscribing to GRVT user streams...")
        )

    # ---- Listen for User Stream Tests ----

    @patch("aiohttp.ClientSession.ws_connect", new_callable=AsyncMock)
    async def test_listen_for_user_stream_successful_with_order_event(self, mock_ws):
        mock_ws.return_value = self.mocking_assistant.create_websocket_mock()

        self.mocking_assistant.add_websocket_aiohttp_message(
            mock_ws.return_value, self._simulate_order_update_event()
        )

        msg_queue = asyncio.Queue()
        self.listening_task = self.local_event_loop.create_task(
            self.data_source.listen_for_user_stream(msg_queue)
        )

        msg = await msg_queue.get()
        self.assertIsNotNone(msg)
        self.assertEqual(CONSTANTS.WS_ORDER_STREAM, msg.get("stream"))

    @patch("aiohttp.ClientSession.ws_connect", new_callable=AsyncMock)
    async def test_listen_for_user_stream_successful_with_fill_event(self, mock_ws):
        mock_ws.return_value = self.mocking_assistant.create_websocket_mock()

        self.mocking_assistant.add_websocket_aiohttp_message(
            mock_ws.return_value, self._simulate_fill_update_event()
        )

        msg_queue = asyncio.Queue()
        self.listening_task = self.local_event_loop.create_task(
            self.data_source.listen_for_user_stream(msg_queue)
        )

        msg = await msg_queue.get()
        self.assertIsNotNone(msg)
        self.assertEqual(CONSTANTS.WS_FILL_STREAM, msg.get("stream"))

    @patch("aiohttp.ClientSession.ws_connect", new_callable=AsyncMock)
    async def test_listen_for_user_stream_successful_with_position_event(self, mock_ws):
        mock_ws.return_value = self.mocking_assistant.create_websocket_mock()

        self.mocking_assistant.add_websocket_aiohttp_message(
            mock_ws.return_value, self._simulate_position_update_event()
        )

        msg_queue = asyncio.Queue()
        self.listening_task = self.local_event_loop.create_task(
            self.data_source.listen_for_user_stream(msg_queue)
        )

        msg = await msg_queue.get()
        self.assertIsNotNone(msg)
        self.assertEqual(CONSTANTS.WS_POSITION_STREAM, msg.get("stream"))

    @patch("aiohttp.ClientSession.ws_connect", new_callable=AsyncMock)
    async def test_listen_for_user_stream_does_not_queue_empty_payload(self, mock_ws):
        mock_ws.return_value = self.mocking_assistant.create_websocket_mock()

        self.mocking_assistant.add_websocket_aiohttp_message(mock_ws.return_value, "")

        msg_queue = asyncio.Queue()
        self.listening_task = self.local_event_loop.create_task(
            self.data_source.listen_for_user_stream(msg_queue)
        )

        await self.mocking_assistant.run_until_all_aiohttp_messages_delivered(mock_ws.return_value)

        self.assertEqual(0, msg_queue.qsize())

    # ---- Auth Header Tests ----

    def test_auth_headers_contain_cookie_and_account_id(self):
        headers = self.auth.ws_headers_for_authentication()
        self.assertIn("Cookie", headers)
        self.assertEqual("gravity=test_session_cookie", headers["Cookie"])
        self.assertIn("X-Grvt-Account-Id", headers)
        self.assertEqual("test_account_id", headers["X-Grvt-Account-Id"])

    def test_auth_headers_empty_without_session(self):
        fresh_auth = GrvtPerpetualAuth(
            api_key=self.api_key,
            sub_account_id=self.sub_account_id,
            time_provider=self.time_synchronizer)
        headers = fresh_auth.ws_headers_for_authentication()
        self.assertNotIn("Cookie", headers)
        self.assertNotIn("X-Grvt-Account-Id", headers)

    # ---- Interruption Handler Tests ----

    async def test_on_user_stream_interruption_cleans_up(self):
        mock_ws = AsyncMock()
        await self.data_source._on_user_stream_interruption(mock_ws)
        mock_ws.disconnect.assert_called_once()

    async def test_on_user_stream_interruption_handles_none(self):
        # Should not raise if ws is None
        await self.data_source._on_user_stream_interruption(None)
