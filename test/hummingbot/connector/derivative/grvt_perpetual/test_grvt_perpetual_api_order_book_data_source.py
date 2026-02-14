import asyncio
import json
import logging
import re
from decimal import Decimal
from test.isolated_asyncio_wrapper_test_case import IsolatedAsyncioWrapperTestCase
from typing import Any, Dict, List
from unittest.mock import AsyncMock, MagicMock, patch

from aioresponses.core import aioresponses
from bidict import bidict

import hummingbot.connector.derivative.grvt_perpetual.grvt_perpetual_constants as CONSTANTS
from hummingbot.connector.derivative.grvt_perpetual import grvt_perpetual_web_utils as web_utils
from hummingbot.connector.derivative.grvt_perpetual.grvt_perpetual_api_order_book_data_source import (
    GrvtPerpetualAPIOrderBookDataSource,
)
from hummingbot.connector.derivative.grvt_perpetual.grvt_perpetual_derivative import GrvtPerpetualDerivative
from hummingbot.connector.test_support.network_mocking_assistant import NetworkMockingAssistant
from hummingbot.core.data_type.funding_info import FundingInfo
from hummingbot.core.data_type.order_book_message import OrderBookMessage, OrderBookMessageType
from hummingbot.core.data_type.order_book_tracker import OrderBook


class GrvtPerpetualAPIOrderBookDataSourceUnitTests(IsolatedAsyncioWrapperTestCase, logging.Handler):
    # logging.Level required to receive logs from the data source logger
    level = 0
    level = 0

    @classmethod
    def setUpClass(cls) -> None:
        super().setUpClass()
        cls.base_asset = "BTC"
        cls.quote_asset = "USDT"
        cls.trading_pair = f"{cls.base_asset}-{cls.quote_asset}"
        cls.ex_trading_pair = f"{cls.base_asset}_{cls.quote_asset}_Perp"
        cls.domain = CONSTANTS.TESTNET_DOMAIN
        cls.sub_account_id = "0x1234567890abcdef"

    async def asyncSetUp(self) -> None:
        self.log_records = []
        self.listening_task = None
        self.async_tasks: List[asyncio.Task] = []

        self.connector = GrvtPerpetualDerivative(
            grvt_perpetual_api_key="testAPIKey",
            grvt_perpetual_sub_account_id=self.sub_account_id,
            trading_pairs=[self.trading_pair],
            trading_required=False,
            domain=self.domain,
        )

        self.data_source = GrvtPerpetualAPIOrderBookDataSource(
            trading_pairs=[self.trading_pair],
            connector=self.connector,
            api_factory=self.connector._web_assistants_factory,
            domain=self.domain,
        )

        self.data_source.logger().setLevel(1)
        self.data_source.logger().addHandler(self)

        self.mocking_assistant = NetworkMockingAssistant(self.local_event_loop)
        self.resume_test_event = asyncio.Event()
        GrvtPerpetualAPIOrderBookDataSource._trading_pair_symbol_map = {
            self.domain: bidict({self.ex_trading_pair: self.trading_pair})
        }

        self.connector._set_trading_pair_symbol_map(
            bidict({self.ex_trading_pair: self.trading_pair}))

    def tearDown(self) -> None:
        if self.listening_task:
            self.listening_task.cancel()
        for task in self.async_tasks:
            task.cancel()
        GrvtPerpetualAPIOrderBookDataSource._trading_pair_symbol_map = {}
        super().tearDown()

    def resume_test_callback(self, *_, **__):
        self.resume_test_event.set()
        return None

    def _is_logged(self, log_level: str, message: str) -> bool:
        return any(record.levelname == log_level and record.getMessage() == message for record in self.log_records)

    def _raise_exception(self, exception_class):
        raise exception_class

    def _raise_exception_and_unlock_test_with_event(self, exception):
        self.resume_test_event.set()
        raise exception

    def _orderbook_update_event(self):
        resp = {
            "stream": CONSTANTS.WS_ORDER_BOOK_SNAP_STREAM,
            "selector": f"{self.ex_trading_pair}@500-100",
            "feed": {
                "event_time": "1631591424198000000",
                "instrument": self.ex_trading_pair,
                "bids": [
                    {"price": "43614.31", "size": "0.000"},
                ],
                "asks": [
                    {"price": "45277.14", "size": "0.257"},
                ],
            },
        }
        return resp

    def _orderbook_trade_event(self):
        resp = {
            "stream": CONSTANTS.WS_TRADE_STREAM,
            "selector": f"{self.ex_trading_pair}@500",
            "feed": {
                "trades": [
                    {
                        "event_time": "1631594403486000000",
                        "trade_id": "817295132",
                        "instrument": self.ex_trading_pair,
                        "price": "45266.16",
                        "size": "2.206",
                        "is_buyer_maker": False,
                    }
                ]
            },
        }
        return resp

    def _funding_info_event(self):
        resp = {
            "stream": CONSTANTS.WS_MINI_TICKER_SNAP_STREAM,
            "selector": f"{self.ex_trading_pair}@500",
            "feed": {
                "instrument": self.ex_trading_pair,
                "mark_price": "46353.99600757",
                "index_price": "46358.63622407",
                "funding_rate": "0.00010000",
                "next_funding_time": "1641312000000000000",
            },
        }
        return resp

    # ---- Snapshot Tests ----

    @aioresponses()
    async def test_get_snapshot_successful(self, mock_api):
        url = web_utils.public_rest_url(CONSTANTS.ORDERBOOK_URL, domain=self.domain)
        regex_url = re.compile(f"^{url}".replace(".", r"\.").replace("?", r"\?"))
        mock_response = {
            "event_time": "1589436922972000000",
            "instrument": self.ex_trading_pair,
            "bids": [{"price": "10", "size": "1"}],
            "asks": [{"price": "11", "size": "1"}],
        }
        mock_api.post(regex_url, status=200, body=json.dumps(mock_response))

        result: Dict[str, Any] = await self.data_source._request_order_book_snapshot(trading_pair=self.trading_pair)
        self.assertEqual(mock_response, result)

    @aioresponses()
    async def test_get_new_order_book(self, mock_api):
        url = web_utils.public_rest_url(CONSTANTS.ORDERBOOK_URL, domain=self.domain)
        regex_url = re.compile(f"^{url}".replace(".", r"\.").replace("?", r"\?"))
        mock_response = {
            "event_time": "1589436922972000000",
            "instrument": self.ex_trading_pair,
            "bids": [{"price": "10", "size": "1"}],
            "asks": [{"price": "11", "size": "1"}],
        }
        mock_api.post(regex_url, status=200, body=json.dumps(mock_response))
        result = await self.data_source.get_new_order_book(trading_pair=self.trading_pair)
        self.assertIsInstance(result, OrderBook)

    # ---- Funding Info Tests ----

    @aioresponses()
    async def test_get_funding_info_from_exchange_successful(self, mock_api):
        url = web_utils.public_rest_url(CONSTANTS.MINI_TICKER_URL, domain=self.domain)
        regex_url = re.compile(f"^{url}".replace(".", r"\.").replace("?", r"\?"))

        mock_response = {
            "instrument": self.ex_trading_pair,
            "mark_price": "46382.32704603",
            "index_price": "46385.80064948",
            "funding_rate": "0.00010000",
            "next_funding_time": "1641312000000000000",
        }
        mock_api.post(regex_url, body=json.dumps(mock_response))

        result = await self.data_source.get_funding_info(self.trading_pair)

        self.assertIsInstance(result, FundingInfo)
        self.assertEqual(result.trading_pair, self.trading_pair)
        self.assertEqual(result.index_price, Decimal(mock_response["index_price"]))
        self.assertEqual(result.mark_price, Decimal(mock_response["mark_price"]))
        self.assertEqual(result.next_funding_utc_timestamp, int(int(mock_response["next_funding_time"]) / 1e9))
        self.assertEqual(result.rate, Decimal(mock_response["funding_rate"]))

    @aioresponses()
    async def test_get_funding_info(self, mock_api):
        url = web_utils.public_rest_url(CONSTANTS.MINI_TICKER_URL, domain=self.domain)
        regex_url = re.compile(f"^{url}".replace(".", r"\.").replace("?", r"\?"))

        mock_response = {
            "instrument": self.ex_trading_pair,
            "mark_price": "46382.32704603",
            "index_price": "46385.80064948",
            "funding_rate": "0.00010000",
            "next_funding_time": "1641312000000000000",
        }
        mock_api.post(regex_url, body=json.dumps(mock_response))

        result = await self.data_source.get_funding_info(trading_pair=self.trading_pair)

        self.assertIsInstance(result, FundingInfo)
        self.assertEqual(result.trading_pair, self.trading_pair)
        self.assertEqual(result.index_price, Decimal(mock_response["index_price"]))
        self.assertEqual(result.mark_price, Decimal(mock_response["mark_price"]))
        self.assertEqual(result.next_funding_utc_timestamp, int(int(mock_response["next_funding_time"]) / 1e9))
        self.assertEqual(result.rate, Decimal(mock_response["funding_rate"]))

    # ---- WS Subscription Tests ----

    @patch("aiohttp.ClientSession.ws_connect", new_callable=AsyncMock)
    @patch("hummingbot.core.data_type.order_book_tracker_data_source.OrderBookTrackerDataSource._sleep")
    async def test_listen_for_subscriptions_cancelled_when_connecting(self, _, mock_ws):
        msg_queue: asyncio.Queue = asyncio.Queue()
        mock_ws.side_effect = asyncio.CancelledError

        with self.assertRaises(asyncio.CancelledError):
            await self.data_source.listen_for_subscriptions()
        self.assertEqual(msg_queue.qsize(), 0)

    @patch("hummingbot.core.data_type.order_book_tracker_data_source.OrderBookTrackerDataSource._sleep")
    @patch("aiohttp.ClientSession.ws_connect", new_callable=AsyncMock)
    async def test_listen_for_subscriptions_logs_exception_details(self, mock_ws, sleep_mock):
        sleep_mock.side_effect = asyncio.CancelledError
        mock_ws.side_effect = Exception("TEST ERROR.")

        with self.assertRaises(asyncio.CancelledError):
            await self.data_source.listen_for_subscriptions()

        self.assertTrue(
            self._is_logged("ERROR",
                            "Unexpected error occurred when listening to order book streams. Retrying in 5 seconds...")
        )

    async def test_subscribe_to_channels_raises_cancel_exception(self):
        mock_ws = MagicMock()
        mock_ws.send.side_effect = asyncio.CancelledError

        with self.assertRaises(asyncio.CancelledError):
            await self.data_source._subscribe_channels(mock_ws)

    async def test_subscribe_to_channels_raises_exception_and_logs_error(self):
        mock_ws = MagicMock()
        mock_ws.send.side_effect = Exception("Test Error")

        with self.assertRaises(Exception):
            await self.data_source._subscribe_channels(mock_ws)

        self.assertTrue(
            self._is_logged("ERROR", "Unexpected error occurred subscribing to order book trading and delta streams...")
        )

    # ---- Channel Originating Message Tests ----

    async def test_channel_originating_message_returns_correct(self):
        event_type = self._orderbook_update_event()
        event_message = self.data_source._channel_originating_message(event_type)
        self.assertEqual(self.data_source._diff_messages_queue_key, event_message)

        event_type = self._funding_info_event()
        event_message = self.data_source._channel_originating_message(event_type)
        self.assertEqual(self.data_source._funding_info_messages_queue_key, event_message)

        event_type = self._orderbook_trade_event()
        event_message = self.data_source._channel_originating_message(event_type)
        self.assertEqual(self.data_source._trade_messages_queue_key, event_message)

    # ---- WS Message Parsing Tests ----

    async def test_parse_order_book_diff_message(self):
        msg_queue = asyncio.Queue()
        raw_message = self._orderbook_update_event()
        await self.data_source._parse_order_book_diff_message(raw_message, msg_queue)

        self.assertEqual(1, msg_queue.qsize())
        result: OrderBookMessage = await msg_queue.get()
        self.assertIsInstance(result, OrderBookMessage)
        self.assertEqual(OrderBookMessageType.DIFF, result.type)
        self.assertTrue(result.has_update_id)
        self.assertEqual(self.trading_pair, result.content["trading_pair"])
        self.assertEqual(1, len(result.content["bids"]))
        self.assertEqual(1, len(result.content["asks"]))

    async def test_parse_trade_message(self):
        msg_queue = asyncio.Queue()
        raw_message = self._orderbook_trade_event()
        await self.data_source._parse_trade_message(raw_message, msg_queue)

        self.assertEqual(1, msg_queue.qsize())
        result: OrderBookMessage = await msg_queue.get()
        self.assertIsInstance(result, OrderBookMessage)
        self.assertEqual(OrderBookMessageType.TRADE, result.type)
        self.assertTrue(result.has_trade_id)
        self.assertEqual(result.trade_id, 817295132)
        self.assertEqual(self.trading_pair, result.content["trading_pair"])

    async def test_parse_funding_info_message(self):
        msg_queue = asyncio.Queue()
        raw_message = self._funding_info_event()
        await self.data_source._parse_funding_info_message(raw_message, msg_queue)

        self.assertEqual(1, msg_queue.qsize())

    # ---- Snapshot Listener Tests ----

    @aioresponses()
    async def test_listen_for_order_book_snapshots_cancelled_error_raised(self, mock_api):
        url = web_utils.public_rest_url(CONSTANTS.ORDERBOOK_URL, domain=self.domain)
        regex_url = re.compile(f"^{url}".replace(".", r"\.").replace("?", r"\?"))

        mock_api.post(regex_url, exception=asyncio.CancelledError)

        msg_queue: asyncio.Queue = asyncio.Queue()

        with self.assertRaises(asyncio.CancelledError):
            await self.data_source.listen_for_order_book_snapshots(self.local_event_loop, msg_queue)

        self.assertEqual(0, msg_queue.qsize())

    @aioresponses()
    async def test_listen_for_order_book_snapshots_logs_exception_error_with_response(self, mock_api):
        url = web_utils.public_rest_url(CONSTANTS.ORDERBOOK_URL, domain=self.domain)
        regex_url = re.compile(f"^{url}".replace(".", r"\.").replace("?", r"\?"))

        mock_response = {
            "m": 1,
            "i": 2,
        }
        mock_api.post(regex_url, body=json.dumps(mock_response), callback=self.resume_test_callback)

        msg_queue: asyncio.Queue = asyncio.Queue()

        self.listening_task = self.local_event_loop.create_task(
            self.data_source.listen_for_order_book_snapshots(self.local_event_loop, msg_queue)
        )

        await self.resume_test_event.wait()

        self.assertTrue(
            self._is_logged("ERROR", "Unexpected error occurred fetching orderbook snapshots. Retrying in 5 seconds...")
        )

    @aioresponses()
    async def test_listen_for_order_book_snapshots_successful(self, mock_api):
        url = web_utils.public_rest_url(CONSTANTS.ORDERBOOK_URL, domain=self.domain)
        regex_url = re.compile(f"^{url}".replace(".", r"\.").replace("?", r"\?"))

        mock_response = {
            "event_time": "1589436922972000000",
            "instrument": self.ex_trading_pair,
            "bids": [{"price": "10", "size": "1"}],
            "asks": [{"price": "11", "size": "1"}],
        }
        mock_api.post(regex_url, body=json.dumps(mock_response))

        msg_queue: asyncio.Queue = asyncio.Queue()
        self.listening_task = self.local_event_loop.create_task(
            self.data_source.listen_for_order_book_snapshots(self.local_event_loop, msg_queue)
        )

        result = await msg_queue.get()

        self.assertIsInstance(result, OrderBookMessage)
        self.assertEqual(OrderBookMessageType.SNAPSHOT, result.type)
        self.assertTrue(result.has_update_id)
        self.assertEqual(self.trading_pair, result.content["trading_pair"])

    async def test_listen_for_funding_info_cancelled_error_raised(self):
        mock_queue = AsyncMock()
        mock_queue.get.side_effect = asyncio.CancelledError
        self.data_source._message_queue[self.data_source._funding_info_messages_queue_key] = mock_queue

        with self.assertRaises(asyncio.CancelledError):
            await self.data_source.listen_for_funding_info(mock_queue)
