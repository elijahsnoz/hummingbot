import asyncio
import functools
import json
import re
from decimal import Decimal
from test.isolated_asyncio_wrapper_test_case import IsolatedAsyncioWrapperTestCase
from typing import Any, Callable, Dict, Optional
from unittest.mock import AsyncMock

import pandas as pd
from aioresponses.core import aioresponses
from bidict import bidict

import hummingbot.connector.derivative.grvt_perpetual.grvt_perpetual_constants as CONSTANTS
import hummingbot.connector.derivative.grvt_perpetual.grvt_perpetual_web_utils as web_utils
from hummingbot.connector.derivative.grvt_perpetual.grvt_perpetual_api_order_book_data_source import (
    GrvtPerpetualAPIOrderBookDataSource,
)
from hummingbot.connector.derivative.grvt_perpetual.grvt_perpetual_derivative import GrvtPerpetualDerivative
from hummingbot.connector.test_support.network_mocking_assistant import NetworkMockingAssistant
from hummingbot.connector.trading_rule import TradingRule
from hummingbot.core.data_type.common import OrderType, PositionAction, PositionMode, TradeType
from hummingbot.core.data_type.in_flight_order import InFlightOrder, OrderState
from hummingbot.core.data_type.trade_fee import TokenAmount
from hummingbot.core.event.event_logger import EventLogger
from hummingbot.core.event.events import MarketEvent, OrderFilledEvent


class GrvtPerpetualDerivativeUnitTest(IsolatedAsyncioWrapperTestCase):
    # the level is required to receive logs from the data source logger
    level = 0

    start_timestamp: float = pd.Timestamp("2021-01-01", tz="UTC").timestamp()

    @classmethod
    def setUpClass(cls) -> None:
        super().setUpClass()
        cls.base_asset = "BTC"
        cls.quote_asset = "USDT"
        cls.trading_pair = f"{cls.base_asset}-{cls.quote_asset}"
        cls.symbol = f"{cls.base_asset}_{cls.quote_asset}_Perp"
        cls.domain = CONSTANTS.TESTNET_DOMAIN
        cls.sub_account_id = "0x1234567890abcdef"

    def setUp(self) -> None:
        super().setUp()
        self.log_records = []

        self.ws_sent_messages = []
        self.ws_incoming_messages = asyncio.Queue()
        self.resume_test_event = asyncio.Event()

        self.exchange = GrvtPerpetualDerivative(
            grvt_perpetual_api_key="testAPIKey",
            grvt_perpetual_sub_account_id=self.sub_account_id,
            grvt_perpetual_private_key="0x59c6995e998f97a5a0044966f094538ce5f9ac8f6d44ed77f5b7f31f6f6e4d31",  # noqa: mock
            trading_pairs=[self.trading_pair],
            domain=self.domain,
        )
        # Avoid live auth login calls in unit tests that mock only the target endpoint.
        self.exchange._auth.set_session_cookie("gravity=test_session_cookie")
        self.exchange._auth.set_account_id("test_account_id")
        self.exchange._auth._authenticated = True

        self.exchange._set_current_timestamp(1640780000)
        self.exchange.logger().setLevel(1)
        self.exchange.logger().addHandler(self)
        self.exchange._order_tracker.logger().setLevel(1)
        self.exchange._order_tracker.logger().addHandler(self)
        self.mocking_assistant = NetworkMockingAssistant(self.local_event_loop)
        self.test_task: Optional[asyncio.Task] = None
        self.resume_test_event = asyncio.Event()
        self._initialize_event_loggers()

        GrvtPerpetualAPIOrderBookDataSource._trading_pair_symbol_map = {
            self.domain: bidict({self.symbol: self.trading_pair})
        }

        self.exchange._set_trading_pair_symbol_map(
            bidict({self.symbol: self.trading_pair}))

    @property
    def all_symbols_url(self):
        return web_utils.public_rest_url(path_url=CONSTANTS.ALL_INSTRUMENTS_URL, domain=self.domain)

    @property
    def latest_prices_url(self):
        url = web_utils.public_rest_url(path_url=CONSTANTS.MINI_TICKER_URL, domain=self.domain)
        return re.compile(f"^{url}".replace(".", r"\.").replace("?", r"\?") + ".*")

    @property
    def trading_rules_url(self):
        return web_utils.public_rest_url(path_url=CONSTANTS.ALL_INSTRUMENTS_URL, domain=self.domain)

    @property
    def balance_url(self):
        return web_utils.private_rest_url(path_url=CONSTANTS.ACCOUNT_SUMMARY_URL, domain=self.domain)

    @property
    def positions_url(self):
        return web_utils.private_rest_url(path_url=CONSTANTS.POSITIONS_URL, domain=self.domain)

    @property
    def funding_payment_url(self):
        return web_utils.private_rest_url(path_url=CONSTANTS.FUNDING_PAYMENT_HISTORY_URL, domain=self.domain)

    @property
    def funding_rate_url(self):
        return web_utils.public_rest_url(path_url=CONSTANTS.FUNDING_RATE_URL, domain=self.domain)

    def tearDown(self) -> None:
        self.test_task and self.test_task.cancel()
        GrvtPerpetualAPIOrderBookDataSource._trading_pair_symbol_map = {}
        super().tearDown()

    def _initialize_event_loggers(self):
        self.buy_order_completed_logger = EventLogger()
        self.sell_order_completed_logger = EventLogger()
        self.order_cancelled_logger = EventLogger()
        self.order_filled_logger = EventLogger()
        self.funding_payment_completed_logger = EventLogger()

        events_and_loggers = [
            (MarketEvent.BuyOrderCompleted, self.buy_order_completed_logger),
            (MarketEvent.SellOrderCompleted, self.sell_order_completed_logger),
            (MarketEvent.OrderCancelled, self.order_cancelled_logger),
            (MarketEvent.OrderFilled, self.order_filled_logger),
            (MarketEvent.FundingPaymentCompleted, self.funding_payment_completed_logger)]

        for event, logger in events_and_loggers:
            self.exchange.add_listener(event, logger)

    def handle(self, record):
        self.log_records.append(record)

    def _is_logged(self, log_level: str, message: str) -> bool:
        return any(record.levelname == log_level and record.getMessage() == message for record in self.log_records)

    def _create_exception_and_unlock_test_with_event(self, exception):
        self.resume_test_event.set()
        raise exception

    def _return_calculation_and_set_done_event(self, calculation: Callable, *args, **kwargs):
        if self.resume_test_event.is_set():
            raise asyncio.CancelledError
        self.resume_test_event.set()
        return calculation(*args, **kwargs)

    def _get_position_risk_api_endpoint_single_position_list(self) -> Dict[str, Any]:
        positions = {
            "results": [
                {
                    "instrument": self.symbol,
                    "size": "1",
                    "entry_price": "10",
                    "mark_price": "11",
                    "unrealized_pnl": "1",
                    "liquidation_price": "100",
                    "leverage": "1",
                    "position_side": "BOTH",
                    "event_time": str(int(self.start_timestamp * 1e9)),
                }
            ]
        }
        return positions

    def _get_wrong_symbol_position_risk_api_endpoint_single_position_list(self) -> Dict[str, Any]:
        positions = {
            "results": [
                {
                    "instrument": "INVALID_FORMAT",
                    "size": "1",
                    "entry_price": "10",
                    "mark_price": "11",
                    "unrealized_pnl": "1",
                    "liquidation_price": "100",
                    "leverage": "1",
                    "position_side": "BOTH",
                    "event_time": str(int(self.start_timestamp * 1e9)),
                }
            ]
        }
        return positions

    def _get_account_update_ws_event_single_position_dict(self) -> Dict[str, Any]:
        position_update = {
            "stream": CONSTANTS.WS_POSITION_STREAM,
            "feed": {
                "instrument": self.symbol,
                "size": "1",
                "entry_price": "10",
                "unrealized_pnl": "1",
                "leverage": "1",
            }
        }
        return position_update

    def _get_income_history_dict(self) -> Dict[str, Any]:
        income_history = {
            "results": [{
                "payment": "1",
                "instrument": self.symbol,
                "event_time": str(int(self.start_timestamp * 1e9)),
            }]
        }
        return income_history

    def _get_funding_rate_dict(self) -> Dict[str, Any]:
        funding_rate = {
            "results": [{
                "funding_rate": "0.0001",
                "instrument": self.symbol,
                "event_time": str(int(self.start_timestamp * 1e9)),
            }]
        }
        return funding_rate

    def _get_funding_info_dict(self) -> Dict[str, Any]:
        funding_info = {
            "index_price": "1000",
            "mark_price": "1001",
            "next_funding_time": str(int((self.start_timestamp + 8 * 60 * 60) * 1e9)),
            "funding_rate": "0.0001",
        }
        return funding_info

    def _get_trading_pair_symbol_map(self) -> Dict[str, str]:
        return {self.symbol: f"{self.base_asset}-{self.quote_asset}"}

    def _get_exchange_info_mock_response(
            self,
            margin_asset: str = "USDT",
            min_order_size: float = 1,
            min_price_increment: float = 2,
            min_base_amount_increment: float = 3,
            min_notional_size: float = 4,
    ) -> Dict[str, Any]:
        mocked_exchange_info = {
            "results": [
                {
                    "instrument": self.symbol,
                    "instrument_hash": "0x030501",
                    "base": self.base_asset,
                    "quote": self.quote_asset,
                    "kind": "PERPETUAL",
                    "is_active": True,
                    "base_decimals": 8,
                    "tick_size": str(min_price_increment),
                    "min_size": str(min_order_size),
                    "size_increment": str(min_base_amount_increment),
                    "min_notional": str(min_notional_size),
                }
            ],
        }
        return mocked_exchange_info

    def _get_exchange_info_error_mock_response(
            self,
            margin_asset: str = "USDT",
            min_order_size: float = 1,
            min_price_increment: float = 2,
            min_base_amount_increment: float = 3,
            min_notional_size: float = 4,
    ) -> Dict[str, Any]:
        mocked_exchange_info = {
            "results": [
                {
                    "instrument": self.symbol,
                    "instrument_hash": "0x030501",
                    "base": self.base_asset,
                    "quote": self.quote_asset,
                    "kind": "PERPETUAL",
                    "is_active": True,
                    "base_decimals": 8,
                    # Missing tick_size, min_size, etc. to trigger parse error
                }
            ],
        }
        return mocked_exchange_info

    # ---- Position Tests ----

    @aioresponses()
    async def test_existing_account_position_detected_on_positions_update(self, req_mock):
        self._simulate_trading_rules_initialized()

        url = web_utils.private_rest_url(CONSTANTS.POSITIONS_URL, domain=self.domain)
        regex_url = re.compile(f"^{url}".replace(".", r"\.").replace("?", r"\?"))

        positions = self._get_position_risk_api_endpoint_single_position_list()
        req_mock.post(regex_url, body=json.dumps(positions))

        await self.exchange._update_positions()

        self.assertEqual(len(self.exchange.account_positions), 1)
        pos = list(self.exchange.account_positions.values())[0]
        self.assertEqual(pos.trading_pair, self.trading_pair)

    @aioresponses()
    async def test_wrong_symbol_position_detected_on_positions_update(self, req_mock):
        self._simulate_trading_rules_initialized()

        url = web_utils.private_rest_url(CONSTANTS.POSITIONS_URL, domain=self.domain)
        regex_url = re.compile(f"^{url}".replace(".", r"\.").replace("?", r"\?"))

        positions = self._get_wrong_symbol_position_risk_api_endpoint_single_position_list()
        req_mock.post(regex_url, body=json.dumps(positions))

        await self.exchange._update_positions()

        self.assertEqual(len(self.exchange.account_positions), 0)

    @aioresponses()
    async def test_account_position_updated_on_positions_update(self, req_mock):
        self._simulate_trading_rules_initialized()
        url = web_utils.private_rest_url(CONSTANTS.POSITIONS_URL, domain=self.domain)
        regex_url = re.compile(f"^{url}".replace(".", r"\.").replace("?", r"\?"))

        positions = self._get_position_risk_api_endpoint_single_position_list()
        req_mock.post(regex_url, body=json.dumps(positions))

        await self.exchange._update_positions()

        self.assertEqual(len(self.exchange.account_positions), 1)
        pos = list(self.exchange.account_positions.values())[0]
        self.assertEqual(pos.amount, 1)

        positions["results"][0]["size"] = "2"
        req_mock.post(regex_url, body=json.dumps(positions))
        await self.exchange._update_positions()

        pos = list(self.exchange.account_positions.values())[0]
        self.assertEqual(pos.amount, 2)

    @aioresponses()
    async def test_new_account_position_detected_on_positions_update(self, req_mock):
        self._simulate_trading_rules_initialized()
        url = web_utils.private_rest_url(CONSTANTS.POSITIONS_URL, domain=self.domain)
        regex_url = re.compile(f"^{url}".replace(".", r"\.").replace("?", r"\?"))

        req_mock.post(regex_url, body=json.dumps({"results": []}))

        await self.exchange._update_positions()
        self.assertEqual(len(self.exchange.account_positions), 0)

        positions = self._get_position_risk_api_endpoint_single_position_list()
        req_mock.post(regex_url, body=json.dumps(positions))
        await self.exchange._update_positions()

        self.assertEqual(len(self.exchange.account_positions), 1)

    @aioresponses()
    async def test_closed_account_position_removed_on_positions_update(self, req_mock):
        self._simulate_trading_rules_initialized()
        url = web_utils.private_rest_url(CONSTANTS.POSITIONS_URL, domain=self.domain)
        regex_url = re.compile(f"^{url}".replace(".", r"\.").replace("?", r"\?"))

        positions = self._get_position_risk_api_endpoint_single_position_list()
        req_mock.post(regex_url, body=json.dumps(positions))

        await self.exchange._update_positions()
        self.assertEqual(len(self.exchange.account_positions), 1)

        positions["results"][0]["size"] = "0"
        req_mock.post(regex_url, body=json.dumps(positions))
        await self.exchange._update_positions()

        self.assertEqual(len(self.exchange.account_positions), 0)

    # ---- Position Mode Tests ----

    async def test_supported_position_modes(self):
        expected_result = [PositionMode.ONEWAY]
        self.assertEqual(expected_result, self.exchange.supported_position_modes())

    async def test_set_position_mode_oneway_successful(self):
        result = await self.exchange._trading_pair_position_mode_set(PositionMode.ONEWAY, self.trading_pair)
        self.assertEqual(result, (True, ""))

    async def test_set_position_mode_hedge_fails(self):
        result = await self.exchange._trading_pair_position_mode_set(PositionMode.HEDGE, self.trading_pair)
        self.assertEqual(result[0], False)
        self.assertIn("one-way", result[1])

    # ---- Trading Rules Tests ----

    async def test_format_trading_rules(self):
        margin_asset = self.quote_asset
        min_order_size = 1
        min_price_increment = 2
        min_base_amount_increment = 3
        min_notional_size = 4
        mocked_response = self._get_exchange_info_mock_response(
            margin_asset, min_order_size, min_price_increment, min_base_amount_increment, min_notional_size
        )
        self._simulate_trading_rules_initialized()
        trading_rules = await self.exchange._format_trading_rules(mocked_response)

        self.assertEqual(1, len(trading_rules))

        trading_rule = trading_rules[0]

        self.assertEqual(min_order_size, trading_rule.min_order_size)
        self.assertEqual(min_price_increment, trading_rule.min_price_increment)
        self.assertEqual(min_base_amount_increment, trading_rule.min_base_amount_increment)
        self.assertEqual(min_notional_size, trading_rule.min_notional_size)
        self.assertEqual(margin_asset, trading_rule.buy_order_collateral_token)
        self.assertEqual(margin_asset, trading_rule.sell_order_collateral_token)

    async def test_get_collateral_token(self):
        margin_asset = self.quote_asset
        self._simulate_trading_rules_initialized()

        self.assertEqual(margin_asset, self.exchange.get_buy_collateral_token(self.trading_pair))
        self.assertEqual(margin_asset, self.exchange.get_sell_collateral_token(self.trading_pair))

    # ---- Order Fill Event Tests ----

    async def test_buy_order_fill_event_takes_fee_from_update_event(self):
        self.exchange.start_tracking_order(
            order_id="OID1",
            exchange_order_id="8886774",
            trading_pair=self.trading_pair,
            trade_type=TradeType.BUY,
            price=Decimal("10000"),
            amount=Decimal("1"),
            order_type=OrderType.LIMIT,
            leverage=1,
            position_action=PositionAction.OPEN,
        )

        order = self.exchange.in_flight_orders.get("OID1")
        self.assertIsNotNone(order)

        partial_fill = {
            "stream": CONSTANTS.WS_FILL_STREAM,
            "feed": {
                "order_id": "8886774",
                "client_order_id": order.client_order_id,
                "trade_id": "1",
                "fill_price": "10000",
                "fill_size": "0.1",
                "fee": "20",
                "instrument": self.symbol,
                "is_buyer_maker": False,
                "event_time": "1568879465651000000",
            }
        }

        mock_user_stream = AsyncMock()
        mock_user_stream.get.side_effect = functools.partial(self._return_calculation_and_set_done_event,
                                                             lambda: partial_fill)

        self.exchange._user_stream_tracker._user_stream = mock_user_stream

        self.test_task = self.local_event_loop.create_task(self.exchange._user_stream_event_listener())
        await self.resume_test_event.wait()

        self.assertEqual(1, len(self.order_filled_logger.event_log))
        fill_event: OrderFilledEvent = self.order_filled_logger.event_log[0]
        self.assertEqual(Decimal("0"), fill_event.trade_fee.percent)
        self.assertEqual(
            [TokenAmount(self.quote_asset, Decimal("20"))], fill_event.trade_fee.flat_fees
        )

    async def test_sell_order_fill_event_takes_fee_from_update_event(self):
        self.exchange.start_tracking_order(
            order_id="OID1",
            exchange_order_id="8886774",
            trading_pair=self.trading_pair,
            trade_type=TradeType.SELL,
            price=Decimal("10000"),
            amount=Decimal("1"),
            order_type=OrderType.LIMIT,
            leverage=1,
            position_action=PositionAction.OPEN,
        )

        order = self.exchange.in_flight_orders.get("OID1")
        self.assertIsNotNone(order)

        partial_fill = {
            "stream": CONSTANTS.WS_FILL_STREAM,
            "feed": {
                "order_id": "8886774",
                "client_order_id": order.client_order_id,
                "trade_id": "1",
                "fill_price": "10000",
                "fill_size": "0.1",
                "fee": "20",
                "instrument": self.symbol,
                "event_time": "1568879465651000000",
            }
        }

        mock_user_stream = AsyncMock()
        mock_user_stream.get.side_effect = functools.partial(self._return_calculation_and_set_done_event,
                                                             lambda: partial_fill)

        self.exchange._user_stream_tracker._user_stream = mock_user_stream

        self.test_task = self.local_event_loop.create_task(self.exchange._user_stream_event_listener())
        await self.resume_test_event.wait()

        self.assertEqual(1, len(self.order_filled_logger.event_log))
        fill_event: OrderFilledEvent = self.order_filled_logger.event_log[0]
        self.assertEqual(Decimal("0"), fill_event.trade_fee.percent)
        self.assertEqual(
            [TokenAmount(self.quote_asset, Decimal("20"))], fill_event.trade_fee.flat_fees
        )

    async def test_fee_is_zero_when_not_included_in_fill_event(self):
        self.exchange.start_tracking_order(
            order_id="OID1",
            exchange_order_id="8886774",
            trading_pair=self.trading_pair,
            trade_type=TradeType.BUY,
            price=Decimal("10000"),
            amount=Decimal("1"),
            order_type=OrderType.LIMIT,
            leverage=1,
            position_action=PositionAction.OPEN,
        )

        order = self.exchange.in_flight_orders.get("OID1")
        self.assertIsNotNone(order)

        partial_fill = {
            "stream": CONSTANTS.WS_FILL_STREAM,
            "feed": {
                "order_id": "8886774",
                "client_order_id": order.client_order_id,
                "trade_id": "1",
                "fill_price": "10000",
                "fill_size": "0.1",
                "fee": "0",
                "instrument": self.symbol,
                "event_time": "1568879465651000000",
            }
        }

        await self.exchange._process_user_stream_event(event_message=partial_fill)

        self.assertEqual(1, len(self.order_filled_logger.event_log))
        fill_event: OrderFilledEvent = self.order_filled_logger.event_log[0]
        self.assertEqual(Decimal("0"), fill_event.trade_fee.percent)
        self.assertEqual(0, len(fill_event.trade_fee.flat_fees))

    async def test_order_event_with_cancelled_status_marks_order_as_cancelled(self):
        self._simulate_trading_rules_initialized()
        self.exchange.start_tracking_order(
            order_id="OID1",
            exchange_order_id="8886774",
            trading_pair=self.trading_pair,
            trade_type=TradeType.BUY,
            price=Decimal("10000"),
            amount=Decimal("1"),
            order_type=OrderType.LIMIT,
            leverage=1,
            position_action=PositionAction.OPEN,
        )

        order = self.exchange.in_flight_orders.get("OID1")
        self.assertIsNotNone(order)

        order_update = {
            "stream": CONSTANTS.WS_ORDER_STREAM,
            "feed": {
                "order_id": "8886774",
                "metadata": {
                    "client_order_id": order.client_order_id,
                    "create_time": "1568879465651000000",
                },
                "state": "CANCELLED",
                "legs": [{
                    "instrument": self.symbol,
                    "size": "1",
                    "is_buying_asset": True,
                }],
            }
        }

        mock_user_stream = AsyncMock()
        mock_user_stream.get.side_effect = functools.partial(self._return_calculation_and_set_done_event,
                                                             lambda: order_update)

        self.exchange._user_stream_tracker._user_stream = mock_user_stream

        self.test_task = self.local_event_loop.create_task(self.exchange._user_stream_event_listener())
        await self.resume_test_event.wait()
        await asyncio.sleep(0.001)

        self.assertEqual(1, len(self.order_cancelled_logger.event_log))

        self.assertTrue(self._is_logged(
            "INFO",
            f"Successfully canceled order {order.client_order_id}."
        ))

    async def test_user_stream_event_listener_raises_cancelled_error(self):
        mock_user_stream = AsyncMock()
        mock_user_stream.get.side_effect = asyncio.CancelledError

        self.exchange._user_stream_tracker._user_stream = mock_user_stream
        with self.assertRaises(asyncio.CancelledError):
            await self.exchange._user_stream_event_listener()

    # ---- Position Update WS Event Tests ----

    async def test_account_position_updated_on_ws_event(self):
        self._simulate_trading_rules_initialized()
        position_event = self._get_account_update_ws_event_single_position_dict()

        await self.exchange._process_user_stream_event(event_message=position_event)

        self.assertEqual(len(self.exchange.account_positions), 1)
        pos = list(self.exchange.account_positions.values())[0]
        self.assertEqual(pos.trading_pair, self.trading_pair)
        self.assertEqual(pos.amount, Decimal("1"))

    async def test_account_position_removed_on_ws_event_zero_size(self):
        self._simulate_trading_rules_initialized()
        # First add a position
        position_event = self._get_account_update_ws_event_single_position_dict()
        await self.exchange._process_user_stream_event(event_message=position_event)
        self.assertEqual(len(self.exchange.account_positions), 1)

        # Then close it with zero size
        position_event["feed"]["size"] = "0"
        await self.exchange._process_user_stream_event(event_message=position_event)
        self.assertEqual(len(self.exchange.account_positions), 0)

    # ---- Set Leverage Tests ----

    @aioresponses()
    async def test_set_leverage_successful(self, req_mock):
        self._simulate_trading_rules_initialized()
        leverage = 21

        url = web_utils.private_rest_url(CONSTANTS.SET_INITIAL_LEVERAGE_URL, domain=self.domain)
        regex_url = re.compile(f"^{url}".replace(".", r"\.").replace("?", r"\?"))

        response = {
            "leverage": str(leverage),
            "instrument": self.symbol
        }

        req_mock.post(regex_url, body=json.dumps(response))

        success, msg = await self.exchange._set_trading_pair_leverage(self.trading_pair, leverage)
        self.assertEqual(success, True)
        self.assertEqual(msg, '')

    @aioresponses()
    async def test_set_leverage_failed(self, req_mock):
        self._simulate_trading_rules_initialized()
        leverage = 21

        url = web_utils.private_rest_url(CONSTANTS.SET_INITIAL_LEVERAGE_URL, domain=self.domain)
        regex_url = re.compile(f"^{url}".replace(".", r"\.").replace("?", r"\?"))

        response = {
            "code": 1001,
            "message": "Invalid leverage",
        }
        req_mock.post(regex_url, body=json.dumps(response))

        success, message = await self.exchange._set_trading_pair_leverage(self.trading_pair, leverage)
        self.assertEqual(success, False)
        self.assertIn("Unable to set leverage", message)

    # ---- Fetch Funding Payment Tests ----

    @aioresponses()
    async def test_fetch_funding_payment_successful(self, req_mock):
        self._simulate_trading_rules_initialized()

        url_payment = web_utils.private_rest_url(CONSTANTS.FUNDING_PAYMENT_HISTORY_URL, domain=self.domain)
        regex_url_payment = re.compile(f"^{url_payment}".replace(".", r"\.").replace("?", r"\?"))

        url_funding = web_utils.public_rest_url(CONSTANTS.FUNDING_RATE_URL, domain=self.domain)
        regex_url_funding = re.compile(f"^{url_funding}".replace(".", r"\.").replace("?", r"\?"))

        payment_response = self._get_income_history_dict()
        funding_rate_response = self._get_funding_rate_dict()

        req_mock.post(regex_url_payment, body=json.dumps(payment_response))
        req_mock.post(regex_url_funding, body=json.dumps(funding_rate_response))

        timestamp, rate, payment = await self.exchange._fetch_last_fee_payment(self.trading_pair)

        self.assertGreater(timestamp, 0)
        self.assertEqual(rate, Decimal("0.0001"))
        self.assertEqual(payment, Decimal("1"))

    @aioresponses()
    async def test_fetch_funding_payment_empty(self, req_mock):
        self._simulate_trading_rules_initialized()

        url_payment = web_utils.private_rest_url(CONSTANTS.FUNDING_PAYMENT_HISTORY_URL, domain=self.domain)
        regex_url_payment = re.compile(f"^{url_payment}".replace(".", r"\.").replace("?", r"\?"))

        url_funding = web_utils.public_rest_url(CONSTANTS.FUNDING_RATE_URL, domain=self.domain)
        regex_url_funding = re.compile(f"^{url_funding}".replace(".", r"\.").replace("?", r"\?"))

        req_mock.post(regex_url_payment, body=json.dumps({"results": []}))
        req_mock.post(regex_url_funding, body=json.dumps({"results": []}))

        timestamp, rate, payment = await self.exchange._fetch_last_fee_payment(self.trading_pair)

        self.assertEqual(timestamp, 0)
        self.assertEqual(rate, Decimal("-1"))
        self.assertEqual(payment, Decimal("-1"))

    # ---- Cancel Order Tests ----

    @aioresponses()
    async def test_cancel_order_successful(self, mock_api):
        self._simulate_trading_rules_initialized()
        url = web_utils.private_rest_url(CONSTANTS.CANCEL_ORDER_URL, domain=self.domain)
        regex_url = re.compile(f"^{url}".replace(".", r"\.").replace("?", r"\?"))

        cancel_response = {"order_id": "8886774", "status": "CANCELLED"}
        mock_api.post(regex_url, body=json.dumps(cancel_response))

        self.exchange.start_tracking_order(
            order_id="OID1",
            exchange_order_id="8886774",
            trading_pair=self.trading_pair,
            trade_type=TradeType.BUY,
            price=Decimal("10000"),
            amount=Decimal("1"),
            order_type=OrderType.LIMIT,
            leverage=1,
            position_action=PositionAction.OPEN,
        )
        tracked_order = self.exchange._order_tracker.fetch_order("OID1")
        tracked_order.current_state = OrderState.OPEN

        self.assertTrue("OID1" in self.exchange._order_tracker._in_flight_orders)

        result = await self.exchange._place_cancel(order_id="OID1", tracked_order=tracked_order)
        self.assertTrue(result)

    @aioresponses()
    async def test_cancel_order_unknown_order(self, req_mock):
        self._simulate_trading_rules_initialized()
        url = web_utils.private_rest_url(CONSTANTS.CANCEL_ORDER_URL, domain=self.domain)
        regex_url = re.compile(f"^{url}".replace(".", r"\.").replace("?", r"\?"))

        cancel_response = {"code": CONSTANTS.UNKNOWN_ORDER_ERROR_CODE, "message": CONSTANTS.UNKNOWN_ORDER_MESSAGE}
        req_mock.post(regex_url, body=json.dumps(cancel_response))

        self.exchange.start_tracking_order(
            order_id="OID1",
            exchange_order_id="8886774",
            trading_pair=self.trading_pair,
            trade_type=TradeType.BUY,
            price=Decimal("10000"),
            amount=Decimal("1"),
            order_type=OrderType.LIMIT,
            leverage=1,
            position_action=PositionAction.OPEN,
        )
        tracked_order = self.exchange._order_tracker.fetch_order("OID1")
        tracked_order.current_state = OrderState.OPEN

        with self.assertRaises(IOError):
            await self.exchange._place_cancel(order_id="OID1", tracked_order=tracked_order)

        self.assertTrue(self._is_logged(
            "DEBUG",
            "The order OID1 does not exist on GRVT. No cancelation needed."
        ))

    # ---- Create Order Tests ----

    @aioresponses()
    async def test_create_order_successful(self, req_mock):
        url = web_utils.private_rest_url(CONSTANTS.CREATE_ORDER_URL, domain=self.domain)
        regex_url = re.compile(f"^{url}".replace(".", r"\.").replace("?", r"\?"))

        create_response = {
            "order": {
                "order_id": "8886774",
                "sub_account_id": self.sub_account_id,
                "metadata": {
                    "client_order_id": "OID1",
                    "create_time": str(int(self.start_timestamp * 1e9)),
                },
                "state": "OPEN",
                "legs": [{
                    "instrument": self.symbol,
                    "size": "10000",
                    "is_buying_asset": True,
                }],
            }
        }
        req_mock.post(regex_url, body=json.dumps(create_response))
        self._simulate_trading_rules_initialized()

        await self.exchange._create_order(
            trade_type=TradeType.BUY,
            order_id="OID1",
            trading_pair=self.trading_pair,
            amount=Decimal("10000"),
            order_type=OrderType.LIMIT,
            position_action=PositionAction.OPEN,
            price=Decimal("10000"))

        self.assertTrue("OID1" in self.exchange._order_tracker._in_flight_orders)

    @aioresponses()
    async def test_place_order_manage_server_overloaded_error(self, mock_api):
        self.exchange._set_current_timestamp(1640780000)
        self.exchange._last_poll_timestamp = (self.exchange.current_timestamp -
                                              self.exchange.UPDATE_ORDER_STATUS_MIN_INTERVAL - 1)
        url = web_utils.private_rest_url(CONSTANTS.CREATE_ORDER_URL, domain=self.domain)
        regex_url = re.compile(f"^{url}".replace(".", r"\.").replace("?", r"\?"))

        mock_response = {"code": -1003, "msg": "Unknown error, please check your request or try again later."}

        mock_api.post(regex_url, body=json.dumps(mock_response), status=503)
        self._simulate_trading_rules_initialized()

        o_id, timestamp = await self.exchange._place_order(
            trade_type=TradeType.BUY,
            order_id="OID1",
            trading_pair=self.trading_pair,
            amount=Decimal("10000"),
            order_type=OrderType.LIMIT,
            position_action=PositionAction.OPEN,
            price=Decimal("10000"))
        self.assertEqual(o_id, "UNKNOWN")

    @aioresponses()
    async def test_create_limit_maker_successful(self, req_mock):
        url = web_utils.private_rest_url(CONSTANTS.CREATE_ORDER_URL, domain=self.domain)
        regex_url = re.compile(f"^{url}".replace(".", r"\.").replace("?", r"\?"))

        create_response = {
            "order": {
                "order_id": "8886774",
                "sub_account_id": self.sub_account_id,
                "metadata": {
                    "client_order_id": "OID1",
                    "create_time": str(int(self.start_timestamp * 1e9)),
                },
                "state": "OPEN",
                "post_only": True,
                "legs": [{
                    "instrument": self.symbol,
                    "size": "10000",
                    "is_buying_asset": True,
                    "limit_price": "10000",
                }],
            }
        }
        req_mock.post(regex_url, body=json.dumps(create_response))
        self._simulate_trading_rules_initialized()

        await self.exchange._create_order(
            trade_type=TradeType.BUY,
            order_id="OID1",
            trading_pair=self.trading_pair,
            amount=Decimal("10000"),
            order_type=OrderType.LIMIT_MAKER,
            position_action=PositionAction.OPEN,
            price=Decimal("10000"))

        self.assertTrue("OID1" in self.exchange._order_tracker._in_flight_orders)

    @aioresponses()
    async def test_create_order_exception(self, req_mock):
        url = web_utils.private_rest_url(CONSTANTS.CREATE_ORDER_URL, domain=self.domain)
        regex_url = re.compile(f"^{url}".replace(".", r"\.").replace("?", r"\?"))
        req_mock.post(regex_url, exception=Exception())
        self._simulate_trading_rules_initialized()
        await self.exchange._create_order(
            trade_type=TradeType.BUY,
            order_id="OID1",
            trading_pair=self.trading_pair,
            amount=Decimal("10000"),
            order_type=OrderType.LIMIT,
            position_action=PositionAction.OPEN,
            price=Decimal("1010"))
        await asyncio.sleep(0.001)

        self.assertTrue("OID1" not in self.exchange._order_tracker._in_flight_orders)

    # ---- Order Status Tests ----

    @aioresponses()
    async def test_request_order_status_successful(self, req_mock):
        self._simulate_trading_rules_initialized()
        self.exchange._last_poll_timestamp = 0

        self.exchange.start_tracking_order(
            order_id="OID1",
            exchange_order_id="8886774",
            trading_pair=self.trading_pair,
            trade_type=TradeType.SELL,
            price=Decimal("10000"),
            amount=Decimal("1"),
            order_type=OrderType.LIMIT,
            leverage=1,
            position_action=PositionAction.OPEN,
        )
        tracked_order = self.exchange._order_tracker.fetch_order("OID1")

        order = {
            "order": {
                "order_id": "8886774",
                "sub_account_id": self.sub_account_id,
                "metadata": {
                    "client_order_id": "OID1",
                    "create_time": str(int(2000 * 1e9)),
                },
                "state": "PARTIALLY_FILLED",
                "legs": [{
                    "instrument": self.symbol,
                    "size": "1",
                    "is_buying_asset": False,
                    "limit_price": "10000",
                }],
            }
        }

        url = web_utils.private_rest_url(CONSTANTS.GET_ORDER_URL, domain=self.domain)
        regex_url = re.compile(f"^{url}".replace(".", r"\.").replace("?", r"\?"))

        req_mock.post(regex_url, body=json.dumps(order))

        order_update = await self.exchange._request_order_status(tracked_order)

        self.assertEqual(order_update.client_order_id, "OID1")
        self.assertEqual(OrderState.PARTIALLY_FILLED, order_update.new_state)

    # ---- Balance Tests ----

    @aioresponses()
    async def test_update_balances(self, mock_api):
        url = web_utils.private_rest_url(CONSTANTS.ACCOUNT_SUMMARY_URL, domain=self.domain)
        regex_url = re.compile(f"^{url}".replace(".", r"\.").replace("?", r"\?"))

        response = {
            "result": {
                "sub_account_id": self.sub_account_id,
                "collaterals": [
                    {
                        "currency": "USDT",
                        "balance": "23.72469206",
                        "available_balance": "23.72469206",
                    },
                    {
                        "currency": "USDC",
                        "balance": "103.12345678",
                        "available_balance": "100.12345678",
                    }
                ],
            }
        }

        mock_api.post(regex_url, body=json.dumps(response))
        await self.exchange._update_balances()

        available_balances = self.exchange.available_balances
        total_balances = self.exchange.get_all_balances()

        self.assertEqual(Decimal("23.72469206"), available_balances["USDT"])
        self.assertEqual(Decimal("100.12345678"), available_balances["USDC"])
        self.assertEqual(Decimal("23.72469206"), total_balances["USDT"])
        self.assertEqual(Decimal("103.12345678"), total_balances["USDC"])

    # ---- Restore Tracking States Tests ----

    async def test_restore_tracking_states_only_registers_open_orders(self):
        orders = []
        orders.append(InFlightOrder(
            client_order_id="OID1",
            exchange_order_id="EOID1",
            trading_pair=self.trading_pair,
            order_type=OrderType.LIMIT,
            trade_type=TradeType.BUY,
            amount=Decimal("1000.0"),
            price=Decimal("1.0"),
            creation_timestamp=1640001112.223,
        ))
        orders.append(InFlightOrder(
            client_order_id="OID2",
            exchange_order_id="EOID2",
            trading_pair=self.trading_pair,
            order_type=OrderType.LIMIT,
            trade_type=TradeType.BUY,
            amount=Decimal("1000.0"),
            price=Decimal("1.0"),
            creation_timestamp=1640001112.223,
            initial_state=OrderState.CANCELED
        ))
        orders.append(InFlightOrder(
            client_order_id="OID3",
            exchange_order_id="EOID3",
            trading_pair=self.trading_pair,
            order_type=OrderType.LIMIT,
            trade_type=TradeType.BUY,
            amount=Decimal("1000.0"),
            price=Decimal("1.0"),
            creation_timestamp=1640001112.223,
            initial_state=OrderState.FILLED
        ))
        orders.append(InFlightOrder(
            client_order_id="OID4",
            exchange_order_id="EOID4",
            trading_pair=self.trading_pair,
            order_type=OrderType.LIMIT,
            trade_type=TradeType.BUY,
            amount=Decimal("1000.0"),
            price=Decimal("1.0"),
            creation_timestamp=1640001112.223,
            initial_state=OrderState.FAILED
        ))

        tracking_states = {order.client_order_id: order.to_json() for order in orders}

        self.exchange.restore_tracking_states(tracking_states)

        self.assertIn("OID1", self.exchange.in_flight_orders)
        self.assertNotIn("OID2", self.exchange.in_flight_orders)
        self.assertNotIn("OID3", self.exchange.in_flight_orders)
        self.assertNotIn("OID4", self.exchange.in_flight_orders)

    # ---- Limit Orders Tests ----

    async def test_limit_orders(self):
        self.exchange.start_tracking_order(
            order_id="OID1",
            exchange_order_id="8886774",
            trading_pair=self.trading_pair,
            trade_type=TradeType.BUY,
            price=Decimal("10000"),
            amount=Decimal("1"),
            order_type=OrderType.LIMIT,
            leverage=1,
            position_action=PositionAction.OPEN,
        )
        self.exchange.start_tracking_order(
            order_id="OID2",
            exchange_order_id="8886775",
            trading_pair=self.trading_pair,
            trade_type=TradeType.BUY,
            price=Decimal("10000"),
            amount=Decimal("1"),
            order_type=OrderType.LIMIT,
            leverage=1,
            position_action=PositionAction.OPEN,
        )

        limit_orders = self.exchange.limit_orders

        self.assertEqual(len(limit_orders), 2)
        self.assertIsInstance(limit_orders, list)

    async def test_process_order_event_open(self):
        self._simulate_trading_rules_initialized()
        self.exchange.start_tracking_order(
            order_id="OID1",
            exchange_order_id="8886774",
            trading_pair=self.trading_pair,
            trade_type=TradeType.BUY,
            price=Decimal("10000"),
            amount=Decimal("1"),
            order_type=OrderType.LIMIT,
            leverage=1,
            position_action=PositionAction.OPEN,
        )
        order = self.exchange.in_flight_orders.get("OID1")
        self.assertIsNotNone(order)

        order_event = {
            "stream": CONSTANTS.WS_ORDER_STREAM,
            "feed": {
                "order_id": "8886774",
                "metadata": {
                    "client_order_id": order.client_order_id,
                    "create_time": "1568879465651000000",
                },
                "state": "OPEN",
                "legs": [{
                    "instrument": self.symbol,
                    "size": "1",
                    "is_buying_asset": True,
                }],
            }
        }

        await self.exchange._process_user_stream_event(event_message=order_event)
        await asyncio.sleep(0.01)

        tracked_order = self.exchange._order_tracker.fetch_order("OID1")
        self.assertIsNotNone(tracked_order)
        self.assertEqual(OrderState.OPEN, tracked_order.current_state)

    async def test_process_order_event_filled(self):
        self._simulate_trading_rules_initialized()
        self.exchange.start_tracking_order(
            order_id="OID1",
            exchange_order_id="8886774",
            trading_pair=self.trading_pair,
            trade_type=TradeType.BUY,
            price=Decimal("10000"),
            amount=Decimal("1"),
            order_type=OrderType.LIMIT,
            leverage=1,
            position_action=PositionAction.OPEN,
        )
        order = self.exchange.in_flight_orders.get("OID1")
        self.assertIsNotNone(order)

        order_event = {
            "stream": CONSTANTS.WS_ORDER_STREAM,
            "feed": {
                "order_id": "8886774",
                "metadata": {
                    "client_order_id": order.client_order_id,
                    "create_time": "1568879465651000000",
                },
                "state": "FILLED",
                "legs": [{
                    "instrument": self.symbol,
                    "size": "1",
                    "is_buying_asset": True,
                }],
            }
        }

        await self.exchange._process_user_stream_event(event_message=order_event)
        await asyncio.sleep(0.01)

        tracked_order = self.exchange._order_tracker.fetch_order("OID1")
        self.assertIsNone(tracked_order)  # Filled orders are removed

    # ---- Get Last Traded Price Tests ----

    @aioresponses()
    async def test_get_last_traded_price(self, mock_api):
        url = web_utils.public_rest_url(CONSTANTS.MINI_TICKER_URL, domain=self.domain)
        regex_url = re.compile(f"^{url}".replace(".", r"\.").replace("?", r"\?"))

        mock_response = {
            "result": {
                "instrument": self.symbol,
                "last_price": "46382.32",
                "mark_price": "46385.80",
            }
        }
        mock_api.post(regex_url, body=json.dumps(mock_response))

        result = await self.exchange._get_last_traded_price(self.trading_pair)
        self.assertEqual(float("46382.32"), result)

    async def test_initialize_trading_pair_symbols_from_exchange_info_uses_results_key(self):
        exchange_info = {
            "results": [
                {
                    "instrument": "BTC_USDC_Perp",
                    "kind": "PERPETUAL",
                    "is_active": True,
                }
            ]
        }
        self.exchange._initialize_trading_pair_symbols_from_exchange_info(exchange_info)

        symbol_map = await self.exchange.trading_pair_symbol_map()
        self.assertEqual("BTC-USDC", symbol_map["BTC_USDC_Perp"])

    async def test_exchange_symbol_for_trading_pair_falls_back_when_symbol_map_missing(self):
        self.exchange._set_trading_pair_symbol_map(bidict())

        symbol = await self.exchange.exchange_symbol_for_trading_pair("BTC-USDC")

        self.assertEqual("BTC_USDC_Perp", symbol)

    async def test_place_order_fails_without_private_key(self):
        self._simulate_trading_rules_initialized()
        self.exchange.grvt_perpetual_private_key = None

        with self.assertRaises(ValueError):
            await self.exchange._place_order(
                trade_type=TradeType.BUY,
                order_id="OID1",
                trading_pair=self.trading_pair,
                amount=Decimal("1"),
                order_type=OrderType.LIMIT,
                position_action=PositionAction.OPEN,
                price=Decimal("10000"),
            )

    # ---- Helpers ----

    def _simulate_trading_rules_initialized(self):
        margin_asset = self.quote_asset
        mocked_response = self._get_exchange_info_mock_response(margin_asset)
        self.exchange._initialize_trading_pair_symbols_from_exchange_info(mocked_response)
        self.exchange._trading_rules = {
            self.trading_pair: TradingRule(
                trading_pair=self.trading_pair,
                min_order_size=Decimal(str(1)),
                min_price_increment=Decimal(str(2)),
                min_base_amount_increment=Decimal(str(3)),
                min_notional_size=Decimal(str(4)),
                buy_order_collateral_token=margin_asset,
                sell_order_collateral_token=margin_asset,
            )
        }
        return self.exchange._trading_rules
