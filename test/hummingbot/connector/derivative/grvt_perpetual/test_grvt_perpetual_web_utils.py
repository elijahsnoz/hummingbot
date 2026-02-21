from test.isolated_asyncio_wrapper_test_case import IsolatedAsyncioWrapperTestCase

import hummingbot.connector.derivative.grvt_perpetual.grvt_perpetual_constants as CONSTANTS
import hummingbot.connector.derivative.grvt_perpetual.grvt_perpetual_web_utils as web_utils


class GrvtPerpetualWebUtilsUnitTests(IsolatedAsyncioWrapperTestCase):

    def test_public_rest_url_mainnet(self):
        url = web_utils.public_rest_url(CONSTANTS.ALL_INSTRUMENTS_URL, domain=CONSTANTS.DOMAIN)
        self.assertEqual(f"{CONSTANTS.MARKET_DATA_BASE_URL}{CONSTANTS.ALL_INSTRUMENTS_URL}", url)

    def test_public_rest_url_testnet(self):
        url = web_utils.public_rest_url(CONSTANTS.ALL_INSTRUMENTS_URL, domain=CONSTANTS.TESTNET_DOMAIN)
        self.assertEqual(f"{CONSTANTS.TESTNET_MARKET_DATA_BASE_URL}{CONSTANTS.ALL_INSTRUMENTS_URL}", url)

    def test_private_rest_url_mainnet(self):
        url = web_utils.private_rest_url(CONSTANTS.CREATE_ORDER_URL, domain=CONSTANTS.DOMAIN)
        self.assertEqual(f"{CONSTANTS.PERPETUAL_BASE_URL}{CONSTANTS.CREATE_ORDER_URL}", url)

    def test_private_rest_url_testnet(self):
        url = web_utils.private_rest_url(CONSTANTS.CREATE_ORDER_URL, domain=CONSTANTS.TESTNET_DOMAIN)
        self.assertEqual(f"{CONSTANTS.TESTNET_BASE_URL}{CONSTANTS.CREATE_ORDER_URL}", url)

    def test_auth_url_mainnet(self):
        url = web_utils.auth_url(domain=CONSTANTS.DOMAIN)
        self.assertEqual(CONSTANTS.AUTH_BASE_URL, url)

    def test_auth_url_testnet(self):
        url = web_utils.auth_url(domain=CONSTANTS.TESTNET_DOMAIN)
        self.assertEqual(CONSTANTS.TESTNET_AUTH_BASE_URL, url)

    def test_wss_url_mainnet(self):
        url = web_utils.wss_url(domain=CONSTANTS.DOMAIN)
        self.assertEqual(CONSTANTS.PERPETUAL_WS_URL, url)

    def test_wss_url_testnet(self):
        url = web_utils.wss_url(domain=CONSTANTS.TESTNET_DOMAIN)
        self.assertEqual(CONSTANTS.TESTNET_WS_URL, url)

    def test_trade_wss_url_mainnet(self):
        url = web_utils.trade_wss_url(domain=CONSTANTS.DOMAIN)
        self.assertEqual(CONSTANTS.PERPETUAL_TRADE_WS_URL, url)

    def test_trade_wss_url_testnet(self):
        url = web_utils.trade_wss_url(domain=CONSTANTS.TESTNET_DOMAIN)
        self.assertEqual(CONSTANTS.TESTNET_TRADE_WS_URL, url)

    def test_is_exchange_information_valid_perpetual_active(self):
        rule = {"kind": "PERPETUAL", "is_active": True}
        self.assertTrue(web_utils.is_exchange_information_valid(rule))

    def test_is_exchange_information_valid_perpetual_inactive(self):
        rule = {"kind": "PERPETUAL", "is_active": False}
        self.assertFalse(web_utils.is_exchange_information_valid(rule))

    def test_is_exchange_information_valid_not_perpetual(self):
        rule = {"kind": "FUTURE", "is_active": True}
        self.assertFalse(web_utils.is_exchange_information_valid(rule))

    def test_is_exchange_information_valid_with_instrument_suffix(self):
        rule = {"instrument": "BTC_USDC_Perp"}
        self.assertTrue(web_utils.is_exchange_information_valid(rule))

    def test_is_exchange_information_valid_with_status(self):
        rule = {"kind": "perpetual", "status": "active"}
        self.assertTrue(web_utils.is_exchange_information_valid(rule))

    def test_convert_to_exchange_trading_pair(self):
        result = web_utils.convert_to_exchange_trading_pair("BTC-USDT")
        self.assertEqual("BTC_USDT_Perp", result)

    def test_convert_from_exchange_trading_pair(self):
        result = web_utils.convert_from_exchange_trading_pair("BTC_USDT_Perp")
        self.assertEqual("BTC-USDT", result)

    def test_convert_from_exchange_trading_pair_non_perp(self):
        result = web_utils.convert_from_exchange_trading_pair("BTC_USDT_Fut_20Oct23")
        self.assertEqual("BTC_USDT_Fut_20Oct23", result)

    def test_create_throttler(self):
        throttler = web_utils.create_throttler()
        self.assertIsNotNone(throttler)

    def test_build_api_factory(self):
        factory = web_utils.build_api_factory()
        self.assertIsNotNone(factory)
