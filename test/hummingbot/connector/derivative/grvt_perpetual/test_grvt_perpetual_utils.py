from test.isolated_asyncio_wrapper_test_case import IsolatedAsyncioWrapperTestCase

from hummingbot.connector.derivative.grvt_perpetual.grvt_perpetual_utils import (
    DEFAULT_FEES,
    EXAMPLE_PAIR,
    KEYS,
    OTHER_DOMAINS,
    OTHER_DOMAINS_KEYS,
    GrvtPerpetualConfigMap,
    GrvtPerpetualTestnetConfigMap,
)


class GrvtPerpetualUtilsUnitTests(IsolatedAsyncioWrapperTestCase):

    def test_default_fees(self):
        self.assertIsNotNone(DEFAULT_FEES)

    def test_example_pair(self):
        self.assertEqual("BTC-USDT", EXAMPLE_PAIR)

    def test_connector_name(self):
        config = GrvtPerpetualConfigMap.model_construct()
        self.assertEqual("grvt_perpetual", config.connector)

    def test_testnet_connector_name(self):
        config = GrvtPerpetualTestnetConfigMap.model_construct()
        self.assertEqual("grvt_perpetual_testnet", config.connector)

    def test_keys_exist(self):
        self.assertIsNotNone(KEYS)

    def test_other_domains(self):
        self.assertIn("grvt_perpetual_testnet", OTHER_DOMAINS)

    def test_other_domains_keys(self):
        self.assertIn("grvt_perpetual_testnet", OTHER_DOMAINS_KEYS)
