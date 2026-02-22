from decimal import Decimal
from test.isolated_asyncio_wrapper_test_case import IsolatedAsyncioWrapperTestCase

from eth_account import Account

import hummingbot.connector.derivative.grvt_perpetual.grvt_perpetual_constants as CONSTANTS
from hummingbot.connector.derivative.grvt_perpetual.grvt_perpetual_order_sign_utils import build_order_signature


class GrvtPerpetualOrderSignUtilsUnitTests(IsolatedAsyncioWrapperTestCase):

    def setUp(self) -> None:
        super().setUp()
        self.private_key = "0x59c6995e998f97a5a0044966f094538ce5f9ac8f6d44ed77f5b7f31f6f6e4d31"  # noqa: mock
        self.signer = Account.from_key(self.private_key).address

    def test_build_order_signature_returns_expected_fields(self):
        signature = build_order_signature(
            private_key=self.private_key,
            domain=CONSTANTS.TESTNET_DOMAIN,
            sub_account_id="0x1234567890abcdef",
            instrument_hash="0x030501",
            base_decimals=8,
            is_market=False,
            time_in_force=CONSTANTS.TIME_IN_FORCE_GTC,
            post_only=False,
            reduce_only=False,
            is_buying_contract=True,
            size=Decimal("0.1"),
            limit_price=Decimal("1000"),
        )

        self.assertEqual(self.signer, signature["signer"])
        self.assertIn(signature["v"], [27, 28])
        self.assertTrue(signature["r"].startswith("0x") and len(signature["r"]) == 66)
        self.assertTrue(signature["s"].startswith("0x") and len(signature["s"]) == 66)
        self.assertTrue(int(signature["expiration"]) > 0)
        self.assertTrue(0 <= int(signature["nonce"]) <= (2 ** 32) - 1)

    def test_build_order_signature_changes_with_nonce(self):
        signature_one = build_order_signature(
            private_key=self.private_key,
            domain=CONSTANTS.DOMAIN,
            sub_account_id="1",
            instrument_hash=1,
            base_decimals=8,
            is_market=False,
            time_in_force=CONSTANTS.TIME_IN_FORCE_GTC,
            post_only=False,
            reduce_only=False,
            is_buying_contract=True,
            size=Decimal("1"),
            limit_price=Decimal("1"),
        )
        signature_two = build_order_signature(
            private_key=self.private_key,
            domain=CONSTANTS.DOMAIN,
            sub_account_id="1",
            instrument_hash=1,
            base_decimals=8,
            is_market=False,
            time_in_force=CONSTANTS.TIME_IN_FORCE_GTC,
            post_only=False,
            reduce_only=False,
            is_buying_contract=True,
            size=Decimal("1"),
            limit_price=Decimal("1"),
        )

        self.assertNotEqual(signature_one["nonce"], signature_two["nonce"])
        self.assertNotEqual(signature_one["r"], signature_two["r"])

    def test_build_order_signature_raises_for_unsupported_time_in_force(self):
        with self.assertRaises(ValueError):
            build_order_signature(
                private_key=self.private_key,
                domain=CONSTANTS.DOMAIN,
                sub_account_id="1",
                instrument_hash=1,
                base_decimals=8,
                is_market=False,
                time_in_force="ALL_OR_NONE",
                post_only=False,
                reduce_only=False,
                is_buying_contract=True,
                size=Decimal("1"),
                limit_price=Decimal("1"),
            )
