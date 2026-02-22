import random
import time
from decimal import Decimal
from typing import Any, Dict

from eth_account import Account
from eth_account.messages import encode_typed_data

from hummingbot.connector.derivative.grvt_perpetual import grvt_perpetual_constants as CONSTANTS

_EIP712_ORDER_MESSAGE_TYPE = {
    "Order": [
        {"name": "subAccountID", "type": "uint64"},
        {"name": "isMarket", "type": "bool"},
        {"name": "timeInForce", "type": "uint8"},
        {"name": "postOnly", "type": "bool"},
        {"name": "reduceOnly", "type": "bool"},
        {"name": "legs", "type": "OrderLeg[]"},
        {"name": "nonce", "type": "uint32"},
        {"name": "expiration", "type": "int64"},
    ],
    "OrderLeg": [
        {"name": "assetID", "type": "uint256"},
        {"name": "contractSize", "type": "uint64"},
        {"name": "limitPrice", "type": "uint64"},
        {"name": "isBuyingContract", "type": "bool"},
    ],
}

_TIME_IN_FORCE_TO_SIGN_TIME_IN_FORCE = {
    CONSTANTS.TIME_IN_FORCE_GTC: 1,
    CONSTANTS.TIME_IN_FORCE_IOC: 3,
    CONSTANTS.TIME_IN_FORCE_FOK: 4,
}

_CHAIN_IDS = {
    CONSTANTS.DOMAIN: 325,
    CONSTANTS.TESTNET_DOMAIN: 326,
}

_PRICE_MULTIPLIER = Decimal("1000000000")
_NSEC_IN_SEC = 1_000_000_000


def _to_uint(value: Any) -> int:
    if isinstance(value, int):
        return value
    value_str = str(value).strip()
    if value_str.lower().startswith("0x"):
        return int(value_str, 16)
    return int(value_str)


def _domain_data(domain: str) -> Dict[str, Any]:
    return {
        "name": "GRVT Exchange",
        "version": "0",
        "chainId": _CHAIN_IDS.get(domain, _CHAIN_IDS[CONSTANTS.DOMAIN]),
    }


def _to_hex_32(value: int) -> str:
    return f"0x{value.to_bytes(32, byteorder='big').hex()}"


def build_order_signature(
    private_key: str,
    domain: str,
    sub_account_id: str,
    instrument_hash: Any,
    base_decimals: Any,
    is_market: bool,
    time_in_force: str,
    post_only: bool,
    reduce_only: bool,
    is_buying_contract: bool,
    size: Decimal,
    limit_price: Decimal,
) -> Dict[str, Any]:
    if instrument_hash is None:
        raise ValueError("Missing instrument_hash in GRVT instrument data for signing.")
    if base_decimals is None:
        raise ValueError("Missing base_decimals in GRVT instrument data for signing.")

    sub_account_id_uint = _to_uint(sub_account_id)
    asset_id_uint = _to_uint(instrument_hash)
    base_decimals_int = int(base_decimals)
    if time_in_force not in _TIME_IN_FORCE_TO_SIGN_TIME_IN_FORCE:
        raise ValueError(f"Unsupported GRVT time_in_force for signing: {time_in_force}")

    nonce = random.randint(0, (2 ** 32) - 1)
    expiration = time.time_ns() + (24 * 60 * 60 * _NSEC_IN_SEC)

    leg = {
        "assetID": asset_id_uint,
        "contractSize": int(Decimal(size) * (Decimal(10) ** base_decimals_int)),
        "limitPrice": int(Decimal(limit_price) * _PRICE_MULTIPLIER),
        "isBuyingContract": bool(is_buying_contract),
    }

    message_data = {
        "subAccountID": sub_account_id_uint,
        "isMarket": bool(is_market),
        "timeInForce": _TIME_IN_FORCE_TO_SIGN_TIME_IN_FORCE[time_in_force],
        "postOnly": bool(post_only),
        "reduceOnly": bool(reduce_only),
        "legs": [leg],
        "nonce": nonce,
        "expiration": expiration,
    }

    signable_message = encode_typed_data(
        _domain_data(domain),
        _EIP712_ORDER_MESSAGE_TYPE,
        message_data,
    )
    signed_message = Account.sign_message(signable_message, private_key)
    signer = Account.from_key(private_key).address

    return {
        "r": _to_hex_32(signed_message.r),
        "s": _to_hex_32(signed_message.s),
        "v": signed_message.v,
        "expiration": str(expiration),
        "nonce": nonce,
        "signer": signer,
    }
