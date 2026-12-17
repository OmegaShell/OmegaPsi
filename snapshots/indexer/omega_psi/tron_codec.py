"""TRON address codec and TRC-20 receipt-log decoder."""

from __future__ import annotations

import hashlib
import re
from typing import Any, Dict, List, Tuple

from .models import (
    AssetSpec,
    BlacklistEvent,
    BlockHeader,
    NormalizedTransfer,
    StreamType,
    TransferKind,
)

BASE58_ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
BASE58_INDEX = {ch: idx for idx, ch in enumerate(BASE58_ALPHABET)}
TRON_VERSION_BYTE = 0x41
TRON_ZERO_HEX20 = "0" * 40
TRON_ZERO_ADDRESS = "T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb"
TRANSFER_EVENT_TOPIC = (
    "ddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
)
ADDED_BLACKLIST_EVENT_TOPIC = (
    "42e160154868087d6bfdc0ca23d52a1c0381a67c9be227bdd6531928465c4b33"
)
REMOVED_BLACKLIST_EVENT_TOPIC = (
    "d7e9ec6e6ecd65492dce6bf513cd6867560d49544421d0783ddf06e76c24470c"
)

_RE_HEX20 = re.compile(r"^(?:0x)?([0-9a-fA-F]{40})$")
_RE_HEX21_TRON = re.compile(r"^(?:0x)?41([0-9a-fA-F]{40})$")
_RE_ABI_TOPIC_ADDR = re.compile(r"^(?:0x)?0{24}([0-9a-fA-F]{40})$")
_RE_HEX64 = re.compile(r"^(?:0x)?([0-9a-fA-F]{64})$")


class TronCodecError(ValueError):
    """Raised on malformed TRON addresses, topics, or receipt payloads."""


def _double_sha256(payload: bytes) -> bytes:
    return hashlib.sha256(hashlib.sha256(payload).digest()).digest()


def base58check_encode_tron(hex20: str) -> str:
    """Encode a 20-byte TRON address (hex without 0x/41) into Base58Check (T...)."""
    m = _RE_HEX20.fullmatch(hex20)
    if not m:
        raise TronCodecError(f"Expected 20-byte hex address, got: {hex20!r}")
    payload = bytes([TRON_VERSION_BYTE]) + bytes.fromhex(m.group(1))
    raw = payload + _double_sha256(payload)[:4]
    num = int.from_bytes(raw, "big")
    chars: List[str] = []
    while num > 0:
        num, rem = divmod(num, 58)
        chars.append(BASE58_ALPHABET[rem])
    leading_zeros = len(raw) - len(raw.lstrip(b"\x00"))
    return ("1" * leading_zeros) + "".join(reversed(chars))


def base58check_decode_tron(address: str) -> str:
    """Decode and checksum-verify a TRON Base58Check address to 20-byte lowercase hex."""
    if not isinstance(address, str) or not re.fullmatch(
        r"T[1-9A-HJ-NP-Za-km-z]{33}", address
    ):
        raise TronCodecError(f"Invalid TRON Base58Check format: {address!r}")
    num = 0
    for ch in address:
        idx = BASE58_INDEX.get(ch)
        if idx is None:
            raise TronCodecError(f"Invalid Base58 character in address: {address!r}")
        num = num * 58 + idx
    raw = num.to_bytes(25, "big")
    if raw[0] != TRON_VERSION_BYTE:
        raise TronCodecError(f"Invalid TRON version byte: {raw[0]:#x}")
    if _double_sha256(raw[:21])[:4] != raw[21:]:
        raise TronCodecError(f"TRON Base58Check checksum mismatch: {address!r}")
    return raw[1:21].hex()


def normalize_tron_address(value: str) -> Tuple[str, str]:
    """Normalize Base58Check, 41-hex, 20-byte hex, or ABI topic word to (base58, hex20)."""
    if not isinstance(value, str):
        raise TronCodecError("TRON address must be a string")
    if value.startswith("T"):
        hex20 = base58check_decode_tron(value)
        return value, hex20
    m21 = _RE_HEX21_TRON.fullmatch(value)
    if m21:
        hex20 = m21.group(1).lower()
        return base58check_encode_tron(hex20), hex20
    m_topic = _RE_ABI_TOPIC_ADDR.fullmatch(value)
    if m_topic:
        hex20 = m_topic.group(1).lower()
        return base58check_encode_tron(hex20), hex20
    m20 = _RE_HEX20.fullmatch(value)
    if m20:
        hex20 = m20.group(1).lower()
        return base58check_encode_tron(hex20), hex20
    raise TronCodecError(f"Unrecognized TRON address representation: {value!r}")


def _clean_hex(value: str) -> str:
    if not isinstance(value, str):
        raise TronCodecError("Hex field must be a string")
    return value[2:].lower() if value.lower().startswith("0x") else value.lower()


def is_successful_tx_info(tx_info: Dict[str, Any]) -> bool:
    """Verify receipt-level success on a TRON TransactionInfo record.

    For smart contract calls (TRC-20), TRON sets receipt.result == 'SUCCESS' and
    does not set top-level result == 'FAILED'. Non-contract txs without receipt.result
    cannot emit TRC-20 logs and must return False.
    """
    if not isinstance(tx_info, dict):
        return False
    if tx_info.get("result") == "FAILED":
        return False
    receipt = tx_info.get("receipt")
    if not isinstance(receipt, dict):
        return False
    return receipt.get("result") == "SUCCESS"


def decode_trc20_transfers_from_tx_info(
    *,
    tx_info: Dict[str, Any],
    block_header: BlockHeader,
    tx_index: int,
    asset: AssetSpec,
    batch_id: str,
    stream_type: StreamType,
    source_provenance: str,
) -> List[NormalizedTransfer]:
    """Decode all valid TRC-20 Transfer logs for a target asset from TransactionInfo.

    Handles standard transfers, mints, burns, self-transfers, zero-amount transfers,
    multiple Transfer events in one tx, and transfers triggered by other contracts.
    """
    if not is_successful_tx_info(tx_info):
        return []

    tx_id = _clean_hex(str(tx_info.get("id", "")))
    if not re.fullmatch(r"[0-9a-f]{64}", tx_id):
        raise TronCodecError(f"Invalid transaction ID in TransactionInfo: {tx_info.get('id')!r}")

    info_block = tx_info.get("blockNumber")
    if info_block is not None and int(info_block) != block_header.height:
        raise TronCodecError(
            f"TransactionInfo blockNumber {info_block} != header height {block_header.height}"
        )

    logs = tx_info.get("log")
    if not logs:
        return []
    if not isinstance(logs, list):
        raise TronCodecError("TransactionInfo.log must be a list when present")

    target_hex = asset.contract_hex.lower()
    ts_ms = int(tx_info.get("blockTimeStamp", block_header.timestamp_ms))
    results: List[NormalizedTransfer] = []

    for event_index, entry in enumerate(logs):
        if not isinstance(entry, dict):
            raise TronCodecError(f"Malformed log entry at index {event_index}")

        raw_addr = entry.get("address")
        if not raw_addr:
            continue
        _, log_addr_hex20 = normalize_tron_address(str(raw_addr))
        if log_addr_hex20 != target_hex:
            continue

        topics = entry.get("topics")
        if not isinstance(topics, list) or len(topics) != 3:
            continue

        topic0 = _clean_hex(str(topics[0]))
        if topic0 != TRANSFER_EVENT_TOPIC:
            continue

        from_b58, from_hex = normalize_tron_address(str(topics[1]))
        to_b58, to_hex = normalize_tron_address(str(topics[2]))

        data_match = _RE_HEX64.fullmatch(str(entry.get("data", "")))
        if not data_match:
            raise TronCodecError(
                f"Invalid Transfer log data width in tx {tx_id} event {event_index}"
            )
        raw_amount = int(data_match.group(1), 16)

        if from_hex == TRON_ZERO_HEX20 and to_hex == TRON_ZERO_HEX20:
            kind = TransferKind.SELF
        elif from_hex == TRON_ZERO_HEX20:
            kind = TransferKind.MINT
        elif to_hex == TRON_ZERO_HEX20:
            kind = TransferKind.BURN
        elif from_hex == to_hex:
            kind = TransferKind.SELF
        else:
            kind = TransferKind.STANDARD

        results.append(
            NormalizedTransfer(
                internal_chain_id=block_header.internal_chain_id,
                asset_id=asset.asset_id,
                stream_type=stream_type,
                batch_id=batch_id,
                block_height=block_header.height,
                block_hash=block_header.block_hash,
                tx_id=tx_id,
                tx_index=tx_index,
                event_index=event_index,
                timestamp_ms=ts_ms,
                from_address=from_b58,
                to_address=to_b58,
                raw_amount=raw_amount,
                decimals=asset.decimals,
                transfer_kind=kind,
                contract_address=asset.contract_canonical,
                is_solidified=block_header.is_solidified,
                source_provenance=source_provenance,
            )
        )

    return results


def decode_usdt_blacklist_events_from_tx_info(
    *,
    tx_info: Dict[str, Any],
    block_header: BlockHeader,
    asset: AssetSpec,
) -> List[BlacklistEvent]:
    """Decode AddedBlackList(address) and RemovedBlackList(address) events from TransactionInfo."""
    if not is_successful_tx_info(tx_info):
        return []
    logs = tx_info.get("log")
    if not logs or not isinstance(logs, list):
        return []

    tx_id = _clean_hex(str(tx_info.get("id", "")))
    if not re.fullmatch(r"[0-9a-f]{64}", tx_id):
        return []

    target_hex = asset.contract_hex.lower()
    ts_ms = int(tx_info.get("blockTimeStamp", block_header.timestamp_ms))
    events: List[BlacklistEvent] = []

    for event_index, entry in enumerate(logs):
        if not isinstance(entry, dict):
            continue
        raw_addr = entry.get("address")
        if not raw_addr:
            continue
        try:
            _, log_addr_hex20 = normalize_tron_address(str(raw_addr))
        except TronCodecError:
            continue
        if log_addr_hex20 != target_hex:
            continue

        topics = entry.get("topics")
        if not isinstance(topics, list) or not topics:
            continue
        topic0 = _clean_hex(str(topics[0]))
        if topic0 == ADDED_BLACKLIST_EVENT_TOPIC:
            action = "added"
        elif topic0 == REMOVED_BLACKLIST_EVENT_TOPIC:
            action = "removed"
        else:
            continue

        raw_subject: Optional[str] = None
        if len(topics) >= 2 and topics[1]:
            raw_subject = str(topics[1])
        else:
            data_clean = _clean_hex(str(entry.get("data", "")))
            if len(data_clean) >= 64:
                raw_subject = data_clean[:64]
        if not raw_subject:
            continue
        try:
            subj_b58, _ = normalize_tron_address(raw_subject)
        except TronCodecError:
            continue

        events.append(
            BlacklistEvent(
                internal_chain_id=block_header.internal_chain_id,
                asset_id=asset.asset_id,
                block_height=block_header.height,
                tx_id=tx_id,
                event_index=event_index,
                timestamp_ms=ts_ms,
                action=action,
                address=subj_b58,
                contract_address=asset.contract_canonical,
            )
        )
    return events
