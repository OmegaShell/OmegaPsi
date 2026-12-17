"""Row serializers mapping Omega Psi domain models to omega_psi_v4 ClickHouse/PostgreSQL tables."""

from __future__ import annotations

import datetime
import hashlib
import json
import uuid
from typing import Any, Dict, List, Sequence, Tuple

from .models import BatchManifest, BlockHeader, NormalizedTransfer


def _utc_iso_ms(ts_ms: int) -> str:
    sec, ms = divmod(ts_ms, 1000)
    dt = datetime.datetime.fromtimestamp(sec, tz=datetime.timezone.utc)
    return f"{dt.strftime('%Y-%m-%d %H:%M:%S')}.{ms:03d}"


def _validate_uuid(batch_id: str) -> str:
    parsed = uuid.UUID(str(batch_id))
    return str(parsed)


def build_v04_clickhouse_payload(
    *,
    batch_id: str,
    stream_id: int,
    headers: Sequence[BlockHeader],
    transfers: Sequence[NormalizedTransfer],
) -> Dict[str, List[Dict[str, Any]]]:
    """Build deterministic payloads aligned 1-to-1 with omega_psi_v4 ClickHouse DDL columns.

    Requires an explicit valid UUID `batch_id` so zero-event blocks never produce null batch IDs.
    Deduplicates `tx_lookup` by (chain_id, tx_id, asset_id, position).
    Serializes `content_sha256` as raw 32-byte binary matching ClickHouse FixedString(32).
    """
    valid_batch_id = _validate_uuid(batch_id)

    unit_rows: List[Dict[str, Any]] = []
    transfer_rows: List[Dict[str, Any]] = []
    movement_rows: List[Dict[str, Any]] = []
    tx_lookup_rows: List[Dict[str, Any]] = []
    seen_lookup: set[Tuple[int, str, int, int]] = set()

    transfers_by_block: Dict[int, List[NormalizedTransfer]] = {}
    for t in transfers:
        if _validate_uuid(t.batch_id) != valid_batch_id:
            raise ValueError(
                f"Transfer batch_id {t.batch_id} does not match payload batch_id {valid_batch_id}"
            )
        transfers_by_block.setdefault(t.block_height, []).append(t)

    for h in sorted(headers, key=lambda x: x.height):
        block_transfers = transfers_by_block.get(h.height, [])
        content_digest = hashlib.sha256(
            json.dumps(
                {
                    "height": h.height,
                    "hash": h.block_hash,
                    "parent": h.parent_hash,
                    "tx_count": h.tx_count,
                    "transfers": [
                        [t.tx_id, t.event_index, t.event_path, str(t.raw_amount)]
                        for t in block_transfers
                    ],
                },
                separators=(",", ":"),
                sort_keys=True,
            ).encode("utf-8")
        ).digest()
        unit_rows.append(
            {
                "batch_id": valid_batch_id,
                "stream_id": stream_id,
                "chain_id": h.internal_chain_id,
                "position": h.height,
                "unit_kind": "block",
                "block_height": h.height,
                "block_hash": h.block_hash,
                "parent_position": h.height - 1 if h.height > 0 else None,
                "parent_hash": h.parent_hash,
                "block_time": _utc_iso_ms(h.timestamp_ms),
                "tx_count": h.tx_count,
                "is_solidified": 1 if h.is_solidified else 0,
                "content_sha256": content_digest,
            }
        )

    for t in sorted(transfers, key=lambda x: (x.block_height, x.tx_index, x.event_index, x.event_path)):
        event_path = t.event_path
        block_time = _utc_iso_ms(t.timestamp_ms)
        amt_str = str(t.raw_amount)

        transfer_rows.append(
            {
                "batch_id": valid_batch_id,
                "stream_id": stream_id,
                "chain_id": t.internal_chain_id,
                "asset_id": t.asset_id,
                "position": t.block_height,
                "tx_index": t.tx_index,
                "event_seq": t.event_index,
                "block_hash": t.block_hash,
                "tx_id": t.tx_id,
                "event_path": event_path,
                "transfer_kind": t.transfer_kind.value,
                "source_kind": t.source_provenance,
                "from_kind": "address",
                "from_id": t.from_address,
                "to_kind": "address",
                "to_id": t.to_address,
                "amount_raw": amt_str,
                "decimals": t.decimals,
                "block_time": block_time,
            }
        )

        for direction, subject, counterparty in (
            ("out", t.from_address, t.to_address),
            ("in", t.to_address, t.from_address),
        ):
            movement_rows.append(
                {
                    "batch_id": valid_batch_id,
                    "stream_id": stream_id,
                    "chain_id": t.internal_chain_id,
                    "asset_id": t.asset_id,
                    "position": t.block_height,
                    "tx_index": t.tx_index,
                    "event_seq": t.event_index,
                    "block_hash": t.block_hash,
                    "tx_id": t.tx_id,
                    "event_path": event_path,
                    "subject_kind": "address",
                    "subject_id": subject,
                    "counterparty_kind": "address",
                    "counterparty_id": counterparty,
                    "direction": direction,
                    "movement_kind": t.transfer_kind.value,
                    "amount_raw": amt_str,
                    "block_time": block_time,
                }
            )

        lookup_key = (t.internal_chain_id, t.tx_id, t.asset_id, t.block_height)
        if lookup_key not in seen_lookup:
            seen_lookup.add(lookup_key)
            tx_lookup_rows.append(
                {
                    "batch_id": valid_batch_id,
                    "chain_id": t.internal_chain_id,
                    "tx_id": t.tx_id,
                    "asset_id": t.asset_id,
                    "position": t.block_height,
                }
            )

    return {
        "chain_units": unit_rows,
        "transfers": transfer_rows,
        "movements": movement_rows,
        "tx_lookup": tx_lookup_rows,
    }


def build_v04_manifest_row(manifest: BatchManifest, spool_path: str) -> Dict[str, Any]:
    """Build control-plane integrity_manifests row matching omega_psi_v4 PostgreSQL DDL."""
    valid_batch_id = _validate_uuid(manifest.batch_id)
    return {
        "batch_id": valid_batch_id,
        "manifest_sha256": bytes.fromhex(manifest.digest_sha256),
        "block_count": manifest.block_count,
        "transfer_count": manifest.transfer_count,
        "movement_count": manifest.movement_count,
        "tx_lookup_count": manifest.tx_lookup_count,
        "total_raw_amount": str(manifest.total_raw_amount),
        "first_block_hash": bytes.fromhex(manifest.first_block_hash),
        "first_parent_hash": bytes.fromhex(manifest.first_parent_hash),
        "last_block_hash": bytes.fromhex(manifest.last_block_hash),
        "spool_path": spool_path,
        "schema_version": "v0.4",
    }
