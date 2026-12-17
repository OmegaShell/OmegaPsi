"""Core multi-chain and multi-asset domain models for Omega Psi."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple


class StreamType(str, Enum):
    """Independent ingestion stream identifiers."""

    BACKFILL = "backfill"
    LIVE = "live"


class BatchStatus(str, Enum):
    """Lifecycle states for the 10-step Publication Barrier."""

    RESERVED = "reserved"
    SPOOLED = "spooled"
    WRITING = "writing"
    INSERTED = "inserted"
    VERIFIED = "verified"
    PUBLISHED = "published"
    QUARANTINED = "quarantined"
    ABORTED = "aborted"
    REORGED = "reorged"


class TransferKind(str, Enum):
    """Semantic classification of a decoded token transfer event."""

    STANDARD = "standard"
    MINT = "mint"
    BURN = "burn"
    SELF = "self"


@dataclass(frozen=True)
class ChainSpec:
    """Multi-chain registry entry defining protocol behavior and finality rules."""

    internal_chain_id: int
    protocol_chain_id: str
    chain_key: str
    network_family: str
    genesis_hash: str
    finality_policy: str
    cursor_type: str
    enabled: bool = False


@dataclass(frozen=True)
class AssetSpec:
    """Multi-asset registry entry keyed by network and canonical identity, never symbol alone."""

    asset_id: int
    internal_chain_id: int
    asset_family: str
    symbol: str
    standard: str
    contract_canonical: str
    contract_hex: str
    decimals: int
    representation_type: str
    first_relevant_block: Optional[int]
    source_reference: str
    enabled: bool = False


@dataclass(frozen=True)
class ChainIdentity:
    """Verified runtime identity returned by a local or archive blockchain node."""

    chain_key: str
    protocol_chain_id: str
    genesis_hash: str
    node_version: Optional[str] = None


@dataclass(frozen=True)
class BlockHeader:
    """Canonical block metadata supporting chain linkage and finality checks."""

    internal_chain_id: int
    height: int
    block_hash: str
    parent_hash: str
    timestamp_ms: int
    is_solidified: bool
    tx_count: int


@dataclass(frozen=True)
class NormalizedTransfer:
    """Deterministic, zero-float representation of a verified token transfer event."""

    internal_chain_id: int
    asset_id: int
    stream_type: StreamType
    batch_id: str
    block_height: int
    block_hash: str
    tx_id: str
    tx_index: int
    event_index: int
    timestamp_ms: int
    from_address: str
    to_address: str
    raw_amount: int
    decimals: int
    transfer_kind: TransferKind
    contract_address: str
    is_solidified: bool
    source_provenance: str
    event_path: str = ""

    def __post_init__(self) -> None:
        if isinstance(self.raw_amount, bool) or not isinstance(self.raw_amount, int):
            raise TypeError("raw_amount must be an exact integer")
        if self.raw_amount < 0 or self.raw_amount >= 2**256:
            raise ValueError("raw_amount out of UInt256 bounds")
        if self.event_index < 0 or self.tx_index < 0 or self.block_height < 0:
            raise ValueError("block_height, tx_index, and event_index must be non-negative")
        if not self.event_path:
            object.__setattr__(self, "event_path", f"log:{self.event_index}")


@dataclass(frozen=True)
class BlockBundle:
    """Raw validated block payload fetched from a ChainAdapter."""

    header: BlockHeader
    raw_transactions: Tuple[Dict[str, Any], ...]
    raw_receipts: Tuple[Dict[str, Any], ...]


@dataclass(frozen=True)
class LiveBalance:
    """Point-in-time balance queried directly from the local blockchain node."""

    chain_key: str
    address: str
    asset_symbol: str
    contract: Optional[str]
    raw_amount: int
    decimals: int
    block_height: Optional[int]
    is_solidified: Optional[bool]
    source: str
    retrieved_at_utc: str


@dataclass(frozen=True)
class BatchManifest:
    """Immutable cryptographic manifest used to verify ClickHouse ingestion completeness."""

    batch_id: str
    internal_chain_id: int
    asset_id: int
    stream_type: StreamType
    range_start: int
    range_end: int
    block_count: int
    transfer_count: int
    total_raw_amount: int
    first_block_hash: str
    last_block_hash: str
    digest_sha256: str
    first_parent_hash: str = ""
    movement_count: int = 0
    tx_lookup_count: int = 0
    decoder_version: str = "v1"
    schema_version: str = "omega-psi-v0.4"

    @classmethod
    def build(
        cls,
        *,
        batch_id: str,
        internal_chain_id: int,
        asset_id: int,
        stream_type: StreamType,
        headers: List[BlockHeader],
        transfers: List[NormalizedTransfer],
        decoder_version: str = "v1",
    ) -> "BatchManifest":
        if not headers:
            raise ValueError("Cannot build manifest for an empty block range")
        ordered_headers = sorted(headers, key=lambda h: h.height)
        ordered_transfers = sorted(
            transfers,
            key=lambda x: (x.block_height, x.tx_index, x.event_index, x.event_path),
        )
        total_raw = sum(t.raw_amount for t in ordered_transfers)
        tx_lookup_keys = {
            (t.internal_chain_id, t.tx_id, t.asset_id, t.block_height)
            for t in ordered_transfers
        }
        canonical_payload = {
            "batch_id": batch_id,
            "internal_chain_id": internal_chain_id,
            "asset_id": asset_id,
            "stream_type": stream_type.value,
            "decoder_version": decoder_version,
            "blocks": [
                [
                    h.internal_chain_id,
                    h.height,
                    h.block_hash,
                    h.parent_hash,
                    h.timestamp_ms,
                    h.is_solidified,
                    h.tx_count,
                ]
                for h in ordered_headers
            ],
            "transfers": [
                [
                    t.internal_chain_id,
                    t.asset_id,
                    t.block_height,
                    t.block_hash,
                    t.tx_id,
                    t.tx_index,
                    t.event_index,
                    t.event_path,
                    t.timestamp_ms,
                    t.from_address,
                    t.to_address,
                    str(t.raw_amount),
                    t.decimals,
                    t.transfer_kind.value,
                    t.contract_address,
                    t.is_solidified,
                    t.source_provenance,
                ]
                for t in ordered_transfers
            ],
        }
        digest = hashlib.sha256(
            json.dumps(canonical_payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
        ).hexdigest()
        return cls(
            batch_id=batch_id,
            internal_chain_id=internal_chain_id,
            asset_id=asset_id,
            stream_type=stream_type,
            range_start=ordered_headers[0].height,
            range_end=ordered_headers[-1].height,
            block_count=len(ordered_headers),
            transfer_count=len(ordered_transfers),
            total_raw_amount=total_raw,
            first_block_hash=ordered_headers[0].block_hash,
            last_block_hash=ordered_headers[-1].block_hash,
            digest_sha256=digest,
            first_parent_hash=ordered_headers[0].parent_hash,
            movement_count=2 * len(ordered_transfers),
            tx_lookup_count=len(tx_lookup_keys),
            decoder_version=decoder_version,
        )


@dataclass(frozen=True)
class BatchRecord:
    """Control-plane record persisted in PostgreSQL publication control."""

    batch_id: str
    internal_chain_id: int
    asset_id: int
    stream_type: StreamType
    range_start: int
    range_end: int
    status: BatchStatus
    manifest_sha256: Optional[str] = None
    spool_path: Optional[str] = None
    transfer_count: int = 0
    total_raw_amount: str = "0"
    stream_kind: str = "transfers"
    decoder_version: str = "v1"
    first_block_hash: Optional[str] = None
    first_parent_hash: Optional[str] = None
    last_block_hash: Optional[str] = None
    supersedes_batch_id: Optional[str] = None


@dataclass(frozen=True)
class CoverageStatus:
    """Explicit historical and live coverage reported by API responses."""

    internal_chain_id: int
    asset_id: int
    first_relevant_block: Optional[int]
    backfill_cursor: Optional[int]
    live_cursor: Optional[int]
    published_ranges: Tuple[Tuple[int, int], ...]
    published_block_count: int
    node_solidified_height: Optional[int]
    node_head_height: Optional[int]
    is_full_history_complete: bool
    coverage_notes: Tuple[str, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class PublishedCoverageFilter:
    """Hybrid ClickHouse batch visibility filter combining sealed ranges with active unsealed UUIDs."""

    sealed_ranges: Tuple[Tuple[int, int], ...]
    unsealed_batch_ids: Tuple[str, ...]

    @property
    def is_empty(self) -> bool:
        return not self.sealed_ranges and not self.unsealed_batch_ids


@dataclass(frozen=True)
class BlacklistEvent:
    """Protocol-level token issuer blacklist mutation decoded from receipt logs."""

    internal_chain_id: int
    asset_id: int
    block_height: int
    tx_id: str
    event_index: int
    timestamp_ms: int
    action: str  # "added" | "removed"
    address: str
    contract_address: str


# MVP Canonical TRON Mainnet & USDT (TRC-20) Registry Constants (aligned with v0.3/v0.4 catalog)
TRON_MAINNET_CHAIN = ChainSpec(
    internal_chain_id=728126428,
    protocol_chain_id="728126428",
    chain_key="tron:mainnet",
    network_family="tron",
    genesis_hash="00000000000000001ebf88508a03865c71d452e25f4d51194196a1d22b6653dc",
    finality_policy="solidified_block",
    cursor_type="block_height",
    enabled=True,
)

TRON_USDT_ASSET = AssetSpec(
    asset_id=1,
    internal_chain_id=728126428,
    asset_family="USDT",
    symbol="USDT",
    standard="TRC20",
    contract_canonical="TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t",
    contract_hex="a614f803b6fd780986a42c78ec9c7f77e6ded13c",
    decimals=6,
    representation_type="issuer_native",
    # Must be verified directly from local TRON node before full backfill; never guessed.
    first_relevant_block=None,
    source_reference="https://tether.to/en/supported-protocols/",
    enabled=True,
)
