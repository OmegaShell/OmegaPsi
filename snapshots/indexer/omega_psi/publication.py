"""10-step Publication Barrier, durable WRITING state, batch rotation, cross-batch continuity, and SQLite reference stores."""

from __future__ import annotations

import json
import os
import sqlite3
import threading
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Dict, Iterable, List, Optional, Sequence, Tuple

from .adapter import AdapterIntegrityError, ChainAdapter
from .models import (
    AssetSpec,
    BatchManifest,
    BatchRecord,
    BatchStatus,
    BlockBundle,
    BlockHeader,
    NormalizedTransfer,
    PublishedCoverageFilter,
    StreamType,
    TransferKind,
)


class PublicationConflictError(RuntimeError):
    """Raised when a batch overlaps an already reserved/published range."""


class ReconciliationError(RuntimeError):
    """Raised when analytics sink totals or row sets do not match the immutable BatchManifest."""


@dataclass(frozen=True)
class ReconcileReport:
    """Cross-table verification report produced before marking a batch verified."""

    block_count: int
    physical_transfers: int
    logical_transfers: int
    total_raw_amount: int
    in_movements: int
    out_movements: int
    in_raw_amount: int
    out_raw_amount: int
    physical_tx_lookups: int
    logical_tx_lookups: int


class PublicationControlStore(ABC):
    """Control-plane interface (PostgreSQL in production, SQLite for local verification)."""

    @abstractmethod
    def reserve_batch(
        self,
        *,
        internal_chain_id: int,
        asset_id: int,
        stream_type: StreamType,
        range_start: int,
        range_end: int,
        stream_kind: str = "transfers",
        decoder_version: str = "v1",
        stream_name: Optional[str] = None,
    ) -> BatchRecord:
        """Atomically reserve a non-overlapping batch range for a stream & decoder generation."""

    @abstractmethod
    def mark_spooled(self, batch_id: str, manifest: BatchManifest, spool_path: str) -> None:
        """Persist manifest digest, boundary hashes, and local spool path."""

    @abstractmethod
    def mark_writing(self, batch_id: str) -> None:
        """Persist durable WRITING state BEFORE any analytics sink insert begins."""

    @abstractmethod
    def mark_inserted(self, batch_id: str) -> None:
        """Record that rows have been inserted into the analytics store."""

    @abstractmethod
    def mark_verified(self, batch_id: str) -> None:
        """Record that cross-table analytics reconciliation matched the BatchManifest."""

    @abstractmethod
    def publish_batch(self, batch_id: str, checkpoint_height: int) -> None:
        """Atomically mark batch published, record coverage, and advance stream checkpoint."""

    @abstractmethod
    def abort_batch(self, batch_id: str) -> None:
        """Mark an incomplete pre-spool batch as aborted so its range can be retried."""

    @abstractmethod
    def quarantine_and_rotate_batch(self, old_batch_id: str) -> BatchRecord:
        """Quarantine a failed/uncertain WRITING or INSERTED batch and reserve a fresh UUID."""

    @abstractmethod
    def get_adjacent_boundary_hashes(
        self,
        *,
        internal_chain_id: int,
        asset_id: int,
        stream_kind: str,
        decoder_version: str,
        range_start: int,
        range_end: int,
    ) -> Tuple[Optional[str], Optional[str]]:
        """Return (last_block_hash at range_start-1, first_parent_hash at range_end+1)."""

    @abstractmethod
    def unpublish_from_height(
        self, internal_chain_id: int, from_height: int, reason: str = "chain_reorg"
    ) -> Tuple[List[str], Optional[int]]:
        """Atomically revoke published batches >= from_height and rewind affected checkpoints."""

    @abstractmethod
    def switch_active_generation(
        self,
        *,
        internal_chain_id: int,
        stream_kind: str,
        asset_id: int,
        new_decoder_version: str,
        required_range: Tuple[int, int],
    ) -> None:
        """Atomically switch active decoder generation after verifying contiguous coverage."""

    @abstractmethod
    def get_active_generation(
        self, internal_chain_id: int, stream_kind: str, asset_id: int
    ) -> str:
        """Return the currently active decoder version."""

    @abstractmethod
    def get_unfinished_batches(
        self, internal_chain_id: int, asset_id: int
    ) -> List[BatchRecord]:
        """Return batches in reserved/spooled/writing/inserted/verified state for recovery."""

    @abstractmethod
    def get_published_batch_ids(
        self, internal_chain_id: int, asset_id: int, stream_kind: str = "transfers"
    ) -> List[str]:
        """Return currently published batch IDs for the active decoder generation."""

    def get_published_coverage_filter(
        self, internal_chain_id: int, asset_id: int, stream_kind: str = "transfers"
    ) -> PublishedCoverageFilter:
        """Return sealed contiguous block ranges + active unsealed batch UUIDs."""
        return PublishedCoverageFilter(
            sealed_ranges=(),
            unsealed_batch_ids=tuple(
                self.get_published_batch_ids(internal_chain_id, asset_id, stream_kind)
            ),
        )

    @abstractmethod
    def get_published_ranges(
        self,
        internal_chain_id: int,
        asset_id: int,
        stream_kind: str = "transfers",
        decoder_version: Optional[str] = None,
    ) -> List[Tuple[int, int]]:
        """Return merged sorted inclusive published block ranges."""

    @abstractmethod
    def get_checkpoint(
        self,
        internal_chain_id: int,
        asset_id: int,
        stream_type: StreamType,
        stream_name: Optional[str] = None,
    ) -> Optional[int]:
        """Return last published checkpoint height for a stream (or specific shard when stream_name is set)."""


class AnalyticsSink(ABC):
    """High-volume analytics storage interface (ClickHouse in production)."""

    @abstractmethod
    def delete_batch_staging(self, batch_id: str) -> None:
        """Remove any stale rows for an unpublished pre-writing batch."""

    @abstractmethod
    def insert_batch(
        self,
        *,
        batch_id: str,
        headers: Sequence[BlockHeader],
        transfers: Sequence[NormalizedTransfer],
    ) -> None:
        """Insert chain_units, transfers, movements, and deduplicated tx_lookup rows."""

    @abstractmethod
    def reconcile_batch(
        self, batch_id: str, internal_chain_id: int, asset_id: int
    ) -> ReconcileReport:
        """Reconcile all published analytics tables for batch_id."""


def merge_ranges(ranges: Iterable[Tuple[int, int]]) -> List[Tuple[int, int]]:
    """Coalesce adjacent or overlapping inclusive integer intervals."""
    ordered = sorted(ranges)
    if not ordered:
        return []
    merged: List[Tuple[int, int]] = [ordered[0]]
    for start, end in ordered[1:]:
        prev_start, prev_end = merged[-1]
        if start <= prev_end + 1:
            merged[-1] = (prev_start, max(prev_end, end))
        else:
            merged.append((start, end))
    return merged


class SqlitePublicationControlStore(PublicationControlStore):
    """Transactional SQLite reference implementation of the v0.4 PostgreSQL control plane."""

    def __init__(self, db_path: str) -> None:
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(db_path, isolation_level=None, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _init_schema(self) -> None:
        cur = self._conn.cursor()
        cur.executescript(
            """
            PRAGMA journal_mode=WAL;
            PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS active_generations (
                internal_chain_id INTEGER NOT NULL,
                stream_kind TEXT NOT NULL,
                asset_id INTEGER NOT NULL,
                active_decoder_version TEXT NOT NULL,
                previous_decoder_version TEXT,
                switched_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (internal_chain_id, stream_kind, asset_id)
            );
            CREATE TABLE IF NOT EXISTS ingestion_batches (
                batch_id TEXT PRIMARY KEY,
                internal_chain_id INTEGER NOT NULL,
                asset_id INTEGER NOT NULL,
                stream_kind TEXT NOT NULL DEFAULT 'transfers',
                stream_type TEXT NOT NULL,
                stream_name TEXT NOT NULL DEFAULT '',
                decoder_version TEXT NOT NULL DEFAULT 'v1',
                range_start INTEGER NOT NULL,
                range_end INTEGER NOT NULL,
                status TEXT NOT NULL,
                manifest_sha256 TEXT,
                spool_path TEXT,
                transfer_count INTEGER NOT NULL DEFAULT 0,
                total_raw_amount TEXT NOT NULL DEFAULT '0',
                first_block_hash TEXT,
                first_parent_hash TEXT,
                last_block_hash TEXT,
                supersedes_batch_id TEXT,
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            );
            CREATE INDEX IF NOT EXISTS idx_batches_scope
                ON ingestion_batches(internal_chain_id, stream_kind, asset_id, decoder_version, status, range_start, range_end);

            CREATE TABLE IF NOT EXISTS stream_checkpoints (
                internal_chain_id INTEGER NOT NULL,
                asset_id INTEGER NOT NULL,
                stream_type TEXT NOT NULL,
                stream_name TEXT NOT NULL DEFAULT '',
                last_published_height INTEGER NOT NULL,
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (internal_chain_id, asset_id, stream_type, stream_name)
            );

            CREATE TABLE IF NOT EXISTS reorg_audit_log (
                reorg_id INTEGER PRIMARY KEY AUTOINCREMENT,
                internal_chain_id INTEGER NOT NULL,
                from_position INTEGER NOT NULL,
                earliest_revoked_position INTEGER NOT NULL,
                revoked_batch_ids TEXT NOT NULL,
                reason TEXT NOT NULL,
                detected_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            );
            """
        )
        ib_cols = {r["name"] for r in cur.execute("PRAGMA table_info(ingestion_batches)").fetchall()}
        if "stream_name" not in ib_cols:
            cur.execute("ALTER TABLE ingestion_batches ADD COLUMN stream_name TEXT NOT NULL DEFAULT ''")
        sc_cols = {r["name"] for r in cur.execute("PRAGMA table_info(stream_checkpoints)").fetchall()}
        if "stream_name" not in sc_cols:
            cur.executescript(
                """
                CREATE TABLE stream_checkpoints_new (
                    internal_chain_id INTEGER NOT NULL,
                    asset_id INTEGER NOT NULL,
                    stream_type TEXT NOT NULL,
                    stream_name TEXT NOT NULL DEFAULT '',
                    last_published_height INTEGER NOT NULL,
                    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    PRIMARY KEY (internal_chain_id, asset_id, stream_type, stream_name)
                );
                INSERT INTO stream_checkpoints_new (
                    internal_chain_id, asset_id, stream_type, stream_name, last_published_height, updated_at
                )
                SELECT internal_chain_id, asset_id, stream_type, '', last_published_height, updated_at
                FROM stream_checkpoints;
                DROP TABLE stream_checkpoints;
                ALTER TABLE stream_checkpoints_new RENAME TO stream_checkpoints;
                """
            )

    def _row_to_record(self, row: sqlite3.Row) -> BatchRecord:
        return BatchRecord(
            batch_id=row["batch_id"],
            internal_chain_id=row["internal_chain_id"],
            asset_id=row["asset_id"],
            stream_type=StreamType(row["stream_type"]),
            range_start=row["range_start"],
            range_end=row["range_end"],
            status=BatchStatus(row["status"]),
            manifest_sha256=row["manifest_sha256"],
            spool_path=row["spool_path"],
            transfer_count=row["transfer_count"],
            total_raw_amount=row["total_raw_amount"],
            stream_kind=row["stream_kind"],
            decoder_version=row["decoder_version"],
            first_block_hash=row["first_block_hash"],
            first_parent_hash=row["first_parent_hash"],
            last_block_hash=row["last_block_hash"],
            supersedes_batch_id=row["supersedes_batch_id"],
        )

    def _ensure_active_generation(
        self, cur: sqlite3.Cursor, chain_id: int, stream_kind: str, asset_id: int, default_ver: str
    ) -> str:
        row = cur.execute(
            """
            SELECT active_decoder_version FROM active_generations
            WHERE internal_chain_id = ? AND stream_kind = ? AND asset_id = ?
            """,
            (chain_id, stream_kind, asset_id),
        ).fetchone()
        if row is not None:
            return str(row["active_decoder_version"])
        cur.execute(
            """
            INSERT INTO active_generations (internal_chain_id, stream_kind, asset_id, active_decoder_version)
            VALUES (?, ?, ?, ?)
            """,
            (chain_id, stream_kind, asset_id, default_ver),
        )
        return default_ver

    def get_active_generation(
        self, internal_chain_id: int, stream_kind: str, asset_id: int
    ) -> str:
        row = self._conn.execute(
            """
            SELECT active_decoder_version FROM active_generations
            WHERE internal_chain_id = ? AND stream_kind = ? AND asset_id = ?
            """,
            (internal_chain_id, stream_kind, asset_id),
        ).fetchone()
        return str(row["active_decoder_version"]) if row is not None else "v1"

    def reserve_batch(
        self,
        *,
        internal_chain_id: int,
        asset_id: int,
        stream_type: StreamType,
        range_start: int,
        range_end: int,
        stream_kind: str = "transfers",
        decoder_version: str = "v1",
        stream_name: Optional[str] = None,
    ) -> BatchRecord:
        if range_start < 0 or range_end < range_start:
            raise ValueError(f"Invalid block range: {range_start}..{range_end}")
        batch_id = str(uuid.uuid4())
        sname = (stream_name or "").strip()
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            try:
                self._ensure_active_generation(cur, internal_chain_id, stream_kind, asset_id, decoder_version)
                overlap = cur.execute(
                    """
                    SELECT batch_id, range_start, range_end, status FROM ingestion_batches
                    WHERE internal_chain_id = ? AND stream_kind = ? AND asset_id = ? AND decoder_version = ?
                      AND status IN ('reserved', 'spooled', 'writing', 'inserted', 'verified', 'published')
                      AND range_start <= ? AND range_end >= ?
                    LIMIT 1
                    """,
                    (internal_chain_id, stream_kind, asset_id, decoder_version, range_end, range_start),
                ).fetchone()
                if overlap is not None:
                    raise PublicationConflictError(
                        f"Range {range_start}..{range_end} overlaps batch {overlap['batch_id']} ({overlap['status']})"
                    )
                cur.execute(
                    """
                    INSERT INTO ingestion_batches (
                        batch_id, internal_chain_id, asset_id, stream_kind, stream_type, stream_name,
                        decoder_version, range_start, range_end, status
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'reserved')
                    """,
                    (
                        batch_id,
                        internal_chain_id,
                        asset_id,
                        stream_kind,
                        stream_type.value,
                        sname,
                        decoder_version,
                        range_start,
                        range_end,
                    ),
                )
                cur.execute("COMMIT")
            except Exception:
                cur.execute("ROLLBACK")
                raise
        return BatchRecord(
            batch_id=batch_id,
            internal_chain_id=internal_chain_id,
            asset_id=asset_id,
            stream_type=stream_type,
            range_start=range_start,
            range_end=range_end,
            status=BatchStatus.RESERVED,
            stream_kind=stream_kind,
            decoder_version=decoder_version,
        )

    def mark_spooled(self, batch_id: str, manifest: BatchManifest, spool_path: str) -> None:
        with self._lock:
            cur = self._conn.execute(
                """
                UPDATE ingestion_batches
                SET status = 'spooled',
                    manifest_sha256 = ?,
                    spool_path = ?,
                    transfer_count = ?,
                    total_raw_amount = ?,
                    first_block_hash = ?,
                    first_parent_hash = ?,
                    last_block_hash = ?,
                    updated_at = CURRENT_TIMESTAMP
                WHERE batch_id = ? AND status = 'reserved'
                """,
                (
                    manifest.digest_sha256,
                    spool_path,
                    manifest.transfer_count,
                    str(manifest.total_raw_amount),
                    manifest.first_block_hash,
                    manifest.first_parent_hash,
                    manifest.last_block_hash,
                    batch_id,
                ),
            )
            if cur.rowcount != 1:
                raise RuntimeError(f"mark_spooled failed for batch {batch_id}")

    def mark_writing(self, batch_id: str) -> None:
        with self._lock:
            cur = self._conn.execute(
                """
                UPDATE ingestion_batches
                SET status = 'writing', updated_at = CURRENT_TIMESTAMP
                WHERE batch_id = ? AND status = 'spooled'
                """,
                (batch_id,),
            )
            if cur.rowcount != 1:
                raise RuntimeError(f"mark_writing requires SPOOLED state for batch {batch_id}")

    def mark_inserted(self, batch_id: str) -> None:
        with self._lock:
            cur = self._conn.execute(
                """
                UPDATE ingestion_batches
                SET status = 'inserted', updated_at = CURRENT_TIMESTAMP
                WHERE batch_id = ? AND status = 'writing'
                """,
                (batch_id,),
            )
            if cur.rowcount != 1:
                raise RuntimeError(f"mark_inserted requires WRITING state for batch {batch_id}")

    def mark_verified(self, batch_id: str) -> None:
        with self._lock:
            cur = self._conn.execute(
                """
                UPDATE ingestion_batches
                SET status = 'verified', updated_at = CURRENT_TIMESTAMP
                WHERE batch_id = ? AND status = 'inserted'
                """,
                (batch_id,),
            )
            if cur.rowcount != 1:
                raise RuntimeError(f"mark_verified requires INSERTED state for batch {batch_id}")

    def publish_batch(self, batch_id: str, checkpoint_height: int) -> None:
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            try:
                row = cur.execute(
                    "SELECT internal_chain_id, asset_id, stream_type, stream_name, status FROM ingestion_batches WHERE batch_id = ?",
                    (batch_id,),
                ).fetchone()
                if row is None:
                    raise KeyError(f"Unknown batch {batch_id}")
                if row["status"] not in ("verified", "published"):
                    raise RuntimeError(f"Cannot publish batch {batch_id} from state {row['status']}")
                cur.execute(
                    "UPDATE ingestion_batches SET status = 'published', updated_at = CURRENT_TIMESTAMP WHERE batch_id = ?",
                    (batch_id,),
                )
                cur.execute(
                    """
                    INSERT INTO stream_checkpoints (internal_chain_id, asset_id, stream_type, stream_name, last_published_height)
                    VALUES (?, ?, ?, ?, ?)
                    ON CONFLICT(internal_chain_id, asset_id, stream_type, stream_name)
                    DO UPDATE SET last_published_height = MAX(stream_checkpoints.last_published_height, excluded.last_published_height),
                                  updated_at = CURRENT_TIMESTAMP
                    """,
                    (
                        row["internal_chain_id"],
                        row["asset_id"],
                        row["stream_type"],
                        row["stream_name"] or "",
                        checkpoint_height,
                    ),
                )
                cur.execute("COMMIT")
            except Exception:
                cur.execute("ROLLBACK")
                raise

    def abort_batch(self, batch_id: str) -> None:
        with self._lock:
            self._conn.execute(
                """
                UPDATE ingestion_batches
                SET status = 'aborted', updated_at = CURRENT_TIMESTAMP
                WHERE batch_id = ? AND status != 'published'
                """,
                (batch_id,),
            )

    def quarantine_and_rotate_batch(self, old_batch_id: str) -> BatchRecord:
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            try:
                row = cur.execute(
                    "SELECT * FROM ingestion_batches WHERE batch_id = ?",
                    (old_batch_id,),
                ).fetchone()
                if row is None:
                    raise KeyError(f"Unknown batch {old_batch_id}")
                if row["status"] == "published":
                    raise RuntimeError(f"Cannot quarantine published batch {old_batch_id}")
                cur.execute(
                    """
                    UPDATE ingestion_batches
                    SET status = 'quarantined', updated_at = CURRENT_TIMESTAMP
                    WHERE batch_id = ?
                    """,
                    (old_batch_id,),
                )
                new_batch_id = str(uuid.uuid4())
                cur.execute(
                    """
                    INSERT INTO ingestion_batches (
                        batch_id, internal_chain_id, asset_id, stream_kind, stream_type, stream_name,
                        decoder_version, range_start, range_end, status, supersedes_batch_id
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'reserved', ?)
                    """,
                    (
                        new_batch_id,
                        row["internal_chain_id"],
                        row["asset_id"],
                        row["stream_kind"],
                        row["stream_type"],
                        row["stream_name"] or "",
                        row["decoder_version"],
                        row["range_start"],
                        row["range_end"],
                        old_batch_id,
                    ),
                )
                cur.execute("COMMIT")
                return BatchRecord(
                    batch_id=new_batch_id,
                    internal_chain_id=row["internal_chain_id"],
                    asset_id=row["asset_id"],
                    stream_type=StreamType(row["stream_type"]),
                    range_start=row["range_start"],
                    range_end=row["range_end"],
                    status=BatchStatus.RESERVED,
                    stream_kind=row["stream_kind"],
                    decoder_version=row["decoder_version"],
                    supersedes_batch_id=old_batch_id,
                )
            except Exception:
                cur.execute("ROLLBACK")
                raise

    def get_adjacent_boundary_hashes(
        self,
        *,
        internal_chain_id: int,
        asset_id: int,
        stream_kind: str,
        decoder_version: str,
        range_start: int,
        range_end: int,
    ) -> Tuple[Optional[str], Optional[str]]:
        prev_row = self._conn.execute(
            """
            SELECT last_block_hash FROM ingestion_batches
            WHERE internal_chain_id = ? AND stream_kind = ? AND asset_id = ? AND decoder_version = ?
              AND status = 'published' AND range_end = ?
            LIMIT 1
            """,
            (internal_chain_id, stream_kind, asset_id, decoder_version, range_start - 1),
        ).fetchone()
        next_row = self._conn.execute(
            """
            SELECT first_parent_hash FROM ingestion_batches
            WHERE internal_chain_id = ? AND stream_kind = ? AND asset_id = ? AND decoder_version = ?
              AND status = 'published' AND range_start = ?
            LIMIT 1
            """,
            (internal_chain_id, stream_kind, asset_id, decoder_version, range_end + 1),
        ).fetchone()
        return (
            str(prev_row["last_block_hash"]) if prev_row and prev_row["last_block_hash"] else None,
            str(next_row["first_parent_hash"]) if next_row and next_row["first_parent_hash"] else None,
        )

    def unpublish_from_height(
        self, internal_chain_id: int, from_height: int, reason: str = "chain_reorg"
    ) -> Tuple[List[str], Optional[int]]:
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            try:
                rows = cur.execute(
                    """
                    SELECT batch_id, asset_id, stream_type, stream_name, range_start
                    FROM ingestion_batches
                    WHERE internal_chain_id = ? AND status = 'published' AND range_end >= ?
                    ORDER BY range_start ASC
                    """,
                    (internal_chain_id, from_height),
                ).fetchall()
                if not rows:
                    cur.execute("COMMIT")
                    return [], None

                ids = [str(r["batch_id"]) for r in rows]
                earliest_start = min(int(r["range_start"]) for r in rows)
                affected_streams = {
                    (int(r["asset_id"]), str(r["stream_type"]), str(r["stream_name"] or ""))
                    for r in rows
                }

                cur.execute(
                    """
                    UPDATE ingestion_batches
                    SET status = 'reorged', updated_at = CURRENT_TIMESTAMP
                    WHERE internal_chain_id = ? AND status = 'published' AND range_end >= ?
                    """,
                    (internal_chain_id, from_height),
                )

                # Atomically rewind every affected stream checkpoint to the max remaining published height
                for asset_id, stype, sname in affected_streams:
                    rem = cur.execute(
                        """
                        SELECT MAX(range_end) AS max_end FROM ingestion_batches
                        WHERE internal_chain_id = ? AND asset_id = ? AND stream_type = ?
                          AND stream_name = ? AND status = 'published'
                        """,
                        (internal_chain_id, asset_id, stype, sname),
                    ).fetchone()
                    if rem is None or rem["max_end"] is None:
                        cur.execute(
                            """
                            DELETE FROM stream_checkpoints
                            WHERE internal_chain_id = ? AND asset_id = ? AND stream_type = ? AND stream_name = ?
                            """,
                            (internal_chain_id, asset_id, stype, sname),
                        )
                    else:
                        cur.execute(
                            """
                            UPDATE stream_checkpoints
                            SET last_published_height = ?, updated_at = CURRENT_TIMESTAMP
                            WHERE internal_chain_id = ? AND asset_id = ? AND stream_type = ? AND stream_name = ?
                            """,
                            (int(rem["max_end"]), internal_chain_id, asset_id, stype, sname),
                        )

                cur.execute(
                    """
                    INSERT INTO reorg_audit_log (
                        internal_chain_id, from_position, earliest_revoked_position, revoked_batch_ids, reason
                    ) VALUES (?, ?, ?, ?, ?)
                    """,
                    (internal_chain_id, from_height, earliest_start, json.dumps(ids), reason),
                )
                cur.execute("COMMIT")
                return ids, earliest_start
            except Exception:
                cur.execute("ROLLBACK")
                raise

    def switch_active_generation(
        self,
        *,
        internal_chain_id: int,
        stream_kind: str,
        asset_id: int,
        new_decoder_version: str,
        required_range: Tuple[int, int],
    ) -> None:
        req_start, req_end = required_range
        if req_end < req_start:
            raise ValueError("Invalid required_range")
        cur = self._conn.cursor()
        cur.execute("BEGIN IMMEDIATE")
        try:
            rows = cur.execute(
                """
                SELECT range_start, range_end FROM ingestion_batches
                WHERE internal_chain_id = ? AND stream_kind = ? AND asset_id = ?
                  AND decoder_version = ? AND status = 'published'
                ORDER BY range_start ASC
                """,
                (internal_chain_id, stream_kind, asset_id, new_decoder_version),
            ).fetchall()
            merged = merge_ranges((int(r["range_start"]), int(r["range_end"])) for r in rows)
            if not any(s <= req_start and e >= req_end for s, e in merged):
                raise ReconciliationError(
                    f"Generation {new_decoder_version} lacks contiguous published coverage for {req_start}..{req_end}: {merged}"
                )
            prev = self._ensure_active_generation(
                cur, internal_chain_id, stream_kind, asset_id, new_decoder_version
            )
            cur.execute(
                """
                UPDATE active_generations
                SET active_decoder_version = ?, previous_decoder_version = ?, switched_at = CURRENT_TIMESTAMP
                WHERE internal_chain_id = ? AND stream_kind = ? AND asset_id = ?
                """,
                (new_decoder_version, prev, internal_chain_id, stream_kind, asset_id),
            )
            cur.execute("COMMIT")
        except Exception:
            cur.execute("ROLLBACK")
            raise

    def get_unfinished_batches(
        self, internal_chain_id: int, asset_id: int
    ) -> List[BatchRecord]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT * FROM ingestion_batches
                WHERE internal_chain_id = ? AND asset_id = ?
                  AND status IN ('reserved', 'spooled', 'writing', 'inserted', 'verified')
                ORDER BY range_start ASC
                """,
                (internal_chain_id, asset_id),
            ).fetchall()
            return [self._row_to_record(r) for r in rows]

    def get_published_batch_ids(
        self, internal_chain_id: int, asset_id: int, stream_kind: str = "transfers"
    ) -> List[str]:
        with self._lock:
            active_ver = self.get_active_generation(internal_chain_id, stream_kind, asset_id)
            rows = self._conn.execute(
                """
                SELECT batch_id FROM ingestion_batches
                WHERE internal_chain_id = ? AND stream_kind = ? AND asset_id = ?
                  AND decoder_version = ? AND status = 'published'
                ORDER BY range_start ASC
                """,
                (internal_chain_id, stream_kind, asset_id, active_ver),
            ).fetchall()
            return [r["batch_id"] for r in rows]

    def get_published_ranges(
        self,
        internal_chain_id: int,
        asset_id: int,
        stream_kind: str = "transfers",
        decoder_version: Optional[str] = None,
    ) -> List[Tuple[int, int]]:
        with self._lock:
            ver = decoder_version or self.get_active_generation(internal_chain_id, stream_kind, asset_id)
            rows = self._conn.execute(
                """
                SELECT range_start, range_end FROM ingestion_batches
                WHERE internal_chain_id = ? AND stream_kind = ? AND asset_id = ?
                  AND decoder_version = ? AND status = 'published'
                ORDER BY range_start ASC
                """,
                (internal_chain_id, stream_kind, asset_id, ver),
            ).fetchall()
            return merge_ranges((r["range_start"], r["range_end"]) for r in rows)

    def get_checkpoint(
        self,
        internal_chain_id: int,
        asset_id: int,
        stream_type: StreamType,
        stream_name: Optional[str] = None,
    ) -> Optional[int]:
        with self._lock:
            if stream_name is not None:
                row = self._conn.execute(
                    """
                    SELECT last_published_height AS h FROM stream_checkpoints
                    WHERE internal_chain_id = ? AND asset_id = ? AND stream_type = ? AND stream_name = ?
                    """,
                    (internal_chain_id, asset_id, stream_type.value, stream_name.strip()),
                ).fetchone()
            else:
                agg = "MIN" if stream_type == StreamType.BACKFILL else "MAX"
                row = self._conn.execute(
                    f"""
                    SELECT {agg}(last_published_height) AS h FROM stream_checkpoints
                    WHERE internal_chain_id = ? AND asset_id = ? AND stream_type = ?
                    """,
                    (internal_chain_id, asset_id, stream_type.value),
                ).fetchone()
            if row is None or row["h"] is None:
                return None
            return int(row["h"])


class SqliteAnalyticsSink(AnalyticsSink):
    """Local SQLite store mirroring ClickHouse v0.4 tables without masking duplicate inserts."""

    def __init__(self, db_path: str) -> None:
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(db_path, isolation_level=None, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    @property
    def connection(self) -> sqlite3.Connection:
        return self._conn

    def _init_schema(self) -> None:
        self._conn.executescript(
            """
            PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS chain_units (
                internal_chain_id INTEGER NOT NULL,
                batch_id TEXT NOT NULL,
                block_height INTEGER NOT NULL,
                block_hash TEXT NOT NULL,
                parent_hash TEXT NOT NULL,
                timestamp_ms INTEGER NOT NULL,
                is_solidified INTEGER NOT NULL,
                tx_count INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS transfers (
                internal_chain_id INTEGER NOT NULL,
                asset_id INTEGER NOT NULL,
                stream_type TEXT NOT NULL,
                batch_id TEXT NOT NULL,
                block_height INTEGER NOT NULL,
                block_hash TEXT NOT NULL,
                tx_id TEXT NOT NULL,
                tx_index INTEGER NOT NULL,
                event_index INTEGER NOT NULL,
                event_path TEXT NOT NULL,
                timestamp_ms INTEGER NOT NULL,
                from_address TEXT NOT NULL,
                to_address TEXT NOT NULL,
                raw_amount TEXT NOT NULL,
                decimals INTEGER NOT NULL,
                transfer_kind TEXT NOT NULL,
                contract_address TEXT NOT NULL,
                is_solidified INTEGER NOT NULL,
                source_provenance TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS movements (
                internal_chain_id INTEGER NOT NULL,
                asset_id INTEGER NOT NULL,
                batch_id TEXT NOT NULL,
                block_height INTEGER NOT NULL,
                tx_index INTEGER NOT NULL,
                event_index INTEGER NOT NULL,
                event_path TEXT NOT NULL,
                tx_id TEXT NOT NULL,
                subject_id TEXT NOT NULL,
                counterparty_id TEXT NOT NULL,
                direction TEXT NOT NULL,
                direction_ord INTEGER NOT NULL,
                raw_amount TEXT NOT NULL,
                timestamp_ms INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS tx_lookup (
                batch_id TEXT NOT NULL,
                internal_chain_id INTEGER NOT NULL,
                tx_id TEXT NOT NULL,
                asset_id INTEGER NOT NULL,
                block_height INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_transfers_batch
                ON transfers(batch_id, internal_chain_id, asset_id);
            CREATE INDEX IF NOT EXISTS idx_movements_subject
                ON movements(internal_chain_id, asset_id, subject_id, block_height, tx_index, event_index, direction_ord);
            CREATE INDEX IF NOT EXISTS idx_transfers_tx
                ON transfers(internal_chain_id, tx_id);
            """
        )

    def delete_batch_staging(self, batch_id: str) -> None:
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            try:
                cur.execute("DELETE FROM tx_lookup WHERE batch_id = ?", (batch_id,))
                cur.execute("DELETE FROM movements WHERE batch_id = ?", (batch_id,))
                cur.execute("DELETE FROM transfers WHERE batch_id = ?", (batch_id,))
                cur.execute("DELETE FROM chain_units WHERE batch_id = ?", (batch_id,))
                cur.execute("COMMIT")
            except Exception:
                cur.execute("ROLLBACK")
                raise

    def insert_batch(
        self,
        *,
        batch_id: str,
        headers: Sequence[BlockHeader],
        transfers: Sequence[NormalizedTransfer],
    ) -> None:
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            try:
                cur.executemany(
                    """
                    INSERT INTO chain_units (
                        internal_chain_id, batch_id, block_height, block_hash,
                        parent_hash, timestamp_ms, is_solidified, tx_count
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    [
                        (
                            h.internal_chain_id,
                            batch_id,
                            h.height,
                            h.block_hash,
                            h.parent_hash,
                            h.timestamp_ms,
                            1 if h.is_solidified else 0,
                            h.tx_count,
                        )
                        for h in headers
                    ],
                )
                cur.executemany(
                    """
                    INSERT INTO transfers (
                        internal_chain_id, asset_id, stream_type, batch_id,
                        block_height, block_hash, tx_id, tx_index, event_index, event_path,
                        timestamp_ms, from_address, to_address, raw_amount,
                        decimals, transfer_kind, contract_address, is_solidified, source_provenance
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    [
                        (
                            t.internal_chain_id,
                            t.asset_id,
                            t.stream_type.value,
                            batch_id,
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
                            1 if t.is_solidified else 0,
                            t.source_provenance,
                        )
                        for t in transfers
                    ],
                )
                movement_rows = []
                seen_lookup = set()
                lookup_rows = []
                for t in transfers:
                    for direction, dir_ord, subj, peer in (
                        ("out", 1, t.from_address, t.to_address),
                        ("in", 2, t.to_address, t.from_address),
                    ):
                        movement_rows.append(
                            (
                                t.internal_chain_id,
                                t.asset_id,
                                batch_id,
                                t.block_height,
                                t.tx_index,
                                t.event_index,
                                t.event_path,
                                t.tx_id,
                                subj,
                                peer,
                                direction,
                                dir_ord,
                                str(t.raw_amount),
                                t.timestamp_ms,
                            )
                        )
                    lk = (batch_id, t.internal_chain_id, t.tx_id, t.asset_id, t.block_height)
                    if lk not in seen_lookup:
                        seen_lookup.add(lk)
                        lookup_rows.append(lk)

                cur.executemany(
                    """
                    INSERT INTO movements (
                        internal_chain_id, asset_id, batch_id, block_height, tx_index,
                        event_index, event_path, tx_id, subject_id, counterparty_id,
                        direction, direction_ord, raw_amount, timestamp_ms
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    movement_rows,
                )
                cur.executemany(
                    """
                    INSERT INTO tx_lookup (batch_id, internal_chain_id, tx_id, asset_id, block_height)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    lookup_rows,
                )
                cur.execute("COMMIT")
            except Exception:
                cur.execute("ROLLBACK")
                raise

    def reconcile_batch(
        self, batch_id: str, internal_chain_id: int, asset_id: int
    ) -> ReconcileReport:
        with self._lock:
            block_count = self._conn.execute(
                "SELECT COUNT(DISTINCT block_height) FROM chain_units WHERE batch_id = ? AND internal_chain_id = ?",
                (batch_id, internal_chain_id),
            ).fetchone()[0]
            t_rows = self._conn.execute(
                "SELECT block_height, tx_id, event_path, raw_amount FROM transfers WHERE batch_id = ? AND internal_chain_id = ? AND asset_id = ?",
                (batch_id, internal_chain_id, asset_id),
            ).fetchall()
            logical_t = {(int(r["block_height"]), r["tx_id"], r["event_path"]) for r in t_rows}
            total_raw = sum(int(r["raw_amount"]) for r in t_rows)

            m_rows = self._conn.execute(
                "SELECT direction, raw_amount FROM movements WHERE batch_id = ? AND internal_chain_id = ? AND asset_id = ?",
                (batch_id, internal_chain_id, asset_id),
            ).fetchall()
            in_rows = [int(r["raw_amount"]) for r in m_rows if r["direction"] == "in"]
            out_rows = [int(r["raw_amount"]) for r in m_rows if r["direction"] == "out"]

            lk_rows = self._conn.execute(
                "SELECT tx_id, asset_id, block_height FROM tx_lookup WHERE batch_id = ? AND internal_chain_id = ? AND asset_id = ?",
                (batch_id, internal_chain_id, asset_id),
            ).fetchall()
            logical_lk = {(r["tx_id"], int(r["asset_id"]), int(r["block_height"])) for r in lk_rows}

            return ReconcileReport(
                block_count=int(block_count),
                physical_transfers=len(t_rows),
                logical_transfers=len(logical_t),
                total_raw_amount=total_raw,
                in_movements=len(in_rows),
                out_movements=len(out_rows),
                in_raw_amount=sum(in_rows),
                out_raw_amount=sum(out_rows),
                physical_tx_lookups=len(lk_rows),
                logical_tx_lookups=len(logical_lk),
            )


class PublicationPipeline:
    """Executes the 10-step Publication Barrier with durable WRITING state and batch rotation."""

    def __init__(
        self,
        *,
        adapter: ChainAdapter,
        asset: AssetSpec,
        control: PublicationControlStore,
        sink: AnalyticsSink,
        spool_dir: Path,
        require_solidified: bool = True,
        stream_kind: str = "transfers",
        decoder_version: str = "v1",
        prune_published_spool: bool = False,
        attribution_store: Optional[Any] = None,
    ) -> None:
        self._adapter = adapter
        self._asset = asset
        self._control = control
        self._sink = sink
        self._spool_dir = Path(spool_dir)
        self._spool_dir.mkdir(parents=True, exist_ok=True)
        self._require_solidified = require_solidified
        self._stream_kind = stream_kind
        self._decoder_version = decoder_version
        self._prune_published_spool = prune_published_spool
        self._attribution_store = attribution_store
        self._active_lock = threading.Lock()
        self._active_batch_ids: set[str] = set()

    def _prune_spool_file(self, spool_path: Optional[Path | str]) -> None:
        """Delete a local spool file only after PG publish_batch has durably committed."""
        if not self._prune_published_spool or not spool_path:
            return
        try:
            Path(spool_path).unlink(missing_ok=True)
        except OSError:
            pass

    @staticmethod
    def validate_chain_linkage(bundles: Sequence[BlockBundle]) -> None:
        """Ensure consecutive blocks link via parent_hash == previous block_hash."""
        if not bundles:
            raise AdapterIntegrityError("Empty block bundle batch")
        for prev, curr in zip(bundles, bundles[1:]):
            if curr.header.height != prev.header.height + 1:
                raise AdapterIntegrityError(
                    f"Non-contiguous blocks: {prev.header.height} -> {curr.header.height}"
                )
            if curr.header.parent_hash != prev.header.block_hash:
                raise AdapterIntegrityError(
                    f"Parent hash mismatch at block {curr.header.height}: "
                    f"{curr.header.parent_hash} != {prev.header.block_hash}"
                )

    def _validate_cross_batch_continuity(
        self, headers: Sequence[BlockHeader], decoder_version: str
    ) -> None:
        ordered = sorted(headers, key=lambda h: h.height)
        prev_last_hash, next_first_parent = self._control.get_adjacent_boundary_hashes(
            internal_chain_id=self._adapter.chain_spec.internal_chain_id,
            asset_id=self._asset.asset_id,
            stream_kind=self._stream_kind,
            decoder_version=decoder_version,
            range_start=ordered[0].height,
            range_end=ordered[-1].height,
        )
        if prev_last_hash is not None and ordered[0].parent_hash != prev_last_hash:
            raise AdapterIntegrityError(
                f"Cross-batch parent mismatch at block {ordered[0].height}: "
                f"{ordered[0].parent_hash} != prior published {prev_last_hash}"
            )
        if next_first_parent is not None and ordered[-1].block_hash != next_first_parent:
            raise AdapterIntegrityError(
                f"Cross-batch forward mismatch at block {ordered[-1].height}: "
                f"{ordered[-1].block_hash} != next published parent {next_first_parent}"
            )

    def _write_spool_atomic(
        self,
        batch_id: str,
        manifest: BatchManifest,
        headers: Sequence[BlockHeader],
        transfers: Sequence[NormalizedTransfer],
    ) -> Path:
        spool_path = self._spool_dir / f"{batch_id}.json"
        tmp_path = self._spool_dir / f"{batch_id}.json.tmp"
        payload = {
            "manifest": {
                "batch_id": manifest.batch_id,
                "internal_chain_id": manifest.internal_chain_id,
                "asset_id": manifest.asset_id,
                "stream_type": manifest.stream_type.value,
                "decoder_version": manifest.decoder_version,
                "range_start": manifest.range_start,
                "range_end": manifest.range_end,
                "block_count": manifest.block_count,
                "transfer_count": manifest.transfer_count,
                "movement_count": manifest.movement_count,
                "tx_lookup_count": manifest.tx_lookup_count,
                "total_raw_amount": str(manifest.total_raw_amount),
                "first_block_hash": manifest.first_block_hash,
                "first_parent_hash": manifest.first_parent_hash,
                "last_block_hash": manifest.last_block_hash,
                "digest_sha256": manifest.digest_sha256,
                "schema_version": manifest.schema_version,
            },
            "headers": [
                {
                    "internal_chain_id": h.internal_chain_id,
                    "height": h.height,
                    "block_hash": h.block_hash,
                    "parent_hash": h.parent_hash,
                    "timestamp_ms": h.timestamp_ms,
                    "is_solidified": h.is_solidified,
                    "tx_count": h.tx_count,
                }
                for h in headers
            ],
            "transfers": [
                {
                    "internal_chain_id": t.internal_chain_id,
                    "asset_id": t.asset_id,
                    "stream_type": t.stream_type.value,
                    "batch_id": t.batch_id,
                    "block_height": t.block_height,
                    "block_hash": t.block_hash,
                    "tx_id": t.tx_id,
                    "tx_index": t.tx_index,
                    "event_index": t.event_index,
                    "event_path": t.event_path,
                    "timestamp_ms": t.timestamp_ms,
                    "from_address": t.from_address,
                    "to_address": t.to_address,
                    "raw_amount": str(t.raw_amount),
                    "decimals": t.decimals,
                    "transfer_kind": t.transfer_kind.value,
                    "contract_address": t.contract_address,
                    "is_solidified": t.is_solidified,
                    "source_provenance": t.source_provenance,
                }
                for t in transfers
            ],
        }
        data = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
        with open(tmp_path, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, spool_path)
        return spool_path

    def _load_and_verify_spool(
        self, batch_id: str, expected_sha256: str, spool_path: Path
    ) -> Tuple[BatchManifest, List[BlockHeader], List[NormalizedTransfer]]:
        doc = json.loads(Path(spool_path).read_text(encoding="utf-8"))
        m_doc = doc["manifest"]
        headers = [
            BlockHeader(
                internal_chain_id=int(h["internal_chain_id"]),
                height=int(h["height"]),
                block_hash=str(h["block_hash"]),
                parent_hash=str(h["parent_hash"]),
                timestamp_ms=int(h["timestamp_ms"]),
                is_solidified=bool(h["is_solidified"]),
                tx_count=int(h["tx_count"]),
            )
            for h in doc["headers"]
        ]
        transfers = [
            NormalizedTransfer(
                internal_chain_id=int(t["internal_chain_id"]),
                asset_id=int(t["asset_id"]),
                stream_type=StreamType(t["stream_type"]),
                batch_id=str(t["batch_id"]),
                block_height=int(t["block_height"]),
                block_hash=str(t["block_hash"]),
                tx_id=str(t["tx_id"]),
                tx_index=int(t["tx_index"]),
                event_index=int(t["event_index"]),
                timestamp_ms=int(t["timestamp_ms"]),
                from_address=str(t["from_address"]),
                to_address=str(t["to_address"]),
                raw_amount=int(t["raw_amount"]),
                decimals=int(t["decimals"]),
                transfer_kind=TransferKind(t["transfer_kind"]),
                contract_address=str(t["contract_address"]),
                is_solidified=bool(t["is_solidified"]),
                source_provenance=str(t["source_provenance"]),
                event_path=str(t.get("event_path", "")),
            )
            for t in doc["transfers"]
        ]
        rebuilt = BatchManifest.build(
            batch_id=batch_id,
            internal_chain_id=int(m_doc["internal_chain_id"]),
            asset_id=int(m_doc["asset_id"]),
            stream_type=StreamType(m_doc["stream_type"]),
            headers=headers,
            transfers=transfers,
            decoder_version=str(m_doc.get("decoder_version", "v1")),
        )
        if rebuilt.digest_sha256 != expected_sha256:
            raise ReconciliationError(
                f"Spool digest mismatch for batch {batch_id}: {rebuilt.digest_sha256} != {expected_sha256}"
            )
        return rebuilt, headers, transfers

    def _insert_verify_publish(
        self,
        *,
        batch_id: str,
        manifest: BatchManifest,
        headers: Sequence[BlockHeader],
        transfers: Sequence[NormalizedTransfer],
        checkpoint_height: int,
        simulate_crash_after: Optional[str] = None,
    ) -> None:
        self._validate_cross_batch_continuity(headers, manifest.decoder_version)

        # Persist durable WRITING state BEFORE sending any row to analytics sink.
        self._control.mark_writing(batch_id)
        self._sink.insert_batch(batch_id=batch_id, headers=headers, transfers=transfers)
        if simulate_crash_after == "writing":
            raise RuntimeError("Simulated crash after analytics insert before mark_inserted ack")

        self._control.mark_inserted(batch_id)
        if simulate_crash_after == "insert":
            raise RuntimeError("Simulated crash after mark_inserted before publish")

        if getattr(self._sink, "_supports_range_reconcile", False):
            rep = self._sink.reconcile_batch(
                batch_id,
                manifest.internal_chain_id,
                manifest.asset_id,
                range_start=manifest.range_start,
                range_end=manifest.range_end,
            )
        else:
            rep = self._sink.reconcile_batch(
                batch_id, manifest.internal_chain_id, manifest.asset_id
            )
        if (
            rep.block_count != manifest.block_count
            or rep.physical_transfers != manifest.transfer_count
            or rep.logical_transfers != manifest.transfer_count
            or rep.total_raw_amount != manifest.total_raw_amount
            or rep.in_movements != manifest.transfer_count
            or rep.out_movements != manifest.transfer_count
            or rep.in_raw_amount != manifest.total_raw_amount
            or rep.out_raw_amount != manifest.total_raw_amount
            or rep.physical_tx_lookups != manifest.tx_lookup_count
            or rep.logical_tx_lookups != manifest.tx_lookup_count
        ):
            raise ReconciliationError(f"Batch {batch_id} cross-table reconciliation mismatch: {rep} vs {manifest}")

        self._control.mark_verified(batch_id)
        self._control.publish_batch(batch_id, checkpoint_height)
        self._prune_spool_file(self._spool_dir / f"{batch_id}.json")

    def ingest_range(
        self,
        *,
        stream_type: StreamType,
        range_start: int,
        range_end: int,
        decoder_version: Optional[str] = None,
        simulate_crash_after: Optional[str] = None,
        stream_name: Optional[str] = None,
        prefetched_bundles: Optional[Sequence[BlockBundle]] = None,
        on_fetched: Optional[Callable[[], None]] = None,
    ) -> BatchManifest:
        """Run the 10-step Publication Barrier for [range_start, range_end]."""
        chain_id = self._adapter.chain_spec.internal_chain_id
        dec_ver = decoder_version or self._decoder_version
        batch = self._control.reserve_batch(
            internal_chain_id=chain_id,
            asset_id=self._asset.asset_id,
            stream_type=stream_type,
            range_start=range_start,
            range_end=range_end,
            stream_kind=self._stream_kind,
            decoder_version=dec_ver,
            stream_name=stream_name,
        )
        with self._active_lock:
            self._active_batch_ids.add(batch.batch_id)
        try:
            bundles: List[BlockBundle]
            if prefetched_bundles is not None:
                candidate = list(prefetched_bundles)
                if (
                    len(candidate) == (range_end - range_start + 1)
                    and candidate
                    and candidate[0].header.height == range_start
                    and candidate[-1].header.height == range_end
                ):
                    bundles = candidate
                else:
                    bundles = self._adapter.fetch_block_bundles(
                        range_start,
                        range_end,
                        require_solidified=self._require_solidified,
                    )
            else:
                bundles = self._adapter.fetch_block_bundles(
                    range_start,
                    range_end,
                    require_solidified=self._require_solidified,
                )
            self.validate_chain_linkage(bundles)
            headers = [b.header for b in bundles]
            self._validate_cross_batch_continuity(headers, dec_ver)

            if on_fetched is not None:
                on_fetched()

            transfers: List[NormalizedTransfer] = []
            blacklist_events: List[Any] = []
            for bundle in bundles:
                transfers.extend(
                    self._adapter.decode_asset_transfers(
                        bundle,
                        self._asset,
                        batch_id=batch.batch_id,
                        stream_type=stream_type,
                    )
                )
                if self._attribution_store is not None:
                    blacklist_events.extend(
                        self._adapter.decode_blacklist_events(bundle, self._asset)
                    )

            manifest = BatchManifest.build(
                batch_id=batch.batch_id,
                internal_chain_id=chain_id,
                asset_id=self._asset.asset_id,
                stream_type=stream_type,
                headers=headers,
                transfers=transfers,
                decoder_version=dec_ver,
            )

            spool_path = self._write_spool_atomic(batch.batch_id, manifest, headers, transfers)
            self._control.mark_spooled(batch.batch_id, manifest, str(spool_path))
            if simulate_crash_after == "spool":
                raise RuntimeError("Simulated crash after spool")

            self._insert_verify_publish(
                batch_id=batch.batch_id,
                manifest=manifest,
                headers=headers,
                transfers=transfers,
                checkpoint_height=range_end,
                simulate_crash_after=simulate_crash_after,
            )
            if blacklist_events and self._attribution_store is not None:
                self._attribution_store.record_blacklist_events(blacklist_events)
            return manifest
        except Exception:
            unfinished = {
                b.batch_id: b
                for b in self._control.get_unfinished_batches(chain_id, self._asset.asset_id)
            }
            rec = unfinished.get(batch.batch_id)
            if rec is not None and rec.status == BatchStatus.RESERVED:
                self._sink.delete_batch_staging(batch.batch_id)
                self._control.abort_batch(batch.batch_id)
            raise
        finally:
            with self._active_lock:
                self._active_batch_ids.discard(batch.batch_id)

    def recover_unfinished_batches(
        self, *, stream_type: Optional[StreamType] = None
    ) -> List[str]:
        """Recover unfinished batches; rotate any WRITING or INSERTED batch to a new UUID."""
        chain_id = self._adapter.chain_spec.internal_chain_id
        recovered: List[str] = []
        with self._active_lock:
            in_flight = set(self._active_batch_ids)
        for batch in self._control.get_unfinished_batches(chain_id, self._asset.asset_id):
            if batch.batch_id in in_flight:
                continue
            if stream_type is not None and batch.stream_type != stream_type:
                continue
            if batch.status == BatchStatus.RESERVED or not batch.spool_path or not batch.manifest_sha256:
                self._sink.delete_batch_staging(batch.batch_id)
                self._control.abort_batch(batch.batch_id)
                continue
            if batch.status == BatchStatus.VERIFIED:
                self._control.publish_batch(batch.batch_id, batch.range_end)
                self._prune_spool_file(batch.spool_path)
                recovered.append(batch.batch_id)
                continue

            manifest, headers, transfers = self._load_and_verify_spool(
                batch.batch_id, batch.manifest_sha256, Path(batch.spool_path)
            )
            target_batch_id = batch.batch_id
            if batch.status in (BatchStatus.WRITING, BatchStatus.INSERTED):
                rotated = self._control.quarantine_and_rotate_batch(batch.batch_id)
                target_batch_id = rotated.batch_id
                transfers = [
                    NormalizedTransfer(
                        internal_chain_id=t.internal_chain_id,
                        asset_id=t.asset_id,
                        stream_type=t.stream_type,
                        batch_id=target_batch_id,
                        block_height=t.block_height,
                        block_hash=t.block_hash,
                        tx_id=t.tx_id,
                        tx_index=t.tx_index,
                        event_index=t.event_index,
                        timestamp_ms=t.timestamp_ms,
                        from_address=t.from_address,
                        to_address=t.to_address,
                        raw_amount=t.raw_amount,
                        decimals=t.decimals,
                        transfer_kind=t.transfer_kind,
                        contract_address=t.contract_address,
                        is_solidified=t.is_solidified,
                        source_provenance=t.source_provenance,
                        event_path=t.event_path,
                    )
                    for t in transfers
                ]
                manifest = BatchManifest.build(
                    batch_id=target_batch_id,
                    internal_chain_id=manifest.internal_chain_id,
                    asset_id=manifest.asset_id,
                    stream_type=manifest.stream_type,
                    headers=headers,
                    transfers=transfers,
                    decoder_version=manifest.decoder_version,
                )
                new_spool = self._write_spool_atomic(
                    target_batch_id, manifest, headers, transfers
                )
                self._control.mark_spooled(target_batch_id, manifest, str(new_spool))

            self._insert_verify_publish(
                batch_id=target_batch_id,
                manifest=manifest,
                headers=headers,
                transfers=transfers,
                checkpoint_height=batch.range_end,
            )
            recovered.append(target_batch_id)
        return recovered
