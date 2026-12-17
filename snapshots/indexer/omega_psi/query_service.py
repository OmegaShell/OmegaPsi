"""Read-only Omega Psi Query Layer enforcing published coverage and deterministic pagination."""

from __future__ import annotations

import sqlite3
import time
import uuid
from abc import ABC, abstractmethod
from dataclasses import asdict, dataclass
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

from .adapter import ChainAdapter
from .labels import AttributionStore
from .models import AssetSpec, CoverageStatus, LiveBalance, PublishedCoverageFilter, StreamType
from .publication import PublicationControlStore
from .risk_engine import evaluate_address_kya, score_to_risk_tier
from .tron_codec import normalize_tron_address


@dataclass(frozen=True)
class TransferCursor:
    """Stable 4-tuple composite cursor including direction_ord for self-transfer safety."""

    block_height: int
    tx_index: int
    event_index: int
    direction_ord: int

    def encode(self) -> str:
        return f"{self.block_height}:{self.tx_index}:{self.event_index}:{self.direction_ord}"

    @classmethod
    def decode(cls, token: str) -> "TransferCursor":
        parts = token.split(":")
        if len(parts) != 4:
            raise ValueError(f"Invalid pagination cursor: {token!r}")
        return cls(int(parts[0]), int(parts[1]), int(parts[2]), int(parts[3]))


@dataclass(frozen=True)
class AddressSummary:
    address: str
    asset_symbol: str
    total_received_raw: int
    total_sent_raw: int
    tx_count: int
    transfer_event_count: int
    first_seen_ts_ms: Optional[int]
    last_seen_ts_ms: Optional[int]
    coverage: CoverageStatus
    live_balance: Optional[LiveBalance] = None


class AnalyticsReadBackend(ABC):
    """Backend abstraction allowing OmegaPsiQueryService over SQLite or ClickHouse v0.4."""

    @abstractmethod
    def fetch_address_summary(
        self, chain_id: int, asset_id: int, batch_ids: Sequence[str], address: str
    ) -> Dict[str, Any]:
        """Return total_received_raw, total_sent_raw, tx_count, transfer_event_count, timestamps."""

    @abstractmethod
    def fetch_address_movements(
        self,
        chain_id: int,
        asset_id: int,
        batch_ids: Sequence[str],
        address: str,
        *,
        direction: str,
        start_ts_ms: Optional[int],
        end_ts_ms: Optional[int],
        min_amount_raw: Optional[int],
        max_amount_raw: Optional[int],
        cursor: Optional[TransferCursor],
        limit_plus_one: int,
    ) -> List[Dict[str, Any]]:
        """Return ordered movement rows for cursor-paginated wallet history."""

    @abstractmethod
    def fetch_tx_transfers(
        self,
        chain_id: int,
        asset_id: int,
        batch_ids: Sequence[str],
        clean_tx: str,
        *,
        contract_address: str,
    ) -> List[Dict[str, Any]]:
        """Return all published transfer rows for a transaction."""

    @abstractmethod
    def fetch_counterparties(
        self,
        chain_id: int,
        asset_id: int,
        batch_ids: Sequence[str],
        address: str,
        *,
        limit: int,
        include_zero_value: bool = False,
    ) -> List[Dict[str, Any]]:
        """Return top counterparties ranked by total raw volume then event count."""

    @abstractmethod
    def fetch_frontier_edges(
        self,
        chain_id: int,
        asset_id: int,
        batch_ids: Sequence[str],
        frontier: Sequence[str],
        *,
        include_zero_value: bool = False,
    ) -> List[Tuple[str, str, int]]:
        """Return (from_address, to_address, raw_amount) tuples touching frontier addresses."""

    def fetch_aggregated_frontier_edges(
        self,
        chain_id: int,
        asset_id: int,
        batch_ids: Sequence[str],
        frontier: Sequence[str],
        *,
        max_edges: int,
        include_zero_value: bool = False,
        min_amount_raw: Optional[int] = None,
        start_ts_ms: Optional[int] = None,
        end_ts_ms: Optional[int] = None,
    ) -> List[Tuple[str, str, int, int]]:
        """Return top (from_address, to_address, total_raw, count) tuples touching frontier."""
        agg: Dict[Tuple[str, str], List[int]] = {}
        for u, v, amt in self.fetch_frontier_edges(
            chain_id, asset_id, batch_ids, frontier, include_zero_value=include_zero_value
        ):
            if not include_zero_value and amt <= 0:
                continue
            if min_amount_raw is not None and amt < min_amount_raw:
                continue
            entry = agg.get((u, v))
            if entry is None:
                agg[(u, v)] = [amt, 1]
            else:
                entry[0] += amt
                entry[1] += 1
        ordered = sorted(agg.items(), key=lambda kv: (kv[1][0], kv[1][1]), reverse=True)
        return [(u, v, vals[0], vals[1]) for (u, v), vals in ordered[:max_edges]]


class SqliteReadBackend(AnalyticsReadBackend):
    """SQLite AnalyticsReadBackend for offline tests and embedded verification."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn

    @staticmethod
    def _ph(items: Sequence[str]) -> str:
        return ",".join("?" for _ in items)

    def fetch_address_summary(
        self, chain_id: int, asset_id: int, batch_ids: Sequence[str], address: str
    ) -> Dict[str, Any]:
        ph = self._ph(batch_ids)
        rows = self._conn.execute(
            f"""
            SELECT tx_id, timestamp_ms, from_address, to_address, raw_amount
            FROM transfers
            WHERE internal_chain_id = ? AND asset_id = ?
              AND batch_id IN ({ph})
              AND (from_address = ? OR to_address = ?)
            """,
            [chain_id, asset_id, *batch_ids, address, address],
        ).fetchall()

        total_in = 0
        total_out = 0
        tx_ids: Set[str] = set()
        first_ts: Optional[int] = None
        last_ts: Optional[int] = None

        for r in rows:
            amt = int(r["raw_amount"])
            if r["to_address"] == address:
                total_in += amt
            if r["from_address"] == address:
                total_out += amt
            tx_ids.add(r["tx_id"])
            ts = int(r["timestamp_ms"])
            first_ts = ts if first_ts is None else min(first_ts, ts)
            last_ts = ts if last_ts is None else max(last_ts, ts)

        return {
            "total_received_raw": total_in,
            "total_sent_raw": total_out,
            "tx_count": len(tx_ids),
            "transfer_event_count": len(rows),
            "first_seen_ts_ms": first_ts,
            "last_seen_ts_ms": last_ts,
        }

    def fetch_address_movements(
        self,
        chain_id: int,
        asset_id: int,
        batch_ids: Sequence[str],
        address: str,
        *,
        direction: str,
        start_ts_ms: Optional[int],
        end_ts_ms: Optional[int],
        min_amount_raw: Optional[int],
        max_amount_raw: Optional[int],
        cursor: Optional[TransferCursor],
        limit_plus_one: int,
    ) -> List[Dict[str, Any]]:
        ph = self._ph(batch_ids)
        clauses = [
            "internal_chain_id = ?",
            "asset_id = ?",
            "subject_id = ?",
            f"batch_id IN ({ph})",
        ]
        params: List[Any] = [chain_id, asset_id, address, *batch_ids]
        if direction in ("in", "out"):
            clauses.append("direction = ?")
            params.append(direction)
        if start_ts_ms is not None:
            clauses.append("timestamp_ms >= ?")
            params.append(start_ts_ms)
        if end_ts_ms is not None:
            clauses.append("timestamp_ms <= ?")
            params.append(end_ts_ms)
        if cursor is not None:
            clauses.append(
                "(block_height < ? "
                "OR (block_height = ? AND tx_index < ?) "
                "OR (block_height = ? AND tx_index = ? AND event_index < ?) "
                "OR (block_height = ? AND tx_index = ? AND event_index = ? AND direction_ord < ?))"
            )
            params.extend(
                [
                    cursor.block_height,
                    cursor.block_height,
                    cursor.tx_index,
                    cursor.block_height,
                    cursor.tx_index,
                    cursor.event_index,
                    cursor.block_height,
                    cursor.tx_index,
                    cursor.event_index,
                    cursor.direction_ord,
                ]
            )

        rows = self._conn.execute(
            f"""
            SELECT block_height, tx_index, event_index, event_path, tx_id,
                   subject_id, counterparty_id, direction, direction_ord,
                   raw_amount, timestamp_ms
            FROM movements
            WHERE {' AND '.join(clauses)}
            ORDER BY block_height DESC, tx_index DESC, event_index DESC, direction_ord DESC
            """,
            params,
        ).fetchall()

        filtered: List[Dict[str, Any]] = []
        for r in rows:
            amt = int(r["raw_amount"])
            if min_amount_raw is not None and amt < min_amount_raw:
                continue
            if max_amount_raw is not None and amt > max_amount_raw:
                continue
            filtered.append(
                {
                    "block_height": int(r["block_height"]),
                    "tx_id": str(r["tx_id"]),
                    "tx_index": int(r["tx_index"]),
                    "event_index": int(r["event_index"]),
                    "event_path": str(r["event_path"]),
                    "subject_id": str(r["subject_id"]),
                    "counterparty_id": str(r["counterparty_id"]),
                    "direction": str(r["direction"]),
                    "direction_ord": int(r["direction_ord"]),
                    "raw_amount": str(r["raw_amount"]),
                    "timestamp_ms": int(r["timestamp_ms"]),
                }
            )
            if len(filtered) >= limit_plus_one:
                break
        return filtered

    def fetch_tx_transfers(
        self,
        chain_id: int,
        asset_id: int,
        batch_ids: Sequence[str],
        clean_tx: str,
        *,
        contract_address: str,
    ) -> List[Dict[str, Any]]:
        ph = self._ph(batch_ids)
        rows = self._conn.execute(
            f"""
            SELECT block_height, block_hash, tx_id, tx_index, event_index,
                   timestamp_ms, from_address, to_address, raw_amount,
                   decimals, transfer_kind, contract_address
            FROM transfers
            WHERE internal_chain_id = ? AND asset_id = ?
              AND batch_id IN ({ph}) AND tx_id = ?
            ORDER BY event_index ASC
            """,
            [chain_id, asset_id, *batch_ids, clean_tx],
        ).fetchall()
        return [dict(r) for r in rows]

    def fetch_counterparties(
        self,
        chain_id: int,
        asset_id: int,
        batch_ids: Sequence[str],
        address: str,
        *,
        limit: int,
        include_zero_value: bool = False,
    ) -> List[Dict[str, Any]]:
        ph = self._ph(batch_ids)
        rows = self._conn.execute(
            f"""
            SELECT from_address, to_address, raw_amount
            FROM transfers
            WHERE internal_chain_id = ? AND asset_id = ?
              AND batch_id IN ({ph})
              AND (from_address = ? OR to_address = ?)
            """,
            [chain_id, asset_id, *batch_ids, address, address],
        ).fetchall()

        stats: Dict[str, Dict[str, int]] = {}
        for r in rows:
            amt = int(r["raw_amount"])
            if not include_zero_value and amt <= 0:
                continue
            src, dst = r["from_address"], r["to_address"]
            if src == address and dst == address:
                bucket = stats.setdefault(address, {"in_raw": 0, "out_raw": 0, "events": 0})
                bucket["in_raw"] += amt
                bucket["out_raw"] += amt
                bucket["events"] += 1
            elif src == address:
                bucket = stats.setdefault(dst, {"in_raw": 0, "out_raw": 0, "events": 0})
                bucket["out_raw"] += amt
                bucket["events"] += 1
            else:
                bucket = stats.setdefault(src, {"in_raw": 0, "out_raw": 0, "events": 0})
                bucket["in_raw"] += amt
                bucket["events"] += 1

        return sorted(
            (
                {
                    "counterparty": cp,
                    "received_from_raw": str(v["in_raw"]),
                    "sent_to_raw": str(v["out_raw"]),
                    "total_volume_raw": str(v["in_raw"] + v["out_raw"]),
                    "event_count": v["events"],
                }
                for cp, v in stats.items()
            ),
            key=lambda item: (int(item["total_volume_raw"]), item["event_count"]),
            reverse=True,
        )[:limit]

    def fetch_frontier_edges(
        self,
        chain_id: int,
        asset_id: int,
        batch_ids: Sequence[str],
        frontier: Sequence[str],
        *,
        include_zero_value: bool = False,
    ) -> List[Tuple[str, str, int]]:
        ph = self._ph(batch_ids)
        f_ph = self._ph(frontier)
        rows = self._conn.execute(
            f"""
            SELECT from_address, to_address, raw_amount
            FROM transfers
            WHERE internal_chain_id = ? AND asset_id = ?
              AND batch_id IN ({ph})
              AND (from_address IN ({f_ph}) OR to_address IN ({f_ph}))
            """,
            [chain_id, asset_id, *batch_ids, *frontier, *frontier],
        ).fetchall()
        out: List[Tuple[str, str, int]] = []
        for r in rows:
            amt = int(r["raw_amount"])
            if not include_zero_value and amt <= 0:
                continue
            out.append((str(r["from_address"]), str(r["to_address"]), amt))
        return out


def _ch_str_lit(val: str) -> str:
    escaped = val.replace("\\", "\\\\").replace("'", "\\'")
    return f"'{escaped}'"


def _ch_uuid_in(batch_ids: Sequence[str]) -> str:
    valid = [f"'{uuid.UUID(b)}'" for b in batch_ids]
    return ",".join(valid)


class ClickHouseReadBackend(AnalyticsReadBackend):
    """Production ClickHouse 25.8+ v0.4 zero-FINAL AnalyticsReadBackend."""

    def __init__(self, sink: Any, *, database: Optional[str] = None) -> None:
        self._sink = sink
        self._db = database or getattr(sink, "_database", "omega_psi_v4")

    def _build_visibility_clause(
        self, cov: PublishedCoverageFilter, *, alias: str = ""
    ) -> Tuple[str, Optional[Sequence[str]]]:
        pos_col = f"{alias}.position" if alias else "position"
        bid_col = f"{alias}.batch_id" if alias else "batch_id"
        clauses: List[str] = []
        ext_ids: Optional[Sequence[str]] = None

        if cov.sealed_ranges:
            range_parts = [
                f"({pos_col} BETWEEN {int(s)} AND {int(e)})" for s, e in cov.sealed_ranges
            ]
            clauses.append("(" + " OR ".join(range_parts) + ")")

        if cov.unsealed_batch_ids:
            if len(cov.unsealed_batch_ids) > 256 and getattr(
                self._sink, "_supports_external_batches", False
            ):
                clauses.append(f"{bid_col} IN _omega_pub_batches")
                ext_ids = cov.unsealed_batch_ids
            else:
                uuids = _ch_uuid_in(cov.unsealed_batch_ids)
                clauses.append(f"{bid_col} IN ({uuids})")

        if not clauses:
            return "1 = 0", None
        if len(clauses) == 1:
            return clauses[0], ext_ids
        return "(" + " OR ".join(clauses) + ")", ext_ids

    def _run_cov_select(
        self,
        sql_template: str,
        batch_ids: Sequence[str],
        coverage_filter: Optional[PublishedCoverageFilter] = None,
    ) -> List[Dict[str, Any]]:
        """Execute a visibility-scoped query combining sealed position ranges and unsealed batch UUIDs."""
        cov = coverage_filter or PublishedCoverageFilter(
            sealed_ranges=(), unsealed_batch_ids=tuple(batch_ids)
        )
        vis_plain, ext_ids = self._build_visibility_clause(cov)
        sql = sql_template.replace("{VISIBILITY}", vis_plain)
        if "{VISIBILITY_T}" in sql or "{VISIBILITY_L}" in sql:
            vis_t, _ = self._build_visibility_clause(cov, alias="t")
            vis_l, _ = self._build_visibility_clause(cov, alias="l")
            sql = sql.replace("{VISIBILITY_T}", vis_t).replace("{VISIBILITY_L}", vis_l)
        if ext_ids is not None:
            return self._sink._select_json(sql, external_batch_ids=ext_ids)
        return self._sink._select_json(sql)

    def fetch_address_summary(
        self,
        chain_id: int,
        asset_id: int,
        batch_ids: Sequence[str],
        address: str,
        *,
        coverage_filter: Optional[PublishedCoverageFilter] = None,
    ) -> Dict[str, Any]:
        addr_lit = _ch_str_lit(address)
        rows = self._run_cov_select(
            f"""
            SELECT
                toString(sumIf(amount_raw, direction = 'in')) AS total_in,
                toString(sumIf(amount_raw, direction = 'out')) AS total_out,
                uniq(tx_id) AS tx_count,
                countIf(direction = 'out') + countIf(direction = 'in' AND counterparty_id != {addr_lit}) AS event_count,
                toUnixTimestamp64Milli(min(block_time)) AS first_seen_ts_ms,
                toUnixTimestamp64Milli(max(block_time)) AS last_seen_ts_ms
            FROM {self._db}.movements
            WHERE chain_id = {int(chain_id)}
              AND asset_id = {int(asset_id)}
              AND subject_kind = 'address'
              AND subject_id = {addr_lit}
              AND {{VISIBILITY}}
            SETTINGS max_execution_time = 45, max_memory_usage = 2684354560
            """,
            batch_ids,
            coverage_filter=coverage_filter,
        )
        if not rows or int(rows[0]["event_count"]) == 0:
            return {
                "total_received_raw": 0,
                "total_sent_raw": 0,
                "tx_count": 0,
                "transfer_event_count": 0,
                "first_seen_ts_ms": None,
                "last_seen_ts_ms": None,
            }
        r = rows[0]
        return {
            "total_received_raw": int(r["total_in"]),
            "total_sent_raw": int(r["total_out"]),
            "tx_count": int(r["tx_count"]),
            "transfer_event_count": int(r["event_count"]),
            "first_seen_ts_ms": int(r["first_seen_ts_ms"]) if r["first_seen_ts_ms"] is not None else None,
            "last_seen_ts_ms": int(r["last_seen_ts_ms"]) if r["last_seen_ts_ms"] is not None else None,
        }

    def fetch_address_movements(
        self,
        chain_id: int,
        asset_id: int,
        batch_ids: Sequence[str],
        address: str,
        *,
        direction: str,
        start_ts_ms: Optional[int],
        end_ts_ms: Optional[int],
        min_amount_raw: Optional[int],
        max_amount_raw: Optional[int],
        cursor: Optional[TransferCursor],
        limit_plus_one: int,
        coverage_filter: Optional[PublishedCoverageFilter] = None,
    ) -> List[Dict[str, Any]]:
        clauses = [
            f"chain_id = {int(chain_id)}",
            f"asset_id = {int(asset_id)}",
            "subject_kind = 'address'",
            f"subject_id = {_ch_str_lit(address)}",
            "{VISIBILITY}",
        ]
        if direction in ("in", "out"):
            clauses.append(f"direction = {_ch_str_lit(direction)}")
        if start_ts_ms is not None:
            clauses.append(f"block_time >= fromUnixTimestamp64Milli({int(start_ts_ms)}, 'UTC')")
        if end_ts_ms is not None:
            clauses.append(f"block_time <= fromUnixTimestamp64Milli({int(end_ts_ms)}, 'UTC')")
        if min_amount_raw is not None:
            clauses.append(f"amount_raw >= {int(min_amount_raw)}")
        if max_amount_raw is not None:
            clauses.append(f"amount_raw <= {int(max_amount_raw)}")
        if cursor is not None:
            clauses.append(
                "(position, tx_index, event_seq, CAST(direction AS Int8)) < "
                f"({int(cursor.block_height)}, {int(cursor.tx_index)}, "
                f"{int(cursor.event_index)}, {int(cursor.direction_ord)})"
            )

        rows = self._run_cov_select(
            f"""
            SELECT
                position AS block_height,
                tx_index,
                event_seq AS event_index,
                event_path,
                tx_id,
                subject_id,
                counterparty_id,
                direction,
                CAST(direction AS Int8) AS direction_ord,
                toString(amount_raw) AS raw_amount,
                toUnixTimestamp64Milli(block_time) AS timestamp_ms
            FROM {self._db}.movements
            WHERE {' AND '.join(clauses)}
            ORDER BY position DESC, tx_index DESC, event_seq DESC, CAST(direction AS Int8) DESC
            LIMIT {int(limit_plus_one)}
            SETTINGS optimize_read_in_order = 1, max_execution_time = 45, max_memory_usage = 2684354560
            """,
            batch_ids,
            coverage_filter=coverage_filter,
        )
        return [
            {
                "block_height": int(r["block_height"]),
                "tx_id": str(r["tx_id"]),
                "tx_index": int(r["tx_index"]),
                "event_index": int(r["event_index"]),
                "event_path": str(r["event_path"]),
                "subject_id": str(r["subject_id"]),
                "counterparty_id": str(r["counterparty_id"]),
                "direction": str(r["direction"]),
                "direction_ord": int(r["direction_ord"]),
                "raw_amount": str(r["raw_amount"]),
                "timestamp_ms": int(r["timestamp_ms"]) if r["timestamp_ms"] is not None else 0,
            }
            for r in rows
        ]

    def fetch_tx_transfers(
        self,
        chain_id: int,
        asset_id: int,
        batch_ids: Sequence[str],
        clean_tx: str,
        *,
        contract_address: str,
        coverage_filter: Optional[PublishedCoverageFilter] = None,
    ) -> List[Dict[str, Any]]:
        pos_rows = self._sink._select_json(
            f"""
            SELECT DISTINCT position
            FROM {self._db}.tx_lookup
            WHERE chain_id = {int(chain_id)}
              AND asset_id = {int(asset_id)}
              AND tx_id = {_ch_str_lit(clean_tx)}
            LIMIT 32
            SETTINGS max_execution_time = 10, max_memory_usage = 536870912
            """
        )
        positions = sorted({int(r["position"]) for r in pos_rows if r.get("position") is not None})
        if not positions:
            return []
        pos_in = ",".join(str(p) for p in positions)
        rows = self._run_cov_select(
            f"""
            SELECT
                position AS block_height,
                block_hash,
                tx_id,
                tx_index,
                event_seq AS event_index,
                event_path,
                toUnixTimestamp64Milli(block_time) AS timestamp_ms,
                from_id AS from_address,
                to_id AS to_address,
                toString(amount_raw) AS raw_amount,
                decimals,
                transfer_kind
            FROM {self._db}.transfers
            WHERE chain_id = {int(chain_id)}
              AND asset_id = {int(asset_id)}
              AND position IN ({pos_in})
              AND tx_id = {_ch_str_lit(clean_tx)}
              AND {{VISIBILITY}}
            ORDER BY event_seq ASC, event_path ASC
            SETTINGS max_execution_time = 20, max_memory_usage = 1073741824
            """,
            batch_ids,
            coverage_filter=coverage_filter,
        )
        return [
            {
                "block_height": int(r["block_height"]),
                "block_hash": str(r["block_hash"]),
                "tx_id": str(r["tx_id"]),
                "tx_index": int(r["tx_index"]),
                "event_index": int(r["event_index"]),
                "event_path": str(r["event_path"]),
                "timestamp_ms": int(r["timestamp_ms"]) if r["timestamp_ms"] is not None else 0,
                "from_address": str(r["from_address"]),
                "to_address": str(r["to_address"]),
                "raw_amount": str(r["raw_amount"]),
                "decimals": int(r["decimals"]),
                "transfer_kind": str(r["transfer_kind"]),
                "contract_address": contract_address,
            }
            for r in rows
        ]

    def fetch_counterparties(
        self,
        chain_id: int,
        asset_id: int,
        batch_ids: Sequence[str],
        address: str,
        *,
        limit: int,
        include_zero_value: bool = False,
        coverage_filter: Optional[PublishedCoverageFilter] = None,
    ) -> List[Dict[str, Any]]:
        zero_clause = "" if include_zero_value else "AND amount_raw > 0"
        rows = self._run_cov_select(
            f"""
            SELECT
                counterparty_id AS counterparty,
                toString(sumIf(amount_raw, direction = 'in')) AS received_from_raw,
                toString(sumIf(amount_raw, direction = 'out')) AS sent_to_raw,
                toString(sumIf(amount_raw, direction = 'in') + sumIf(amount_raw, direction = 'out')) AS total_volume_raw,
                count() AS event_count
            FROM {self._db}.movements
            WHERE chain_id = {int(chain_id)}
              AND asset_id = {int(asset_id)}
              AND subject_kind = 'address'
              AND subject_id = {_ch_str_lit(address)}
              {zero_clause}
              AND {{VISIBILITY}}
            GROUP BY counterparty_id
            ORDER BY (sumIf(amount_raw, direction = 'in') + sumIf(amount_raw, direction = 'out')) DESC, event_count DESC
            LIMIT {int(limit)}
            SETTINGS max_execution_time = 45, max_memory_usage = 2684354560, max_bytes_before_external_group_by = 800000000
            """,
            batch_ids,
            coverage_filter=coverage_filter,
        )
        return [
            {
                "counterparty": str(r["counterparty"]),
                "received_from_raw": str(r["received_from_raw"]),
                "sent_to_raw": str(r["sent_to_raw"]),
                "total_volume_raw": str(r["total_volume_raw"]),
                "event_count": int(r["event_count"]),
            }
            for r in rows
        ]

    def fetch_node_degrees(
        self,
        chain_id: int,
        asset_id: int,
        addresses: Sequence[str],
        *,
        coverage_filter: Optional[PublishedCoverageFilter] = None,
    ) -> Dict[str, int]:
        uniq = sorted({a for a in addresses if a})
        if not uniq:
            return {}
        addrs = ",".join(_ch_str_lit(a) for a in uniq)
        rows = self._run_cov_select(
            f"""
            SELECT
                subject_id,
                count() AS cnt
            FROM {self._db}.movements
            WHERE chain_id = {int(chain_id)}
              AND asset_id = {int(asset_id)}
              AND subject_kind = 'address'
              AND subject_id IN ({addrs})
              AND {{VISIBILITY}}
            GROUP BY subject_id
            SETTINGS max_execution_time = 20, max_memory_usage = 1073741824
            """,
            (),
            coverage_filter=coverage_filter,
        )
        return {str(r["subject_id"]): int(r["cnt"]) for r in rows}

    def fetch_frontier_edges(
        self,
        chain_id: int,
        asset_id: int,
        batch_ids: Sequence[str],
        frontier: Sequence[str],
        *,
        include_zero_value: bool = False,
        coverage_filter: Optional[PublishedCoverageFilter] = None,
    ) -> List[Tuple[str, str, int]]:
        uniq = sorted({a for a in frontier if a})
        if not uniq:
            return []
        zero_clause = "" if include_zero_value else "AND amount_raw > 0"
        if len(uniq) == 1:
            lit = _ch_str_lit(uniq[0])
            subj_clause = f"subject_id = {lit} AND NOT (direction = 'in' AND counterparty_id = {lit})"
        else:
            addrs = ",".join(_ch_str_lit(a) for a in uniq)
            subj_clause = f"subject_id IN ({addrs}) AND (direction = 'out' OR counterparty_id NOT IN ({addrs}))"
        rows = self._run_cov_select(
            f"""
            SELECT
                if(direction = 'out', subject_id, counterparty_id) AS from_addr,
                if(direction = 'out', counterparty_id, subject_id) AS to_addr,
                toString(amount_raw) AS raw_amount
            FROM {self._db}.movements
            WHERE chain_id = {int(chain_id)}
              AND asset_id = {int(asset_id)}
              AND subject_kind = 'address'
              AND {subj_clause}
              {zero_clause}
              AND {{VISIBILITY}}
            SETTINGS max_execution_time = 45, max_memory_usage = 2684354560
            """,
            batch_ids,
            coverage_filter=coverage_filter,
        )
        return [(str(r["from_addr"]), str(r["to_addr"]), int(r["raw_amount"])) for r in rows]

    def fetch_aggregated_frontier_edges(
        self,
        chain_id: int,
        asset_id: int,
        batch_ids: Sequence[str],
        frontier: Sequence[str],
        *,
        max_edges: int,
        include_zero_value: bool = False,
        min_amount_raw: Optional[int] = None,
        start_ts_ms: Optional[int] = None,
        end_ts_ms: Optional[int] = None,
        coverage_filter: Optional[PublishedCoverageFilter] = None,
    ) -> List[Tuple[str, str, int, int]]:
        uniq = sorted({a for a in frontier if a})
        if not uniq or max_edges < 1:
            return []
        if len(uniq) == 1:
            lit = _ch_str_lit(uniq[0])
            subj_clause = f"subject_id = {lit} AND NOT (direction = 'in' AND counterparty_id = {lit})"
        else:
            addrs = ",".join(_ch_str_lit(a) for a in uniq)
            subj_clause = f"subject_id IN ({addrs}) AND (direction = 'out' OR counterparty_id NOT IN ({addrs}))"

        extra_clauses: List[str] = []
        if not include_zero_value:
            extra_clauses.append("AND amount_raw > 0")
        if min_amount_raw is not None and min_amount_raw > 0:
            extra_clauses.append(f"AND amount_raw >= {int(min_amount_raw)}")
        if start_ts_ms is not None:
            extra_clauses.append(f"AND block_time >= fromUnixTimestamp64Milli({int(start_ts_ms)}, 'UTC')")
        if end_ts_ms is not None:
            extra_clauses.append(f"AND block_time <= fromUnixTimestamp64Milli({int(end_ts_ms)}, 'UTC')")
        extra_sql = "\n              ".join(extra_clauses)
        rows = self._run_cov_select(
            f"""
            SELECT
                if(direction = 'out', subject_id, counterparty_id) AS from_addr,
                if(direction = 'out', counterparty_id, subject_id) AS to_addr,
                toString(sum(amount_raw)) AS raw_amount,
                count() AS transfer_count
            FROM {self._db}.movements
            WHERE chain_id = {int(chain_id)}
              AND asset_id = {int(asset_id)}
              AND subject_kind = 'address'
              AND {subj_clause}
              {extra_sql}
              AND {{VISIBILITY}}
            GROUP BY from_addr, to_addr
            ORDER BY sum(amount_raw) DESC, transfer_count DESC, from_addr ASC, to_addr ASC
            LIMIT {int(max_edges)}
            SETTINGS max_execution_time = 45, max_memory_usage = 2684354560, max_bytes_before_external_group_by = 800000000
            """,
            batch_ids,
            coverage_filter=coverage_filter,
        )
        return [
            (
                str(r["from_addr"]),
                str(r["to_addr"]),
                int(r["raw_amount"]),
                int(r.get("transfer_count", 1)),
            )
            for r in rows
        ]

    def fetch_block_detail(
        self,
        chain_id: int,
        asset_id: int,
        height: int,
        *,
        contract_address: str,
        coverage_filter: PublishedCoverageFilter,
    ) -> Tuple[Optional[Dict[str, Any]], List[Dict[str, Any]]]:
        u_rows = self._run_cov_select(
            f"""
            SELECT
                position AS block_height,
                block_hash,
                parent_hash,
                toUnixTimestamp64Milli(block_time) AS timestamp_ms,
                tx_count,
                is_solidified
            FROM {self._db}.chain_units
            WHERE chain_id = {int(chain_id)}
              AND position = {int(height)}
              AND {{VISIBILITY}}
            LIMIT 1
            SETTINGS max_execution_time = 15
            """,
            (),
            coverage_filter=coverage_filter,
        )
        block_info: Optional[Dict[str, Any]] = None
        if u_rows:
            u0 = u_rows[0]
            block_info = {
                "block_height": int(u0["block_height"]),
                "block_hash": str(u0["block_hash"]),
                "parent_hash": str(u0["parent_hash"]),
                "timestamp_ms": int(u0["timestamp_ms"]) if u0["timestamp_ms"] is not None else 0,
                "tx_count": int(u0["tx_count"]),
                "is_solidified": bool(int(u0["is_solidified"])),
            }

        t_rows = self._run_cov_select(
            f"""
            SELECT
                position AS block_height,
                block_hash,
                tx_id,
                tx_index,
                event_seq AS event_index,
                event_path,
                toUnixTimestamp64Milli(block_time) AS timestamp_ms,
                from_id AS from_address,
                to_id AS to_address,
                toString(amount_raw) AS raw_amount,
                decimals,
                transfer_kind
            FROM {self._db}.transfers
            WHERE chain_id = {int(chain_id)}
              AND asset_id = {int(asset_id)}
              AND position = {int(height)}
              AND {{VISIBILITY}}
            ORDER BY tx_index ASC, event_seq ASC
            LIMIT 500
            SETTINGS max_execution_time = 15
            """,
            (),
            coverage_filter=coverage_filter,
        )
        transfers = [
            {
                "block_height": int(r["block_height"]),
                "block_hash": str(r["block_hash"]),
                "tx_id": str(r["tx_id"]),
                "tx_index": int(r["tx_index"]),
                "event_index": int(r["event_index"]),
                "event_path": str(r["event_path"]),
                "timestamp_ms": int(r["timestamp_ms"]) if r["timestamp_ms"] is not None else 0,
                "from_address": str(r["from_address"]),
                "to_address": str(r["to_address"]),
                "raw_amount": str(r["raw_amount"]),
                "decimals": int(r["decimals"]),
                "transfer_kind": str(r["transfer_kind"]),
                "contract_address": contract_address,
            }
            for r in t_rows
        ]
        return block_info, transfers

    def fetch_latest_transfers(
        self,
        chain_id: int,
        asset_id: int,
        *,
        tip_height: int,
        limit: int,
        include_zero_value: bool,
        contract_address: str,
        coverage_filter: PublishedCoverageFilter,
    ) -> List[Dict[str, Any]]:
        low_pos = max(0, int(tip_height) - 40)
        zero_clause = "" if include_zero_value else "AND amount_raw > 0"
        t_rows = self._run_cov_select(
            f"""
            SELECT
                position AS block_height,
                block_hash,
                tx_id,
                tx_index,
                event_seq AS event_index,
                event_path,
                toUnixTimestamp64Milli(block_time) AS timestamp_ms,
                from_id AS from_address,
                to_id AS to_address,
                toString(amount_raw) AS raw_amount,
                decimals,
                transfer_kind
            FROM {self._db}.transfers
            WHERE chain_id = {int(chain_id)}
              AND asset_id = {int(asset_id)}
              AND position BETWEEN {low_pos} AND {int(tip_height)}
              {zero_clause}
              AND {{VISIBILITY}}
            ORDER BY position DESC, tx_index DESC, event_seq DESC
            LIMIT {int(limit)}
            SETTINGS max_execution_time = 15
            """,
            (),
            coverage_filter=coverage_filter,
        )
        return [
            {
                "block_height": int(r["block_height"]),
                "block_hash": str(r["block_hash"]),
                "tx_id": str(r["tx_id"]),
                "tx_index": int(r["tx_index"]),
                "event_index": int(r["event_index"]),
                "event_path": str(r["event_path"]),
                "timestamp_ms": int(r["timestamp_ms"]) if r["timestamp_ms"] is not None else 0,
                "from_address": str(r["from_address"]),
                "to_address": str(r["to_address"]),
                "raw_amount": str(r["raw_amount"]),
                "decimals": int(r["decimals"]),
                "transfer_kind": str(r["transfer_kind"]),
                "contract_address": contract_address,
            }
            for r in t_rows
        ]

    def fetch_global_stats(
        self,
        chain_id: int,
        asset_id: int,
        coverage_filter: PublishedCoverageFilter,
    ) -> Dict[str, Any]:
        rows = self._run_cov_select(
            f"""
            SELECT
                count() AS transfer_count,
                toString(sum(amount_raw)) AS total_volume_raw
            FROM {self._db}.transfers
            WHERE chain_id = {int(chain_id)}
              AND asset_id = {int(asset_id)}
              AND {{VISIBILITY}}
            SETTINGS max_execution_time = 15
            """,
            (),
            coverage_filter=coverage_filter,
        )
        r0 = rows[0] if rows else {"transfer_count": 0, "total_volume_raw": "0"}
        return {
            "transfer_count": int(r0["transfer_count"]),
            "total_volume_raw": str(r0["total_volume_raw"]),
        }


class OmegaPsiQueryService:
    """Analytics API query facade reading strictly from published batches."""

    MAX_PAGE_LIMIT = 200
    MAX_GRAPH_EDGES = 500
    STATS_CACHE_TTL_SECONDS = 15.0

    def __init__(
        self,
        *,
        control: PublicationControlStore,
        analytics_conn: Optional[sqlite3.Connection] = None,
        analytics_backend: Optional[AnalyticsReadBackend] = None,
        asset: AssetSpec,
        adapter: Optional[ChainAdapter] = None,
        attribution_store: Optional[AttributionStore] = None,
    ) -> None:
        self._control = control
        if analytics_backend is not None:
            self._backend = analytics_backend
        elif analytics_conn is not None:
            self._backend = SqliteReadBackend(analytics_conn)
        else:
            raise ValueError("Either analytics_conn or analytics_backend must be provided")
        self._asset = asset
        self._adapter = adapter
        self._attribution = attribution_store
        self._stats_cache: Optional[Tuple[float, Dict[str, Any]]] = None

    def _published_coverage_filter(self) -> PublishedCoverageFilter:
        getter = getattr(self._control, "get_published_coverage_filter", None)
        if callable(getter):
            return getter(self._asset.internal_chain_id, self._asset.asset_id)
        return PublishedCoverageFilter(
            sealed_ranges=(),
            unsealed_batch_ids=tuple(self._published_batch_ids()),
        )

    def _published_batch_ids(self) -> List[str]:
        return self._control.get_published_batch_ids(
            self._asset.internal_chain_id, self._asset.asset_id
        )

    def get_coverage_status(self) -> CoverageStatus:
        cid = self._asset.internal_chain_id
        aid = self._asset.asset_id
        ranges = tuple(self._control.get_published_ranges(cid, aid))
        backfill_cursor = self._control.get_checkpoint(cid, aid, StreamType.BACKFILL)
        live_cursor = self._control.get_checkpoint(cid, aid, StreamType.LIVE)

        node_head: Optional[int] = None
        node_solid: Optional[int] = None
        if self._adapter is not None:
            try:
                node_head, node_solid = self._adapter.get_head_and_solidified()
            except Exception:
                pass

        published_blocks = sum((end - start + 1) for start, end in ranges)
        first_rel = self._asset.first_relevant_block
        notes: List[str] = []
        full_complete = False

        if first_rel is None:
            notes.append("first_relevant_block_unverified")
        elif live_cursor is None:
            notes.append("live_stream_not_started")
        else:
            full_complete = any(
                start <= first_rel and end >= live_cursor for start, end in ranges
            )
            if not full_complete:
                notes.append("historical_coverage_incomplete")

        return CoverageStatus(
            internal_chain_id=cid,
            asset_id=aid,
            first_relevant_block=first_rel,
            backfill_cursor=backfill_cursor,
            live_cursor=live_cursor,
            published_ranges=ranges,
            published_block_count=published_blocks,
            node_solidified_height=node_solid,
            node_head_height=node_head,
            is_full_history_complete=full_complete,
            coverage_notes=tuple(notes),
        )

    def _normalize_addr(self, address: str) -> str:
        b58, _ = normalize_tron_address(address)
        return b58

    def _lookup_labels_bulk(self, addresses: Sequence[str]) -> Dict[str, Dict[str, Any]]:
        if self._attribution is None or not addresses:
            return {}
        return self._attribution.get_addresses_labels_bulk(
            self._asset.internal_chain_id, addresses
        )

    def _fetch_frontier_edges_unified(
        self,
        cov_filter: PublishedCoverageFilter,
        fallback_ids: Sequence[str],
        frontier: Sequence[str],
        *,
        max_edges: int,
        include_zero_value: bool = False,
        min_amount_raw: Optional[int] = None,
        start_ts_ms: Optional[int] = None,
        end_ts_ms: Optional[int] = None,
    ) -> List[Tuple[str, str, int, int]]:
        if isinstance(self._backend, ClickHouseReadBackend):
            return self._backend.fetch_aggregated_frontier_edges(
                self._asset.internal_chain_id,
                self._asset.asset_id,
                cov_filter.unsealed_batch_ids,
                frontier,
                max_edges=max_edges,
                include_zero_value=include_zero_value,
                min_amount_raw=min_amount_raw,
                start_ts_ms=start_ts_ms,
                end_ts_ms=end_ts_ms,
                coverage_filter=cov_filter,
            )
        return self._backend.fetch_aggregated_frontier_edges(
            self._asset.internal_chain_id,
            self._asset.asset_id,
            fallback_ids,
            frontier,
            max_edges=max_edges,
            include_zero_value=include_zero_value,
            min_amount_raw=min_amount_raw,
            start_ts_ms=start_ts_ms,
            end_ts_ms=end_ts_ms,
        )

    def get_address_summary(
        self, address: str, *, include_live_balance: bool = False
    ) -> AddressSummary:
        addr = self._normalize_addr(address)
        coverage = self.get_coverage_status()
        live_bal: Optional[LiveBalance] = None
        if include_live_balance and self._adapter is not None:
            live_bal = self._adapter.get_live_token_balance(addr, self._asset)

        cov_filter = self._published_coverage_filter()
        if cov_filter.is_empty:
            return AddressSummary(
                address=addr,
                asset_symbol=self._asset.symbol,
                total_received_raw=0,
                total_sent_raw=0,
                tx_count=0,
                transfer_event_count=0,
                first_seen_ts_ms=None,
                last_seen_ts_ms=None,
                coverage=coverage,
                live_balance=live_bal,
            )

        if isinstance(self._backend, ClickHouseReadBackend):
            summary = self._backend.fetch_address_summary(
                self._asset.internal_chain_id,
                self._asset.asset_id,
                cov_filter.unsealed_batch_ids,
                addr,
                coverage_filter=cov_filter,
            )
        else:
            summary = self._backend.fetch_address_summary(
                self._asset.internal_chain_id,
                self._asset.asset_id,
                self._published_batch_ids(),
                addr,
            )
        return AddressSummary(
            address=addr,
            asset_symbol=self._asset.symbol,
            total_received_raw=int(summary["total_received_raw"]),
            total_sent_raw=int(summary["total_sent_raw"]),
            tx_count=int(summary["tx_count"]),
            transfer_event_count=int(summary["transfer_event_count"]),
            first_seen_ts_ms=summary["first_seen_ts_ms"],
            last_seen_ts_ms=summary["last_seen_ts_ms"],
            coverage=coverage,
            live_balance=live_bal,
        )

    def get_address_transfers(
        self,
        address: str,
        *,
        direction: str = "all",
        start_ts_ms: Optional[int] = None,
        end_ts_ms: Optional[int] = None,
        min_amount_raw: Optional[int] = None,
        max_amount_raw: Optional[int] = None,
        cursor: Optional[str] = None,
        limit: int = 50,
    ) -> Dict[str, object]:
        if direction not in ("all", "in", "out"):
            raise ValueError("direction must be 'all', 'in', or 'out'")
        if not 1 <= limit <= self.MAX_PAGE_LIMIT:
            raise ValueError(f"limit must be between 1 and {self.MAX_PAGE_LIMIT}")

        addr = self._normalize_addr(address)
        coverage = self.get_coverage_status()
        cov_filter = self._published_coverage_filter()
        if cov_filter.is_empty:
            return {"items": [], "next_cursor": None, "coverage": coverage}

        decoded_cursor = TransferCursor.decode(cursor) if cursor is not None else None
        if isinstance(self._backend, ClickHouseReadBackend):
            rows = self._backend.fetch_address_movements(
                self._asset.internal_chain_id,
                self._asset.asset_id,
                cov_filter.unsealed_batch_ids,
                addr,
                direction=direction,
                start_ts_ms=start_ts_ms,
                end_ts_ms=end_ts_ms,
                min_amount_raw=min_amount_raw,
                max_amount_raw=max_amount_raw,
                cursor=decoded_cursor,
                limit_plus_one=limit + 1,
                coverage_filter=cov_filter,
            )
        else:
            rows = self._backend.fetch_address_movements(
                self._asset.internal_chain_id,
                self._asset.asset_id,
                self._published_batch_ids(),
                addr,
                direction=direction,
                start_ts_ms=start_ts_ms,
                end_ts_ms=end_ts_ms,
                min_amount_raw=min_amount_raw,
                max_amount_raw=max_amount_raw,
                cursor=decoded_cursor,
                limit_plus_one=limit + 1,
            )

        has_more = len(rows) > limit
        page_items = rows[:limit]
        next_cursor = None
        if has_more and page_items:
            last = page_items[-1]
            next_cursor = TransferCursor(
                int(last["block_height"]),
                int(last["tx_index"]),
                int(last["event_index"]),
                int(last["direction_ord"]),
            ).encode()

        return {"items": page_items, "next_cursor": next_cursor, "coverage": coverage}

    def get_transaction_transfers(self, tx_id: str) -> Dict[str, object]:
        clean_tx = tx_id[2:].lower() if tx_id.lower().startswith("0x") else tx_id.lower()
        coverage = self.get_coverage_status()
        cov_filter = self._published_coverage_filter()
        if cov_filter.is_empty:
            return {"tx_id": clean_tx, "transfers": [], "coverage": coverage}

        if isinstance(self._backend, ClickHouseReadBackend):
            rows = self._backend.fetch_tx_transfers(
                self._asset.internal_chain_id,
                self._asset.asset_id,
                cov_filter.unsealed_batch_ids,
                clean_tx,
                contract_address=self._asset.contract_canonical,
                coverage_filter=cov_filter,
            )
        else:
            rows = self._backend.fetch_tx_transfers(
                self._asset.internal_chain_id,
                self._asset.asset_id,
                self._published_batch_ids(),
                clean_tx,
                contract_address=self._asset.contract_canonical,
            )
        return {"tx_id": clean_tx, "transfers": rows, "coverage": coverage}

    def get_counterparties(
        self,
        address: str,
        *,
        limit: int = 25,
        include_zero_value: bool = False,
    ) -> Dict[str, object]:
        if not 1 <= limit <= self.MAX_PAGE_LIMIT:
            raise ValueError(f"limit must be between 1 and {self.MAX_PAGE_LIMIT}")
        addr = self._normalize_addr(address)
        coverage = self.get_coverage_status()
        cov_filter = self._published_coverage_filter()
        if cov_filter.is_empty:
            return {"address": addr, "counterparties": [], "coverage": coverage}

        if isinstance(self._backend, ClickHouseReadBackend):
            ranked = self._backend.fetch_counterparties(
                self._asset.internal_chain_id,
                self._asset.asset_id,
                cov_filter.unsealed_batch_ids,
                addr,
                limit=limit,
                include_zero_value=include_zero_value,
                coverage_filter=cov_filter,
            )
        else:
            ranked = self._backend.fetch_counterparties(
                self._asset.internal_chain_id,
                self._asset.asset_id,
                self._published_batch_ids(),
                addr,
                limit=limit,
                include_zero_value=include_zero_value,
            )
        labels_map = self._lookup_labels_bulk([r["counterparty"] for r in ranked])
        enriched = []
        for item in ranked:
            cp = item["counterparty"]
            enriched.append({**item, "attribution": labels_map.get(cp)})
        return {"address": addr, "counterparties": enriched, "coverage": coverage}

    def get_transfer_graph(
        self,
        address: str,
        *,
        max_depth: int = 2,
        max_edges: int = 100,
        direction: str = "both",
        include_zero_value: bool = False,
        min_amount_raw: Optional[int] = None,
        start_ts_ms: Optional[int] = None,
        end_ts_ms: Optional[int] = None,
        stop_at_hubs: bool = True,
        group_by_entity: bool = False,
    ) -> Dict[str, object]:
        if max_depth not in (1, 2, 3):
            raise ValueError("max_depth must be 1, 2, or 3")
        if direction not in ("both", "in", "out"):
            raise ValueError("direction must be 'both', 'in', or 'out'")
        if not 1 <= max_edges <= self.MAX_GRAPH_EDGES:
            raise ValueError(f"max_edges must be between 1 and {self.MAX_GRAPH_EDGES}")

        root = self._normalize_addr(address)
        coverage = self.get_coverage_status()
        cov_filter = self._published_coverage_filter()
        labels_cache: Dict[str, Optional[Dict[str, Any]]] = {}

        def _ensure_labels(addrs: Sequence[str]) -> None:
            missing = [a for a in set(addrs) if a and a not in labels_cache]
            if missing:
                fetched = self._lookup_labels_bulk(missing)
                for a in missing:
                    labels_cache[a] = fetched.get(a)

        _ensure_labels([root])

        def _build_node_profile(addr_key: str) -> Dict[str, Any]:
            res = labels_cache.get(addr_key)
            ent = (res.get("entity") or {}) if res else {}
            return {
                "id": addr_key,
                "kind": "address",
                "address": addr_key,
                "is_root": addr_key == root,
                "entity_slug": ent.get("slug"),
                "display_name": ent.get("display_name"),
                "category": ent.get("category") or "unknown",
                "role": res.get("role") if res else "unknown",
                "is_hub": bool(res.get("is_hub", False)) if res else False,
                "risk_tier": ent.get("risk_tier") or "unknown",
                "base_risk_score": int(ent.get("base_risk_score", 0)) if ent else 0,
                "confidence": int(res.get("confidence", 0)) if res else 0,
                "member_addresses": [addr_key],
            }

        if cov_filter.is_empty:
            return {
                "root": root,
                "direction": direction,
                "max_depth": max_depth,
                "stop_at_hubs": stop_at_hubs,
                "group_by_entity": group_by_entity,
                "nodes": [root],
                "node_profiles": {root: _build_node_profile(root)},
                "edges": [],
                "coverage": coverage,
            }

        frontier = {root}
        visited = {root}
        edge_map: Dict[Tuple[str, str], Dict[str, int]] = {}
        fallback_ids = () if isinstance(self._backend, ClickHouseReadBackend) else self._published_batch_ids()

        root_lbl = labels_cache.get(root)
        root_is_hub = bool(root_lbl.get("is_hub", False)) if root_lbl else False
        effective_depth = 1 if (stop_at_hubs and root_is_hub and max_depth > 1) else max_depth

        for _ in range(effective_depth):
            if not frontier or len(edge_map) >= max_edges:
                break
            rows = self._fetch_frontier_edges_unified(
                cov_filter,
                fallback_ids,
                sorted(frontier),
                max_edges=(max_edges + len(edge_map)) * 2,
                include_zero_value=include_zero_value,
                min_amount_raw=min_amount_raw,
                start_ts_ms=start_ts_ms,
                end_ts_ms=end_ts_ms,
            )
            filtered_rows: List[Tuple[str, str, int, int]] = []
            for u, v, raw_sum, cnt in rows:
                if direction == "in" and v not in frontier:
                    continue
                if direction == "out" and u not in frontier:
                    continue
                filtered_rows.append((u, v, raw_sum, cnt))

            _ensure_labels([ep for u, v, _, _ in filtered_rows for ep in (u, v)])

            next_frontier: Set[str] = set()
            for u, v, raw_sum, cnt in filtered_rows:
                if (u, v) in edge_map:
                    continue
                if len(edge_map) >= max_edges:
                    break
                edge_map[(u, v)] = {"raw_sum": raw_sum, "count": cnt}
                for ep in (u, v):
                    if ep not in visited:
                        visited.add(ep)
                        lbl = labels_cache.get(ep)
                        ep_is_hub = bool(lbl.get("is_hub", False)) if lbl else False
                        if not (stop_at_hubs and ep_is_hub):
                            next_frontier.add(ep)
            frontier = next_frontier

        addr_profiles = {a: _build_node_profile(a) for a in sorted(visited)}

        if not group_by_entity:
            edges = [
                {
                    "from": u,
                    "to": v,
                    "total_raw_amount": str(val["raw_sum"]),
                    "transfer_count": val["count"],
                }
                for (u, v), val in sorted(
                    edge_map.items(), key=lambda kv: kv[1]["raw_sum"], reverse=True
                )
            ]
            return {
                "root": root,
                "direction": direction,
                "max_depth": max_depth,
                "stop_at_hubs": stop_at_hubs,
                "group_by_entity": False,
                "nodes": sorted(visited),
                "node_profiles": addr_profiles,
                "edges": edges,
                "coverage": coverage,
            }

        # Collapse non-root addresses belonging to the same entity_slug into a single Entity Node
        node_alias: Dict[str, str] = {}
        grouped_profiles: Dict[str, Dict[str, Any]] = {}
        for a in sorted(visited):
            prof = addr_profiles[a]
            slug = prof.get("entity_slug")
            if a != root and slug:
                gid = f"entity:{slug}"
                node_alias[a] = gid
                if gid not in grouped_profiles:
                    grouped_profiles[gid] = {
                        **prof,
                        "id": gid,
                        "kind": "entity",
                        "address": None,
                        "member_addresses": [a],
                    }
                else:
                    grouped_profiles[gid]["member_addresses"].append(a)
                    grouped_profiles[gid]["is_hub"] = (
                        grouped_profiles[gid]["is_hub"] or prof["is_hub"]
                    )
                    grouped_profiles[gid]["confidence"] = max(
                        grouped_profiles[gid]["confidence"], prof["confidence"]
                    )
            else:
                node_alias[a] = a
                grouped_profiles[a] = prof

        collapsed_edges: Dict[Tuple[str, str], Dict[str, int]] = {}
        for (u, v), val in edge_map.items():
            cu = node_alias[u]
            cv = node_alias[v]
            if cu == cv:
                continue
            bucket = collapsed_edges.setdefault((cu, cv), {"raw_sum": 0, "count": 0})
            bucket["raw_sum"] += val["raw_sum"]
            bucket["count"] += val["count"]

        edges = [
            {
                "from": cu,
                "to": cv,
                "total_raw_amount": str(val["raw_sum"]),
                "transfer_count": val["count"],
            }
            for (cu, cv), val in sorted(
                collapsed_edges.items(), key=lambda kv: kv[1]["raw_sum"], reverse=True
            )
        ]
        return {
            "root": root,
            "direction": direction,
            "max_depth": max_depth,
            "stop_at_hubs": stop_at_hubs,
            "group_by_entity": True,
            "nodes": sorted(grouped_profiles.keys()),
            "node_profiles": grouped_profiles,
            "edges": edges,
            "coverage": coverage,
        }

    def get_address_profile(
        self,
        address: str,
        *,
        include_live_balance: bool = False,
        risk_depth: int = 3,
    ) -> Dict[str, Any]:
        addr = self._normalize_addr(address)
        summary = self.get_address_summary(addr, include_live_balance=include_live_balance)
        labels = self.get_address_labels(addr)
        cov_filter = self._published_coverage_filter()
        fallback_ids = () if isinstance(self._backend, ClickHouseReadBackend) else self._published_batch_ids()

        def _fetch_for_kya(frontier_nodes: Sequence[str]) -> List[Tuple[str, str, int, int]]:
            if cov_filter.is_empty:
                return []
            return self._fetch_frontier_edges_unified(
                cov_filter,
                fallback_ids,
                frontier_nodes,
                max_edges=250,
                include_zero_value=False,
            )

        kya = evaluate_address_kya(
            addr,
            fetch_frontier_edges=_fetch_for_kya,
            lookup_labels_bulk=self._lookup_labels_bulk,
            max_depth=risk_depth,
        )
        return {
            "address": addr,
            "chain_id": self._asset.internal_chain_id,
            "asset_id": self._asset.asset_id,
            "asset_symbol": self._asset.symbol,
            "summary": {
                "total_received_raw": str(summary.total_received_raw),
                "total_sent_raw": str(summary.total_sent_raw),
                "tx_count": summary.tx_count,
                "transfer_event_count": summary.transfer_event_count,
                "first_seen_ts_ms": summary.first_seen_ts_ms,
                "last_seen_ts_ms": summary.last_seen_ts_ms,
                "live_balance": (
                    {
                        **asdict(summary.live_balance),
                        "raw_amount": str(summary.live_balance.raw_amount),
                    }
                    if summary.live_balance is not None
                    else None
                ),
            },
            "attribution": labels,
            "kya": {
                "risk_score": kya.risk_score,
                "risk_tier": kya.risk_tier,
                "direct_illicit_in_pct": kya.direct_illicit_in_pct,
                "indirect_illicit_in_pct": kya.indirect_illicit_in_pct,
                "direct_illicit_out_pct": kya.direct_illicit_out_pct,
                "indirect_illicit_out_pct": kya.indirect_illicit_out_pct,
                "service_exposure_pct": kya.service_exposure_pct,
                "max_hops_analyzed": kya.max_hops_analyzed,
                "indicators": list(kya.indicators),
                "exposures": [asdict(h) for h in kya.exposures],
            },
            "coverage": summary.coverage,
        }

    def get_transaction_kyt(self, tx_id: str) -> Dict[str, Any]:
        tx_res = self.get_transaction_transfers(tx_id)
        transfers: List[Dict[str, Any]] = list(tx_res["transfers"])  # type: ignore[arg-type]
        participants = sorted(
            {
                addr
                for t in transfers
                for addr in (str(t.get("from_address", "")), str(t.get("to_address", "")))
                if addr
            }
        )
        labels_map = self._lookup_labels_bulk(participants)

        max_score = 0
        indicators: List[str] = []
        annotated: List[Dict[str, Any]] = []

        for t in transfers:
            src = str(t.get("from_address", ""))
            dst = str(t.get("to_address", ""))
            amt = int(t.get("raw_amount", 0))
            src_lbl = labels_map.get(src)
            dst_lbl = labels_map.get(dst)
            tx_leg_score = 0

            if amt == 0:
                indicators.append(
                    f"Zero-value transfer ({src} -> {dst}) flagged as potential address poisoning"
                )

            for role_lbl, addr_val, res in (("Sender", src, src_lbl), ("Recipient", dst, dst_lbl)):
                if res is not None:
                    ent = res.get("entity") or {}
                    cat = str(ent.get("category") or "unknown").lower()
                    disp = str(ent.get("display_name") or ent.get("slug") or addr_val)
                    base_sc = int(ent.get("base_risk_score", 0))
                    if cat in ("sanctioned", "tether_blacklist", "scam", "mixer"):
                        tx_leg_score = max(tx_leg_score, base_sc)
                        indicators.append(
                            f"{role_lbl} {addr_val} is attributed to {disp} ({cat}, score {base_sc})"
                        )

            max_score = max(max_score, tx_leg_score)
            annotated.append(
                {
                    **t,
                    "from_attribution": src_lbl,
                    "to_attribution": dst_lbl,
                    "leg_risk_score": tx_leg_score,
                }
            )

        return {
            "tx_id": tx_res["tx_id"],
            "chain_id": self._asset.internal_chain_id,
            "asset_id": self._asset.asset_id,
            "asset_symbol": self._asset.symbol,
            "risk_score": max_score,
            "risk_tier": score_to_risk_tier(max_score),
            "indicators": indicators,
            "transfers": annotated,
            "coverage": tx_res["coverage"],
        }

    def get_block_detail(self, height: int) -> Dict[str, Any]:
        if height < 0:
            raise ValueError("Block height must be non-negative")
        coverage = self.get_coverage_status()
        cov_filter = self._published_coverage_filter()
        if cov_filter.is_empty or not isinstance(self._backend, ClickHouseReadBackend):
            return {"block": None, "transfers": [], "coverage": coverage}
        b_info, transfers = self._backend.fetch_block_detail(
            self._asset.internal_chain_id,
            self._asset.asset_id,
            int(height),
            contract_address=self._asset.contract_canonical,
            coverage_filter=cov_filter,
        )
        participants = sorted(
            {a for t in transfers for a in (t.get("from_address", ""), t.get("to_address", "")) if a}
        )
        labels_map = self._lookup_labels_bulk(participants)
        enriched = [
            {
                **t,
                "from_attribution": labels_map.get(t.get("from_address", "")),
                "to_attribution": labels_map.get(t.get("to_address", "")),
            }
            for t in transfers
        ]
        return {"block": b_info, "transfers": enriched, "coverage": coverage}

    def get_latest_transfers(self, *, limit: int = 25, include_zero_value: bool = False) -> Dict[str, Any]:
        if not 1 <= limit <= self.MAX_PAGE_LIMIT:
            raise ValueError(f"limit must be between 1 and {self.MAX_PAGE_LIMIT}")
        coverage = self.get_coverage_status()
        cov_filter = self._published_coverage_filter()
        if cov_filter.is_empty or not isinstance(self._backend, ClickHouseReadBackend):
            return {"items": [], "coverage": coverage}
        tip = (
            cov_filter.sealed_ranges[-1][1]
            if cov_filter.sealed_ranges
            else (coverage.live_cursor or coverage.backfill_cursor or 0)
        )
        items = self._backend.fetch_latest_transfers(
            self._asset.internal_chain_id,
            self._asset.asset_id,
            tip_height=int(tip),
            limit=int(limit),
            include_zero_value=include_zero_value,
            contract_address=self._asset.contract_canonical,
            coverage_filter=cov_filter,
        )
        participants = sorted(
            {a for t in items for a in (t.get("from_address", ""), t.get("to_address", "")) if a}
        )
        labels_map = self._lookup_labels_bulk(participants)
        enriched = [
            {
                **t,
                "from_attribution": labels_map.get(t.get("from_address", "")),
                "to_attribution": labels_map.get(t.get("to_address", "")),
            }
            for t in items
        ]
        return {"items": enriched, "coverage": coverage}

    def get_address_labels(self, address: str) -> Dict[str, Any]:
        addr = self._normalize_addr(address)
        if self._attribution is None:
            return {"chain_id": self._asset.internal_chain_id, "address": addr, "resolved": None, "assertions": []}
        return self._attribution.get_address_labels(self._asset.internal_chain_id, addr)

    def search_labels(
        self,
        *,
        query: Optional[str] = None,
        category: Optional[str] = None,
        limit: int = 50,
    ) -> Dict[str, Any]:
        if not 1 <= limit <= self.MAX_PAGE_LIMIT:
            raise ValueError(f"limit must be between 1 and {self.MAX_PAGE_LIMIT}")
        if self._attribution is None:
            return {"items": []}
        items = self._attribution.search_labels(
            self._asset.internal_chain_id, query=query, category=category, limit=limit
        )
        return {"items": items}

    def get_stats(self) -> Dict[str, Any]:
        now = time.monotonic()
        if self._stats_cache is not None and (now - self._stats_cache[0]) < self.STATS_CACHE_TTL_SECONDS:
            return dict(self._stats_cache[1])

        coverage = self.get_coverage_status()
        cov_filter = self._published_coverage_filter()
        chain_stats: Dict[str, Any] = {"transfer_count": 0, "total_volume_raw": "0"}
        manifest_getter = getattr(self._control, "get_published_manifest_totals", None)
        if callable(manifest_getter):
            chain_stats = manifest_getter(
                self._asset.internal_chain_id, self._asset.asset_id
            )
        elif not cov_filter.is_empty and isinstance(self._backend, ClickHouseReadBackend):
            chain_stats = self._backend.fetch_global_stats(
                self._asset.internal_chain_id, self._asset.asset_id, cov_filter
            )
        attr_stats = (
            self._attribution.get_attribution_stats(self._asset.internal_chain_id)
            if self._attribution is not None
            else {"entities_count": 0, "labeled_addresses_count": 0, "active_assertions_count": 0}
        )
        result = {
            "chain_id": self._asset.internal_chain_id,
            "asset_id": self._asset.asset_id,
            "asset_symbol": self._asset.symbol,
            "sealed_range_count": len(cov_filter.sealed_ranges),
            "unsealed_batch_count": len(cov_filter.unsealed_batch_ids),
            **chain_stats,
            **attr_stats,
            "coverage": coverage,
        }
        self._stats_cache = (now, dict(result))
        return result
