"""Production ClickHouse HTTP and PostgreSQL control-plane stores for Omega Psi v0.4."""

from __future__ import annotations

import gzip
import http.client
import json
import ssl
import subprocess
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from typing import Any, Dict, List, Optional, Sequence, Tuple

from .models import (
    BatchManifest,
    BatchRecord,
    BatchStatus,
    BlacklistEvent,
    BlockHeader,
    NormalizedTransfer,
    PublishedCoverageFilter,
    StreamType,
)
from .labels import (
    AttributionStore,
    IngestSummary,
    NormalizedAssertionInput,
    _default_risk_for_category,
    normalize_address_for_chain,
)
from .publication import (
    AnalyticsSink,
    PublicationConflictError,
    PublicationControlStore,
    ReconcileReport,
    ReconciliationError,
    merge_ranges,
)
from .v04_mapper import build_v04_clickhouse_payload, build_v04_manifest_row


class ClickHouseHttpAnalyticsSink(AnalyticsSink):
    """ClickHouse 25.8+ HTTP AnalyticsSink implementing v0.4 zero-FINAL batch isolation."""

    _supports_range_reconcile = True
    _supports_external_batches = True

    def __init__(
        self,
        base_url: str,
        *,
        database: str = "omega_psi_v4",
        user: str = "default",
        password: str = "",
        stream_id: int = 1,
        timeout_seconds: float = 30.0,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        parsed = urllib.parse.urlsplit(self._base_url)
        self._scheme = parsed.scheme.lower()
        self._host = parsed.hostname or ""
        self._port = parsed.port or (443 if self._scheme == "https" else 80)
        self._base_path = parsed.path.rstrip("/")
        self._netloc = parsed.netloc
        self._database = database
        self._user = user
        self._password = password
        self._stream_id = stream_id
        self._timeout = timeout_seconds
        self._local = threading.local()
        self._ssl_ctx = ssl.create_default_context() if self._scheme == "https" else None

    def _get_conn(self) -> Optional[http.client.HTTPConnection]:
        return getattr(self._local, "conn", None)

    def _open_conn(self) -> http.client.HTTPConnection:
        if self._scheme == "https":
            return http.client.HTTPSConnection(
                self._host, self._port, timeout=self._timeout, context=self._ssl_ctx
            )
        return http.client.HTTPConnection(self._host, self._port, timeout=self._timeout)

    def _query(
        self,
        sql: str,
        body: Optional[bytes] = None,
        *,
        database: Optional[str] = None,
        compress: bool = False,
        external_batch_ids: Optional[Sequence[str]] = None,
    ) -> str:
        db = self._database if database is None else database
        query_params: Dict[str, str] = {
            "database": db,
            "query": sql,
            "date_time_input_format": "best_effort",
        }
        headers: Dict[str, str] = {
            "Host": self._netloc,
            "Connection": "keep-alive",
            "User-Agent": "OmegaPsiCH/0.4",
        }
        if external_batch_ids is not None:
            query_params["_omega_pub_batches_format"] = "TabSeparated"
            query_params["_omega_pub_batches_structure"] = "batch_id UUID"
            boundary = f"----OmegaPsiBoundary{uuid.uuid4().hex}"
            tsv = ("\n".join(str(uuid.UUID(b)) for b in external_batch_ids) + "\n").encode("ascii")
            payload = (
                f"--{boundary}\r\n"
                f'Content-Disposition: form-data; name="_omega_pub_batches"; filename="_omega_pub_batches.tsv"\r\n'
                f"Content-Type: text/tab-separated-values\r\n\r\n"
            ).encode("ascii") + tsv + f"\r\n--{boundary}--\r\n".encode("ascii")
            headers["Content-Type"] = f"multipart/form-data; boundary={boundary}"
        else:
            payload = body or b""
            if compress and len(payload) > 4096:
                payload = gzip.compress(payload, compresslevel=1)
                headers["Content-Encoding"] = "gzip"
        params = urllib.parse.urlencode(query_params)
        path = f"{self._base_path}/?{params}"
        if self._user:
            headers["X-ClickHouse-User"] = self._user
        if self._password:
            headers["X-ClickHouse-Key"] = self._password

        for attempt in range(3):
            conn = self._get_conn()
            if conn is None:
                conn = self._open_conn()
                self._local.conn = conn
            else:
                conn.timeout = self._timeout
            try:
                conn.request("POST", path, body=payload, headers=headers)
                resp = conn.getresponse()
                raw = resp.read()
                if resp.status < 200 or resp.status >= 300:
                    detail = raw.decode("utf-8", errors="replace")
                    if resp.status in (502, 503, 504) and attempt < 2:
                        time.sleep(0.5 * (2**attempt))
                        continue
                    raise RuntimeError(f"ClickHouse HTTP {resp.status}: {detail}")
                return raw.decode("utf-8")
            except (http.client.HTTPException, ConnectionResetError, BrokenPipeError, OSError) as exc:
                try:
                    conn.close()
                except Exception:
                    pass
                self._local.conn = None
                if attempt < 2:
                    time.sleep(0.5 * (2**attempt))
                    continue
                raise RuntimeError(f"ClickHouse HTTP connection failed: {exc}") from exc
        raise RuntimeError("ClickHouse HTTP request failed")

    def _insert_json_each_row(self, insert_sql: str, rows: Sequence[Dict[str, Any]]) -> None:
        if not rows:
            return
        ndjson = "\n".join(json.dumps(r, separators=(",", ":")) for r in rows) + "\n"
        self._query(insert_sql, body=ndjson.encode("utf-8"), compress=True)

    def delete_batch_staging(self, batch_id: str) -> None:
        # ClickHouse deletes are asynchronous mutations; v0.4 relies on immutable
        # single-attempt batch_id rotation rather than synchronous deletes.
        return

    def insert_batch(
        self,
        *,
        batch_id: str,
        headers: Sequence[BlockHeader],
        transfers: Sequence[NormalizedTransfer],
    ) -> None:
        payload = build_v04_clickhouse_payload(
            batch_id=batch_id,
            stream_id=self._stream_id,
            headers=headers,
            transfers=transfers,
        )

        unit_rows = []
        for u in payload["chain_units"]:
            copy_u = dict(u)
            digest_bytes: bytes = copy_u.pop("content_sha256")
            copy_u["content_sha256_hex"] = digest_bytes.hex()
            unit_rows.append(copy_u)

        self._insert_json_each_row(
            f"INSERT INTO {self._database}.chain_units "
            "(batch_id, stream_id, chain_id, position, unit_kind, block_height, block_hash, "
            "parent_position, parent_hash, block_time, tx_count, is_solidified, content_sha256) "
            "SELECT batch_id, stream_id, chain_id, position, unit_kind, block_height, block_hash, "
            "parent_position, parent_hash, block_time, tx_count, is_solidified, unhex(content_sha256_hex) "
            "FROM input('batch_id UUID, stream_id UInt64, chain_id UInt32, position UInt64, "
            "unit_kind Enum8(\\'block\\' = 1, \\'skipped_slot\\' = 2), block_height Nullable(UInt64), "
            "block_hash String, parent_position Nullable(UInt64), parent_hash String, "
            "block_time Nullable(DateTime64(3, \\'UTC\\')), tx_count UInt32, is_solidified UInt8, "
            "content_sha256_hex String') FORMAT JSONEachRow",
            unit_rows,
        )
        self._insert_json_each_row(
            f"INSERT INTO {self._database}.transfers FORMAT JSONEachRow",
            payload["transfers"],
        )
        self._insert_json_each_row(
            f"INSERT INTO {self._database}.movements FORMAT JSONEachRow",
            payload["movements"],
        )
        self._insert_json_each_row(
            f"INSERT INTO {self._database}.tx_lookup FORMAT JSONEachRow",
            payload["tx_lookup"],
        )

    def _select_json(
        self, sql: str, *, external_batch_ids: Optional[Sequence[str]] = None
    ) -> List[Dict[str, Any]]:
        out = self._query(sql + " FORMAT JSONEachRow", external_batch_ids=external_batch_ids)
        return [json.loads(line) for line in out.splitlines() if line.strip()]

    def reconcile_batch(
        self,
        batch_id: str,
        internal_chain_id: int,
        asset_id: int,
        *,
        range_start: Optional[int] = None,
        range_end: Optional[int] = None,
    ) -> ReconcileReport:
        # OME-35: Every retry rotates batch_id to a fresh UUID, so physical rows per
        # batch_id are guaranteed unique without expensive uniqExact sorts.
        pos_clause = ""
        if range_start is not None and range_end is not None:
            pos_clause = f" AND position BETWEEN {int(range_start)} AND {int(range_end)}"
        b_row = self._select_json(
            f"SELECT count() AS blocks FROM {self._database}.chain_units "
            f"WHERE batch_id = '{batch_id}' AND chain_id = {int(internal_chain_id)}{pos_clause}"
        )
        t_row = self._select_json(
            f"SELECT count() AS phys, count() AS logi, toString(sum(amount_raw)) AS total_raw "
            f"FROM {self._database}.transfers "
            f"WHERE batch_id = '{batch_id}' AND chain_id = {int(internal_chain_id)} AND asset_id = {int(asset_id)}{pos_clause}"
        )
        m_rows = self._select_json(
            f"SELECT direction, count() AS cnt, toString(sum(amount_raw)) AS total_raw "
            f"FROM {self._database}.movements "
            f"WHERE batch_id = '{batch_id}' AND chain_id = {int(internal_chain_id)} AND asset_id = {int(asset_id)}{pos_clause} "
            f"GROUP BY direction"
        )
        lk_row = self._select_json(
            f"SELECT count() AS phys, count() AS logi "
            f"FROM {self._database}.tx_lookup "
            f"WHERE batch_id = '{batch_id}' AND chain_id = {int(internal_chain_id)} AND asset_id = {int(asset_id)}{pos_clause}"
        )

        m_map = {r["direction"]: r for r in m_rows}
        in_m = m_map.get("in", {"cnt": 0, "total_raw": "0"})
        out_m = m_map.get("out", {"cnt": 0, "total_raw": "0"})
        t0 = t_row[0] if t_row else {"phys": 0, "total_raw": "0"}
        lk0 = lk_row[0] if lk_row else {"phys": 0}
        b0 = b_row[0] if b_row else {"blocks": 0}
        phys_t = int(t0["phys"])
        phys_lk = int(lk0["phys"])

        return ReconcileReport(
            block_count=int(b0["blocks"]),
            physical_transfers=phys_t,
            logical_transfers=phys_t,
            total_raw_amount=int(t0["total_raw"]),
            in_movements=int(in_m["cnt"]),
            out_movements=int(out_m["cnt"]),
            in_raw_amount=int(in_m["total_raw"]),
            out_raw_amount=int(out_m["total_raw"]),
            physical_tx_lookups=phys_lk,
            logical_tx_lookups=phys_lk,
        )


def _sql_lit(val: Any) -> str:
    if val is None:
        return "NULL"
    if isinstance(val, bool):
        return "true" if val else "false"
    if isinstance(val, int):
        return str(val)
    if isinstance(val, (bytes, bytearray)):
        return f"decode('{bytes(val).hex()}', 'hex')"
    s = str(val).replace("'", "''")
    return f"'{s}'"


def _import_pg_driver():
    try:
        import psycopg  # type: ignore

        return psycopg
    except ImportError:
        import psycopg2  # type: ignore

        return psycopg2


def has_pg_driver() -> bool:
    """Return True if psycopg or psycopg2 is importable in the runtime environment."""
    try:
        _import_pg_driver()
        return True
    except ImportError:
        return False


class PostgresPublicationControlStore(PublicationControlStore):
    """Production PostgreSQL control-plane store supporting persistent psycopg or psql CLI runner."""

    def __init__(
        self,
        dsn: Optional[str] = None,
        *,
        psql_cmd: Optional[Sequence[str]] = None,
        schema: str = "omega_psi_v4",
        connect_timeout: int = 10,
        idle_ping_seconds: float = 5.0,
    ) -> None:
        if dsn is None and psql_cmd is None:
            raise ValueError("Provide either dsn or psql_cmd")
        self._dsn = dsn
        self._schema = schema
        self._psql_cmd = list(psql_cmd) if psql_cmd is not None else None
        self._connect_timeout = int(connect_timeout)
        self._idle_ping_seconds = float(idle_ping_seconds)
        self._lock = threading.RLock()
        self._pg_driver = None
        self._conn = None
        self._last_ok_monotonic = 0.0
        if self._psql_cmd is None:
            self._pg_driver = _import_pg_driver()
            self._connect()

    def _connect(self) -> None:
        assert self._dsn is not None
        assert self._pg_driver is not None
        self._close_conn_quiet()
        try:
            conn = self._pg_driver.connect(self._dsn, connect_timeout=self._connect_timeout)
        except TypeError:
            conn = self._pg_driver.connect(self._dsn)
        conn.autocommit = True
        self._conn = conn
        self._last_ok_monotonic = time.monotonic()

    def _close_conn_quiet(self) -> None:
        conn = self._conn
        self._conn = None
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass

    def _is_conn_error(self, exc: Exception) -> bool:
        pg = self._pg_driver
        conn_types: Tuple[type, ...] = (OSError, BrokenPipeError, ConnectionResetError)
        if pg is not None:
            op_err = getattr(pg, "OperationalError", None)
            if_err = getattr(pg, "InterfaceError", None)
            extra = tuple(t for t in (op_err, if_err) if isinstance(t, type))
            conn_types = conn_types + extra
        return isinstance(exc, conn_types)

    def _ensure_live_conn(self) -> None:
        if self._conn is None or getattr(self._conn, "closed", False):
            self._connect()
            return
        if self._idle_ping_seconds > 0 and (time.monotonic() - self._last_ok_monotonic) >= self._idle_ping_seconds:
            try:
                with self._conn.cursor() as cur:
                    cur.execute("SELECT 1")
                self._last_ok_monotonic = time.monotonic()
            except Exception as exc:
                if self._is_conn_error(exc):
                    self._connect()
                else:
                    raise

    def _reset_aborted_tx_quiet(self) -> None:
        conn = self._conn
        if conn is None or getattr(conn, "closed", False):
            return
        try:
            with conn.cursor() as cur:
                cur.execute("ROLLBACK")
        except Exception:
            self._close_conn_quiet()

    def close(self) -> None:
        with self._lock:
            self._close_conn_quiet()

    def execute_ddl(self, sql: str) -> None:
        """Execute DDL statements (used by setup/tests)."""
        if self._psql_cmd is not None:
            self._run_psql(sql)
            return
        with self._lock:
            self._ensure_live_conn()
            assert self._conn is not None
            try:
                with self._conn.cursor() as cur:
                    cur.execute(sql)
                self._last_ok_monotonic = time.monotonic()
            except Exception as exc:
                if self._is_conn_error(exc):
                    self._close_conn_quiet()
                else:
                    self._reset_aborted_tx_quiet()
                raise

    def _run_psql(self, sql: str) -> List[str]:
        assert self._psql_cmd is not None
        proc = subprocess.run(
            self._psql_cmd,
            input=sql.encode("utf-8"),
            capture_output=True,
            check=False,
        )
        if proc.returncode != 0:
            err = proc.stderr.decode("utf-8", errors="replace")
            if "23P01" in err or "exclusion" in err.lower() or "conflicts with existing key" in err.lower():
                raise PublicationConflictError(err)
            raise RuntimeError(f"psql error ({proc.returncode}): {err}")
        out = proc.stdout.decode("utf-8").strip()
        return [line for line in out.splitlines() if line] if out else []

    def _collect_cursor_rows(self, cur: Any) -> List[Tuple[Any, ...]]:
        rows: List[Tuple[Any, ...]] = []
        while True:
            if getattr(cur, "description", None) is not None:
                rows.extend(tuple(r) for r in cur.fetchall())
            nextset = getattr(cur, "nextset", None)
            if not callable(nextset) or not nextset():
                break
        return rows

    def _exec_tx(self, sql: str) -> List[Tuple[Any, ...]]:
        if self._psql_cmd is not None:
            lines = self._run_psql(sql)
            return [tuple(line.split("|")) for line in lines]
        is_read_only = sql.lstrip().upper().startswith("SELECT ")
        max_attempts = 2 if is_read_only else 1
        with self._lock:
            for attempt in range(max_attempts):
                self._ensure_live_conn()
                assert self._conn is not None
                try:
                    with self._conn.cursor() as cur:
                        cur.execute(sql)
                        rows = self._collect_cursor_rows(cur)
                    self._last_ok_monotonic = time.monotonic()
                    return rows
                except Exception as exc:
                    if self._is_conn_error(exc):
                        self._close_conn_quiet()
                        if attempt + 1 < max_attempts:
                            continue
                        raise
                    self._reset_aborted_tx_quiet()
                    if "exclusion" in str(exc).lower() or "23P01" in str(getattr(exc, "pgcode", "")):
                        raise PublicationConflictError(str(exc)) from exc
                    raise
        return []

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
        if sname:
            stream_key = (
                f"{internal_chain_id}:{stream_kind}:{asset_id}:{stream_type.value}:{sname}:{decoder_version}"
            )
        else:
            stream_key = f"{internal_chain_id}:{stream_kind}:{asset_id}:{stream_type.value}:{decoder_version}"
        s = self._schema
        sql = f"""
        BEGIN;
        INSERT INTO {s}.active_generations (chain_id, stream_kind, asset_scope, active_decoder_version)
        VALUES ({int(internal_chain_id)}, {_sql_lit(stream_kind)}, {int(asset_id)}, {_sql_lit(decoder_version)})
        ON CONFLICT (chain_id, stream_kind, asset_scope) DO NOTHING;

        INSERT INTO {s}.streams (chain_id, stream_key, stream_kind, stream_role, asset_id, decoder_version, enabled)
        VALUES ({int(internal_chain_id)}, {_sql_lit(stream_key)}, {_sql_lit(stream_kind)}, {_sql_lit(stream_type.value)}, {int(asset_id)}, {_sql_lit(decoder_version)}, true)
        ON CONFLICT (chain_id, stream_key) DO NOTHING;

        INSERT INTO {s}.ingestion_batches (
            batch_id, stream_id, chain_id, stream_kind, asset_scope,
            positions, status, manifest_sha256, source_name, decoder_version, actual_units
        )
        SELECT
            {_sql_lit(batch_id)}::uuid,
            st.stream_id,
            {int(internal_chain_id)},
            {_sql_lit(stream_kind)},
            {int(asset_id)},
            int8range({int(range_start)}, {int(range_end) + 1}, '[)'),
            'prepared',
            decode('{'00'*32}', 'hex'),
            'local_node',
            {_sql_lit(decoder_version)},
            {int(range_end - range_start + 1)}
        FROM {s}.streams st
        WHERE st.chain_id = {int(internal_chain_id)} AND st.stream_key = {_sql_lit(stream_key)};
        COMMIT;
        """
        self._exec_tx(sql)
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
        m = build_v04_manifest_row(manifest, spool_path)
        s = self._schema
        sql = f"""
        BEGIN;
        DO $$
        BEGIN
            UPDATE {s}.ingestion_batches
            SET status = 'spooled',
                manifest_sha256 = {_sql_lit(m['manifest_sha256'])},
                updated_at = now()
            WHERE batch_id = {_sql_lit(batch_id)}::uuid AND status = 'prepared';
            IF NOT FOUND THEN
                RAISE EXCEPTION 'mark_spooled failed for batch %', {_sql_lit(batch_id)};
            END IF;
        END $$;

        INSERT INTO {s}.integrity_manifests (
            batch_id, manifest_sha256, block_count, transfer_count,
            movement_count, tx_lookup_count, total_raw_amount,
            first_block_hash, first_parent_hash, last_block_hash,
            spool_path, schema_version
        ) VALUES (
            {_sql_lit(m['batch_id'])}::uuid,
            {_sql_lit(m['manifest_sha256'])},
            {int(m['block_count'])},
            {int(m['transfer_count'])},
            {int(m['movement_count'])},
            {int(m['tx_lookup_count'])},
            {_sql_lit(m['total_raw_amount'])},
            {_sql_lit(m['first_block_hash'])},
            {_sql_lit(m['first_parent_hash'])},
            {_sql_lit(m['last_block_hash'])},
            {_sql_lit(m['spool_path'])},
            {_sql_lit(m['schema_version'])}
        ) ON CONFLICT (batch_id) DO NOTHING;
        COMMIT;
        """
        self._exec_tx(sql)

    def _transition_status(self, batch_id: str, expected: str, target: str) -> None:
        s = self._schema
        sql = f"""
        BEGIN;
        DO $$
        BEGIN
            UPDATE {s}.ingestion_batches
            SET status = {_sql_lit(target)}, updated_at = now()
            WHERE batch_id = {_sql_lit(batch_id)}::uuid AND status = {_sql_lit(expected)};
            IF NOT FOUND THEN
                RAISE EXCEPTION 'Transition % -> % failed for batch %', {_sql_lit(expected)}, {_sql_lit(target)}, {_sql_lit(batch_id)};
            END IF;
        END $$;
        COMMIT;
        """
        self._exec_tx(sql)

    def mark_writing(self, batch_id: str) -> None:
        self._transition_status(batch_id, "spooled", "writing")

    def mark_inserted(self, batch_id: str) -> None:
        self._transition_status(batch_id, "writing", "inserted")

    def mark_verified(self, batch_id: str) -> None:
        self._transition_status(batch_id, "inserted", "verified")

    def publish_batch(self, batch_id: str, checkpoint_height: int) -> None:
        s = self._schema
        sql = f"""
        BEGIN;
        WITH upd AS (
            UPDATE {s}.ingestion_batches
            SET status = 'published', published_at = now(), updated_at = now()
            WHERE batch_id = {_sql_lit(batch_id)}::uuid AND status IN ('verified', 'published')
            RETURNING stream_id
        )
        INSERT INTO {s}.checkpoints (stream_id, last_published_position)
        SELECT stream_id, {int(checkpoint_height)} FROM upd
        ON CONFLICT (stream_id)
        DO UPDATE SET last_published_position = GREATEST(
            {s}.checkpoints.last_published_position,
            EXCLUDED.last_published_position
        ), updated_at = now();
        COMMIT;
        """
        self._exec_tx(sql)

    def abort_batch(self, batch_id: str) -> None:
        s = self._schema
        self._exec_tx(
            f"UPDATE {s}.ingestion_batches SET status = 'aborted', updated_at = now() "
            f"WHERE batch_id = {_sql_lit(batch_id)}::uuid AND status <> 'published';"
        )

    def quarantine_and_rotate_batch(self, old_batch_id: str) -> BatchRecord:
        new_batch_id = str(uuid.uuid4())
        s = self._schema
        rows = self._exec_tx(
            f"""
            SELECT b.stream_id, b.chain_id, b.stream_kind, b.asset_scope,
                   lower(b.positions), upper(b.positions) - 1, b.decoder_version, s.stream_role
            FROM {s}.ingestion_batches b
            JOIN {s}.streams s ON s.stream_id = b.stream_id
            WHERE b.batch_id = {_sql_lit(old_batch_id)}::uuid AND b.status <> 'published';
            """
        )
        if not rows:
            raise RuntimeError(f"Cannot quarantine/rotate {old_batch_id}")
        stream_id, chain_id, stream_kind, asset_scope, r_start, r_end, dec_ver, s_role = rows[0]
        self._exec_tx(
            f"""
            BEGIN;
            UPDATE {s}.ingestion_batches SET status = 'quarantined', updated_at = now()
            WHERE batch_id = {_sql_lit(old_batch_id)}::uuid AND status <> 'published';

            INSERT INTO {s}.ingestion_batches (
                batch_id, stream_id, chain_id, stream_kind, asset_scope,
                positions, status, manifest_sha256, source_name, decoder_version,
                supersedes_batch_id, actual_units
            ) VALUES (
                {_sql_lit(new_batch_id)}::uuid,
                {int(stream_id)},
                {int(chain_id)},
                {_sql_lit(stream_kind)},
                {int(asset_scope)},
                int8range({int(r_start)}, {int(r_end) + 1}, '[)'),
                'prepared',
                decode('{'00'*32}', 'hex'),
                'local_node',
                {_sql_lit(dec_ver)},
                {_sql_lit(old_batch_id)}::uuid,
                {int(r_end) - int(r_start) + 1}
            );
            COMMIT;
            """
        )
        return BatchRecord(
            batch_id=new_batch_id,
            internal_chain_id=int(chain_id),
            asset_id=int(asset_scope),
            stream_type=StreamType(str(s_role)),
            range_start=int(r_start),
            range_end=int(r_end),
            status=BatchStatus.RESERVED,
            stream_kind=str(stream_kind),
            decoder_version=str(dec_ver),
            supersedes_batch_id=old_batch_id,
        )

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
        s = self._schema
        prev_r = self._exec_tx(
            f"""
            SELECT encode(m.last_block_hash, 'hex')
            FROM {s}.ingestion_batches b
            JOIN {s}.integrity_manifests m ON m.batch_id = b.batch_id
            WHERE b.chain_id = {int(internal_chain_id)} AND b.stream_kind = {_sql_lit(stream_kind)}
              AND b.asset_scope = {int(asset_id)} AND b.decoder_version = {_sql_lit(decoder_version)}
              AND b.status = 'published' AND upper(b.positions) = {int(range_start)}
            LIMIT 1;
            """
        )
        next_r = self._exec_tx(
            f"""
            SELECT encode(m.first_parent_hash, 'hex')
            FROM {s}.ingestion_batches b
            JOIN {s}.integrity_manifests m ON m.batch_id = b.batch_id
            WHERE b.chain_id = {int(internal_chain_id)} AND b.stream_kind = {_sql_lit(stream_kind)}
              AND b.asset_scope = {int(asset_id)} AND b.decoder_version = {_sql_lit(decoder_version)}
              AND b.status = 'published' AND lower(b.positions) = {int(range_end) + 1}
            LIMIT 1;
            """
        )
        return (str(prev_r[0][0]) if prev_r else None, str(next_r[0][0]) if next_r else None)

    def unpublish_from_height(
        self, internal_chain_id: int, from_height: int, reason: str = "chain_reorg"
    ) -> Tuple[List[str], Optional[int]]:
        s = self._schema
        rows = self._exec_tx(
            f"""
            SELECT batch_id::text, stream_id, lower(positions)
            FROM {s}.ingestion_batches
            WHERE chain_id = {int(internal_chain_id)} AND status = 'published' AND upper(positions) - 1 >= {int(from_height)};
            """
        )
        if not rows:
            return [], None
        ids = [str(r[0]) for r in rows]
        stream_ids = sorted({int(r[1]) for r in rows})
        earliest = min(int(r[2]) for r in rows)
        arr_lit = "ARRAY[" + ",".join(f"{_sql_lit(i)}::uuid" for i in ids) + "]"
        ckpt_updates = []
        for sid in stream_ids:
            ckpt_updates.append(
                f"""
                DELETE FROM {s}.checkpoints WHERE stream_id = {sid}
                  AND NOT EXISTS (SELECT 1 FROM {s}.ingestion_batches WHERE stream_id = {sid} AND status = 'published');
                UPDATE {s}.checkpoints c
                SET last_published_position = sub.max_end, updated_at = now()
                FROM (
                    SELECT MAX(upper(positions) - 1) AS max_end
                    FROM {s}.ingestion_batches
                    WHERE stream_id = {sid} AND status = 'published'
                ) sub
                WHERE c.stream_id = {sid} AND sub.max_end IS NOT NULL;
                """
            )
        self._exec_tx(
            f"""
            BEGIN;
            UPDATE {s}.ingestion_batches SET status = 'revoked', updated_at = now()
            WHERE batch_id = ANY({arr_lit});
            DELETE FROM {s}.sealed_ranges
            WHERE chain_id = {int(internal_chain_id)} AND end_position >= {int(from_height)};
            {''.join(ckpt_updates)}
            INSERT INTO {s}.reorg_audit_log (
                chain_id, from_position, earliest_revoked_position, revoked_batch_ids, reason
            ) VALUES ({int(internal_chain_id)}, {int(from_height)}, {int(earliest)}, {arr_lit}, {_sql_lit(reason)});
            COMMIT;
            """
        )
        return ids, earliest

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
        s = self._schema
        rows = self._exec_tx(
            f"""
            SELECT lower(positions), upper(positions) - 1
            FROM {s}.ingestion_batches
            WHERE chain_id = {int(internal_chain_id)} AND stream_kind = {_sql_lit(stream_kind)}
              AND asset_scope = {int(asset_id)} AND decoder_version = {_sql_lit(new_decoder_version)}
              AND status = 'published';
            """
        )
        merged = merge_ranges((int(r[0]), int(r[1])) for r in rows)
        if not any(st <= req_start and en >= req_end for st, en in merged):
            raise ReconciliationError(
                f"Generation {new_decoder_version} lacks contiguous coverage for {req_start}..{req_end}: {merged}"
            )
        self._exec_tx(
            f"""
            BEGIN;
            INSERT INTO {s}.active_generations (chain_id, stream_kind, asset_scope, active_decoder_version)
            VALUES ({int(internal_chain_id)}, {_sql_lit(stream_kind)}, {int(asset_id)}, {_sql_lit(new_decoder_version)})
            ON CONFLICT (chain_id, stream_kind, asset_scope)
            DO UPDATE SET previous_decoder_version = {s}.active_generations.active_decoder_version,
                          active_decoder_version = EXCLUDED.active_decoder_version,
                          switched_at = now();
            COMMIT;
            """
        )

    def get_active_generation(
        self, internal_chain_id: int, stream_kind: str, asset_id: int
    ) -> str:
        s = self._schema
        rows = self._exec_tx(
            f"""
            SELECT active_decoder_version FROM {s}.active_generations
            WHERE chain_id = {int(internal_chain_id)} AND stream_kind = {_sql_lit(stream_kind)}
              AND asset_scope = {int(asset_id)};
            """
        )
        return str(rows[0][0]) if rows else "v1"

    def get_unfinished_batches(
        self, internal_chain_id: int, asset_id: int
    ) -> List[BatchRecord]:
        s = self._schema
        rows = self._exec_tx(
            f"""
            SELECT b.batch_id::text, b.chain_id, b.asset_scope, st.stream_role,
                   lower(b.positions), upper(b.positions) - 1, b.status,
                   encode(b.manifest_sha256, 'hex'), COALESCE(m.spool_path, ''),
                   COALESCE(m.transfer_count, 0), COALESCE(m.total_raw_amount, '0'),
                   b.stream_kind, b.decoder_version, COALESCE(b.supersedes_batch_id::text, '')
            FROM {s}.ingestion_batches b
            JOIN {s}.streams st ON st.stream_id = b.stream_id
            LEFT JOIN {s}.integrity_manifests m ON m.batch_id = b.batch_id
            WHERE b.chain_id = {int(internal_chain_id)} AND b.asset_scope = {int(asset_id)}
              AND b.status IN ('prepared', 'spooled', 'writing', 'inserted', 'verified')
            ORDER BY lower(b.positions) ASC;
            """
        )
        status_map = {"prepared": BatchStatus.RESERVED}
        return [
            BatchRecord(
                batch_id=str(r[0]),
                internal_chain_id=int(r[1]),
                asset_id=int(r[2]),
                stream_type=StreamType(str(r[3])),
                range_start=int(r[4]),
                range_end=int(r[5]),
                status=(
                    status_map[str(r[6])] if str(r[6]) in status_map else BatchStatus(str(r[6]))
                ),
                manifest_sha256=str(r[7]),
                spool_path=str(r[8]) or None,
                transfer_count=int(r[9]),
                total_raw_amount=str(r[10]),
                stream_kind=str(r[11]),
                decoder_version=str(r[12]),
                supersedes_batch_id=str(r[13]) or None,
            )
            for r in rows
        ]

    def get_published_batch_ids(
        self, internal_chain_id: int, asset_id: int, stream_kind: str = "transfers"
    ) -> List[str]:
        s = self._schema
        rows = self._exec_tx(
            f"""
            SELECT batch_id::text FROM {s}.published_batches
            WHERE chain_id = {int(internal_chain_id)} AND stream_kind = {_sql_lit(stream_kind)}
              AND asset_scope = {int(asset_id)}
            ORDER BY lower(positions) ASC;
            """
        )
        return [str(r[0]) for r in rows]

    def seal_contiguous_ranges(
        self,
        internal_chain_id: int,
        asset_id: int,
        stream_kind: str = "transfers",
        *,
        min_blocks: int = 5000,
        live_safety_margin: int = 500,
    ) -> List[Tuple[int, int]]:
        """Seal contiguous published intervals (excluding non-published conflicts & live tip) into sealed_ranges."""
        s = self._schema
        dec_ver = self.get_active_generation(internal_chain_id, stream_kind, asset_id)
        pub_rows = self._exec_tx(
            f"""
            SELECT lower(positions), upper(positions) - 1
            FROM {s}.published_batches
            WHERE chain_id = {int(internal_chain_id)} AND stream_kind = {_sql_lit(stream_kind)}
              AND asset_scope = {int(asset_id)} AND decoder_version = {_sql_lit(dec_ver)};
            """
        )
        merged = merge_ranges((int(r[0]), int(r[1])) for r in pub_rows)
        if not merged:
            return []

        max_pub = merged[-1][1]
        seal_cap = max_pub - max(0, int(live_safety_margin))

        # Any quarantined/revoked/in-flight batch range must remain outside sealed_ranges so
        # ClickHouse visibility stays 100% immune to unmerged quarantined rows.
        dirty_rows = self._exec_tx(
            f"""
            SELECT lower(positions), upper(positions) - 1
            FROM {s}.ingestion_batches
            WHERE chain_id = {int(internal_chain_id)} AND stream_kind = {_sql_lit(stream_kind)}
              AND asset_scope = {int(asset_id)} AND decoder_version = {_sql_lit(dec_ver)}
              AND status IN ('quarantined', 'revoked', 'prepared', 'spooled', 'writing', 'inserted', 'verified');
            """
        )
        dirty_intervals = merge_ranges((int(r[0]), int(r[1])) for r in dirty_rows)

        def _subtract_dirty(start: int, end: int) -> List[Tuple[int, int]]:
            pieces = [(start, end)]
            for ds, de in dirty_intervals:
                next_pieces: List[Tuple[int, int]] = []
                for ps, pe in pieces:
                    if de < ps or ds > pe:
                        next_pieces.append((ps, pe))
                    else:
                        if ps < ds:
                            next_pieces.append((ps, ds - 1))
                        if de < pe:
                            next_pieces.append((de + 1, pe))
                pieces = next_pieces
            return pieces

        candidate_sealed: List[Tuple[int, int]] = []
        for r_start, r_end in merged:
            capped_end = min(r_end, seal_cap)
            if capped_end - r_start + 1 < min_blocks:
                continue
            for cs, ce in _subtract_dirty(r_start, capped_end):
                if ce - cs + 1 >= min_blocks:
                    candidate_sealed.append((cs, ce))

        values_sql = ""
        if candidate_sealed:
            vals = ", ".join(
                f"({int(internal_chain_id)}, {_sql_lit(stream_kind)}, {int(asset_id)}, {_sql_lit(dec_ver)}, {cs}, {ce})"
                for cs, ce in candidate_sealed
            )
            values_sql = (
                f"INSERT INTO {s}.sealed_ranges "
                f"(chain_id, stream_kind, asset_scope, decoder_version, start_position, end_position) "
                f"VALUES {vals};"
            )

        self._exec_tx(
            f"""
            BEGIN;
            DELETE FROM {s}.sealed_ranges
            WHERE chain_id = {int(internal_chain_id)} AND stream_kind = {_sql_lit(stream_kind)}
              AND asset_scope = {int(asset_id)} AND decoder_version = {_sql_lit(dec_ver)};
            {values_sql}
            COMMIT;
            """
        )
        return candidate_sealed

    def get_published_coverage_filter(
        self, internal_chain_id: int, asset_id: int, stream_kind: str = "transfers"
    ) -> PublishedCoverageFilter:
        """Return sealed contiguous ranges + only those published batch_ids not covered by sealed_ranges."""
        s = self._schema
        dec_ver = self.get_active_generation(internal_chain_id, stream_kind, asset_id)
        try:
            sr_rows = self._exec_tx(
                f"""
                SELECT start_position, end_position
                FROM {s}.sealed_ranges
                WHERE chain_id = {int(internal_chain_id)} AND stream_kind = {_sql_lit(stream_kind)}
                  AND asset_scope = {int(asset_id)} AND decoder_version = {_sql_lit(dec_ver)}
                ORDER BY start_position ASC;
                """
            )
            sealed = tuple((int(r[0]), int(r[1])) for r in sr_rows)
            unsealed_rows = self._exec_tx(
                f"""
                SELECT b.batch_id::text
                FROM {s}.published_batches b
                WHERE b.chain_id = {int(internal_chain_id)} AND b.stream_kind = {_sql_lit(stream_kind)}
                  AND b.asset_scope = {int(asset_id)} AND b.decoder_version = {_sql_lit(dec_ver)}
                  AND NOT EXISTS (
                      SELECT 1 FROM {s}.sealed_ranges sr
                      WHERE sr.chain_id = b.chain_id
                        AND sr.stream_kind = b.stream_kind
                        AND sr.asset_scope = b.asset_scope
                        AND sr.decoder_version = b.decoder_version
                        AND lower(b.positions) >= sr.start_position
                        AND upper(b.positions) - 1 <= sr.end_position
                  )
                ORDER BY lower(b.positions) ASC;
                """
            )
            return PublishedCoverageFilter(
                sealed_ranges=sealed,
                unsealed_batch_ids=tuple(str(r[0]) for r in unsealed_rows),
            )
        except Exception as exc:
            if "sealed_ranges" in str(exc) and "does not exist" in str(exc):
                return super().get_published_coverage_filter(
                    internal_chain_id, asset_id, stream_kind
                )
            raise

    def get_published_ranges(
        self,
        internal_chain_id: int,
        asset_id: int,
        stream_kind: str = "transfers",
        decoder_version: Optional[str] = None,
    ) -> List[Tuple[int, int]]:
        s = self._schema
        if decoder_version is None:
            dec_ver = self.get_active_generation(internal_chain_id, stream_kind, asset_id)
            try:
                rows = self._exec_tx(
                    f"""
                    SELECT start_position, end_position
                    FROM {s}.sealed_ranges
                    WHERE chain_id = {int(internal_chain_id)} AND stream_kind = {_sql_lit(stream_kind)}
                      AND asset_scope = {int(asset_id)} AND decoder_version = {_sql_lit(dec_ver)}
                    UNION ALL
                    SELECT lower(b.positions), upper(b.positions) - 1
                    FROM {s}.published_batches b
                    WHERE b.chain_id = {int(internal_chain_id)} AND b.stream_kind = {_sql_lit(stream_kind)}
                      AND b.asset_scope = {int(asset_id)} AND b.decoder_version = {_sql_lit(dec_ver)}
                      AND NOT EXISTS (
                          SELECT 1 FROM {s}.sealed_ranges sr
                          WHERE sr.chain_id = b.chain_id
                            AND sr.stream_kind = b.stream_kind
                            AND sr.asset_scope = b.asset_scope
                            AND sr.decoder_version = b.decoder_version
                            AND lower(b.positions) >= sr.start_position
                            AND upper(b.positions) - 1 <= sr.end_position
                      );
                    """
                )
                return merge_ranges((int(r[0]), int(r[1])) for r in rows)
            except Exception as exc:
                if "sealed_ranges" not in str(exc) or "does not exist" not in str(exc):
                    raise
            rows = self._exec_tx(
                f"""
                SELECT lower(positions), upper(positions) - 1
                FROM {s}.published_batches
                WHERE chain_id = {int(internal_chain_id)} AND stream_kind = {_sql_lit(stream_kind)}
                  AND asset_scope = {int(asset_id)};
                """
            )
        else:
            rows = self._exec_tx(
                f"""
                SELECT lower(positions), upper(positions) - 1
                FROM {s}.ingestion_batches
                WHERE chain_id = {int(internal_chain_id)} AND stream_kind = {_sql_lit(stream_kind)}
                  AND asset_scope = {int(asset_id)} AND decoder_version = {_sql_lit(decoder_version)}
                  AND status = 'published';
                """
            )
        return merge_ranges((int(r[0]), int(r[1])) for r in rows)

    def get_checkpoint(
        self,
        internal_chain_id: int,
        asset_id: int,
        stream_type: StreamType,
        stream_name: Optional[str] = None,
    ) -> Optional[int]:
        s = self._schema
        agg = "MIN" if (stream_name is None and stream_type == StreamType.BACKFILL) else "MAX"
        extra_filter = ""
        if stream_name is not None:
            sname = stream_name.strip()
            if sname:
                extra_filter = (
                    f" AND split_part(st.stream_key, ':', 5) = {_sql_lit(sname)}"
                    f" AND split_part(st.stream_key, ':', 6) <> ''"
                )
            else:
                extra_filter = " AND split_part(st.stream_key, ':', 6) = ''"
        rows = self._exec_tx(
            f"""
            SELECT {agg}(c.last_published_position)
            FROM {s}.checkpoints c
            JOIN {s}.streams st ON st.stream_id = c.stream_id
            WHERE st.chain_id = {int(internal_chain_id)} AND st.asset_id = {int(asset_id)}
              AND st.stream_role = {_sql_lit(stream_type.value)}{extra_filter};
            """
        )
        if not rows or not rows[0][0]:
            return None
        return int(rows[0][0])

    def get_published_manifest_totals(
        self, internal_chain_id: int, asset_id: int, stream_kind: str = "transfers"
    ) -> Dict[str, Any]:
        """Compute exact global transfer_count & total_volume_raw from PG integrity_manifests."""
        s = self._schema
        rows = self._exec_tx(
            f"""
            SELECT
                COALESCE(SUM(m.transfer_count), 0)::text,
                COALESCE(SUM(m.total_raw_amount::numeric), 0)::text
            FROM {s}.published_batches b
            JOIN {s}.integrity_manifests m ON m.batch_id = b.batch_id
            WHERE b.chain_id = {int(internal_chain_id)}
              AND b.stream_kind = {_sql_lit(stream_kind)}
              AND b.asset_scope = {int(asset_id)};
            """
        )
        if not rows:
            return {"transfer_count": 0, "total_volume_raw": "0"}
        return {
            "transfer_count": int(rows[0][0] or 0),
            "total_volume_raw": str(rows[0][1] or "0"),
        }


class PostgresAttributionStore(AttributionStore):
    """Production PostgreSQL Multi-Source Attribution & Entity/Wallet Store (ADR-013/014)."""

    def __init__(self, control: PostgresPublicationControlStore) -> None:
        self._control = control
        self._schema = control._schema

    def _exec(self, sql: str) -> List[Tuple[Any, ...]]:
        return self._control._exec_tx(sql)

    @staticmethod
    def _jsonb_lit(obj: Any) -> str:
        raw = json.dumps(obj if obj is not None else {}, ensure_ascii=False)
        return f"{_sql_lit(raw)}::jsonb"

    def register_source(
        self,
        *,
        source_key: str,
        source_type: str,
        parser_kind: str,
        location: Optional[str] = None,
        mapping_config: Optional[Dict[str, Any]] = None,
        default_confidence: int = 75,
        source_priority: int = 50,
        sync_interval_minutes: Optional[int] = None,
        enabled: bool = True,
    ) -> None:
        s = self._schema
        self._exec(
            f"""
            INSERT INTO {s}.attribution_sources (
                source_key, source_type, parser_kind, location, mapping_config,
                default_confidence, source_priority, sync_interval_minutes, enabled
            ) VALUES (
                {_sql_lit(source_key)}, {_sql_lit(source_type)}, {_sql_lit(parser_kind)},
                {_sql_lit(location)}, {self._jsonb_lit(mapping_config or {})},
                {int(default_confidence)}, {int(source_priority)},
                {_sql_lit(sync_interval_minutes)}, {_sql_lit(enabled)}
            )
            ON CONFLICT (source_key) DO UPDATE SET
                source_type = EXCLUDED.source_type,
                parser_kind = EXCLUDED.parser_kind,
                location = COALESCE(EXCLUDED.location, {s}.attribution_sources.location),
                mapping_config = EXCLUDED.mapping_config,
                default_confidence = EXCLUDED.default_confidence,
                source_priority = EXCLUDED.source_priority,
                sync_interval_minutes = EXCLUDED.sync_interval_minutes,
                enabled = EXCLUDED.enabled;
            """
        )

    def _upsert_entity_sql(
        self,
        *,
        slug: str,
        display_name: str,
        category: str,
        risk_tier: str,
        base_risk_score: int,
        is_hub: bool,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> str:
        s = self._schema
        meta_json = self._jsonb_lit(metadata or {})
        return f"""
        INSERT INTO {s}.entities (
            slug, display_name, category, risk_tier, base_risk_score, is_hub, metadata
        ) VALUES (
            {_sql_lit(slug)}, {_sql_lit(display_name)}, {_sql_lit(category)},
            {_sql_lit(risk_tier)}, {int(base_risk_score)}, {_sql_lit(is_hub)}, {meta_json}
        )
        ON CONFLICT (slug) DO UPDATE SET
            display_name = EXCLUDED.display_name,
            category = EXCLUDED.category,
            risk_tier = EXCLUDED.risk_tier,
            base_risk_score = GREATEST({s}.entities.base_risk_score, EXCLUDED.base_risk_score),
            is_hub = ({s}.entities.is_hub OR EXCLUDED.is_hub),
            metadata = CASE WHEN EXCLUDED.metadata <> '{{}}'::jsonb THEN {s}.entities.metadata || EXCLUDED.metadata ELSE {s}.entities.metadata END,
            updated_at = now();
        """

    def _recompute_resolved_sql(self, chain_id: int, addresses: Sequence[str]) -> str:
        if not addresses:
            return ""
        s = self._schema
        addr_arr = "ARRAY[" + ",".join(_sql_lit(a) for a in sorted(set(addresses))) + "]"
        return f"""
        INSERT INTO {s}.entities (slug, display_name, category, risk_tier, base_risk_score, is_hub)
        SELECT DISTINCT ON (la.entity_slug)
            la.entity_slug, la.display_name, la.category, la.risk_tier, la.base_risk_score, la.is_hub
        FROM {s}.label_assertions la
        WHERE la.chain_id = {int(chain_id)}
          AND la.address_canonical = ANY({addr_arr})
          AND la.is_active = true
        ORDER BY la.entity_slug, la.confidence DESC, la.updated_at DESC
        ON CONFLICT (slug) DO UPDATE SET
            base_risk_score = GREATEST({s}.entities.base_risk_score, EXCLUDED.base_risk_score),
            is_hub = ({s}.entities.is_hub OR EXCLUDED.is_hub),
            updated_at = now();

        WITH winners AS (
            SELECT DISTINCT ON (la.address_canonical)
                la.chain_id,
                la.address_canonical,
                la.source_key,
                la.entity_slug,
                la.display_name,
                la.category,
                la.role,
                la.is_hub,
                la.risk_tier,
                la.base_risk_score,
                la.confidence,
                NULLIF(la.raw_tags->>'label', '') AS label
            FROM {s}.label_assertions la
            JOIN {s}.attribution_sources src ON src.source_key = la.source_key
            WHERE la.chain_id = {int(chain_id)}
              AND la.address_canonical = ANY({addr_arr})
              AND la.is_active = true
            ORDER BY la.address_canonical, la.confidence DESC, src.source_priority DESC, la.updated_at DESC
        ),
        del_orphan AS (
            DELETE FROM {s}.entity_addresses ea
            WHERE ea.chain_id = {int(chain_id)}
              AND ea.address_canonical = ANY({addr_arr})
              AND NOT EXISTS (
                  SELECT 1 FROM winners w WHERE w.address_canonical = ea.address_canonical
              )
        )
        INSERT INTO {s}.entity_addresses (
            chain_id, address_canonical, entity_id, role, label,
            winning_source_key, confidence, is_hub, updated_at
        )
        SELECT
            w.chain_id,
            w.address_canonical,
            e.entity_id,
            w.role,
            w.label,
            w.source_key,
            w.confidence,
            w.is_hub,
            now()
        FROM winners w
        JOIN {s}.entities e ON e.slug = w.entity_slug
        ON CONFLICT (chain_id, address_canonical) DO UPDATE SET
            entity_id = EXCLUDED.entity_id,
            role = EXCLUDED.role,
            label = EXCLUDED.label,
            winning_source_key = EXCLUDED.winning_source_key,
            confidence = EXCLUDED.confidence,
            is_hub = EXCLUDED.is_hub,
            updated_at = now();
        """

    def ingest_assertions(
        self,
        assertions: Sequence[NormalizedAssertionInput],
        *,
        source_key: str,
        source_type: str = "offline_file",
        parser_kind: str = "canonical_jsonl",
        location: Optional[str] = None,
        default_confidence: int = 75,
        source_priority: int = 50,
        dry_run: bool = False,
        verified_addresses: Optional[Set[str]] = None,
        seed_entities: Optional[Sequence[Dict[str, Any]]] = None,
    ) -> IngestSummary:
        run_id = str(uuid.uuid4())
        filtered: List[NormalizedAssertionInput] = []
        skipped_unverified = 0
        for item in assertions:
            if verified_addresses is not None and item.address_canonical not in verified_addresses:
                skipped_unverified += 1
                continue
            filtered.append(item)

        affected = tuple(sorted({i.address_canonical for i in filtered}))
        if dry_run:
            return IngestSummary(
                import_run_id=run_id,
                source_key=source_key,
                parsed_count=len(assertions),
                accepted_count=len(filtered),
                skipped_unverified_count=skipped_unverified,
                dry_run=True,
                affected_addresses=affected,
            )

        self.register_source(
            source_key=source_key,
            source_type=source_type,
            parser_kind=parser_kind,
            location=location,
            default_confidence=default_confidence,
            source_priority=source_priority,
        )

        s = self._schema
        stmts: List[str] = ["BEGIN;"]
        for ent in seed_entities or []:
            if isinstance(ent, dict) and ent.get("slug"):
                stmts.append(
                    self._upsert_entity_sql(
                        slug=str(ent["slug"]),
                        display_name=str(ent.get("display_name") or ent["slug"]),
                        category=str(ent.get("category") or "unknown"),
                        risk_tier=str(ent.get("risk_tier") or "unknown"),
                        base_risk_score=int(ent.get("base_risk_score", 0)),
                        is_hub=bool(ent.get("is_hub", False)),
                        metadata=ent.get("metadata") if isinstance(ent.get("metadata"), dict) else {},
                    )
                )

        by_chain: Dict[int, List[str]] = {}
        # Chunk assertion inserts into groups of 250 for clean transaction size
        for i in range(0, len(filtered), 250):
            chunk = filtered[i : i + 250]
            vals: List[str] = []
            for item in chunk:
                tags_with_label = dict(item.raw_tags)
                if item.label:
                    tags_with_label["label"] = item.label
                vals.append(
                    f"({int(item.chain_id)}, {_sql_lit(item.address_canonical)}, {_sql_lit(source_key)}, "
                    f"{_sql_lit(run_id)}::uuid, {_sql_lit(item.entity_slug)}, {_sql_lit(item.display_name)}, "
                    f"{_sql_lit(item.category)}, {_sql_lit(item.role)}, {_sql_lit(item.is_hub)}, "
                    f"{_sql_lit(item.risk_tier)}, {int(item.base_risk_score)}, {int(item.confidence)}, "
                    f"{_sql_lit(item.source_ref)}, {self._jsonb_lit(tags_with_label)}, true, now())"
                )
                by_chain.setdefault(item.chain_id, []).append(item.address_canonical)
            stmts.append(
                f"""
                INSERT INTO {s}.label_assertions (
                    chain_id, address_canonical, source_key, import_run_id,
                    entity_slug, display_name, category, role, is_hub,
                    risk_tier, base_risk_score, confidence, source_ref,
                    raw_tags, is_active, updated_at
                ) VALUES {','.join(vals)}
                ON CONFLICT (chain_id, address_canonical, source_key) DO UPDATE SET
                    import_run_id = EXCLUDED.import_run_id,
                    entity_slug = EXCLUDED.entity_slug,
                    display_name = EXCLUDED.display_name,
                    category = EXCLUDED.category,
                    role = EXCLUDED.role,
                    is_hub = EXCLUDED.is_hub,
                    risk_tier = EXCLUDED.risk_tier,
                    base_risk_score = EXCLUDED.base_risk_score,
                    confidence = EXCLUDED.confidence,
                    source_ref = EXCLUDED.source_ref,
                    raw_tags = EXCLUDED.raw_tags,
                    is_active = true,
                    updated_at = now();
                """
            )

        for cid, addrs in by_chain.items():
            stmts.append(self._recompute_resolved_sql(cid, addrs))
        stmts.append("COMMIT;")
        self._exec("\n".join(stmts))

        return IngestSummary(
            import_run_id=run_id,
            source_key=source_key,
            parsed_count=len(assertions),
            accepted_count=len(filtered),
            skipped_unverified_count=skipped_unverified,
            dry_run=False,
            affected_addresses=affected,
        )

    def rollback_import_run(self, import_run_id: str) -> Dict[str, Any]:
        s = self._schema
        rows = self._exec(
            f"SELECT DISTINCT chain_id, address_canonical FROM {s}.label_assertions "
            f"WHERE import_run_id = {_sql_lit(import_run_id)}::uuid;"
        )
        by_chain: Dict[int, List[str]] = {}
        for r in rows:
            by_chain.setdefault(int(r[0]), []).append(str(r[1]))
        stmts = [
            "BEGIN;",
            f"DELETE FROM {s}.label_assertions WHERE import_run_id = {_sql_lit(import_run_id)}::uuid;",
        ]
        for cid, addrs in by_chain.items():
            stmts.append(self._recompute_resolved_sql(cid, addrs))
        stmts.append("COMMIT;")
        self._exec("\n".join(stmts))
        return {
            "import_run_id": import_run_id,
            "reverted_assertions": len(rows),
            "recomputed_addresses": sum(len(v) for v in by_chain.values()),
        }

    def record_blacklist_events(self, events: Sequence[BlacklistEvent]) -> int:
        if not events:
            return 0
        self.register_source(
            source_key="tether_blacklist",
            source_type="onchain_event",
            parser_kind="onchain_blacklist",
            location="tron:TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t",
            default_confidence=100,
            source_priority=100,
        )
        s = self._schema
        run_id = str(uuid.uuid4())
        by_chain: Dict[int, List[str]] = {}
        vals: List[str] = []
        for ev in events:
            is_act = ev.action == "added"
            tags = self._jsonb_lit(
                {"action": ev.action, "block_height": ev.block_height, "label": "USDT Blacklisted"}
            )
            vals.append(
                f"({int(ev.internal_chain_id)}, {_sql_lit(ev.address)}, 'tether_blacklist', "
                f"{_sql_lit(run_id)}::uuid, 'tether-blacklist', 'Tether Frozen Address', "
                f"'tether_blacklist', 'unknown', false, 'critical', 95, 100, "
                f"{_sql_lit(f'tron:tx:{ev.tx_id}#log:{ev.event_index}')}, {tags}, {_sql_lit(is_act)}, now())"
            )
            by_chain.setdefault(ev.internal_chain_id, []).append(ev.address)

        stmts = [
            "BEGIN;",
            f"""
            INSERT INTO {s}.label_assertions (
                chain_id, address_canonical, source_key, import_run_id,
                entity_slug, display_name, category, role, is_hub,
                risk_tier, base_risk_score, confidence, source_ref,
                raw_tags, is_active, updated_at
            ) VALUES {','.join(vals)}
            ON CONFLICT (chain_id, address_canonical, source_key) DO UPDATE SET
                import_run_id = EXCLUDED.import_run_id,
                source_ref = EXCLUDED.source_ref,
                raw_tags = EXCLUDED.raw_tags,
                is_active = EXCLUDED.is_active,
                updated_at = now();
            """,
        ]
        for cid, addrs in by_chain.items():
            stmts.append(self._recompute_resolved_sql(cid, addrs))
        stmts.append("COMMIT;")
        self._exec("\n".join(stmts))
        return len(events)

    def get_address_labels(self, chain_id: int, address: str) -> Dict[str, Any]:
        canon = normalize_address_for_chain(chain_id, address)
        s = self._schema
        res_rows = self._exec(
            f"""
            SELECT ea.address_canonical, ea.role, COALESCE(ea.label, ''), ea.winning_source_key,
                   ea.confidence, ea.is_hub, e.entity_id::text, e.slug, e.display_name,
                   e.category, e.risk_tier, e.base_risk_score, e.metadata::text
            FROM {s}.entity_addresses ea
            JOIN {s}.entities e ON e.entity_id = ea.entity_id
            WHERE ea.chain_id = {int(chain_id)} AND ea.address_canonical = {_sql_lit(canon)};
            """
        )
        as_rows = self._exec(
            f"""
            SELECT source_key, entity_slug, display_name, category, role, is_hub,
                   risk_tier, base_risk_score, confidence, source_ref,
                   COALESCE(raw_tags->>'label', ''), is_active
            FROM {s}.label_assertions
            WHERE chain_id = {int(chain_id)} AND address_canonical = {_sql_lit(canon)}
            ORDER BY is_active DESC, confidence DESC;
            """
        )

        resolved = None
        if res_rows:
            r = res_rows[0]
            resolved = {
                "address_canonical": str(r[0]),
                "role": str(r[1]),
                "label": str(r[2]) or None,
                "winning_source_key": str(r[3]),
                "confidence": int(r[4]),
                "is_hub": str(r[5]).lower() in ("t", "true", "1"),
                "entity": {
                    "entity_id": str(r[6]),
                    "slug": str(r[7]),
                    "display_name": str(r[8]),
                    "category": str(r[9]),
                    "risk_tier": str(r[10]),
                    "base_risk_score": int(r[11]),
                    "metadata": json.loads(str(r[12] or "{}")),
                },
            }

        return {
            "chain_id": chain_id,
            "address": canon,
            "resolved": resolved,
            "assertions": [
                {
                    "source_key": str(a[0]),
                    "entity_slug": str(a[1]),
                    "display_name": str(a[2]),
                    "category": str(a[3]),
                    "role": str(a[4]),
                    "is_hub": str(a[5]).lower() in ("t", "true", "1"),
                    "risk_tier": str(a[6]),
                    "base_risk_score": int(a[7]),
                    "confidence": int(a[8]),
                    "source_ref": str(a[9]),
                    "label": str(a[10]) or None,
                    "is_active": str(a[11]).lower() in ("t", "true", "1"),
                }
                for a in as_rows
            ],
        }

    def get_addresses_labels_bulk(
        self, chain_id: int, addresses: Sequence[str]
    ) -> Dict[str, Dict[str, Any]]:
        uniq = sorted({a.strip() for a in addresses if a and a.strip()})
        if not uniq:
            return {}
        s = self._schema
        arr = "ARRAY[" + ",".join(_sql_lit(a) for a in uniq) + "]"
        rows = self._exec(
            f"""
            SELECT ea.address_canonical, ea.role, COALESCE(ea.label, ''), ea.winning_source_key,
                   ea.confidence, ea.is_hub, e.entity_id::text, e.slug, e.display_name,
                   e.category, e.risk_tier, e.base_risk_score, e.metadata::text
            FROM {s}.entity_addresses ea
            JOIN {s}.entities e ON e.entity_id = ea.entity_id
            WHERE ea.chain_id = {int(chain_id)} AND ea.address_canonical = ANY({arr});
            """
        )
        out: Dict[str, Dict[str, Any]] = {}
        for r in rows:
            canon = str(r[0])
            out[canon] = {
                "address_canonical": canon,
                "role": str(r[1]),
                "label": str(r[2]) or None,
                "winning_source_key": str(r[3]),
                "confidence": int(r[4]),
                "is_hub": str(r[5]).lower() in ("t", "true", "1"),
                "entity": {
                    "entity_id": str(r[6]),
                    "slug": str(r[7]),
                    "display_name": str(r[8]),
                    "category": str(r[9]),
                    "risk_tier": str(r[10]),
                    "base_risk_score": int(r[11]),
                    "metadata": json.loads(str(r[12] or "{}")),
                },
            }
        return out

    def search_labels(
        self,
        chain_id: int,
        *,
        query: Optional[str] = None,
        category: Optional[str] = None,
        limit: int = 50,
    ) -> List[Dict[str, Any]]:
        s = self._schema
        clauses = [f"ea.chain_id = {int(chain_id)}"]
        if category and category.strip():
            clauses.append(f"e.category = {_sql_lit(category.strip().lower())}")
        if query and query.strip():
            like = _sql_lit(f"%{query.strip()}%")
            clauses.append(
                f"(ea.address_canonical ILIKE {like} OR e.slug ILIKE {like} "
                f"OR e.display_name ILIKE {like} OR COALESCE(ea.label, '') ILIKE {like})"
            )
        rows = self._exec(
            f"""
            SELECT ea.address_canonical, ea.role, COALESCE(ea.label, ''), ea.winning_source_key,
                   ea.confidence, ea.is_hub, e.slug, e.display_name, e.category,
                   e.risk_tier, e.base_risk_score
            FROM {s}.entity_addresses ea
            JOIN {s}.entities e ON e.entity_id = ea.entity_id
            WHERE {' AND '.join(clauses)}
            ORDER BY ea.confidence DESC, ea.address_canonical ASC
            LIMIT {int(limit)};
            """
        )
        return [
            {
                "address_canonical": str(r[0]),
                "role": str(r[1]),
                "label": str(r[2]) or None,
                "winning_source_key": str(r[3]),
                "confidence": int(r[4]),
                "is_hub": str(r[5]).lower() in ("t", "true", "1"),
                "entity_slug": str(r[6]),
                "display_name": str(r[7]),
                "category": str(r[8]),
                "risk_tier": str(r[9]),
                "base_risk_score": int(r[10]),
            }
            for r in rows
        ]

    def get_attribution_stats(self, chain_id: int) -> Dict[str, int]:
        s = self._schema
        rows = self._exec(
            f"""
            SELECT
                (SELECT count(*) FROM {s}.entities),
                (SELECT count(*) FROM {s}.entity_addresses WHERE chain_id = {int(chain_id)}),
                (SELECT count(*) FROM {s}.label_assertions WHERE chain_id = {int(chain_id)} AND is_active = true);
            """
        )
        if not rows:
            return {"entities_count": 0, "labeled_addresses_count": 0, "active_assertions_count": 0}
        return {
            "entities_count": int(rows[0][0]),
            "labeled_addresses_count": int(rows[0][1]),
            "active_assertions_count": int(rows[0][2]),
        }

    def list_online_sources(self) -> List[Dict[str, Any]]:
        s = self._schema
        rows = self._exec(
            f"""
            SELECT source_key, parser_kind, COALESCE(location, ''), mapping_config::text,
                   default_confidence, source_priority, COALESCE(last_etag, ''), COALESCE(last_digest_sha256, '')
            FROM {s}.attribution_sources
            WHERE enabled = true AND source_type = 'online_feed';
            """
        )
        return [
            {
                "source_key": str(r[0]),
                "parser_kind": str(r[1]),
                "location": str(r[2]) or None,
                "mapping_config": json.loads(str(r[3] or "{}")),
                "default_confidence": int(r[4]),
                "source_priority": int(r[5]),
                "last_etag": str(r[6]) or None,
                "last_digest_sha256": str(r[7]) or None,
            }
            for r in rows
        ]

    def update_source_sync_meta(
        self, source_key: str, *, etag: Optional[str], digest_sha256: str
    ) -> None:
        s = self._schema
        self._exec(
            f"""
            UPDATE {s}.attribution_sources
            SET last_etag = {_sql_lit(etag)},
                last_digest_sha256 = {_sql_lit(digest_sha256)},
                last_synced_at = now()
            WHERE source_key = {_sql_lit(source_key)};
            """
        )

    def deactivate_missing_for_source(
        self, source_key: str, chain_id: int, active_addresses: Set[str]
    ) -> int:
        s = self._schema
        rows = self._exec(
            f"""
            SELECT address_canonical FROM {s}.label_assertions
            WHERE source_key = {_sql_lit(source_key)} AND chain_id = {int(chain_id)} AND is_active = true;
            """
        )
        stale = [str(r[0]) for r in rows if str(r[0]) not in active_addresses]
        if not stale:
            return 0
        arr = "ARRAY[" + ",".join(_sql_lit(a) for a in stale) + "]"
        self._exec(
            f"""
            BEGIN;
            UPDATE {s}.label_assertions
            SET is_active = false, updated_at = now()
            WHERE source_key = {_sql_lit(source_key)} AND chain_id = {int(chain_id)}
              AND address_canonical = ANY({arr});
            {self._recompute_resolved_sql(chain_id, stale)}
            COMMIT;
            """
        )
        return len(stale)
