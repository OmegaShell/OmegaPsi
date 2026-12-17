"""Operational CLI & service runner for Omega Psi v0.4 (TRON/USDT MVP)."""

from __future__ import annotations

import argparse
import json
import os
import shlex
import signal
import sys
import threading
import time
from dataclasses import asdict
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

from .adapter import TronNativeAdapter
from .http_api import create_server
from .indexer import IndexerCoordinator
from .labels import (
    _parse_simple_yaml,
    discover_hub_sweepers,
    filter_onchain_verified_addresses,
    parse_attribution_payload,
    sync_enabled_feeds,
)
from .models import AssetSpec, StreamType, TRON_MAINNET_CHAIN, TRON_USDT_ASSET
from .pg_ch_stores import (
    ClickHouseHttpAnalyticsSink,
    PostgresAttributionStore,
    PostgresPublicationControlStore,
    has_pg_driver,
)
from .publication import PublicationPipeline
from .query_service import ClickHouseReadBackend, OmegaPsiQueryService


def _default_schema_dir() -> Path:
    return Path(__file__).resolve().parent.parent / "schema" / "v0.4"


def _sql_statements_without_comments(ddl: str) -> List[str]:
    clean = "\n".join(
        line for line in ddl.splitlines() if not line.lstrip().startswith("--")
    )
    return [stmt.strip() for stmt in clean.split(";") if stmt.strip()]


def build_control_store(args: argparse.Namespace) -> PostgresPublicationControlStore:
    pg_container = getattr(args, "pg_container", None) or os.environ.get("OMEGA_PSI_PG_CONTAINER")
    pg_psql = getattr(args, "pg_psql_cmd", None) or os.environ.get("OMEGA_PSI_PG_PSQL_CMD")
    pg_dsn = getattr(args, "pg_dsn", None) or os.environ.get("OMEGA_PSI_PG_DSN")
    pg_backend = os.environ.get("OMEGA_PSI_PG_BACKEND", "auto").strip().lower()

    if pg_backend != "psql" and pg_dsn and (pg_backend == "psycopg" or has_pg_driver()):
        return PostgresPublicationControlStore(dsn=pg_dsn)
    if pg_psql:
        return PostgresPublicationControlStore(psql_cmd=shlex.split(pg_psql))
    if pg_container:
        pg_user = getattr(args, "pg_user", None) or os.environ.get("OMEGA_PSI_PG_USER", "omega")
        pg_db = getattr(args, "pg_db", None) or os.environ.get("OMEGA_PSI_PG_DB", "omega_psi_v4")
        return PostgresPublicationControlStore(
            psql_cmd=["docker", "exec", "-i", pg_container, "psql", "-U", pg_user, "-d", pg_db, "-v", "ON_ERROR_STOP=1", "-AtF", "|"]
        )
    if pg_dsn:
        return PostgresPublicationControlStore(dsn=pg_dsn)
    raise SystemExit("Configure PostgreSQL via --pg-dsn / OMEGA_PSI_PG_DSN, --pg-psql-cmd, or --pg-container.")


def build_analytics_sink(args: argparse.Namespace) -> ClickHouseHttpAnalyticsSink:
    ch_url = getattr(args, "ch_url", None) or os.environ.get("OMEGA_PSI_CH_URL")
    if not ch_url:
        raise SystemExit("Configure ClickHouse via --ch-url or OMEGA_PSI_CH_URL.")
    ch_db = getattr(args, "ch_db", None) or os.environ.get("OMEGA_PSI_CH_DB", "omega_psi_v4")
    ch_user = getattr(args, "ch_user", None) or os.environ.get("OMEGA_PSI_CH_USER", "default")
    ch_password = getattr(args, "ch_password", None)
    if ch_password is None:
        ch_password = os.environ.get("OMEGA_PSI_CH_PASSWORD", "")
    return ClickHouseHttpAnalyticsSink(
        ch_url,
        database=ch_db,
        user=ch_user,
        password=ch_password,
    )


def build_asset_spec(first_relevant_block: Optional[int]) -> AssetSpec:
    if first_relevant_block is None:
        raw_env = os.environ.get("OMEGA_PSI_FIRST_RELEVANT_BLOCK", "").strip()
        if raw_env:
            first_relevant_block = int(raw_env)
    return AssetSpec(
        asset_id=TRON_USDT_ASSET.asset_id,
        internal_chain_id=TRON_USDT_ASSET.internal_chain_id,
        asset_family=TRON_USDT_ASSET.asset_family,
        symbol=TRON_USDT_ASSET.symbol,
        standard=TRON_USDT_ASSET.standard,
        contract_canonical=TRON_USDT_ASSET.contract_canonical,
        contract_hex=TRON_USDT_ASSET.contract_hex,
        decimals=TRON_USDT_ASSET.decimals,
        representation_type=TRON_USDT_ASSET.representation_type,
        first_relevant_block=first_relevant_block,
        source_reference=TRON_USDT_ASSET.source_reference,
        enabled=True,
    )


def build_tron_adapter(args: argparse.Namespace) -> TronNativeAdapter:
    fullnode = getattr(args, "fullnode_url", None) or os.environ.get(
        "OMEGA_PSI_FULLNODE_URL", "http://127.0.0.1:8090"
    )
    solidity = getattr(args, "solidity_url", None) or os.environ.get(
        "OMEGA_PSI_SOLIDITY_URL", "http://127.0.0.1:8091"
    )
    workers_val = getattr(args, "fetch_workers", None)
    if workers_val is None and "OMEGA_PSI_FETCH_WORKERS" in os.environ:
        workers_val = int(os.environ["OMEGA_PSI_FETCH_WORKERS"])
    retries_val = getattr(args, "max_retries", None)
    if retries_val is None:
        retries_val = int(os.environ.get("OMEGA_PSI_MAX_RETRIES", "3"))
    source_label = getattr(args, "source_label", None) or os.environ.get("OMEGA_PSI_SOURCE_LABEL")
    return TronNativeAdapter(
        fullnode_url=fullnode,
        solidity_url=solidity,
        fetch_workers=workers_val,
        max_retries=retries_val,
        source_label=source_label,
    )


def init_v04_schemas(
    control: PostgresPublicationControlStore,
    sink: ClickHouseHttpAnalyticsSink,
    *,
    schema_dir: Path,
    first_relevant_block: Optional[int] = None,
) -> Dict[str, Any]:
    pg_ddl = (schema_dir / "02-postgresql.sql").read_text(encoding="utf-8")
    ch_ddl = (schema_dir / "01-clickhouse.sql").read_text(encoding="utf-8")

    control.execute_ddl(pg_ddl)
    inc_path = schema_dir / "04-entities-and-sealing.sql"
    if inc_path.exists():
        control.execute_ddl(inc_path.read_text(encoding="utf-8"))
    first_block_sql = "NULL" if first_relevant_block is None else str(int(first_relevant_block))
    control.execute_ddl(
        f"""
        INSERT INTO omega_psi_v4.chains (
            chain_id, chain_key, family, network, protocol_chain_ref,
            genesis_id, position_kind, finality_policy, enabled
        ) VALUES (
            {TRON_MAINNET_CHAIN.internal_chain_id}, 'tron:mainnet', 'tron', 'mainnet',
            '{TRON_MAINNET_CHAIN.protocol_chain_id}',
            decode('{TRON_MAINNET_CHAIN.genesis_hash}', 'hex'),
            'height', '{{"mode":"solidified"}}'::jsonb, true
        ) ON CONFLICT (chain_id) DO NOTHING;

        INSERT INTO omega_psi_v4.assets (
            chain_id, asset_id, symbol, asset_family, representation,
            source_ref, asset_kind, asset_reference, asset_identifier,
            decimals, first_position, enabled
        ) VALUES (
            {TRON_USDT_ASSET.internal_chain_id}, {TRON_USDT_ASSET.asset_id},
            '{TRON_USDT_ASSET.symbol}', '{TRON_USDT_ASSET.asset_family}',
            '{TRON_USDT_ASSET.representation_type}', '{TRON_USDT_ASSET.source_reference}',
            'trc20', '{TRON_USDT_ASSET.contract_canonical}',
            decode('{TRON_USDT_ASSET.contract_hex}', 'hex'),
            {TRON_USDT_ASSET.decimals}, {first_block_sql}, true
        ) ON CONFLICT (chain_id, asset_id) DO UPDATE SET
            first_position = COALESCE(EXCLUDED.first_position, omega_psi_v4.assets.first_position);
        """
    )

    ch_stmts = _sql_statements_without_comments(ch_ddl)
    for stmt in ch_stmts:
        sink._query(stmt, database="default")

    return {
        "postgresql_schema": "omega_psi_v4",
        "clickhouse_database": sink._database,
        "clickhouse_statements": len(ch_stmts),
        "first_relevant_block": first_relevant_block,
    }


def _cmd_init_db(args: argparse.Namespace) -> int:
    control = build_control_store(args)
    sink = build_analytics_sink(args)
    try:
        res = init_v04_schemas(
            control,
            sink,
            schema_dir=Path(args.schema_dir),
            first_relevant_block=args.first_relevant_block,
        )
        print(json.dumps(res, indent=2))
        return 0
    finally:
        control.close()


def _cmd_verify_node(args: argparse.Namespace) -> int:
    adapter = build_tron_adapter(args)
    identity = adapter.verify_node_identity()
    head, solid = adapter.get_head_and_solidified()
    print(
        json.dumps(
            {
                "chain_key": identity.chain_key,
                "protocol_chain_id": identity.protocol_chain_id,
                "genesis_hash": identity.genesis_hash,
                "node_version": identity.node_version,
                "head_height": head,
                "solidified_height": solid,
            },
            indent=2,
        )
    )
    return 0


def _env_int_opt(name: str) -> Optional[int]:
    raw = os.environ.get(name, "").strip()
    return int(raw) if raw else None


def _cmd_run_indexer(args: argparse.Namespace) -> int:
    if args.anchor_block is None:
        raise SystemExit("Provide --anchor-block or set OMEGA_PSI_ANCHOR_BLOCK.")
    control = build_control_store(args)
    sink = build_analytics_sink(args)
    adapter = build_tron_adapter(args)
    asset = build_asset_spec(args.first_relevant_block)

    stop_event = threading.Event()

    def _handle_stop(_signum: int, _frame: Any) -> None:
        stop_event.set()

    signal.signal(signal.SIGINT, _handle_stop)
    signal.signal(signal.SIGTERM, _handle_stop)

    try:
        adapter.verify_node_identity()
        attr_store = PostgresAttributionStore(control)
        pipeline = PublicationPipeline(
            adapter=adapter,
            asset=asset,
            control=control,
            sink=sink,
            spool_dir=Path(args.spool_dir),
            decoder_version=args.decoder_version,
            prune_published_spool=args.prune_published_spool,
            attribution_store=attr_store,
        )
        coord = IndexerCoordinator(
            adapter=adapter,
            asset=asset,
            control=control,
            pipeline=pipeline,
            anchor_block=args.anchor_block,
            batch_size=args.batch_size,
            live_min_batch_blocks=args.live_min_blocks,
            backfill_every_n_steps=args.backfill_every,
            modern_backfill_start=args.modern_backfill_start,
            modern_batch_size=args.modern_batch_size,
            modern_first=args.modern_first,
            modern_shards=args.modern_shards,
            backfill_workers=args.backfill_workers,
            status_file=Path(args.status_file) if args.status_file else None,
        )

        if not args.once and args.async_pipeline:
            coord.run_async(
                poll_interval=args.poll_interval,
                backlog_sleep=args.backlog_sleep,
                backfill_sleep=args.backfill_sleep,
                run_backfill=not args.live_only,
                stop_event=stop_event,
                on_metrics=lambda m: print(json.dumps(asdict(m)), flush=True),
            )
            return 0

        while True:
            live_before = coord._live_batches
            backfill_before = coord._backfill_batches
            try:
                metrics = coord.step(run_backfill=not args.live_only)
                print(json.dumps(asdict(metrics)), flush=True)
            except Exception as exc:
                if args.once or stop_event.is_set():
                    raise
                print(
                    json.dumps({"error": str(exc), "retrying_in_s": max(args.poll_interval, 5.0)}),
                    file=sys.stderr,
                    flush=True,
                )
                stop_event.wait(max(args.poll_interval, 5.0))
                continue
            if args.once or stop_event.is_set():
                break
            made_progress = (
                metrics.live_batches_published > live_before
                or metrics.backfill_batches_published > backfill_before
            )
            delay = args.backlog_sleep if made_progress else args.poll_interval
            if delay > 0:
                stop_event.wait(delay)
        return 0
    finally:
        adapter.close()
        control.close()


def _cmd_serve_api(args: argparse.Namespace) -> int:
    control = build_control_store(args)
    sink = build_analytics_sink(args)
    adapter = None if args.no_node else build_tron_adapter(args)
    asset = build_asset_spec(args.first_relevant_block)
    attr_store = PostgresAttributionStore(control)
    qs = OmegaPsiQueryService(
        control=control,
        analytics_backend=ClickHouseReadBackend(sink),
        asset=asset,
        adapter=adapter,
        attribution_store=attr_store,
    )
    server = create_server(qs, host=args.host, port=args.port)

    def _shutdown(_signum: int, _frame: Any) -> None:
        server.shutdown()

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    print(
        json.dumps(
            {
                "service": "omega-psi-api",
                "version": "0.4",
                "listen": f"http://{args.host}:{args.port}",
                "chain_id": asset.internal_chain_id,
                "asset_id": asset.asset_id,
            }
        ),
        flush=True,
    )
    try:
        server.serve_forever()
    finally:
        server.server_close()
        control.close()
    return 0


def _cmd_status(args: argparse.Namespace) -> int:
    control = build_control_store(args)
    try:
        asset = build_asset_spec(args.first_relevant_block)
        adapter = None if args.no_node else build_tron_adapter(args)
        sink = build_analytics_sink(args)
        qs = OmegaPsiQueryService(
            control=control,
            analytics_backend=ClickHouseReadBackend(sink),
            asset=asset,
            adapter=adapter,
        )
        cov = qs.get_coverage_status()
        active_gen = control.get_active_generation(
            asset.internal_chain_id, "transfers", asset.asset_id
        )
        print(
            json.dumps(
                {
                    **asdict(cov),
                    "published_ranges": [list(r) for r in cov.published_ranges],
                    "coverage_notes": list(cov.coverage_notes),
                    "active_decoder_version": active_gen,
                },
                indent=2,
            )
        )
        return 0
    finally:
        control.close()


def _cmd_switch_generation(args: argparse.Namespace) -> int:
    control = build_control_store(args)
    try:
        control.switch_active_generation(
            internal_chain_id=args.chain_id,
            stream_kind=args.stream_kind,
            asset_id=args.asset_id,
            new_decoder_version=args.decoder_version,
            required_range=(args.range_start, args.range_end),
        )
        print(
            json.dumps(
                {
                    "switched": True,
                    "chain_id": args.chain_id,
                    "stream_kind": args.stream_kind,
                    "asset_id": args.asset_id,
                    "active_decoder_version": args.decoder_version,
                    "required_range": [args.range_start, args.range_end],
                },
                indent=2,
            )
        )
        return 0
    finally:
        control.close()


def _cmd_unpublish_reorg(args: argparse.Namespace) -> int:
    control = build_control_store(args)
    try:
        revoked, earliest = control.unpublish_from_height(
            args.chain_id, args.from_height, reason=args.reason
        )
        print(
            json.dumps(
                {
                    "chain_id": args.chain_id,
                    "from_height": args.from_height,
                    "revoked_batch_ids": revoked,
                    "earliest_revoked_position": earliest,
                },
                indent=2,
            )
        )
        return 0
    finally:
        control.close()


def _cmd_seal_ranges(args: argparse.Namespace) -> int:
    control = build_control_store(args)
    try:
        sealed = control.seal_contiguous_ranges(
            args.chain_id,
            args.asset_id,
            args.stream_kind,
            min_blocks=args.min_blocks,
            live_safety_margin=args.live_safety_margin,
        )
        cov_filter = control.get_published_coverage_filter(
            args.chain_id, args.asset_id, args.stream_kind
        )
        print(
            json.dumps(
                {
                    "chain_id": args.chain_id,
                    "asset_id": args.asset_id,
                    "stream_kind": args.stream_kind,
                    "sealed_ranges": [list(r) for r in sealed],
                    "sealed_block_count": sum(e - s + 1 for s, e in sealed),
                    "remaining_unsealed_batch_count": len(cov_filter.unsealed_batch_ids),
                },
                indent=2,
            )
        )
        return 0
    finally:
        control.close()


def _cmd_labels_ingest(args: argparse.Namespace) -> int:
    control = build_control_store(args)
    try:
        attr = PostgresAttributionStore(control)
        src_path = Path(args.source)
        raw_text = src_path.read_text(encoding="utf-8")
        mapping_cfg: Dict[str, Any] = {}
        if args.mapping:
            mapping_cfg = _parse_simple_yaml(Path(args.mapping).read_text(encoding="utf-8"))

        parser_kind = args.parser
        if not parser_kind:
            ext = src_path.suffix.lower()
            if ext == ".csv":
                parser_kind = "csv_mapped"
            elif ext in (".yaml", ".yml"):
                parser_kind = "graphsense_yaml"
            elif ext == ".xml":
                parser_kind = "ofac_xml"
            else:
                parser_kind = "canonical_jsonl"

        source_key = args.source_key or str(mapping_cfg.get("source_key") or src_path.stem)
        default_conf = (
            args.confidence
            if args.confidence is not None
            else int(mapping_cfg.get("default_confidence", 80))
        )
        assertions = parse_attribution_payload(
            raw_text,
            parser_kind=parser_kind,
            default_chain_id=args.chain_id,
            default_source_ref=str(mapping_cfg.get("source_ref") or f"file://{src_path.name}"),
            default_confidence=default_conf,
            mapping_config=mapping_cfg,
        )

        seed_entities = None
        if parser_kind == "canonical_jsonl" and raw_text.lstrip().startswith("{"):
            try:
                doc = json.loads(raw_text)
                if isinstance(doc, dict) and isinstance(doc.get("entities"), list):
                    seed_entities = doc["entities"]
            except json.JSONDecodeError:
                pass

        verified_set = None
        if args.verify_onchain and assertions:
            sink = build_analytics_sink(args)
            verified_set = filter_onchain_verified_addresses(
                sink,
                chain_id=args.chain_id,
                asset_id=args.asset_id,
                candidates=(a.address_canonical for a in assertions),
            )

        summary = attr.ingest_assertions(
            assertions,
            source_key=source_key,
            source_type="offline_file",
            parser_kind=parser_kind,
            location=str(src_path),
            default_confidence=default_conf,
            source_priority=args.priority,
            dry_run=args.dry_run,
            verified_addresses=verified_set,
            seed_entities=seed_entities,
        )
        print(
            json.dumps(
                {
                    "import_run_id": summary.import_run_id,
                    "source_key": summary.source_key,
                    "parser_kind": parser_kind,
                    "parsed_count": summary.parsed_count,
                    "accepted_count": summary.accepted_count,
                    "skipped_unverified_count": summary.skipped_unverified_count,
                    "dry_run": summary.dry_run,
                    "affected_addresses": list(summary.affected_addresses[:50]),
                },
                indent=2,
            )
        )
        return 0
    finally:
        control.close()


def _cmd_labels_sync_feeds(args: argparse.Namespace) -> int:
    control = build_control_store(args)
    try:
        attr = PostgresAttributionStore(control)
        results = sync_enabled_feeds(attr, default_chain_id=args.chain_id)
        print(json.dumps({"synced": results}, indent=2))
        return 0
    finally:
        control.close()


def _cmd_labels_rollback(args: argparse.Namespace) -> int:
    control = build_control_store(args)
    try:
        attr = PostgresAttributionStore(control)
        res = attr.rollback_import_run(args.run_id)
        print(json.dumps(res, indent=2))
        return 0
    finally:
        control.close()


def _cmd_labels_discover(args: argparse.Namespace) -> int:
    control = build_control_store(args)
    sink = build_analytics_sink(args)
    try:
        attr = PostgresAttributionStore(control)
        res = discover_hub_sweepers(
            sink,
            attr,
            chain_id=args.chain_id,
            asset_id=args.asset_id,
            entity_slug=args.entity_slug,
            min_deposits=args.min_deposits,
            limit=args.limit,
            apply=args.apply,
        )
        print(json.dumps(res, indent=2))
        return 0
    finally:
        control.close()


def _cmd_labels_list(args: argparse.Namespace) -> int:
    control = build_control_store(args)
    try:
        attr = PostgresAttributionStore(control)
        items = attr.search_labels(
            args.chain_id, query=args.query, category=args.category, limit=args.limit
        )
        print(json.dumps({"items": items}, indent=2, ensure_ascii=False))
        return 0
    finally:
        control.close()


def _add_db_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--pg-dsn", default=None)
    parser.add_argument("--pg-psql-cmd", default=None)
    parser.add_argument("--pg-container", default=None)
    parser.add_argument("--pg-user", default=None)
    parser.add_argument("--pg-db", default=None)
    parser.add_argument("--ch-url", default=None)
    parser.add_argument("--ch-db", default=None)
    parser.add_argument("--ch-user", default=None)
    parser.add_argument("--ch-password", default=None)


def _add_node_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--fullnode-url", default=None)
    parser.add_argument("--solidity-url", default=None)
    parser.add_argument("--fetch-workers", type=int, default=None)
    parser.add_argument("--max-retries", type=int, default=None)
    parser.add_argument("--source-label", default=None)


def build_parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(prog="omega-psi", description="Omega Psi v0.4 CLI")
    sub = root.add_subparsers(dest="command", required=True)

    p_init = sub.add_parser("init-db", help="Apply PostgreSQL & ClickHouse v0.4 schemas")
    _add_db_args(p_init)
    p_init.add_argument("--schema-dir", default=str(_default_schema_dir()))
    p_init.add_argument("--first-relevant-block", type=int, default=None)
    p_init.set_defaults(func=_cmd_init_db)

    p_verify = sub.add_parser("verify-node", help="Verify local TRON FullNode & Solidity RPC")
    _add_node_args(p_verify)
    p_verify.set_defaults(func=_cmd_verify_node)

    p_idx = sub.add_parser("run-indexer", help="Run coordinated Live + Backfill indexer")
    _add_db_args(p_idx)
    _add_node_args(p_idx)
    _env_anchor = os.environ.get("OMEGA_PSI_ANCHOR_BLOCK", "").strip()
    p_idx.add_argument(
        "--anchor-block",
        type=int,
        default=int(_env_anchor) if _env_anchor else None,
        required=not bool(_env_anchor),
    )
    p_idx.add_argument("--first-relevant-block", type=int, default=None)
    p_idx.add_argument("--batch-size", type=int, default=50)
    p_idx.add_argument("--poll-interval", type=float, default=3.0)
    p_idx.add_argument(
        "--backlog-sleep",
        type=float,
        default=float(os.environ.get("OMEGA_PSI_BACKLOG_SLEEP", "0.25")),
    )
    p_idx.add_argument("--live-min-blocks", type=int, default=int(os.environ.get("OMEGA_PSI_LIVE_MIN_BLOCKS", "1")))
    p_idx.add_argument("--backfill-every", type=int, default=int(os.environ.get("OMEGA_PSI_BACKFILL_EVERY", "1")))
    p_idx.add_argument(
        "--async-pipeline",
        action=argparse.BooleanOptionalAction,
        default=os.environ.get("OMEGA_PSI_ASYNC_PIPELINE", "").strip().lower() in ("1", "true", "yes"),
    )
    p_idx.add_argument(
        "--backfill-sleep",
        type=float,
        default=float(os.environ.get("OMEGA_PSI_BACKFILL_SLEEP", "2.0")),
    )
    p_idx.add_argument(
        "--modern-backfill-start",
        type=int,
        default=_env_int_opt("OMEGA_PSI_MODERN_BACKFILL_START"),
    )
    p_idx.add_argument(
        "--modern-batch-size",
        type=int,
        default=_env_int_opt("OMEGA_PSI_MODERN_BATCH_SIZE"),
    )
    p_idx.add_argument(
        "--modern-first",
        action=argparse.BooleanOptionalAction,
        default=os.environ.get("OMEGA_PSI_MODERN_FIRST", "true").strip().lower() not in ("0", "false", "no"),
    )
    p_idx.add_argument(
        "--modern-shards",
        type=int,
        default=int(os.environ.get("OMEGA_PSI_MODERN_SHARDS", "1")),
    )
    p_idx.add_argument(
        "--backfill-workers",
        type=int,
        default=int(os.environ.get("OMEGA_PSI_BACKFILL_WORKERS", "1")),
    )
    p_idx.add_argument(
        "--live-only",
        action="store_true",
        default=os.environ.get("OMEGA_PSI_LIVE_ONLY", "").strip().lower() in ("1", "true", "yes"),
    )
    p_idx.add_argument(
        "--prune-published-spool",
        action="store_true",
        default=os.environ.get("OMEGA_PSI_PRUNE_PUBLISHED_SPOOL", "").strip().lower() in ("1", "true", "yes"),
    )
    p_idx.add_argument("--once", action="store_true")
    p_idx.add_argument("--decoder-version", default="v1")
    p_idx.add_argument("--spool-dir", default=os.environ.get("OMEGA_PSI_SPOOL_DIR", "./spool"))
    p_idx.add_argument("--status-file", default=os.environ.get("OMEGA_PSI_STATUS_FILE"))
    p_idx.set_defaults(func=_cmd_run_indexer)

    p_api = sub.add_parser("serve-api", help="Serve bounded read-only HTTP API over ClickHouse")
    _add_db_args(p_api)
    _add_node_args(p_api)
    p_api.add_argument("--host", default="127.0.0.1")
    p_api.add_argument("--port", type=int, default=8785)
    p_api.add_argument("--first-relevant-block", type=int, default=None)
    p_api.add_argument("--no-node", action="store_true")
    p_api.set_defaults(func=_cmd_serve_api)

    p_st = sub.add_parser("status", help="Inspect published coverage and active decoder generation")
    _add_db_args(p_st)
    _add_node_args(p_st)
    p_st.add_argument("--first-relevant-block", type=int, default=None)
    p_st.add_argument("--no-node", action="store_true")
    p_st.set_defaults(func=_cmd_status)

    p_sw = sub.add_parser("switch-generation", help="Atomically switch active decoder version")
    _add_db_args(p_sw)
    p_sw.add_argument("--chain-id", type=int, default=TRON_MAINNET_CHAIN.internal_chain_id)
    p_sw.add_argument("--stream-kind", default="transfers")
    p_sw.add_argument("--asset-id", type=int, default=TRON_USDT_ASSET.asset_id)
    p_sw.add_argument("--decoder-version", required=True)
    p_sw.add_argument("--range-start", type=int, required=True)
    p_sw.add_argument("--range-end", type=int, required=True)
    p_sw.set_defaults(func=_cmd_switch_generation)

    p_reorg = sub.add_parser("unpublish-reorg", help="Revoke published batches from a reorg height")
    _add_db_args(p_reorg)
    p_reorg.add_argument("--chain-id", type=int, default=TRON_MAINNET_CHAIN.internal_chain_id)
    p_reorg.add_argument("--from-height", type=int, required=True)
    p_reorg.add_argument("--reason", default="manual_operator_reorg")
    p_reorg.set_defaults(func=_cmd_unpublish_reorg)

    p_seal = sub.add_parser("seal-ranges", help="Seal contiguous published ranges into sealed_ranges")
    _add_db_args(p_seal)
    p_seal.add_argument("--chain-id", type=int, default=TRON_MAINNET_CHAIN.internal_chain_id)
    p_seal.add_argument("--asset-id", type=int, default=TRON_USDT_ASSET.asset_id)
    p_seal.add_argument("--stream-kind", default="transfers")
    p_seal.add_argument("--min-blocks", type=int, default=5000)
    p_seal.add_argument("--live-safety-margin", type=int, default=500)
    p_seal.set_defaults(func=_cmd_seal_ranges)

    p_labels = sub.add_parser("labels", help="Multi-source attribution & entity management")
    lsub = p_labels.add_subparsers(dest="labels_cmd", required=True)

    p_ling = lsub.add_parser("ingest", help="Ingest offline JSONL/CSV/TagPack/OFAC attribution file")
    _add_db_args(p_ling)
    p_ling.add_argument("--source", required=True)
    p_ling.add_argument("--source-key", default=None)
    p_ling.add_argument("--parser", default=None)
    p_ling.add_argument("--mapping", default=None)
    p_ling.add_argument("--chain-id", type=int, default=TRON_MAINNET_CHAIN.internal_chain_id)
    p_ling.add_argument("--asset-id", type=int, default=TRON_USDT_ASSET.asset_id)
    p_ling.add_argument("--confidence", type=int, default=None)
    p_ling.add_argument("--priority", type=int, default=50)
    p_ling.add_argument("--dry-run", action="store_true")
    p_ling.add_argument("--verify-onchain", action="store_true")
    p_ling.set_defaults(func=_cmd_labels_ingest)

    p_lsync = lsub.add_parser("sync-feeds", help="Sync enabled online attribution feeds")
    _add_db_args(p_lsync)
    p_lsync.add_argument("--chain-id", type=int, default=TRON_MAINNET_CHAIN.internal_chain_id)
    p_lsync.set_defaults(func=_cmd_labels_sync_feeds)

    p_lrb = lsub.add_parser("rollback", help="Rollback a specific attribution import run")
    _add_db_args(p_lrb)
    p_lrb.add_argument("--run-id", required=True)
    p_lrb.set_defaults(func=_cmd_labels_rollback)

    p_ldisc = lsub.add_parser(
        "discover-hub-sweepers",
        help="Discover candidate deposit addresses feeding an exchange hub in ClickHouse",
    )
    _add_db_args(p_ldisc)
    p_ldisc.add_argument("--chain-id", type=int, default=TRON_MAINNET_CHAIN.internal_chain_id)
    p_ldisc.add_argument("--asset-id", type=int, default=TRON_USDT_ASSET.asset_id)
    p_ldisc.add_argument("--entity-slug", required=True)
    p_ldisc.add_argument("--min-deposits", type=int, default=10)
    p_ldisc.add_argument("--limit", type=int, default=200)
    p_ldisc.add_argument("--apply", action="store_true")
    p_ldisc.set_defaults(func=_cmd_labels_discover)

    p_llist = lsub.add_parser("list", help="Search resolved entity labels")
    _add_db_args(p_llist)
    p_llist.add_argument("--chain-id", type=int, default=TRON_MAINNET_CHAIN.internal_chain_id)
    p_llist.add_argument("--query", default=None)
    p_llist.add_argument("--category", default=None)
    p_llist.add_argument("--limit", type=int, default=50)
    p_llist.set_defaults(func=_cmd_labels_list)

    return root


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
