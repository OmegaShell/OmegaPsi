"""Bounded HTTP API server for Omega Psi (Multi-Chain/Multi-Asset Ready; MVP: TRON / USDT TRC-20)."""

from __future__ import annotations

import hmac
import json
import os
import re
import urllib.parse
from dataclasses import asdict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

from .labels import AttributionError, filter_onchain_verified_addresses, parse_attribution_payload
from .query_service import OmegaPsiQueryService
from .tron_codec import TronCodecError

_WEB_DIR = Path(__file__).resolve().parent.parent / "web"
_STATIC_ASSETS: Dict[str, Tuple[str, str]] = {
    "/": ("explorer.html", "text/html; charset=utf-8"),
    "/explorer": ("explorer.html", "text/html; charset=utf-8"),
    "/explorer.html": ("explorer.html", "text/html; charset=utf-8"),
    "/psi/explorer.html": ("explorer.html", "text/html; charset=utf-8"),
    "/explorer.css": ("explorer.css", "text/css; charset=utf-8"),
    "/psi/explorer.css": ("explorer.css", "text/css; charset=utf-8"),
    "/explorer.js": ("explorer.js", "application/javascript; charset=utf-8"),
    "/psi/explorer.js": ("explorer.js", "application/javascript; charset=utf-8"),
}

_RE_CHAIN_ASSET_PREFIX = re.compile(r"^/v1/psi/([^/]+)/([^/]+)/(address/.+|tx/.+)$")
_RE_ADDR_PROFILE = re.compile(r"^/v1/psi/address/([^/]+)/profile$")
_RE_ADDR_SUMMARY = re.compile(r"^/v1/psi/address/([^/]+)/summary$")
_RE_ADDR_TRANSFERS = re.compile(r"^/v1/psi/address/([^/]+)/transfers$")
_RE_ADDR_COUNTERPARTIES = re.compile(r"^/v1/psi/address/([^/]+)/counterparties$")
_RE_ADDR_GRAPH = re.compile(r"^/v1/psi/address/([^/]+)/graph$")
_RE_ADDR_LABELS = re.compile(r"^/v1/psi/address/([^/]+)/labels$")
_RE_TX_KYT = re.compile(r"^/v1/psi/tx/((?:0x)?[0-9a-fA-F]{64})/kyt$")
_RE_TX = re.compile(r"^/v1/psi/tx/((?:0x)?[0-9a-fA-F]{64})$")
_RE_BLOCK = re.compile(r"^/v1/psi/block/([0-9]{1,12})$")


def _parse_optional_int(qs: Dict[str, list[str]], key: str) -> Optional[int]:
    vals = qs.get(key)
    if not vals:
        return None
    raw = vals[0].strip()
    if not re.fullmatch(r"[0-9]+", raw):
        raise ValueError(f"Invalid integer parameter: {key}")
    return int(raw)


def _parse_bool(qs: Dict[str, list[str]], key: str, *, default: bool = False) -> bool:
    vals = qs.get(key)
    if not vals:
        return default
    raw = vals[0].strip().lower()
    if raw in ("1", "true", "yes"):
        return True
    if raw in ("0", "false", "no"):
        return False
    raise ValueError(f"Invalid boolean parameter: {key}")


def _resolve_canonical_route(path: str, *, active_chain_id: int, active_asset_id: int) -> str:
    """Normalize optional /{chain}/{asset}/ prefix onto canonical /v1/psi/address|tx routes."""
    m = _RE_CHAIN_ASSET_PREFIX.fullmatch(path)
    if not m:
        return path
    chain_tok = urllib.parse.unquote(m.group(1)).strip().lower()
    asset_tok = urllib.parse.unquote(m.group(2)).strip().lower()
    rest = m.group(3)

    valid_chains = {"tron", "tron:mainnet", str(active_chain_id)}
    valid_assets = {"usdt", "trc20:usdt", str(active_asset_id)}
    if chain_tok not in valid_chains:
        raise ValueError(f"Unsupported or inactive chain: {chain_tok!r}")
    if asset_tok not in valid_assets:
        raise ValueError(f"Unsupported or inactive asset: {asset_tok!r}")
    return f"/v1/psi/{rest}"


def _coverage_dict(cov: Any) -> Dict[str, Any]:
    d = asdict(cov)
    d["published_ranges"] = [list(r) for r in cov.published_ranges]
    d["coverage_notes"] = list(cov.coverage_notes)
    return d


_RE_ALLOWED_ORIGIN = re.compile(
    r"^https?://(?:127\.0\.0\.1|localhost)(?::[0-9]+)?$|^https://(?:chain\.omegadn\.ir|omegashell\.omegadn\.ir|rpcnode\.omegadn\.ir)$"
)


def make_handler(
    query_service: OmegaPsiQueryService,
    *,
    admin_token: Optional[str] = None,
) -> type[BaseHTTPRequestHandler]:
    """Create a thread-safe HTTP handler bound to an OmegaPsiQueryService instance."""
    configured_token = (
        admin_token if admin_token is not None else os.environ.get("OMEGA_PSI_ADMIN_TOKEN", "")
    ).strip()

    class OmegaPsiHttpHandler(BaseHTTPRequestHandler):
        server_version = "OmegaPsiAPI/0.4"

        def log_message(self, fmt: str, *args: Any) -> None:
            pass

        def _send_cors_headers(self) -> None:
            origin = self.headers.get("Origin", "")
            if origin and _RE_ALLOWED_ORIGIN.fullmatch(origin):
                self.send_header("Access-Control-Allow-Origin", origin)
                self.send_header("Vary", "Origin")
                self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
                self.send_header("Access-Control-Allow-Headers", "Accept, Content-Type, Authorization")

        def do_OPTIONS(self) -> None:
            origin = self.headers.get("Origin", "")
            if origin and not _RE_ALLOWED_ORIGIN.fullmatch(origin):
                return self._send_json(403, {"error": "origin_forbidden"})
            self.send_response(204)
            self._send_cors_headers()
            self.send_header("Content-Length", "0")
            self.end_headers()

        def _send_json(self, status: int, payload: Dict[str, Any]) -> None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self._send_cors_headers()
            self.end_headers()
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass

        def do_POST(self) -> None:
            parsed = urllib.parse.urlsplit(self.path)
            if parsed.path != "/v1/psi/admin/labels/import":
                return self._send_json(404, {"error": "not_found"})

            if not configured_token:
                return self._send_json(503, {"error": "admin_api_disabled"})
            auth_hdr = self.headers.get("Authorization", "")
            expected = f"Bearer {configured_token}"
            if not hmac.compare_digest(auth_hdr, expected):
                return self._send_json(401, {"error": "unauthorized"})

            attr = getattr(query_service, "_attribution", None)
            if attr is None:
                return self._send_json(503, {"error": "attribution_store_unavailable"})

            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length <= 0 or length > 10 * 1024 * 1024:
                    raise ValueError("Invalid Content-Length (1B..10MiB)")
                raw_body = self.rfile.read(length).decode("utf-8")
                doc = json.loads(raw_body)
                if not isinstance(doc, dict):
                    raise ValueError("JSON object body required")

                source_key = str(doc.get("source_key") or "admin_api_import").strip()
                parser_kind = str(doc.get("parser_kind") or "canonical_jsonl").strip()
                mapping_cfg = doc.get("mapping_config") if isinstance(doc.get("mapping_config"), dict) else {}
                dry_run = bool(doc.get("dry_run", True))
                verify_onchain = bool(doc.get("verify_onchain", False))
                default_conf = int(doc.get("default_confidence", 80))
                source_prio = int(doc.get("source_priority", 60))

                if "payload" in doc and isinstance(doc["payload"], str):
                    raw_text = doc["payload"]
                else:
                    raw_text = json.dumps(doc)

                assertions = parse_attribution_payload(
                    raw_text,
                    parser_kind=parser_kind,
                    default_chain_id=query_service._asset.internal_chain_id,
                    default_source_ref=str(doc.get("source_ref") or f"api://admin/{source_key}"),
                    default_confidence=default_conf,
                    mapping_config=mapping_cfg,
                )

                verified_set = None
                if verify_onchain and assertions:
                    sink = getattr(query_service._backend, "_sink", None)
                    if sink is not None:
                        verified_set = filter_onchain_verified_addresses(
                            sink,
                            chain_id=query_service._asset.internal_chain_id,
                            asset_id=query_service._asset.asset_id,
                            candidates=(a.address_canonical for a in assertions),
                        )

                summary = attr.ingest_assertions(
                    assertions,
                    source_key=source_key,
                    source_type="offline_file",
                    parser_kind=parser_kind,
                    default_confidence=default_conf,
                    source_priority=source_prio,
                    dry_run=dry_run,
                    verified_addresses=verified_set,
                    seed_entities=doc.get("entities") if isinstance(doc.get("entities"), list) else None,
                )
                return self._send_json(
                    200,
                    {
                        "import_run_id": summary.import_run_id,
                        "source_key": summary.source_key,
                        "parsed_count": summary.parsed_count,
                        "accepted_count": summary.accepted_count,
                        "skipped_unverified_count": summary.skipped_unverified_count,
                        "dry_run": summary.dry_run,
                        "affected_addresses": list(summary.affected_addresses[:200]),
                    },
                )
            except (AttributionError, TronCodecError, ValueError, json.JSONDecodeError) as exc:
                return self._send_json(400, {"error": "bad_request", "message": str(exc)})
            except Exception as exc:
                import traceback
                traceback.print_exc()
                msg = str(exc)
                is_to = "TIMEOUT" in msg or "Code: 159" in msg or "timed out" in msg.lower()
                return self._send_json(
                    504 if is_to else 500,
                    {"error": "query_timeout" if is_to else "internal_error", "message": msg[:240]},
                )

        def _send_static(self, rel_name: str, content_type: str) -> None:
            target = (_WEB_DIR / rel_name).resolve()
            if not str(target).startswith(str(_WEB_DIR.resolve())) or not target.is_file():
                return self._send_json(404, {"error": "ui_asset_not_found"})
            body = target.read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-cache")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass

        def do_GET(self) -> None:
            parsed = urllib.parse.urlsplit(self.path)
            raw_path = parsed.path
            qs = urllib.parse.parse_qs(parsed.query, keep_blank_values=False)

            try:
                if raw_path in _STATIC_ASSETS:
                    fname, ctype = _STATIC_ASSETS[raw_path]
                    return self._send_static(fname, ctype)

                if raw_path == "/healthz":
                    return self._send_json(
                        200, {"service": "omega-psi-api", "version": "0.4", "status": "ready"}
                    )

                if raw_path == "/v1/psi/coverage":
                    cov = query_service.get_coverage_status()
                    return self._send_json(200, _coverage_dict(cov))

                if raw_path == "/v1/psi/stats":
                    st = query_service.get_stats()
                    st["coverage"] = _coverage_dict(st["coverage"])
                    return self._send_json(200, st)

                if raw_path == "/v1/psi/transfers/latest":
                    limit = _parse_optional_int(qs, "limit") or 25
                    inc_zero = _parse_bool(qs, "include_zero_value", default=False)
                    res = query_service.get_latest_transfers(limit=limit, include_zero_value=inc_zero)
                    res["coverage"] = _coverage_dict(res["coverage"])
                    return self._send_json(200, res)

                m_blk = _RE_BLOCK.fullmatch(raw_path)
                if m_blk:
                    res = query_service.get_block_detail(int(m_blk.group(1)))
                    res["coverage"] = _coverage_dict(res["coverage"])
                    return self._send_json(200, res)

                if raw_path == "/v1/psi/labels":
                    q = qs.get("q", [None])[0]
                    cat = qs.get("category", [None])[0]
                    limit = _parse_optional_int(qs, "limit") or 50
                    return self._send_json(
                        200, query_service.search_labels(query=q, category=cat, limit=limit)
                    )

                path = _resolve_canonical_route(
                    raw_path,
                    active_chain_id=query_service._asset.internal_chain_id,
                    active_asset_id=query_service._asset.asset_id,
                )

                m = _RE_ADDR_PROFILE.fullmatch(path)
                if m:
                    addr = urllib.parse.unquote(m.group(1))
                    live = _parse_bool(qs, "include_live_balance", default=False)
                    risk_depth = _parse_optional_int(qs, "risk_depth") or 3
                    prof = query_service.get_address_profile(
                        addr, include_live_balance=live, risk_depth=risk_depth
                    )
                    prof["coverage"] = _coverage_dict(prof["coverage"])
                    return self._send_json(200, prof)

                m = _RE_ADDR_LABELS.fullmatch(path)
                if m:
                    addr = urllib.parse.unquote(m.group(1))
                    return self._send_json(200, query_service.get_address_labels(addr))

                m = _RE_ADDR_SUMMARY.fullmatch(path)
                if m:
                    addr = urllib.parse.unquote(m.group(1))
                    live = _parse_bool(qs, "include_live_balance", default=False)
                    summary = query_service.get_address_summary(
                        addr, include_live_balance=live
                    )
                    out = {
                        "address": summary.address,
                        "asset_symbol": summary.asset_symbol,
                        "total_received_raw": str(summary.total_received_raw),
                        "total_sent_raw": str(summary.total_sent_raw),
                        "tx_count": summary.tx_count,
                        "transfer_event_count": summary.transfer_event_count,
                        "first_seen_ts_ms": summary.first_seen_ts_ms,
                        "last_seen_ts_ms": summary.last_seen_ts_ms,
                        "coverage": _coverage_dict(summary.coverage),
                        "live_balance": (
                            {
                                **asdict(summary.live_balance),
                                "raw_amount": str(summary.live_balance.raw_amount),
                            }
                            if summary.live_balance is not None
                            else None
                        ),
                    }
                    return self._send_json(200, out)

                m = _RE_ADDR_TRANSFERS.fullmatch(path)
                if m:
                    addr = urllib.parse.unquote(m.group(1))
                    direction = qs.get("direction", ["all"])[0]
                    limit = _parse_optional_int(qs, "limit") or 50
                    res = query_service.get_address_transfers(
                        addr,
                        direction=direction,
                        start_ts_ms=_parse_optional_int(qs, "start_ts_ms"),
                        end_ts_ms=_parse_optional_int(qs, "end_ts_ms"),
                        min_amount_raw=_parse_optional_int(qs, "min_amount_raw"),
                        max_amount_raw=_parse_optional_int(qs, "max_amount_raw"),
                        cursor=qs.get("cursor", [None])[0],
                        limit=limit,
                    )
                    return self._send_json(
                        200,
                        {
                            "items": res["items"],
                            "next_cursor": res["next_cursor"],
                            "coverage": _coverage_dict(res["coverage"]),
                        },
                    )

                m = _RE_ADDR_COUNTERPARTIES.fullmatch(path)
                if m:
                    addr = urllib.parse.unquote(m.group(1))
                    limit = _parse_optional_int(qs, "limit") or 25
                    inc_zero = _parse_bool(qs, "include_zero_value", default=False)
                    res = query_service.get_counterparties(
                        addr, limit=limit, include_zero_value=inc_zero
                    )
                    return self._send_json(
                        200,
                        {
                            "address": res["address"],
                            "counterparties": res["counterparties"],
                            "coverage": _coverage_dict(res["coverage"]),
                        },
                    )

                m = _RE_ADDR_GRAPH.fullmatch(path)
                if m:
                    addr = urllib.parse.unquote(m.group(1))
                    depth = _parse_optional_int(qs, "depth") or 2
                    max_edges = _parse_optional_int(qs, "max_edges") or 100
                    direction = qs.get("direction", ["both"])[0].strip().lower()
                    inc_zero = _parse_bool(qs, "include_zero_value", default=False)
                    stop_hubs = _parse_bool(qs, "stop_at_hubs", default=True)
                    group_ent = _parse_bool(qs, "group_by_entity", default=False)
                    res = query_service.get_transfer_graph(
                        addr,
                        max_depth=depth,
                        max_edges=max_edges,
                        direction=direction,
                        include_zero_value=inc_zero,
                        min_amount_raw=_parse_optional_int(qs, "min_amount_raw"),
                        start_ts_ms=_parse_optional_int(qs, "start_ts_ms"),
                        end_ts_ms=_parse_optional_int(qs, "end_ts_ms"),
                        stop_at_hubs=stop_hubs,
                        group_by_entity=group_ent,
                    )
                    return self._send_json(
                        200,
                        {
                            "root": res["root"],
                            "direction": res["direction"],
                            "max_depth": res["max_depth"],
                            "stop_at_hubs": res["stop_at_hubs"],
                            "group_by_entity": res["group_by_entity"],
                            "nodes": res["nodes"],
                            "node_profiles": res["node_profiles"],
                            "edges": res["edges"],
                            "coverage": _coverage_dict(res["coverage"]),
                        },
                    )

                m = _RE_TX_KYT.fullmatch(path)
                if m:
                    res = query_service.get_transaction_kyt(m.group(1))
                    res["coverage"] = _coverage_dict(res["coverage"])
                    return self._send_json(200, res)

                m = _RE_TX.fullmatch(path)
                if m:
                    res = query_service.get_transaction_transfers(m.group(1))
                    return self._send_json(
                        200,
                        {
                            "tx_id": res["tx_id"],
                            "transfers": res["transfers"],
                            "coverage": _coverage_dict(res["coverage"]),
                        },
                    )

                return self._send_json(404, {"error": "not_found"})
            except (AttributionError, TronCodecError, ValueError) as exc:
                return self._send_json(400, {"error": "bad_request", "message": str(exc)})
            except Exception:
                return self._send_json(500, {"error": "internal_error"})

    return OmegaPsiHttpHandler


def create_server(
    query_service: OmegaPsiQueryService,
    host: str = "127.0.0.1",
    port: int = 8785,
    *,
    admin_token: Optional[str] = None,
) -> ThreadingHTTPServer:
    """Instantiate a local-only HTTP server for Omega Psi queries."""
    return ThreadingHTTPServer((host, port), make_handler(query_service, admin_token=admin_token))
