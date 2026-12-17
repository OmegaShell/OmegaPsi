"""Pluggable Multi-Source Attribution, Entity/Wallet Resolution, and PII Guardrails (ADR-013/014)."""

from __future__ import annotations

import csv
import hashlib
import io
import json
import re
import sqlite3
import urllib.request
import uuid
import xml.etree.ElementTree as ET
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Set, Tuple

from .models import BlacklistEvent, TRON_MAINNET_CHAIN
from .tron_codec import TronCodecError, normalize_tron_address

INFRASTRUCTURE_HUB_ROLES = frozenset(
    {"hot_wallet", "cold_wallet", "sweeper", "bridge", "dex_router"}
)

VALID_CATEGORIES = frozenset(
    {
        "exchange",
        "dex",
        "bridge",
        "sanctioned",
        "scam",
        "tether_blacklist",
        "mixer",
        "merchant",
        "cluster",
        "unknown",
    }
)

VALID_RISK_TIERS = frozenset(
    {"critical", "high", "medium", "low", "trusted", "unknown"}
)

PII_FORBIDDEN_KEYS = frozenset(
    {
        "full_name",
        "first_name",
        "last_name",
        "person_name",
        "customer_name",
        "user_name",
        "username",
        "phone",
        "phone_number",
        "mobile",
        "cellphone",
        "email",
        "email_address",
        "national_id",
        "national_code",
        "meli_code",
        "ssn",
        "passport",
        "iban",
        "sheba",
        "card_number",
        "ip_address",
    }
)

_RE_EMAIL = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_RE_IR_MOBILE = re.compile(r"(?:\+98|0098|0)9\d{9}\b")
_RE_EVM_ADDR = re.compile(r"^0x[0-9a-fA-F]{40}$")


class AttributionError(ValueError):
    """Raised on invalid attribution feeds, mapping configs, or ADR-013 PII violations."""


def normalize_address_for_chain(chain_id: int, raw_address: str) -> str:
    """Normalize an address into its chain-canonical string representation."""
    if not isinstance(raw_address, str) or not raw_address.strip():
        raise AttributionError("Address must be a non-empty string")
    addr = raw_address.strip()
    if chain_id == TRON_MAINNET_CHAIN.internal_chain_id:
        try:
            b58, _ = normalize_tron_address(addr)
            return b58
        except TronCodecError as exc:
            raise AttributionError(f"Invalid TRON address {addr!r}: {exc}") from exc
    if _RE_EVM_ADDR.fullmatch(addr):
        return addr.lower()
    return addr


def resolve_is_hub(role: str, explicit_is_hub: Optional[bool] = None) -> bool:
    """Enforce Auto-Hub rule: only infrastructure aggregation roles may be hubs; deposits never are."""
    clean_role = (role or "unknown").strip().lower()
    if clean_role == "deposit":
        return False
    if clean_role in INFRASTRUCTURE_HUB_ROLES:
        return True
    return bool(explicit_is_hub) if explicit_is_hub is not None else False


def enforce_no_pii(raw_record: Dict[str, Any], *, drop_keys: Iterable[str] = ()) -> Dict[str, Any]:
    """Enforce ADR-013 PII ban: strip explicitly dropped columns and reject remaining PII keys/values."""
    drop_set = {k.strip().lower() for k in drop_keys}
    cleaned: Dict[str, Any] = {}
    for k, v in raw_record.items():
        kl = str(k).strip().lower()
        if kl in drop_set:
            continue
        if kl in PII_FORBIDDEN_KEYS and v not in (None, "", []):
            raise AttributionError(f"ADR-013 PII violation: forbidden field '{k}' present in record")
        if isinstance(v, str):
            if _RE_EMAIL.search(v) or _RE_IR_MOBILE.search(v):
                raise AttributionError(
                    f"ADR-013 PII violation: personal contact identifier detected in field '{k}'"
                )
        cleaned[k] = v
    return cleaned


def _slugify(value: str) -> str:
    s = re.sub(r"[^a-z0-9]+", "-", value.strip().lower()).strip("-")
    return s or "unknown-entity"


def _default_risk_for_category(category: str) -> Tuple[str, int]:
    cat = category.lower()
    if cat in ("sanctioned",):
        return "critical", 100
    if cat in ("tether_blacklist",):
        return "critical", 95
    if cat in ("scam",):
        return "high", 85
    if cat in ("mixer",):
        return "high", 75
    if cat in ("exchange", "dex", "bridge", "merchant"):
        return "low", 10
    return "unknown", 0


@dataclass(frozen=True)
class NormalizedAssertionInput:
    """Validated, PII-scrubbed attribution assertion ready for provenance storage."""

    chain_id: int
    address_canonical: str
    entity_slug: str
    display_name: str
    category: str
    role: str
    is_hub: bool
    risk_tier: str
    base_risk_score: int
    confidence: int
    source_ref: str
    label: Optional[str] = None
    metadata: Dict[str, Any] = field(default_factory=dict)
    raw_tags: Dict[str, Any] = field(default_factory=dict)


def _parse_simple_yaml(text: str) -> Dict[str, Any]:
    """Parse lightweight YAML or JSON mapping configs without external dependencies."""
    stripped = text.strip()
    if not stripped:
        return {}
    if stripped.startswith("{"):
        return json.loads(stripped)
    try:
        import yaml  # type: ignore

        loaded = yaml.safe_load(text)
        return loaded if isinstance(loaded, dict) else {}
    except ImportError:
        pass

    # Minimal indentation-based YAML parser for declarative mapping configs & simple TagPacks
    root: Dict[str, Any] = {}
    stack: List[Tuple[int, Any]] = [(-1, root)]
    for raw_line in text.splitlines():
        line = raw_line.split("#", 1)[0].rstrip()
        if not line.strip():
            continue
        indent = len(line) - len(line.lstrip(" "))
        content = line.strip()
        while len(stack) > 1 and indent <= stack[-1][0]:
            stack.pop()
        parent = stack[-1][1]
        if content.startswith("- "):
            item_str = content[2:].strip()
            if isinstance(parent, list):
                if ":" in item_str:
                    k, v = item_str.split(":", 1)
                    d: Dict[str, Any] = {k.strip(): _coerce_yaml_scalar(v.strip())}
                    parent.append(d)
                    stack.append((indent + 2, d))
                else:
                    parent.append(_coerce_yaml_scalar(item_str))
            continue
        if ":" in content and isinstance(parent, dict):
            k, v = content.split(":", 1)
            key = k.strip().strip('"').strip("'")
            val_str = v.strip()
            if not val_str:
                # Look ahead: list or dict?
                next_container: Any = {}
                parent[key] = next_container
                stack.append((indent, next_container))
            elif val_str.startswith("[") and val_str.endswith("]"):
                inner = val_str[1:-1].strip()
                parent[key] = (
                    [_coerce_yaml_scalar(x.strip()) for x in inner.split(",") if x.strip()]
                    if inner
                    else []
                )
            else:
                parent[key] = _coerce_yaml_scalar(val_str)
    return root


def _coerce_yaml_scalar(val: str) -> Any:
    if (val.startswith('"') and val.endswith('"')) or (val.startswith("'") and val.endswith("'")):
        return val[1:-1]
    low = val.lower()
    if low == "true":
        return True
    if low == "false":
        return False
    if low in ("null", "none", "~"):
        return None
    if re.fullmatch(r"-?[0-9]+", val):
        return int(val)
    return val


def parse_attribution_payload(
    raw_text: str,
    *,
    parser_kind: str,
    default_chain_id: int = TRON_MAINNET_CHAIN.internal_chain_id,
    default_source_ref: str = "inline://import",
    default_confidence: int = 75,
    mapping_config: Optional[Dict[str, Any]] = None,
) -> List[NormalizedAssertionInput]:
    """Parse canonical_jsonl, csv_mapped, graphsense_yaml, or ofac_xml into validated assertions."""
    cfg = mapping_config or {}
    drop_cols = cfg.get("drop_columns") or []
    hub_roles = {str(r).strip().lower() for r in (cfg.get("hub_roles") or INFRASTRUCTURE_HUB_ROLES)}
    def_cat = str(cfg.get("default_category") or "unknown").strip().lower()
    def_conf = int(cfg.get("default_confidence", default_confidence))
    def_ref = str(cfg.get("source_ref") or default_source_ref)

    items: List[NormalizedAssertionInput] = []

    if parser_kind == "canonical_jsonl":
        stripped = raw_text.strip()
        if not stripped:
            return []
        if stripped.startswith("{") and "\n" not in stripped:
            doc = json.loads(stripped)
            records = doc.get("records") if isinstance(doc.get("records"), list) else [doc]
        elif stripped.startswith("["):
            records = json.loads(stripped)
        elif stripped.startswith("{"):
            # Could be multi-line pretty JSON object with "entities"/"addresses" or JSONL
            try:
                doc = json.loads(stripped)
                if isinstance(doc, dict) and ("entities" in doc or "addresses" in doc or "records" in doc):
                    records = _expand_structured_json_doc(doc, def_ref, def_conf)
                else:
                    records = [doc]
            except json.JSONDecodeError:
                records = [json.loads(line) for line in stripped.splitlines() if line.strip()]
        else:
            records = [json.loads(line) for line in stripped.splitlines() if line.strip()]

        for raw in records:
            if not isinstance(raw, dict):
                continue
            clean = enforce_no_pii(raw, drop_keys=drop_cols)
            raw_addr = clean.get("address") or clean.get("address_canonical")
            if not raw_addr:
                continue
            cid = int(clean.get("chain_id", default_chain_id))
            try:
                addr = normalize_address_for_chain(cid, str(raw_addr))
            except AttributionError:
                continue
            cat = str(clean.get("category") or def_cat).strip().lower()
            if cat not in VALID_CATEGORIES:
                cat = "unknown"
            slug = _slugify(str(clean.get("entity_slug") or clean.get("slug") or clean.get("display_name") or addr))
            disp = str(clean.get("display_name") or slug.replace("-", " ").title()).strip()
            role = str(clean.get("role") or "unknown").strip().lower()
            is_hub = False if role == "deposit" else (role in hub_roles or bool(clean.get("is_hub", False)))
            def_tier, def_score = _default_risk_for_category(cat)
            risk_tier = str(clean.get("risk_tier") or def_tier).strip().lower()
            if risk_tier not in VALID_RISK_TIERS:
                risk_tier = def_tier
            base_score = int(clean.get("base_risk_score", def_score))
            conf = int(clean.get("confidence", def_conf))
            ref = str(clean.get("source_ref") or def_ref).strip()
            meta = clean.get("metadata") if isinstance(clean.get("metadata"), dict) else {}
            items.append(
                NormalizedAssertionInput(
                    chain_id=cid,
                    address_canonical=addr,
                    entity_slug=slug,
                    display_name=disp,
                    category=cat,
                    role=role,
                    is_hub=is_hub,
                    risk_tier=risk_tier,
                    base_risk_score=max(0, min(100, base_score)),
                    confidence=max(0, min(100, conf)),
                    source_ref=ref,
                    label=str(clean["label"]).strip() if clean.get("label") else None,
                    metadata=meta,
                    raw_tags={k: v for k, v in clean.items() if k not in ("address", "address_canonical")},
                )
            )
        return items

    if parser_kind == "csv_mapped":
        cols = cfg.get("columns") or {}
        addr_col = str(cols.get("address", "address"))
        slug_col = str(cols.get("entity_slug", "entity_slug"))
        disp_col = str(cols.get("display_name", "display_name"))
        role_col = str(cols.get("role", "role"))
        label_col = str(cols.get("label", "label"))
        cat_col = str(cols.get("category", "category"))
        ref_col = str(cols.get("source_ref", "source_ref"))
        value_maps = cfg.get("value_maps") or {}
        role_map = {str(k).lower(): str(v).lower() for k, v in (value_maps.get("role") or {}).items()}
        cat_map = {str(k).lower(): str(v).lower() for k, v in (value_maps.get("category") or {}).items()}

        reader = csv.DictReader(io.StringIO(raw_text))
        for row in reader:
            clean = enforce_no_pii(dict(row), drop_keys=drop_cols)
            raw_addr = (clean.get(addr_col) or "").strip()
            if not raw_addr:
                continue
            try:
                addr = normalize_address_for_chain(default_chain_id, raw_addr)
            except AttributionError:
                continue
            raw_slug = (clean.get(slug_col) or cfg.get("default_entity_slug") or addr).strip()
            slug = _slugify(raw_slug)
            disp = (clean.get(disp_col) or cfg.get("default_display_name") or slug.replace("-", " ").title()).strip()
            raw_role = (clean.get(role_col) or "unknown").strip().lower()
            role = role_map.get(raw_role, raw_role)
            raw_cat = (clean.get(cat_col) or def_cat).strip().lower()
            cat = cat_map.get(raw_cat, raw_cat)
            if cat not in VALID_CATEGORIES:
                cat = "unknown"
            is_hub = False if role == "deposit" else (role in hub_roles)
            def_tier, def_score = _default_risk_for_category(cat)
            lbl = (clean.get(label_col) or "").strip() or None
            ref = (clean.get(ref_col) or def_ref).strip()
            items.append(
                NormalizedAssertionInput(
                    chain_id=default_chain_id,
                    address_canonical=addr,
                    entity_slug=slug,
                    display_name=disp,
                    category=cat,
                    role=role,
                    is_hub=is_hub,
                    risk_tier=def_tier,
                    base_risk_score=def_score,
                    confidence=max(0, min(100, def_conf)),
                    source_ref=ref,
                    label=lbl,
                    metadata=cfg.get("metadata") if isinstance(cfg.get("metadata"), dict) else {},
                    raw_tags=clean,
                )
            )
        return items

    if parser_kind == "graphsense_yaml":
        doc = _parse_simple_yaml(raw_text)
        tags = doc.get("tags") or []
        pack_source = str(doc.get("source") or def_ref)
        pack_cat = str(doc.get("category") or def_cat).strip().lower()
        for t in tags:
            if not isinstance(t, dict):
                continue
            clean = enforce_no_pii(t, drop_keys=drop_cols)
            raw_addr = str(clean.get("address") or "").strip()
            if not raw_addr:
                continue
            try:
                addr = normalize_address_for_chain(default_chain_id, raw_addr)
            except AttributionError:
                continue
            lbl = str(clean.get("label") or "").strip()
            slug = _slugify(lbl or addr)
            cat = str(clean.get("category") or pack_cat or "unknown").strip().lower()
            if cat not in VALID_CATEGORIES:
                cat = "unknown"
            role = str(clean.get("role") or ("hot_wallet" if cat == "exchange" else "unknown")).strip().lower()
            is_hub = resolve_is_hub(role)
            def_tier, def_score = _default_risk_for_category(cat)
            conf = int(clean.get("confidence", def_conf))
            ref = str(clean.get("source") or pack_source).strip()
            items.append(
                NormalizedAssertionInput(
                    chain_id=default_chain_id,
                    address_canonical=addr,
                    entity_slug=slug,
                    display_name=lbl or slug,
                    category=cat,
                    role=role,
                    is_hub=is_hub,
                    risk_tier=def_tier,
                    base_risk_score=def_score,
                    confidence=max(0, min(100, conf)),
                    source_ref=ref,
                    label=lbl or None,
                    raw_tags=clean,
                )
            )
        return items

    if parser_kind == "ofac_xml":
        root = ET.fromstring(raw_text)
        # Support both standard sdn.xml (<sdnEntry>) and sdn_advanced.xml (<DistinctParty>)
        for entry in root.iter():
            tag_local = entry.tag.split("}")[-1]
            if tag_local == "sdnEntry":
                uid = ""
                last_name = ""
                for child in entry:
                    cl = child.tag.split("}")[-1]
                    if cl == "uid" and child.text:
                        uid = child.text.strip()
                    elif cl == "lastName" and child.text:
                        last_name = child.text.strip()
                for feat in entry.iter():
                    if feat.tag.split("}")[-1] == "id":
                        id_type = ""
                        id_num = ""
                        for fch in feat:
                            fl = fch.tag.split("}")[-1]
                            if fl == "idType" and fch.text:
                                id_type = fch.text.strip()
                            elif fl == "idNumber" and fch.text:
                                id_num = fch.text.strip()
                        if "TRX" in id_type.upper() or (
                            "DIGITAL CURRENCY" in id_type.upper() and id_num.startswith("T")
                        ):
                            try:
                                addr = normalize_address_for_chain(default_chain_id, id_num)
                            except AttributionError:
                                continue
                            slug = _slugify(f"ofac-{uid or last_name or addr}")
                            disp = f"OFAC Sanctioned: {last_name}" if last_name else f"OFAC SDN #{uid}"
                            items.append(
                                NormalizedAssertionInput(
                                    chain_id=default_chain_id,
                                    address_canonical=addr,
                                    entity_slug=slug,
                                    display_name=disp,
                                    category="sanctioned",
                                    role="unknown",
                                    is_hub=False,
                                    risk_tier="critical",
                                    base_risk_score=100,
                                    confidence=100,
                                    source_ref=f"{def_ref}#uid={uid}" if uid else def_ref,
                                    label=disp,
                                    raw_tags={"ofac_uid": uid, "sdn_name": last_name, "id_type": id_type},
                                )
                            )
        return items

    raise AttributionError(f"Unsupported parser_kind: {parser_kind!r}")


def _expand_structured_json_doc(
    doc: Dict[str, Any], default_ref: str, default_conf: int
) -> List[Dict[str, Any]]:
    """Expand a structured entity+addresses JSON bundle (such as iran_exchanges.template.json)."""
    if isinstance(doc.get("records"), list):
        return doc["records"]
    entities_by_slug: Dict[str, Dict[str, Any]] = {}
    for ent in doc.get("entities") or []:
        if isinstance(ent, dict) and ent.get("slug"):
            entities_by_slug[str(ent["slug"])] = ent
    expanded: List[Dict[str, Any]] = []
    for item in doc.get("addresses") or []:
        if not isinstance(item, dict):
            continue
        slug = str(item.get("entity_slug") or "")
        parent = entities_by_slug.get(slug, {})
        merged = {
            "chain_id": item.get("chain_id", parent.get("chain_id", TRON_MAINNET_CHAIN.internal_chain_id)),
            "address": item.get("address"),
            "entity_slug": slug,
            "display_name": item.get("display_name") or parent.get("display_name") or slug,
            "category": item.get("category") or parent.get("category") or "unknown",
            "role": item.get("role", "unknown"),
            "is_hub": item.get("is_hub", parent.get("is_hub", False)),
            "risk_tier": item.get("risk_tier") or parent.get("risk_tier"),
            "base_risk_score": item.get("base_risk_score", parent.get("base_risk_score")),
            "confidence": item.get("confidence", parent.get("confidence", default_conf)),
            "source_ref": item.get("source_ref") or parent.get("source_ref") or default_ref,
            "label": item.get("label"),
            "metadata": {**(parent.get("metadata") or {}), **(item.get("metadata") or {})},
        }
        expanded.append(merged)
    return expanded


@dataclass(frozen=True)
class IngestSummary:
    """Result returned by AttributionStore.ingest_assertions."""

    import_run_id: str
    source_key: str
    parsed_count: int
    accepted_count: int
    skipped_unverified_count: int
    dry_run: bool
    affected_addresses: Tuple[str, ...]


class AttributionStore(ABC):
    """Multi-source provenance and resolved entity store."""

    @abstractmethod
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
        """Upsert an attribution source registration."""

    @abstractmethod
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
        """Persist provenance assertions and recompute resolved entity_addresses."""

    @abstractmethod
    def rollback_import_run(self, import_run_id: str) -> Dict[str, Any]:
        """Remove assertions created by import_run_id and recompute affected entity_addresses."""

    @abstractmethod
    def record_blacklist_events(self, events: Sequence[BlacklistEvent]) -> int:
        """Apply AddedBlackList / RemovedBlackList events to tether_blacklist provenance."""

    @abstractmethod
    def get_address_labels(self, chain_id: int, address: str) -> Dict[str, Any]:
        """Return resolved entity + all provenance assertions for an address."""

    def get_addresses_labels_bulk(
        self, chain_id: int, addresses: Sequence[str]
    ) -> Dict[str, Dict[str, Any]]:
        """Return mapping of canonical_address -> resolved entity dict for known addresses."""
        out: Dict[str, Dict[str, Any]] = {}
        for addr in set(addresses):
            if not addr:
                continue
            info = self.get_address_labels(chain_id, addr)
            if info.get("resolved") is not None:
                out[info["address"]] = info["resolved"]
        return out

    @abstractmethod
    def search_labels(
        self,
        chain_id: int,
        *,
        query: Optional[str] = None,
        category: Optional[str] = None,
        limit: int = 50,
    ) -> List[Dict[str, Any]]:
        """Search resolved entity addresses by address, entity name, or category."""

    @abstractmethod
    def get_attribution_stats(self, chain_id: int) -> Dict[str, int]:
        """Return counts of entities, resolved addresses, and active assertions."""


def filter_onchain_verified_addresses(
    ch_sink: Any,
    *,
    chain_id: int,
    asset_id: int,
    candidates: Iterable[str],
) -> Set[str]:
    """Query ClickHouse movements to keep only addresses with at least 1 on-chain movement."""
    uniq = sorted({c for c in candidates if c})
    if not uniq:
        return set()
    db = getattr(ch_sink, "_database", "omega_psi_v4")
    verified: Set[str] = set()
    # Chunk to keep SQL compact
    for i in range(0, len(uniq), 500):
        chunk = uniq[i : i + 500]
        lits = ",".join("'" + a.replace("'", "\\'") + "'" for a in chunk)
        rows = ch_sink._select_json(
            f"SELECT DISTINCT subject_id FROM {db}.movements "
            f"WHERE chain_id = {int(chain_id)} AND asset_id = {int(asset_id)} "
            f"AND subject_kind = 'address' AND subject_id IN ({lits}) "
            f"SETTINGS max_execution_time = 15"
        )
        for r in rows:
            if r.get("subject_id"):
                verified.add(str(r["subject_id"]))
    return verified


def discover_hub_sweepers(
    ch_sink: Any,
    attr_store: AttributionStore,
    *,
    chain_id: int,
    asset_id: int,
    entity_slug: str,
    min_deposits: int = 10,
    limit: int = 200,
    apply: bool = False,
) -> Dict[str, Any]:
    """Discover candidate deposit/sweeper addresses feeding confirmed hub wallets of entity_slug."""
    hubs = attr_store.search_labels(chain_id, query=entity_slug, category="exchange", limit=200)
    hub_addrs = sorted(
        {
            h["address_canonical"]
            for h in hubs
            if h.get("entity_slug") == entity_slug and h.get("is_hub")
        }
    )
    if not hub_addrs:
        return {
            "entity_slug": entity_slug,
            "hub_addresses": [],
            "candidates": [],
            "applied": False,
        }

    db = getattr(ch_sink, "_database", "omega_psi_v4")
    lits = ",".join("'" + a.replace("'", "\\'") + "'" for a in hub_addrs)
    rows = ch_sink._select_json(
        f"""
        SELECT
            counterparty_id AS candidate_addr,
            count() AS deposit_count,
            toString(sum(amount_raw)) AS total_volume_raw
        FROM {db}.movements
        WHERE chain_id = {int(chain_id)}
          AND asset_id = {int(asset_id)}
          AND subject_kind = 'address'
          AND subject_id IN ({lits})
          AND direction = 'in'
          AND amount_raw > 0
          AND counterparty_id NOT IN ({lits})
        GROUP BY counterparty_id
        HAVING count() >= {int(min_deposits)}
        ORDER BY deposit_count DESC, sum(amount_raw) DESC
        LIMIT {int(limit)}
        SETTINGS max_execution_time = 20, max_memory_usage = 2147483648
        """
    )

    candidates = [
        {
            "address": str(r["candidate_addr"]),
            "deposit_count": int(r["deposit_count"]),
            "total_volume_raw": str(r["total_volume_raw"]),
            "proposed_role": "deposit",
            "is_hub": False,
            "confidence": 80,
        }
        for r in rows
    ]

    ingest_res: Optional[IngestSummary] = None
    if apply and candidates:
        disp_name = entity_slug.replace("-", " ").title()
        assertions = [
            NormalizedAssertionInput(
                chain_id=chain_id,
                address_canonical=c["address"],
                entity_slug=entity_slug,
                display_name=disp_name,
                category="exchange",
                role="deposit",
                is_hub=False,
                risk_tier="low",
                base_risk_score=10,
                confidence=80,
                source_ref=f"heuristic://sweeper/{entity_slug}?min_deposits={min_deposits}",
                label=f"{disp_name} Deposit (Heuristic)",
                raw_tags={"deposit_count": c["deposit_count"], "total_volume_raw": c["total_volume_raw"]},
            )
            for c in candidates
        ]
        ingest_res = attr_store.ingest_assertions(
            assertions,
            source_key="heuristic_sweeper",
            source_type="heuristic",
            parser_kind="canonical_jsonl",
            default_confidence=80,
            source_priority=40,
            dry_run=False,
        )

    return {
        "entity_slug": entity_slug,
        "hub_addresses": hub_addrs,
        "candidates": candidates,
        "applied": bool(apply and candidates),
        "import_run_id": ingest_res.import_run_id if ingest_res else None,
    }


def sync_enabled_feeds(
    attr_store: Any,
    *,
    default_chain_id: int = TRON_MAINNET_CHAIN.internal_chain_id,
    timeout_seconds: float = 20.0,
) -> List[Dict[str, Any]]:
    """Sync all enabled online_feed sources in attribution_sources using ETag / SHA-256 diffing."""
    sources = attr_store.list_online_sources()
    results: List[Dict[str, Any]] = []
    for src in sources:
        skey = src["source_key"]
        loc = src.get("location")
        if not loc:
            continue
        req = urllib.request.Request(loc, headers={"User-Agent": "OmegaPsiAttribution/0.4"})
        if src.get("last_etag"):
            req.add_header("If-None-Match", src["last_etag"])
        try:
            with urllib.request.urlopen(req, timeout=timeout_seconds) as resp:
                status = getattr(resp, "status", 200)
                if status == 304:
                    results.append({"source_key": skey, "status": "not_modified"})
                    continue
                raw_bytes = resp.read()
                etag = resp.headers.get("ETag")
        except urllib.error.HTTPError as exc:
            if exc.code == 304:
                results.append({"source_key": skey, "status": "not_modified"})
                continue
            results.append({"source_key": skey, "status": "error", "error": str(exc)})
            continue
        except Exception as exc:
            results.append({"source_key": skey, "status": "error", "error": str(exc)})
            continue

        digest = hashlib.sha256(raw_bytes).hexdigest()
        if src.get("last_digest_sha256") == digest:
            attr_store.update_source_sync_meta(skey, etag=etag, digest_sha256=digest)
            results.append({"source_key": skey, "status": "unchanged_digest"})
            continue

        raw_text = raw_bytes.decode("utf-8", errors="replace")
        parsed = parse_attribution_payload(
            raw_text,
            parser_kind=src["parser_kind"],
            default_chain_id=default_chain_id,
            default_source_ref=loc,
            default_confidence=int(src.get("default_confidence", 75)),
            mapping_config=src.get("mapping_config") or {},
        )
        summary = attr_store.ingest_assertions(
            parsed,
            source_key=skey,
            source_type="online_feed",
            parser_kind=src["parser_kind"],
            location=loc,
            default_confidence=int(src.get("default_confidence", 75)),
            source_priority=int(src.get("source_priority", 50)),
            dry_run=False,
        )
        deactivated = attr_store.deactivate_missing_for_source(
            skey, default_chain_id, set(summary.affected_addresses)
        )
        attr_store.update_source_sync_meta(skey, etag=etag, digest_sha256=digest)
        results.append(
            {
                "source_key": skey,
                "status": "synced",
                "import_run_id": summary.import_run_id,
                "accepted_count": summary.accepted_count,
                "deactivated_count": deactivated,
            }
        )
    return results


class SqliteAttributionStore(AttributionStore):
    """In-memory / SQLite implementation of AttributionStore for fast isolated unit tests."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn
        self._init_tables()

    def _init_tables(self) -> None:
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS entities (
                entity_id TEXT PRIMARY KEY,
                slug TEXT UNIQUE NOT NULL,
                display_name TEXT NOT NULL,
                category TEXT NOT NULL,
                risk_tier TEXT NOT NULL DEFAULT 'unknown',
                base_risk_score INTEGER NOT NULL DEFAULT 0,
                is_hub INTEGER NOT NULL DEFAULT 0,
                metadata_json TEXT NOT NULL DEFAULT '{}',
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            );
            CREATE TABLE IF NOT EXISTS attribution_sources (
                source_key TEXT PRIMARY KEY,
                source_type TEXT NOT NULL,
                parser_kind TEXT NOT NULL,
                location TEXT,
                mapping_json TEXT NOT NULL DEFAULT '{}',
                default_confidence INTEGER NOT NULL DEFAULT 75,
                source_priority INTEGER NOT NULL DEFAULT 50,
                sync_interval_minutes INTEGER,
                last_etag TEXT,
                last_digest_sha256 TEXT,
                enabled INTEGER NOT NULL DEFAULT 1
            );
            CREATE TABLE IF NOT EXISTS label_assertions (
                chain_id INTEGER NOT NULL,
                address_canonical TEXT NOT NULL,
                source_key TEXT NOT NULL,
                import_run_id TEXT NOT NULL,
                entity_slug TEXT NOT NULL,
                display_name TEXT NOT NULL,
                category TEXT NOT NULL,
                role TEXT NOT NULL DEFAULT 'unknown',
                is_hub INTEGER NOT NULL DEFAULT 0,
                risk_tier TEXT NOT NULL DEFAULT 'unknown',
                base_risk_score INTEGER NOT NULL DEFAULT 0,
                confidence INTEGER NOT NULL,
                source_ref TEXT NOT NULL,
                label TEXT,
                raw_tags_json TEXT NOT NULL DEFAULT '{}',
                is_active INTEGER NOT NULL DEFAULT 1,
                updated_seq INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (chain_id, address_canonical, source_key)
            );
            CREATE TABLE IF NOT EXISTS entity_addresses (
                chain_id INTEGER NOT NULL,
                address_canonical TEXT NOT NULL,
                entity_id TEXT NOT NULL,
                role TEXT NOT NULL DEFAULT 'unknown',
                label TEXT,
                winning_source_key TEXT NOT NULL,
                confidence INTEGER NOT NULL,
                is_hub INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (chain_id, address_canonical)
            );
            """
        )
        self._seq = 0

    def _next_seq(self) -> int:
        self._seq += 1
        return self._seq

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
        self._conn.execute(
            """
            INSERT INTO attribution_sources (
                source_key, source_type, parser_kind, location, mapping_json,
                default_confidence, source_priority, sync_interval_minutes, enabled
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(source_key) DO UPDATE SET
                source_type = excluded.source_type,
                parser_kind = excluded.parser_kind,
                location = COALESCE(excluded.location, attribution_sources.location),
                mapping_json = excluded.mapping_json,
                default_confidence = excluded.default_confidence,
                source_priority = excluded.source_priority,
                sync_interval_minutes = excluded.sync_interval_minutes,
                enabled = excluded.enabled
            """,
            (
                source_key,
                source_type,
                parser_kind,
                location,
                json.dumps(mapping_config or {}),
                int(default_confidence),
                int(source_priority),
                sync_interval_minutes,
                1 if enabled else 0,
            ),
        )

    def _upsert_entity(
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
        row = self._conn.execute(
            "SELECT entity_id FROM entities WHERE slug = ?", (slug,)
        ).fetchone()
        if row:
            eid = str(row[0])
            self._conn.execute(
                """
                UPDATE entities
                SET display_name = ?, category = ?, risk_tier = ?,
                    base_risk_score = MAX(base_risk_score, ?),
                    is_hub = MAX(is_hub, ?),
                    metadata_json = CASE WHEN ? <> '{}' THEN ? ELSE metadata_json END
                WHERE entity_id = ?
                """,
                (
                    display_name,
                    category,
                    risk_tier,
                    int(base_risk_score),
                    1 if is_hub else 0,
                    json.dumps(metadata or {}),
                    json.dumps(metadata or {}),
                    eid,
                ),
            )
            return eid
        eid = str(uuid.uuid4())
        self._conn.execute(
            """
            INSERT INTO entities (
                entity_id, slug, display_name, category, risk_tier,
                base_risk_score, is_hub, metadata_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                eid,
                slug,
                display_name,
                category,
                risk_tier,
                int(base_risk_score),
                1 if is_hub else 0,
                json.dumps(metadata or {}),
            ),
        )
        return eid

    def _recompute_resolved(self, chain_id: int, addresses: Iterable[str]) -> None:
        for addr in set(addresses):
            rows = self._conn.execute(
                """
                SELECT la.source_key, la.entity_slug, la.display_name, la.category,
                       la.role, la.is_hub, la.risk_tier, la.base_risk_score,
                       la.confidence, la.label
                FROM label_assertions la
                JOIN attribution_sources s ON s.source_key = la.source_key
                WHERE la.chain_id = ? AND la.address_canonical = ? AND la.is_active = 1
                ORDER BY la.confidence DESC, s.source_priority DESC, la.updated_seq DESC
                LIMIT 1
                """,
                (chain_id, addr),
            ).fetchall()
            if not rows:
                self._conn.execute(
                    "DELETE FROM entity_addresses WHERE chain_id = ? AND address_canonical = ?",
                    (chain_id, addr),
                )
                continue
            w = rows[0]
            eid = self._upsert_entity(
                slug=str(w[1]),
                display_name=str(w[2]),
                category=str(w[3]),
                risk_tier=str(w[6]),
                base_risk_score=int(w[7]),
                is_hub=bool(w[5]),
            )
            self._conn.execute(
                """
                INSERT INTO entity_addresses (
                    chain_id, address_canonical, entity_id, role, label,
                    winning_source_key, confidence, is_hub
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(chain_id, address_canonical) DO UPDATE SET
                    entity_id = excluded.entity_id,
                    role = excluded.role,
                    label = excluded.label,
                    winning_source_key = excluded.winning_source_key,
                    confidence = excluded.confidence,
                    is_hub = excluded.is_hub
                """,
                (
                    chain_id,
                    addr,
                    eid,
                    str(w[4]),
                    w[9],
                    str(w[0]),
                    int(w[8]),
                    1 if bool(w[5]) else 0,
                ),
            )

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
        for ent in seed_entities or []:
            if isinstance(ent, dict) and ent.get("slug"):
                self._upsert_entity(
                    slug=str(ent["slug"]),
                    display_name=str(ent.get("display_name") or ent["slug"]),
                    category=str(ent.get("category") or "unknown"),
                    risk_tier=str(ent.get("risk_tier") or "unknown"),
                    base_risk_score=int(ent.get("base_risk_score", 0)),
                    is_hub=bool(ent.get("is_hub", False)),
                    metadata=ent.get("metadata") if isinstance(ent.get("metadata"), dict) else {},
                )

        by_chain: Dict[int, Set[str]] = {}
        for item in filtered:
            seq = self._next_seq()
            self._conn.execute(
                """
                INSERT INTO label_assertions (
                    chain_id, address_canonical, source_key, import_run_id,
                    entity_slug, display_name, category, role, is_hub,
                    risk_tier, base_risk_score, confidence, source_ref,
                    label, raw_tags_json, is_active, updated_seq
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?)
                ON CONFLICT(chain_id, address_canonical, source_key) DO UPDATE SET
                    import_run_id = excluded.import_run_id,
                    entity_slug = excluded.entity_slug,
                    display_name = excluded.display_name,
                    category = excluded.category,
                    role = excluded.role,
                    is_hub = excluded.is_hub,
                    risk_tier = excluded.risk_tier,
                    base_risk_score = excluded.base_risk_score,
                    confidence = excluded.confidence,
                    source_ref = excluded.source_ref,
                    label = excluded.label,
                    raw_tags_json = excluded.raw_tags_json,
                    is_active = 1,
                    updated_seq = excluded.updated_seq
                """,
                (
                    item.chain_id,
                    item.address_canonical,
                    source_key,
                    run_id,
                    item.entity_slug,
                    item.display_name,
                    item.category,
                    item.role,
                    1 if item.is_hub else 0,
                    item.risk_tier,
                    item.base_risk_score,
                    item.confidence,
                    item.source_ref,
                    item.label,
                    json.dumps(item.raw_tags),
                    seq,
                ),
            )
            by_chain.setdefault(item.chain_id, set()).add(item.address_canonical)

        for cid, addrs in by_chain.items():
            self._recompute_resolved(cid, addrs)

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
        rows = self._conn.execute(
            "SELECT DISTINCT chain_id, address_canonical FROM label_assertions WHERE import_run_id = ?",
            (import_run_id,),
        ).fetchall()
        by_chain: Dict[int, Set[str]] = {}
        for r in rows:
            by_chain.setdefault(int(r[0]), set()).add(str(r[1]))
        self._conn.execute(
            "DELETE FROM label_assertions WHERE import_run_id = ?", (import_run_id,)
        )
        for cid, addrs in by_chain.items():
            self._recompute_resolved(cid, addrs)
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
        run_id = str(uuid.uuid4())
        by_chain: Dict[int, Set[str]] = {}
        count = 0
        for ev in events:
            seq = self._next_seq()
            is_active = 1 if ev.action == "added" else 0
            self._conn.execute(
                """
                INSERT INTO label_assertions (
                    chain_id, address_canonical, source_key, import_run_id,
                    entity_slug, display_name, category, role, is_hub,
                    risk_tier, base_risk_score, confidence, source_ref,
                    label, raw_tags_json, is_active, updated_seq
                ) VALUES (?, ?, 'tether_blacklist', ?, 'tether-blacklist', 'Tether Frozen Address',
                          'tether_blacklist', 'unknown', 0, 'critical', 95, 100, ?,
                          'USDT Blacklisted', ?, ?, ?)
                ON CONFLICT(chain_id, address_canonical, source_key) DO UPDATE SET
                    import_run_id = excluded.import_run_id,
                    source_ref = excluded.source_ref,
                    raw_tags_json = excluded.raw_tags_json,
                    is_active = excluded.is_active,
                    updated_seq = excluded.updated_seq
                """,
                (
                    ev.internal_chain_id,
                    ev.address,
                    run_id,
                    f"tron:tx:{ev.tx_id}#log:{ev.event_index}",
                    json.dumps({"action": ev.action, "block_height": ev.block_height}),
                    is_active,
                    seq,
                ),
            )
            by_chain.setdefault(ev.internal_chain_id, set()).add(ev.address)
            count += 1
        for cid, addrs in by_chain.items():
            self._recompute_resolved(cid, addrs)
        return count

    def get_address_labels(self, chain_id: int, address: str) -> Dict[str, Any]:
        canon = normalize_address_for_chain(chain_id, address)
        res_row = self._conn.execute(
            """
            SELECT ea.address_canonical, ea.role, ea.label, ea.winning_source_key,
                   ea.confidence, ea.is_hub, e.entity_id, e.slug, e.display_name,
                   e.category, e.risk_tier, e.base_risk_score, e.metadata_json
            FROM entity_addresses ea
            JOIN entities e ON e.entity_id = ea.entity_id
            WHERE ea.chain_id = ? AND ea.address_canonical = ?
            """,
            (chain_id, canon),
        ).fetchone()
        assertions = self._conn.execute(
            """
            SELECT source_key, entity_slug, display_name, category, role, is_hub,
                   risk_tier, base_risk_score, confidence, source_ref, label, is_active
            FROM label_assertions
            WHERE chain_id = ? AND address_canonical = ?
            ORDER BY is_active DESC, confidence DESC
            """,
            (chain_id, canon),
        ).fetchall()

        resolved = None
        if res_row:
            resolved = {
                "address_canonical": str(res_row[0]),
                "role": str(res_row[1]),
                "label": res_row[2],
                "winning_source_key": str(res_row[3]),
                "confidence": int(res_row[4]),
                "is_hub": bool(res_row[5]),
                "entity": {
                    "entity_id": str(res_row[6]),
                    "slug": str(res_row[7]),
                    "display_name": str(res_row[8]),
                    "category": str(res_row[9]),
                    "risk_tier": str(res_row[10]),
                    "base_risk_score": int(res_row[11]),
                    "metadata": json.loads(str(res_row[12] or "{}")),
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
                    "is_hub": bool(a[5]),
                    "risk_tier": str(a[6]),
                    "base_risk_score": int(a[7]),
                    "confidence": int(a[8]),
                    "source_ref": str(a[9]),
                    "label": a[10],
                    "is_active": bool(a[11]),
                }
                for a in assertions
            ],
        }

    def search_labels(
        self,
        chain_id: int,
        *,
        query: Optional[str] = None,
        category: Optional[str] = None,
        limit: int = 50,
    ) -> List[Dict[str, Any]]:
        clauses = ["ea.chain_id = ?"]
        params: List[Any] = [chain_id]
        if category:
            clauses.append("e.category = ?")
            params.append(category.strip().lower())
        if query and query.strip():
            like = f"%{query.strip()}%"
            clauses.append(
                "(ea.address_canonical LIKE ? OR e.slug LIKE ? OR e.display_name LIKE ? OR COALESCE(ea.label, '') LIKE ?)"
            )
            params.extend([like, like, like, like])
        params.append(int(limit))
        rows = self._conn.execute(
            f"""
            SELECT ea.address_canonical, ea.role, ea.label, ea.winning_source_key,
                   ea.confidence, ea.is_hub, e.slug, e.display_name, e.category,
                   e.risk_tier, e.base_risk_score
            FROM entity_addresses ea
            JOIN entities e ON e.entity_id = ea.entity_id
            WHERE {' AND '.join(clauses)}
            ORDER BY ea.confidence DESC, ea.address_canonical ASC
            LIMIT ?
            """,
            params,
        ).fetchall()
        return [
            {
                "address_canonical": str(r[0]),
                "role": str(r[1]),
                "label": r[2],
                "winning_source_key": str(r[3]),
                "confidence": int(r[4]),
                "is_hub": bool(r[5]),
                "entity_slug": str(r[6]),
                "display_name": str(r[7]),
                "category": str(r[8]),
                "risk_tier": str(r[9]),
                "base_risk_score": int(r[10]),
            }
            for r in rows
        ]

    def get_attribution_stats(self, chain_id: int) -> Dict[str, int]:
        e_cnt = self._conn.execute("SELECT COUNT(*) FROM entities").fetchone()[0]
        a_cnt = self._conn.execute(
            "SELECT COUNT(*) FROM entity_addresses WHERE chain_id = ?", (chain_id,)
        ).fetchone()[0]
        s_cnt = self._conn.execute(
            "SELECT COUNT(*) FROM label_assertions WHERE chain_id = ? AND is_active = 1", (chain_id,)
        ).fetchone()[0]
        return {
            "entities_count": int(e_cnt),
            "labeled_addresses_count": int(a_cnt),
            "active_assertions_count": int(s_cnt),
        }
