"""Deterministic Multi-Hop Haircut Risk Engine (KYA & KYT) for Omega Psi."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple

ILLICIT_CATEGORY_WEIGHTS: Dict[str, float] = {
    "sanctioned": 1.00,
    "tether_blacklist": 0.95,
    "scam": 0.85,
    "mixer": 0.75,
}

SERVICE_CATEGORIES = frozenset({"exchange", "dex", "bridge", "merchant"})


def score_to_risk_tier(score: int, *, is_verified_service: bool = False) -> str:
    """Map a 0..100 numeric risk score into a standardized risk tier."""
    if score >= 75:
        return "critical"
    if score >= 45:
        return "high"
    if score >= 15:
        return "medium"
    if score > 0:
        return "low"
    return "trusted" if is_verified_service else "minimal"


@dataclass(frozen=True)
class ExposureHit:
    """Individual attributed counterparty or multi-hop path contributing to exposure."""

    direction: str  # "self" | "in" | "out"
    hop: int
    address: str
    entity_slug: str
    display_name: str
    category: str
    role: str
    is_hub: bool
    confidence: int
    flow_share_pct: float
    weighted_risk_pct: float


@dataclass(frozen=True)
class KyaAssessment:
    """Know-Your-Address (KYA) risk assessment produced by Haircut multi-hop propagation."""

    address: str
    risk_score: int
    risk_tier: str
    direct_illicit_in_pct: float
    indirect_illicit_in_pct: float
    direct_illicit_out_pct: float
    indirect_illicit_out_pct: float
    service_exposure_pct: float
    max_hops_analyzed: int
    indicators: Tuple[str, ...] = field(default_factory=tuple)
    exposures: Tuple[ExposureHit, ...] = field(default_factory=tuple)


FrontierFetcher = Callable[[Sequence[str]], List[Tuple[str, str, int, int]]]
BulkLabelLookup = Callable[[Sequence[str]], Dict[str, Dict[str, Any]]]


def evaluate_address_kya(
    target_address: str,
    *,
    fetch_frontier_edges: FrontierFetcher,
    lookup_labels_bulk: BulkLabelLookup,
    max_depth: int = 3,
    hop_decay: float = 0.85,
    max_frontier_per_hop: int = 20,
    timeout_seconds: float = 10.0,
) -> KyaAssessment:
    """Compute multi-hop Haircut exposure & 0..100 risk score with exchange hub cutoffs."""
    if not 1 <= max_depth <= 3:
        raise ValueError("max_depth for KYA risk evaluation must be between 1 and 3")

    deadline = time.monotonic() + max(1.0, float(timeout_seconds))
    labels_cache: Dict[str, Optional[Dict[str, Any]]] = {}

    def _get_labels(addrs: Sequence[str]) -> Dict[str, Optional[Dict[str, Any]]]:
        missing = [a for a in set(addrs) if a and a not in labels_cache]
        if missing:
            fetched = lookup_labels_bulk(missing)
            for a in missing:
                labels_cache[a] = fetched.get(a)
        return {a: labels_cache.get(a) for a in addrs}

    self_map = _get_labels([target_address])
    self_resolved = self_map.get(target_address)

    indicators: List[str] = []
    hits: List[ExposureHit] = []
    self_illicit_floor = 0
    is_verified_service = False
    target_is_hub = False

    if self_resolved is not None:
        ent = self_resolved.get("entity") or {}
        cat = str(ent.get("category") or "unknown").lower()
        disp = str(ent.get("display_name") or ent.get("slug") or target_address)
        slug = str(ent.get("slug") or "unknown")
        role = str(self_resolved.get("role") or "unknown")
        conf = int(self_resolved.get("confidence", 0))
        base_sc = int(ent.get("base_risk_score", 0))
        target_is_hub = bool(self_resolved.get("is_hub", False))
        if cat in ILLICIT_CATEGORY_WEIGHTS:
            self_illicit_floor = max(
                base_sc, int(round(ILLICIT_CATEGORY_WEIGHTS[cat] * 100))
            )
            indicators.append(
                f"Address is directly attributed to {disp} ({cat}, confidence {conf}%)"
            )
            hits.append(
                ExposureHit(
                    direction="self",
                    hop=0,
                    address=target_address,
                    entity_slug=slug,
                    display_name=disp,
                    category=cat,
                    role=role,
                    is_hub=target_is_hub,
                    confidence=conf,
                    flow_share_pct=100.0,
                    weighted_risk_pct=float(self_illicit_floor),
                )
            )
        elif cat in SERVICE_CATEGORIES or target_is_hub:
            is_verified_service = True
            indicators.append(
                f"Address belongs to verified {cat} infrastructure hub: {disp} (role: {role})"
            )

    # Infrastructure hubs (exchanges, DEX pools, token contracts, burn addresses) pool funds
    # across millions of unrelated users; do not propagate multi-hop user taint across them.
    if target_is_hub and self_illicit_floor == 0:
        return KyaAssessment(
            address=target_address,
            risk_score=0,
            risk_tier="trusted",
            direct_illicit_in_pct=0.0,
            indirect_illicit_in_pct=0.0,
            direct_illicit_out_pct=0.0,
            indirect_illicit_out_pct=0.0,
            service_exposure_pct=100.0,
            max_hops_analyzed=0,
            indicators=tuple(indicators),
            exposures=tuple(hits),
        )

    edges_by_frontier_key: Dict[Tuple[str, ...], List[Tuple[str, str, int, int]]] = {}

    def _fetch_edges(nodes: Sequence[str]) -> List[Tuple[str, str, int, int]]:
        key = tuple(sorted(set(nodes))[:max_frontier_per_hop])
        if not key:
            return []
        if key not in edges_by_frontier_key:
            edges_by_frontier_key[key] = fetch_frontier_edges(key)
        return edges_by_frontier_key[key]

    # Backward (Source of Funds: u -> v)
    in_mass: Dict[str, float] = {target_address: 1.0}
    in_frontier: List[str] = [target_address]
    in_visited: Set[str] = {target_address}

    direct_in_taint = 0.0
    indirect_in_taint = 0.0
    service_in_share = 0.0
    hops_completed = 0

    for hop in range(1, max_depth + 1):
        if not in_frontier or time.monotonic() >= deadline:
            break
        hops_completed = max(hops_completed, hop)
        edges = _fetch_edges(in_frontier)
        frontier_set = set(in_frontier)
        incoming_by_dst: Dict[str, List[Tuple[str, int]]] = {}
        for u, v, raw_amt, _cnt in edges:
            if raw_amt <= 0 or u == v:
                continue
            if v in frontier_set:
                incoming_by_dst.setdefault(v, []).append((u, raw_amt))

        candidate_senders = sorted(
            {u for pairs in incoming_by_dst.values() for u, _ in pairs}
        )
        lbls = _get_labels(candidate_senders)
        next_mass: Dict[str, float] = {}
        decay = 1.0 if hop == 1 else (hop_decay ** (hop - 1))

        for dst, pairs in incoming_by_dst.items():
            dst_mass = in_mass.get(dst, 0.0)
            if dst_mass <= 1e-6:
                continue
            total_in = sum(amt for _, amt in pairs)
            if total_in <= 0:
                continue
            for src, amt in pairs:
                share = dst_mass * (amt / total_in)
                if share <= 1e-6:
                    continue
                res = lbls.get(src)
                if res is not None:
                    ent = res.get("entity") or {}
                    cat = str(ent.get("category") or "unknown").lower()
                    disp = str(ent.get("display_name") or ent.get("slug") or src)
                    slug = str(ent.get("slug") or "unknown")
                    role = str(res.get("role") or "unknown")
                    conf = int(res.get("confidence", 0))
                    is_hub = bool(res.get("is_hub", False))
                    if cat in ILLICIT_CATEGORY_WEIGHTS:
                        weight = max(
                            ILLICIT_CATEGORY_WEIGHTS[cat],
                            int(ent.get("base_risk_score", 0)) / 100.0,
                        )
                        weighted = share * weight * decay
                        if hop == 1:
                            direct_in_taint += weighted
                        else:
                            indirect_in_taint += weighted
                        hits.append(
                            ExposureHit(
                                direction="in",
                                hop=hop,
                                address=src,
                                entity_slug=slug,
                                display_name=disp,
                                category=cat,
                                role=role,
                                is_hub=is_hub,
                                confidence=conf,
                                flow_share_pct=round(share * 100.0, 2),
                                weighted_risk_pct=round(weighted * 100.0, 2),
                            )
                        )
                        continue
                    if cat in SERVICE_CATEGORIES and hop == 1:
                        service_in_share += share
                    if is_hub:
                        continue

                if src not in in_visited:
                    next_mass[src] = next_mass.get(src, 0.0) + share

        ranked_next = sorted(next_mass.items(), key=lambda kv: kv[1], reverse=True)[:max_frontier_per_hop]
        in_frontier = [addr for addr, _ in ranked_next]
        in_visited.update(in_frontier)
        in_mass = dict(ranked_next)

    # Forward (Destination of Funds: u -> v)
    out_mass: Dict[str, float] = {target_address: 1.0}
    out_frontier: List[str] = [target_address]
    out_visited: Set[str] = {target_address}

    direct_out_taint = 0.0
    indirect_out_taint = 0.0

    for hop in range(1, max_depth + 1):
        if not out_frontier or time.monotonic() >= deadline:
            break
        hops_completed = max(hops_completed, hop)
        edges = _fetch_edges(out_frontier)
        frontier_set = set(out_frontier)
        outgoing_by_src: Dict[str, List[Tuple[str, int]]] = {}
        for u, v, raw_amt, _cnt in edges:
            if raw_amt <= 0 or u == v:
                continue
            if u in frontier_set:
                outgoing_by_src.setdefault(u, []).append((v, raw_amt))

        candidate_receivers = sorted(
            {v for pairs in outgoing_by_src.values() for v, _ in pairs}
        )
        lbls = _get_labels(candidate_receivers)
        next_out_mass: Dict[str, float] = {}
        decay = 1.0 if hop == 1 else (hop_decay ** (hop - 1))

        for src, pairs in outgoing_by_src.items():
            src_mass = out_mass.get(src, 0.0)
            if src_mass <= 1e-6:
                continue
            total_out = sum(amt for _, amt in pairs)
            if total_out <= 0:
                continue
            for dst, amt in pairs:
                share = src_mass * (amt / total_out)
                if share <= 1e-6:
                    continue
                res = lbls.get(dst)
                if res is not None:
                    ent = res.get("entity") or {}
                    cat = str(ent.get("category") or "unknown").lower()
                    disp = str(ent.get("display_name") or ent.get("slug") or dst)
                    slug = str(ent.get("slug") or "unknown")
                    role = str(res.get("role") or "unknown")
                    conf = int(res.get("confidence", 0))
                    is_hub = bool(res.get("is_hub", False))
                    if cat in ILLICIT_CATEGORY_WEIGHTS:
                        weight = max(
                            ILLICIT_CATEGORY_WEIGHTS[cat],
                            int(ent.get("base_risk_score", 0)) / 100.0,
                        )
                        weighted = share * weight * decay
                        if hop == 1:
                            direct_out_taint += weighted
                        else:
                            indirect_out_taint += weighted
                        hits.append(
                            ExposureHit(
                                direction="out",
                                hop=hop,
                                address=dst,
                                entity_slug=slug,
                                display_name=disp,
                                category=cat,
                                role=role,
                                is_hub=is_hub,
                                confidence=conf,
                                flow_share_pct=round(share * 100.0, 2),
                                weighted_risk_pct=round(weighted * 100.0, 2),
                            )
                        )
                        continue
                    if is_hub:
                        continue

                if dst not in out_visited:
                    next_out_mass[dst] = next_out_mass.get(dst, 0.0) + share

        ranked_out_next = sorted(next_out_mass.items(), key=lambda kv: kv[1], reverse=True)[:max_frontier_per_hop]
        out_frontier = [addr for addr, _ in ranked_out_next]
        out_visited.update(out_frontier)
        out_mass = dict(ranked_out_next)

    direct_in_pct = min(100.0, round(direct_in_taint * 100.0, 2))
    indirect_in_pct = min(100.0, round(indirect_in_taint * 100.0, 2))
    direct_out_pct = min(100.0, round(direct_out_taint * 100.0, 2))
    indirect_out_pct = min(100.0, round(indirect_out_taint * 100.0, 2))
    svc_pct = min(100.0, round(service_in_share * 100.0, 2))

    sorted_hits = sorted(
        hits, key=lambda h: (h.weighted_risk_pct, h.flow_share_pct), reverse=True
    )
    for h in sorted_hits[:5]:
        if h.direction == "self":
            continue
        dir_label = "received from" if h.direction == "in" else "sent to"
        hop_label = "Direct (1-hop)" if h.hop == 1 else f"Indirect ({h.hop}-hop)"
        indicators.append(
            f"{hop_label}: {h.flow_share_pct:.2f}% {dir_label} {h.display_name} ({h.category})"
        )

    if svc_pct > 0 and not indicators:
        indicators.append(
            f"{svc_pct:.2f}% of incoming volume originated from verified exchange/service hubs"
        )

    combined_exposure = (
        (direct_in_pct + indirect_in_pct) * 1.15
        + (direct_out_pct + indirect_out_pct) * 0.85
    )
    computed_score = max(self_illicit_floor, int(round(min(100.0, combined_exposure))))
    risk_tier = score_to_risk_tier(
        computed_score, is_verified_service=is_verified_service
    )

    return KyaAssessment(
        address=target_address,
        risk_score=computed_score,
        risk_tier=risk_tier,
        direct_illicit_in_pct=direct_in_pct,
        indirect_illicit_in_pct=indirect_in_pct,
        direct_illicit_out_pct=direct_out_pct,
        indirect_illicit_out_pct=indirect_out_pct,
        service_exposure_pct=svc_pct,
        max_hops_analyzed=hops_completed,
        indicators=tuple(indicators),
        exposures=tuple(sorted_hits[:25]),
    )
