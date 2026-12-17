"""Multi-chain ChainAdapter contract and TRON Native FullNode/Solidity implementation."""

from __future__ import annotations

import datetime
import http.client
import json
import re
import ssl
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from abc import ABC, abstractmethod
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Dict, List, Optional, Tuple

from .models import (
    AssetSpec,
    BlockBundle,
    BlockHeader,
    ChainIdentity,
    ChainSpec,
    LiveBalance,
    NormalizedTransfer,
    StreamType,
    TRON_MAINNET_CHAIN,
)
from .tron_codec import decode_trc20_transfers_from_tx_info, normalize_tron_address


class AdapterError(RuntimeError):
    """Base error for blockchain adapter communication failures."""


class AdapterIntegrityError(AdapterError):
    """Raised when node identity, parent-hash linkage, or finality check fails."""


class MissingReceiptError(AdapterIntegrityError):
    """Raised when a block contains smart-contract transactions lacking receipts."""


class _HttpStatusError(OSError):
    """Internal transport error carrying HTTP status and optional Retry-After delay."""

    def __init__(self, status: int, detail: str, retry_after: Optional[float] = None) -> None:
        super().__init__(f"HTTP {status}: {detail}")
        self.status = status
        self.retry_after = retry_after


_MAX_RESPONSE_BYTES = 32 * 1024 * 1024
_TRANSIENT_HTTP_CODES = frozenset((429, 502, 503, 504))
_LOOPBACK_HOSTS = frozenset(("127.0.0.1", "localhost", "::1"))


def _parse_retry_after(header_val: Optional[str]) -> Optional[float]:
    if not header_val:
        return None
    try:
        delay = float(header_val.strip())
    except ValueError:
        return None
    if delay < 0:
        return 0.0
    return min(delay, 10.0)


def _infer_source_label(url: str, *, role: str) -> str:
    parsed = urllib.parse.urlsplit(url)
    host = (parsed.hostname or "").lower()
    if host in _LOOPBACK_HOSTS:
        return f"tron-{role}-local"
    if host:
        return f"tron-{role}-remote:{host}"
    return f"tron-{role}-remote"


class _KeepAliveJsonTransport:
    """Thread-local HTTP/HTTPS keep-alive JSON POST transport with zero redirects."""

    def __init__(self) -> None:
        self._local = threading.local()
        self._ssl_ctx = ssl.create_default_context()

    def _pool(self) -> Dict[Tuple[str, str, int], http.client.HTTPConnection]:
        pool = getattr(self._local, "conns", None)
        if pool is None:
            pool = {}
            self._local.conns = pool
        return pool

    def _open_conn(
        self, scheme: str, host: str, port: int, timeout: float
    ) -> http.client.HTTPConnection:
        if scheme == "https":
            return http.client.HTTPSConnection(host, port, timeout=timeout, context=self._ssl_ctx)
        if scheme == "http":
            return http.client.HTTPConnection(host, port, timeout=timeout)
        raise AdapterError(f"Unsupported URL scheme: {scheme}")

    def close_thread_connections(self) -> None:
        pool = getattr(self._local, "conns", None)
        if not pool:
            return
        for conn in pool.values():
            try:
                conn.close()
            except Exception:
                pass
        pool.clear()

    def post_json(self, url: str, payload: Dict[str, Any], timeout: float) -> Any:
        parsed = urllib.parse.urlsplit(url)
        scheme = parsed.scheme.lower()
        host = parsed.hostname or ""
        if not host:
            raise AdapterError(f"Missing hostname in URL: {url}")
        port = parsed.port or (443 if scheme == "https" else 80)
        path = parsed.path or "/"
        if parsed.query:
            path = f"{path}?{parsed.query}"
        body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        headers = {
            "Host": parsed.netloc,
            "Content-Type": "application/json",
            "Accept": "application/json",
            "Connection": "keep-alive",
            "User-Agent": "OmegaPsi/0.4",
        }
        key = (scheme, host, port)
        pool = self._pool()

        for attempt in range(2):
            conn = pool.get(key)
            if conn is None:
                conn = self._open_conn(scheme, host, port, timeout)
                pool[key] = conn
            else:
                conn.timeout = timeout
            try:
                conn.request("POST", path, body=body, headers=headers)
                resp = conn.getresponse()
                raw = resp.read(_MAX_RESPONSE_BYTES + 1)
                if len(raw) > _MAX_RESPONSE_BYTES:
                    conn.close()
                    pool.pop(key, None)
                    raise AdapterError(f"Response exceeded 32 MiB limit from {url}")
                if 300 <= resp.status < 400:
                    raise AdapterError(f"Unexpected redirect ({resp.status}) from {url}")
                if resp.status < 200 or resp.status >= 300:
                    retry_after = _parse_retry_after(resp.getheader("Retry-After"))
                    detail = raw.decode("utf-8", errors="replace")[:300]
                    raise _HttpStatusError(resp.status, detail, retry_after=retry_after)
                return json.loads(raw.decode("utf-8"))
            except (http.client.HTTPException, ConnectionResetError, BrokenPipeError) as exc:
                try:
                    conn.close()
                except Exception:
                    pass
                pool.pop(key, None)
                if attempt == 0:
                    continue
                raise OSError(str(exc)) from exc


_DEFAULT_TRANSPORT = _KeepAliveJsonTransport()


def _default_http_post(url: str, payload: Dict[str, Any], timeout: float) -> Any:
    return _DEFAULT_TRANSPORT.post_json(url, payload, timeout)


class ChainAdapter(ABC):
    """Protocol-agnostic adapter contract for Multi-Chain Omega Psi ingestion."""

    @property
    @abstractmethod
    def chain_spec(self) -> ChainSpec:
        """Return the registered ChainSpec served by this adapter."""

    @abstractmethod
    def verify_node_identity(self) -> ChainIdentity:
        """Verify genesis block / chain identity against the registered ChainSpec."""

    @abstractmethod
    def get_head_and_solidified(self) -> Tuple[int, int]:
        """Return (head_height, solidified_height) from the node."""

    @abstractmethod
    def fetch_block_bundle(self, height: int, *, require_solidified: bool = True) -> BlockBundle:
        """Fetch and validate a single block and its required receipts."""

    def fetch_block_bundles(
        self, range_start: int, range_end: int, *, require_solidified: bool = True
    ) -> List[BlockBundle]:
        """Fetch an inclusive contiguous range of validated block bundles."""
        return [
            self.fetch_block_bundle(h, require_solidified=require_solidified)
            for h in range(range_start, range_end + 1)
        ]

    @abstractmethod
    def decode_asset_transfers(
        self,
        bundle: BlockBundle,
        asset: AssetSpec,
        *,
        batch_id: str,
        stream_type: StreamType,
    ) -> List[NormalizedTransfer]:
        """Decode all verified transfers for a registered asset within the block."""

    def decode_blacklist_events(
        self,
        bundle: BlockBundle,
        asset: AssetSpec,
    ) -> List[Any]:
        """Decode optional protocol-level blacklist mutations within the block."""
        return []

    @abstractmethod
    def get_live_token_balance(self, address: str, asset: AssetSpec) -> LiveBalance:
        """Query current token balance directly from the local node."""


class TronNativeAdapter(ChainAdapter):
    """Direct FullNode/Solidity HTTP adapter for TRON Mainnet.

    Separates unconfirmed head queries (port 8090) from solidified queries (port 8091),
    reuses HTTP keep-alive connections, retries transient transport/429 errors, and
    verifies receipt completeness for smart-contract transactions.
    """

    SMART_CONTRACT_TYPES = frozenset(("TriggerSmartContract", "CreateSmartContract"))

    def __init__(
        self,
        *,
        fullnode_url: str = "http://127.0.0.1:8090",
        solidity_url: str = "http://127.0.0.1:8091",
        chain_spec: ChainSpec = TRON_MAINNET_CHAIN,
        timeout_seconds: float = 10.0,
        http_post: Optional[Callable[[str, Dict[str, Any], float], Any]] = None,
        max_retries: int = 3,
        retry_backoff_seconds: float = 0.5,
        fetch_workers: Optional[int] = None,
        source_label: Optional[str] = None,
    ) -> None:
        if max_retries < 0 or retry_backoff_seconds < 0:
            raise ValueError("max_retries and retry_backoff_seconds must be non-negative")
        self._fullnode_url = fullnode_url.rstrip("/")
        self._solidity_url = solidity_url.rstrip("/")
        self._chain_spec = chain_spec
        self._timeout = timeout_seconds
        self._custom_http_post = http_post is not None
        self._http_post = http_post or _default_http_post
        self._max_retries = max_retries
        self._retry_backoff = retry_backoff_seconds
        if fetch_workers is None:
            self._fetch_workers = 1 if self._custom_http_post else 4
        else:
            if fetch_workers < 1:
                raise ValueError("fetch_workers must be >= 1")
            self._fetch_workers = fetch_workers
        self._solidity_source = source_label or _infer_source_label(
            self._solidity_url, role="solidity"
        )
        self._fullnode_source = source_label or _infer_source_label(
            self._fullnode_url, role="fullnode"
        )
        self._identity_lock = threading.RLock()
        self._identity_verified = False
        self._node_version: Optional[str] = None
        self._solid_lock = threading.Lock()
        self._cached_solidified_height: Optional[int] = None
        self._executor: Optional[ThreadPoolExecutor] = (
            ThreadPoolExecutor(max_workers=self._fetch_workers, thread_name_prefix="tron-rpc")
            if self._fetch_workers > 1
            else None
        )

    def close(self) -> None:
        """Shut down persistent RPC worker pool cleanly."""
        if self._executor is not None:
            self._executor.shutdown(wait=False)
            self._executor = None

    @property
    def chain_spec(self) -> ChainSpec:
        return self._chain_spec

    def _post(self, base_url: str, path: str, payload: Dict[str, Any]) -> Any:
        url = f"{base_url}{path}"
        last_exc: Optional[Exception] = None
        for attempt in range(self._max_retries + 1):
            try:
                return self._http_post(url, payload, self._timeout)
            except _HttpStatusError as exc:
                last_exc = exc
                if exc.status not in _TRANSIENT_HTTP_CODES or attempt >= self._max_retries:
                    raise AdapterError(f"TRON node request failed at {url}: {exc}") from exc
                delay = exc.retry_after if exc.retry_after is not None else (
                    self._retry_backoff * (2**attempt)
                )
            except urllib.error.HTTPError as exc:
                last_exc = exc
                if exc.code not in _TRANSIENT_HTTP_CODES or attempt >= self._max_retries:
                    raise AdapterError(f"TRON node request failed at {url}: {exc}") from exc
                delay = self._retry_backoff * (2**attempt)
            except (OSError, urllib.error.URLError) as exc:
                last_exc = exc
                if attempt >= self._max_retries:
                    raise AdapterError(f"TRON node request failed at {url}: {exc}") from exc
                delay = self._retry_backoff * (2**attempt)
            except (ValueError, TypeError) as exc:
                raise AdapterError(f"TRON node request failed at {url}: {exc}") from exc

            if delay > 0:
                time.sleep(delay)
        raise AdapterError(f"TRON node request failed at {url}: {last_exc}")

    @staticmethod
    def _parse_block_header(
        raw_block: Dict[str, Any],
        *,
        expected_height: int,
        internal_chain_id: int,
        is_solidified: bool,
    ) -> BlockHeader:
        if not isinstance(raw_block, dict) or not raw_block.get("blockID"):
            raise AdapterIntegrityError(f"Missing blockID for height {expected_height}")
        block_hash = str(raw_block["blockID"]).lower()
        if not re.fullmatch(r"[0-9a-f]{64}", block_hash):
            raise AdapterIntegrityError(f"Malformed TRON blockID: {block_hash!r}")

        header_raw = raw_block.get("block_header", {}).get("raw_data", {})
        actual_height = int(header_raw.get("number", 0))
        if actual_height != expected_height:
            raise AdapterIntegrityError(
                f"Requested height {expected_height}, node returned {actual_height}"
            )
        parent_hash = str(header_raw.get("parentHash", "")).lower()
        timestamp_ms = int(header_raw.get("timestamp", 0))
        txs = raw_block.get("transactions") or []
        if not isinstance(txs, list):
            raise AdapterIntegrityError("Block transactions field must be a list")

        return BlockHeader(
            internal_chain_id=internal_chain_id,
            height=actual_height,
            block_hash=block_hash,
            parent_hash=parent_hash,
            timestamp_ms=timestamp_ms,
            is_solidified=is_solidified,
            tx_count=len(txs),
        )

    @staticmethod
    def _has_smart_contract_tx(txs: Tuple[Dict[str, Any], ...]) -> bool:
        for tx in txs:
            contracts = tx.get("raw_data", {}).get("contract") or ()
            if contracts and contracts[0].get("type") in TronNativeAdapter.SMART_CONTRACT_TYPES:
                return True
        return False

    def verify_node_identity(self) -> ChainIdentity:
        genesis = self._post(self._solidity_url, "/walletsolidity/getblockbynum", {"num": 0})
        header = self._parse_block_header(
            genesis,
            expected_height=0,
            internal_chain_id=self._chain_spec.internal_chain_id,
            is_solidified=True,
        )
        if header.block_hash != self._chain_spec.genesis_hash.lower():
            raise AdapterIntegrityError(
                f"Genesis mismatch: expected {self._chain_spec.genesis_hash}, got {header.block_hash}"
            )
        node_ver: Optional[str] = None
        try:
            info = self._post(self._fullnode_url, "/wallet/getnodeinfo", {})
            if isinstance(info, dict):
                cfg_info = info.get("configNodeInfo") or {}
                raw_ver = cfg_info.get("codeVersion")
                if raw_ver:
                    node_ver = str(raw_ver)
        except AdapterError:
            node_ver = None

        with self._identity_lock:
            self._node_version = node_ver
            self._identity_verified = True
        return ChainIdentity(
            chain_key=self._chain_spec.chain_key,
            protocol_chain_id=self._chain_spec.protocol_chain_id,
            genesis_hash=header.block_hash,
            node_version=node_ver,
        )

    def _ensure_identity(self) -> None:
        if self._identity_verified:
            return
        with self._identity_lock:
            if not self._identity_verified:
                self.verify_node_identity()

    def get_head_and_solidified(self) -> Tuple[int, int]:
        self._ensure_identity()
        head_raw = self._post(self._fullnode_url, "/wallet/getnowblock", {})
        solid_raw = self._post(self._solidity_url, "/walletsolidity/getnowblock", {})
        head_height = int(head_raw.get("block_header", {}).get("raw_data", {}).get("number", -1))
        solid_height = int(solid_raw.get("block_header", {}).get("raw_data", {}).get("number", -1))
        if head_height < 0 or solid_height < 0 or solid_height > head_height:
            raise AdapterIntegrityError(
                f"Inconsistent TRON heights: head={head_height}, solidified={solid_height}"
            )
        with self._solid_lock:
            if self._cached_solidified_height is None or solid_height > self._cached_solidified_height:
                self._cached_solidified_height = solid_height
        return head_height, solid_height

    def _ensure_solidified_up_to(self, target_height: int) -> None:
        with self._solid_lock:
            cached = self._cached_solidified_height
        if cached is not None and target_height <= cached:
            return
        _, solid_height = self.get_head_and_solidified()
        if target_height > solid_height:
            raise AdapterIntegrityError(
                f"Block {target_height} is above solidified height {solid_height}"
            )

    def _fetch_block_validated(self, height: int, *, require_solidified: bool) -> BlockBundle:
        base = self._solidity_url if require_solidified else self._fullnode_url
        block_path = "/walletsolidity/getblockbynum" if require_solidified else "/wallet/getblockbynum"
        info_path = (
            "/walletsolidity/gettransactioninfobyblocknum"
            if require_solidified
            else "/wallet/gettransactioninfobyblocknum"
        )

        raw_block = self._post(base, block_path, {"num": height})
        header = self._parse_block_header(
            raw_block,
            expected_height=height,
            internal_chain_id=self._chain_spec.internal_chain_id,
            is_solidified=require_solidified,
        )
        txs = tuple(raw_block.get("transactions") or ())
        if not txs or not self._has_smart_contract_tx(txs):
            return BlockBundle(header=header, raw_transactions=txs, raw_receipts=())

        raw_infos = self._post(base, info_path, {"num": height})
        if not isinstance(raw_infos, list):
            raise MissingReceiptError(
                f"Expected receipt list for block {height}, got {type(raw_infos).__name__}"
            )

        receipt_by_txid: Dict[str, Dict[str, Any]] = {}
        for info in raw_infos:
            if not isinstance(info, dict) or not info.get("id"):
                raise MissingReceiptError(f"Malformed TransactionInfo entry in block {height}")
            txid = str(info["id"]).lower()
            receipt_by_txid[txid] = info

        # Enforce receipt completeness for every smart-contract execution in the block.
        for tx in txs:
            txid = str(tx.get("txID", "")).lower()
            contracts = tx.get("raw_data", {}).get("contract") or []
            contract_type = contracts[0].get("type") if contracts else None
            if contract_type in self.SMART_CONTRACT_TYPES and txid not in receipt_by_txid:
                raise MissingReceiptError(
                    f"Missing TransactionInfo receipt for smart-contract tx {txid} at block {height}"
                )

        return BlockBundle(
            header=header,
            raw_transactions=txs,
            raw_receipts=tuple(raw_infos),
        )

    def fetch_block_bundle(self, height: int, *, require_solidified: bool = True) -> BlockBundle:
        if height < 0:
            raise ValueError("Block height must be non-negative")
        self._ensure_identity()
        if require_solidified:
            self._ensure_solidified_up_to(height)
        return self._fetch_block_validated(height, require_solidified=require_solidified)

    def fetch_block_bundles(
        self, range_start: int, range_end: int, *, require_solidified: bool = True
    ) -> List[BlockBundle]:
        if range_start < 0 or range_end < range_start:
            raise ValueError(f"Invalid block range: {range_start}..{range_end}")
        self._ensure_identity()
        if require_solidified:
            self._ensure_solidified_up_to(range_end)

        heights = list(range(range_start, range_end + 1))
        if self._executor is None or len(heights) <= 1:
            return [
                self._fetch_block_validated(h, require_solidified=require_solidified)
                for h in heights
            ]

        return list(
            self._executor.map(
                lambda h: self._fetch_block_validated(h, require_solidified=require_solidified),
                heights,
            )
        )

    def decode_asset_transfers(
        self,
        bundle: BlockBundle,
        asset: AssetSpec,
        *,
        batch_id: str,
        stream_type: StreamType,
    ) -> List[NormalizedTransfer]:
        if asset.internal_chain_id != self._chain_spec.internal_chain_id:
            raise ValueError(
                f"Asset chain {asset.internal_chain_id} does not match {self._chain_spec.internal_chain_id}"
            )
        if not bundle.raw_transactions:
            return []

        receipt_by_txid: Dict[str, Dict[str, Any]] = {
            str(info["id"]).lower(): info for info in bundle.raw_receipts if info.get("id")
        }

        transfers: List[NormalizedTransfer] = []
        source_label = self._solidity_source if bundle.header.is_solidified else self._fullnode_source
        for tx_index, tx in enumerate(bundle.raw_transactions):
            txid = str(tx.get("txID", "")).lower()
            info = receipt_by_txid.get(txid)
            if info is None:
                continue
            decoded = decode_trc20_transfers_from_tx_info(
                tx_info=info,
                block_header=bundle.header,
                tx_index=tx_index,
                asset=asset,
                batch_id=batch_id,
                stream_type=stream_type,
                source_provenance=source_label,
            )
            transfers.extend(decoded)
        return transfers

    def decode_blacklist_events(
        self,
        bundle: BlockBundle,
        asset: AssetSpec,
    ) -> List[Any]:
        from .tron_codec import decode_usdt_blacklist_events_from_tx_info

        if asset.internal_chain_id != self._chain_spec.internal_chain_id or not bundle.raw_transactions:
            return []
        receipt_by_txid: Dict[str, Dict[str, Any]] = {
            str(info["id"]).lower(): info for info in bundle.raw_receipts if info.get("id")
        }
        events: List[Any] = []
        for tx in bundle.raw_transactions:
            txid = str(tx.get("txID", "")).lower()
            info = receipt_by_txid.get(txid)
            if info is None:
                continue
            events.extend(
                decode_usdt_blacklist_events_from_tx_info(
                    tx_info=info,
                    block_header=bundle.header,
                    asset=asset,
                )
            )
        return events

    def get_live_token_balance(self, address: str, asset: AssetSpec) -> LiveBalance:
        self._ensure_identity()
        addr_b58, addr_hex20 = normalize_tron_address(address)
        _, solid_height = self.get_head_and_solidified()
        payload = {
            "owner_address": addr_b58,
            "contract_address": asset.contract_canonical,
            "function_selector": "balanceOf(address)",
            "parameter": addr_hex20.zfill(64),
            "visible": True,
        }
        resp = self._post(self._solidity_url, "/walletsolidity/triggerconstantcontract", payload)
        if not isinstance(resp, dict) or not resp.get("result", {}).get("result"):
            raise AdapterError(f"triggerconstantcontract failed for {addr_b58}")
        const_res = resp.get("constant_result") or []
        if not const_res or not re.fullmatch(r"[0-9a-fA-F]{64}", str(const_res[0])):
            raise AdapterError("Invalid ABI uint256 constant_result from TRON node")
        raw_amount = int(str(const_res[0]), 16)
        return LiveBalance(
            chain_key=self._chain_spec.chain_key,
            address=addr_b58,
            asset_symbol=asset.symbol,
            contract=asset.contract_canonical,
            raw_amount=raw_amount,
            decimals=asset.decimals,
            block_height=solid_height,
            is_solidified=True,
            source=self._solidity_source,
            retrieved_at_utc=datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
        )
