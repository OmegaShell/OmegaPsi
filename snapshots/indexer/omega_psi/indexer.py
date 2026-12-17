"""Coordinated Historical Backfill and Live Indexer with non-overlapping Anchor split."""

from __future__ import annotations

from concurrent.futures import Future, ThreadPoolExecutor
import json
import os
import sys
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Dict, List, Optional, Sequence, Tuple

from .adapter import ChainAdapter
from .models import AssetSpec, BlockBundle, StreamType
from .publication import PublicationControlStore, PublicationPipeline


@dataclass
class IndexerMetrics:
    """Observable operational metrics written atomically for monitoring."""

    internal_chain_id: int
    asset_id: int
    anchor_block: int
    first_relevant_block: Optional[int]
    live_cursor: Optional[int]
    backfill_cursor: Optional[int]
    node_head_height: int
    node_solidified_height: int
    live_batches_published: int = 0
    backfill_batches_published: int = 0
    last_error: Optional[str] = None
    modern_backfill_cursor: Optional[int] = None
    modern_shard_cursors: Dict[str, Optional[int]] = field(default_factory=dict)


class IndexerCoordinator:
    """Runs Live Indexer (anchor -> solidified) and Backfill (first -> anchor-1) independently.

    Live indexing takes priority and never waits for historical backfill completion.
    Splits historical backfill into:
      - early shard (""): [first_relevant_block .. modern_backfill_start - 1]
      - 1..K modern sub-shards ("modern", "modern_1", ...): [modern_backfill_start .. anchor_block - 1]
    and supports multiple parallel prefetch-overlapped backfill worker threads.
    """

    def __init__(
        self,
        *,
        adapter: ChainAdapter,
        asset: AssetSpec,
        control: PublicationControlStore,
        pipeline: PublicationPipeline,
        anchor_block: int,
        batch_size: int = 100,
        live_min_batch_blocks: int = 1,
        backfill_every_n_steps: int = 1,
        modern_backfill_start: Optional[int] = None,
        modern_batch_size: Optional[int] = None,
        modern_first: bool = False,
        modern_shards: int = 1,
        backfill_workers: int = 1,
        status_file: Optional[Path] = None,
    ) -> None:
        if anchor_block < 0 or batch_size < 1 or live_min_batch_blocks < 1 or backfill_every_n_steps < 1:
            raise ValueError("Invalid anchor_block, batch_size, live_min_batch_blocks, or backfill_every_n_steps")
        if modern_backfill_start is not None and modern_backfill_start < 0:
            raise ValueError("Invalid modern_backfill_start")
        if modern_batch_size is not None and modern_batch_size < 1:
            raise ValueError("Invalid modern_batch_size")
        if modern_shards < 1 or backfill_workers < 1:
            raise ValueError("modern_shards and backfill_workers must be >= 1")
        self._adapter = adapter
        self._asset = asset
        self._control = control
        self._pipeline = pipeline
        self._anchor_block = anchor_block
        self._batch_size = batch_size
        self._live_min_batch_blocks = min(live_min_batch_blocks, batch_size)
        self._backfill_every_n_steps = backfill_every_n_steps
        self._modern_backfill_start = modern_backfill_start
        self._modern_batch_size = modern_batch_size or batch_size
        self._modern_first = bool(modern_first)
        self._modern_shards = int(modern_shards)
        self._backfill_workers = int(backfill_workers)
        self._step_counter = 0
        self._shard_turn = 0
        self._status_file = Path(status_file) if status_file else None
        self._live_batches = 0
        self._backfill_batches = 0
        self._metrics_lock = threading.Lock()
        self._claim_lock = threading.Lock()
        self._claimed_shards: set[str] = set()
        self._last_head_h = 0
        self._last_solid_h = 0
        self._last_error: Optional[str] = None

    def _modern_shard_enabled(self) -> bool:
        first_block = self._asset.first_relevant_block
        return (
            first_block is not None
            and self._modern_backfill_start is not None
            and first_block < self._modern_backfill_start < self._anchor_block
        )

    def _modern_shard_names(self) -> List[str]:
        if not self._modern_shard_enabled():
            return []
        return ["modern" if i == 0 else f"modern_{i}" for i in range(self._modern_shards)]

    def _backfill_shard_specs(self) -> List[Tuple[str, int, int, int]]:
        """Return active backfill shards as (stream_name, min_height, max_height, batch_size)."""
        first_block = self._asset.first_relevant_block
        if first_block is None or first_block >= self._anchor_block:
            return []
        max_backfill = self._anchor_block - 1
        if self._modern_shard_enabled():
            assert self._modern_backfill_start is not None
            early = ("", first_block, self._modern_backfill_start - 1, self._batch_size)
            m_start = self._modern_backfill_start
            total_modern = max_backfill - m_start + 1
            n_shards = min(self._modern_shards, total_modern)
            step = total_modern // n_shards
            modern_list: List[Tuple[str, int, int, int]] = []
            for i in range(n_shards):
                s_min = m_start + i * step
                s_max = max_backfill if i == n_shards - 1 else (s_min + step - 1)
                s_name = "modern" if i == 0 else f"modern_{i}"
                modern_list.append((s_name, s_min, s_max, self._modern_batch_size))
            return [*modern_list, early] if self._modern_first else [early, *modern_list]
        return [("", first_block, max_backfill, self._batch_size)]

    def _write_status_atomic(self, metrics: IndexerMetrics) -> None:
        if self._status_file is None:
            return
        self._status_file.parent.mkdir(parents=True, exist_ok=True)
        tmp = self._status_file.with_suffix(".tmp")
        payload = json.dumps(
            {
                "internal_chain_id": metrics.internal_chain_id,
                "asset_id": metrics.asset_id,
                "anchor_block": metrics.anchor_block,
                "first_relevant_block": metrics.first_relevant_block,
                "live_cursor": metrics.live_cursor,
                "backfill_cursor": metrics.backfill_cursor,
                "modern_backfill_cursor": metrics.modern_backfill_cursor,
                "modern_shard_cursors": metrics.modern_shard_cursors,
                "parallel_backfill_workers": self._backfill_workers,
                "node_head_height": metrics.node_head_height,
                "node_solidified_height": metrics.node_solidified_height,
                "live_batches_published": metrics.live_batches_published,
                "backfill_batches_published": metrics.backfill_batches_published,
                "last_error": metrics.last_error,
                "updated_at_epoch": int(time.time()),
            },
            indent=2,
            sort_keys=True,
        ).encode("utf-8")
        with open(tmp, "wb") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self._status_file)

    def _build_and_record_metrics(
        self,
        *,
        head_h: Optional[int] = None,
        solid_h: Optional[int] = None,
        last_error: Optional[str] = None,
        clear_error: bool = False,
    ) -> IndexerMetrics:
        cid = self._adapter.chain_spec.internal_chain_id
        live_cursor = self._control.get_checkpoint(cid, self._asset.asset_id, StreamType.LIVE)
        backfill_cursor = self._control.get_checkpoint(cid, self._asset.asset_id, StreamType.BACKFILL)
        shard_cursors: Dict[str, Optional[int]] = {}
        for sname in self._modern_shard_names():
            shard_cursors[sname] = self._control.get_checkpoint(
                cid, self._asset.asset_id, StreamType.BACKFILL, stream_name=sname
            )
        modern_cursor = shard_cursors.get("modern")
        with self._metrics_lock:
            if head_h is not None:
                self._last_head_h = head_h
            if solid_h is not None:
                self._last_solid_h = solid_h
            if clear_error:
                self._last_error = None
            elif last_error is not None:
                self._last_error = last_error
            metrics = IndexerMetrics(
                internal_chain_id=cid,
                asset_id=self._asset.asset_id,
                anchor_block=self._anchor_block,
                first_relevant_block=self._asset.first_relevant_block,
                live_cursor=live_cursor,
                backfill_cursor=backfill_cursor,
                modern_backfill_cursor=modern_cursor,
                modern_shard_cursors=shard_cursors,
                node_head_height=self._last_head_h,
                node_solidified_height=self._last_solid_h,
                live_batches_published=self._live_batches,
                backfill_batches_published=self._backfill_batches,
                last_error=self._last_error,
            )
            self._write_status_atomic(metrics)
            return metrics

    def next_live_range(self, solidified_height: int) -> Optional[tuple[int, int]]:
        """Compute next non-overlapping live batch [start, end] <= solidified_height."""
        cid = self._adapter.chain_spec.internal_chain_id
        ckpt = self._control.get_checkpoint(cid, self._asset.asset_id, StreamType.LIVE)
        start = self._anchor_block if ckpt is None else ckpt + 1
        if start > solidified_height:
            return None
        available = solidified_height - start + 1
        if available < self._live_min_batch_blocks:
            return None
        end = min(solidified_height, start + self._batch_size - 1)
        return start, end

    def _next_unfilled_window(
        self,
        *,
        stream_name: str,
        min_height: int,
        max_height: int,
        batch_size: int,
        published_ranges: Sequence[Tuple[int, int]],
        min_start_override: Optional[int] = None,
    ) -> Optional[tuple[int, int]]:
        if min_height > max_height:
            return None
        cid = self._adapter.chain_spec.internal_chain_id
        ckpt = self._control.get_checkpoint(
            cid,
            self._asset.asset_id,
            StreamType.BACKFILL,
            stream_name=stream_name if self._modern_shard_enabled() else None,
        )
        start = min_height if ckpt is None else max(min_height, ckpt + 1)
        if min_start_override is not None:
            start = max(start, min_start_override)
        cap = max_height
        for s, e in published_ranges:
            if e < start:
                continue
            if s <= start <= e:
                start = e + 1
                continue
            if s > start:
                cap = min(cap, s - 1)
                break
        if start > cap:
            return None
        end = min(cap, start + batch_size - 1)
        return start, end

    def next_backfill_range(self, *, stream_name: Optional[str] = None) -> Optional[tuple[int, int]]:
        """Compute next non-overlapping backfill batch in [first_relevant_block, anchor_block - 1]."""
        shards = self._backfill_shard_specs()
        if not shards:
            return None
        cid = self._adapter.chain_spec.internal_chain_id
        published = self._control.get_published_ranges(cid, self._asset.asset_id)
        for sname, min_h, max_h, bsz in shards:
            if stream_name is not None and sname != stream_name:
                continue
            rng = self._next_unfilled_window(
                stream_name=sname,
                min_height=min_h,
                max_height=max_h,
                batch_size=bsz,
                published_ranges=published,
            )
            if rng is not None:
                return rng
        return None

    def _pick_next_backfill_task(
        self,
        *,
        turn: int,
        after_task: Optional[Tuple[str, int, int]] = None,
        preferred_shard: Optional[str] = None,
        exclusive_claim: bool = False,
    ) -> Optional[Tuple[str, int, int, int]]:
        """Pick (stream_name, range_start, range_end, next_turn) across active shards."""
        shards = self._backfill_shard_specs()
        if not shards:
            return None
        cid = self._adapter.chain_spec.internal_chain_id
        published = list(self._control.get_published_ranges(cid, self._asset.asset_id))
        min_overrides: Dict[str, int] = {}
        if after_task is not None:
            done_name, done_start, done_end = after_task
            min_overrides[done_name] = done_end + 1
            published.append((done_start, done_end))
            published.sort()

        n = len(shards)
        start_turn = 0 if self._modern_first else turn
        ordered_indices = [(start_turn + offset) % n for offset in range(n)]
        if preferred_shard is not None:
            pref_idx = [i for i, sp in enumerate(shards) if sp[0] == preferred_shard]
            other_idx = [i for i in ordered_indices if i not in pref_idx]
            ordered_indices = pref_idx + other_idx

        with self._claim_lock:
            for idx in ordered_indices:
                sname, min_h, max_h, bsz = shards[idx]
                if exclusive_claim and sname in self._claimed_shards:
                    continue
                rng = self._next_unfilled_window(
                    stream_name=sname,
                    min_height=min_h,
                    max_height=max_h,
                    batch_size=bsz,
                    published_ranges=published,
                    min_start_override=min_overrides.get(sname),
                )
                if rng is not None:
                    if exclusive_claim:
                        self._claimed_shards.add(sname)
                    next_t = 0 if self._modern_first else (idx + 1) % n
                    return sname, rng[0], rng[1], next_t
        return None

    def _release_shard_claim(self, sname: Optional[str]) -> None:
        if sname is None:
            return
        with self._claim_lock:
            self._claimed_shards.discard(sname)

    def step(self, *, run_backfill: bool = True) -> IndexerMetrics:
        """Recover unfinished work, prioritize one live batch, then optionally one backfill batch."""
        self._pipeline.recover_unfinished_batches()
        head_h, solid_h = self._adapter.get_head_and_solidified()

        live_rng = self.next_live_range(solid_h)
        if live_rng is not None:
            self._pipeline.ingest_range(
                stream_type=StreamType.LIVE,
                range_start=live_rng[0],
                range_end=live_rng[1],
            )
            with self._metrics_lock:
                self._live_batches += 1

        if run_backfill and (self._step_counter % self._backfill_every_n_steps == 0):
            task = self._pick_next_backfill_task(turn=self._shard_turn)
            if task is not None:
                sname, b_start, b_end, next_turn = task
                self._shard_turn = next_turn
                self._pipeline.ingest_range(
                    stream_type=StreamType.BACKFILL,
                    range_start=b_start,
                    range_end=b_end,
                    stream_name=sname or None,
                )
                with self._metrics_lock:
                    self._backfill_batches += 1
        self._step_counter += 1

        return self._build_and_record_metrics(head_h=head_h, solid_h=solid_h, clear_error=True)

    def run_async(
        self,
        *,
        poll_interval: float = 3.0,
        backlog_sleep: float = 0.25,
        backfill_sleep: float = 2.0,
        run_backfill: bool = True,
        stop_event: Optional[threading.Event] = None,
        on_metrics: Optional[Callable[[IndexerMetrics], None]] = None,
    ) -> None:
        """Run Live in a dedicated priority thread and Backfill in 1..N overlapped prefetch workers."""
        stop = stop_event or threading.Event()
        self._pipeline.recover_unfinished_batches()

        def emit(**kwargs: object) -> None:
            metrics = self._build_and_record_metrics(**kwargs)  # type: ignore[arg-type]
            if on_metrics is not None:
                on_metrics(metrics)

        def live_worker() -> None:
            while not stop.is_set():
                try:
                    head_h, solid_h = self._adapter.get_head_and_solidified()
                    live_rng = self.next_live_range(solid_h)
                    if live_rng is not None:
                        self._pipeline.ingest_range(
                            stream_type=StreamType.LIVE,
                            range_start=live_rng[0],
                            range_end=live_rng[1],
                        )
                        with self._metrics_lock:
                            self._live_batches += 1
                        emit(head_h=head_h, solid_h=solid_h, clear_error=True)
                        if backlog_sleep > 0:
                            stop.wait(backlog_sleep)
                    else:
                        emit(head_h=head_h, solid_h=solid_h, clear_error=True)
                        stop.wait(poll_interval)
                except Exception as exc:
                    if stop.is_set():
                        break
                    emit(last_error=f"live: {exc}")
                    print(
                        json.dumps({"stream": "live", "error": str(exc)}),
                        file=sys.stderr,
                        flush=True,
                    )
                    try:
                        self._pipeline.recover_unfinished_batches(stream_type=StreamType.LIVE)
                    except Exception:
                        pass
                    stop.wait(max(poll_interval, 5.0))

        def backfill_worker(worker_idx: int, preferred_shard: Optional[str]) -> None:
            turn = worker_idx
            prefetch_pool = ThreadPoolExecutor(
                max_workers=1, thread_name_prefix=f"omega-bf-prefetch-{worker_idx}"
            )
            prefetch_future: Optional[Future[List[BlockBundle]]] = None
            prefetch_key: Optional[Tuple[str, int, int]] = None
            req_solid = self._pipeline._require_solidified

            def clear_prefetch() -> None:
                nonlocal prefetch_future, prefetch_key
                if prefetch_future is not None:
                    try:
                        prefetch_future.result()
                    except Exception:
                        pass
                prefetch_future = None
                prefetch_key = None

            try:
                while not stop.is_set():
                    claimed_name: Optional[str] = None
                    try:
                        task = self._pick_next_backfill_task(
                            turn=turn,
                            preferred_shard=preferred_shard,
                            exclusive_claim=True,
                        )
                        if task is None:
                            clear_prefetch()
                            stop.wait(max(poll_interval, 5.0))
                            continue

                        sname, b_start, b_end, next_turn = task
                        claimed_name = sname
                        turn = next_turn

                        prefetched: Optional[List[BlockBundle]] = None
                        if prefetch_future is not None and prefetch_key == (sname, b_start, b_end):
                            try:
                                prefetched = prefetch_future.result()
                            except Exception:
                                prefetched = None
                            prefetch_future = None
                            prefetch_key = None
                        elif prefetch_future is not None:
                            clear_prefetch()

                        next_task = self._pick_next_backfill_task(
                            turn=turn,
                            after_task=(sname, b_start, b_end),
                            preferred_shard=sname,
                            exclusive_claim=False,
                        )

                        def schedule_next_prefetch() -> None:
                            nonlocal prefetch_future, prefetch_key
                            if stop.is_set() or next_task is None or prefetch_future is not None:
                                return
                            n_name, n_start, n_end, _ = next_task
                            if n_name != sname:
                                return
                            prefetch_key = (n_name, n_start, n_end)
                            prefetch_future = prefetch_pool.submit(
                                self._adapter.fetch_block_bundles,
                                n_start,
                                n_end,
                                require_solidified=req_solid,
                            )

                        self._pipeline.ingest_range(
                            stream_type=StreamType.BACKFILL,
                            range_start=b_start,
                            range_end=b_end,
                            stream_name=sname or None,
                            prefetched_bundles=prefetched,
                            on_fetched=schedule_next_prefetch,
                        )
                        with self._metrics_lock:
                            self._backfill_batches += 1
                            bf_count = self._backfill_batches
                        if bf_count % 100 == 0:
                            sealer = getattr(self._control, "seal_contiguous_ranges", None)
                            if callable(sealer):
                                try:
                                    sealer(
                                        self._adapter.chain_spec.internal_chain_id,
                                        self._asset.asset_id,
                                    )
                                except Exception:
                                    pass
                        emit(clear_error=True)
                        if backfill_sleep > 0:
                            stop.wait(backfill_sleep)
                    except Exception as exc:
                        clear_prefetch()
                        if stop.is_set():
                            break
                        emit(last_error=f"backfill[{worker_idx}]: {exc}")
                        print(
                            json.dumps({"stream": "backfill", "worker": worker_idx, "error": str(exc)}),
                            file=sys.stderr,
                            flush=True,
                        )
                        try:
                            self._pipeline.recover_unfinished_batches(stream_type=StreamType.BACKFILL)
                        except Exception:
                            pass
                        stop.wait(max(poll_interval, 5.0))
                    finally:
                        self._release_shard_claim(claimed_name)
            finally:
                clear_prefetch()
                prefetch_pool.shutdown(wait=True)

        threads: List[threading.Thread] = [
            threading.Thread(target=live_worker, name="omega-live-worker", daemon=False)
        ]
        if run_backfill:
            shard_specs = self._backfill_shard_specs()
            n_workers = min(self._backfill_workers, max(1, len(shard_specs)))
            for w_idx in range(n_workers):
                pref = shard_specs[w_idx][0] if w_idx < len(shard_specs) else None
                threads.append(
                    threading.Thread(
                        target=backfill_worker,
                        args=(w_idx, pref),
                        name=f"omega-backfill-worker-{w_idx}",
                        daemon=False,
                    )
                )
        for th in threads:
            th.start()
        for th in threads:
            th.join()
