"""External (graceful-degradation) multiset intersection of two unordered streams.

The operator computes the multiset intersection (SQL ``INTERSECT ALL`` semantics)
of two input iterables that arrive in arbitrary order and may contain heavy
duplicate skew, without assuming the inputs fit in memory::

    result_count(k) = min(count_left(k), count_right(k))

Design overview
---------------
Both streams are read concurrently (round-robin) and co-partitioned on
``hash(key) mod fanout``.  Each bucket (partition) can be in one of two states:

* **resident** — duplicate keys are compressed into two in-memory Counters
  (one per side), so a hot key repeated millions of times costs O(distinct keys)
  memory instead of O(n);
* **spilled** — once the resident set exceeds the byte budget, a victim bucket
  is serialized to per-side run files on disk (merged with any earlier run for
  the same bucket) and its memory is reclaimed.  Spilled buckets are replayed
  later, recursively re-partitioning when a single bucket still does not fit,
  and falling back to external k-way merge sort if the data genuinely cannot be
  split (e.g. all records share one key).

Two invariants keep the accounting exact under multiset semantics:

1. a bucket, once spilled, stays spilled — surviving-stream records append to
   its run files, so a resident bucket and a spilled bucket can never both
   claim the same key;
2. resident buckets are never evicted while the surviving stream is probed, so
   each match leaves the operator through exactly one path: the resident flush
   or a spilled-bucket replay.

First result timing: when the short side ends, the resident buckets are flushed
before any run file is replayed, so the first result appears as soon as the
input phase completes (no full sort/materialization is required); spilled
buckets emit during the replay phase.
"""

from __future__ import annotations

import heapq
import os
import pickle
import shutil
import tempfile
from collections import Counter
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, Iterator, List, Optional, Tuple

__all__ = [
    "ExternalIntersection",
    "intersection_all",
    "IntersectionCancelled",
]


class IntersectionCancelled(RuntimeError):
    """Raised inside the operator when the caller cancels the computation."""


# ---------------------------------------------------------------------------
# Serialization: run files are pickled (key, count) aggregate entries.
# ---------------------------------------------------------------------------

def _write_entries(path: str, entries: Iterable[Tuple[Any, int]]) -> int:
    """Write *entries* to *path* (truncating); return bytes written."""
    before = os.path.getsize(path) if os.path.exists(path) else 0
    with open(path, "wb") as fh:
        for key, count in entries:
            pickle.dump((key, count), fh, protocol=pickle.HIGHEST_PROTOCOL)
    return os.path.getsize(path) - before


def _iter_entries(path: Optional[str]) -> Iterator[Tuple[Any, int]]:
    if not path or not os.path.exists(path):
        return
    with open(path, "rb") as fh:
        while True:
            try:
                yield pickle.load(fh)
            except EOFError:
                return


# ---------------------------------------------------------------------------
# Memory accounting
# ---------------------------------------------------------------------------

_SLOT_COST = 40   # dict slot + object bookkeeping charged per distinct key/side
_INT_COST = 28    # Counter value int
_SAFETY = 1.25    # allocator overhead / objects we cannot see


def _key_cost(key: Any) -> int:
    try:
        return len(pickle.dumps(key, protocol=pickle.HIGHEST_PROTOCOL)) + _SLOT_COST
    except Exception:
        return 128  # unpicklable keys: coarse constant estimate


# ---------------------------------------------------------------------------
# Partition bookkeeping
# ---------------------------------------------------------------------------

@dataclass
class _Partition:
    """One hash bucket: resident Counters until spilled, then run-file handles."""

    pid: int
    dirpath: str
    resident: bool = True
    left: Counter = field(default_factory=Counter)
    right: Counter = field(default_factory=Counter)
    mem_bytes: int = 0
    spill_left: Optional[str] = None
    spill_right: Optional[str] = None
    _writers: Dict[str, Any] = field(default_factory=dict)

    def _spill_path(self, side: str) -> str:
        tag = "L" if side == "left" else "R"
        return os.path.join(self.dirpath, f"p{self.pid:04d}.{tag}.run")

    def add(self, side: str, key: Any) -> None:
        """Absorb one record, compressing duplicate keys in the Counter."""
        counter = self.left if side == "left" else self.right
        prev = counter.get(key, 0)
        counter[key] = prev + 1
        if prev == 0:
            self.mem_bytes += _key_cost(key) + _INT_COST

    def spill(self) -> int:
        """Serialize both Counters to run files; return total bytes written.

        A bucket can be evicted more than once (every time new records make
        it the largest resident victim again), so each run is *merged* with
        whatever a previous eviction already wrote — truncating would silently
        discard the earlier aggregates.
        """
        self.resident = False
        written = 0
        for side, counter in (("left", self.left), ("right", self.right)):
            if not counter:
                continue
            path = getattr(self, f"spill_{side}")
            if path is None:
                path = self._spill_path(side)
                setattr(self, f"spill_{side}", path)
            merged = Counter(dict(_iter_entries(path)))
            merged.update(counter)
            written += _write_entries(path, merged.items())
        self.left.clear()
        self.right.clear()
        self.mem_bytes = 0
        return written

    def prepare_spill_writers(self) -> None:
        """Pre-create empty run files (used by recursive repartitioning)."""
        self.resident = False
        for side in ("left", "right"):
            path = self._spill_path(side)
            setattr(self, f"spill_{side}", path)
            open(path, "wb").close()

    def append_spill(self, side: str, key: Any, count: int = 1) -> int:
        """Buffered append of one aggregate entry to a spilled bucket."""
        tag = "left" if side == "left" else "right"
        fh = self._writers.get(tag)
        if fh is None:
            path = getattr(self, f"spill_{tag}")
            if path is None:
                path = self._spill_path(side)
                setattr(self, f"spill_{tag}", path)
            fh = open(path, "ab")
            self._writers[tag] = fh
        payload = pickle.dumps((key, count), protocol=pickle.HIGHEST_PROTOCOL)
        fh.write(payload)
        return len(payload)

    def close_writers(self) -> None:
        for fh in self._writers.values():
            fh.close()
        self._writers.clear()


# ---------------------------------------------------------------------------
# Main operator
# ---------------------------------------------------------------------------

class ExternalIntersection:
    """Streaming multiset intersection with a bounded in-memory budget.

    Parameters
    ----------
    memory_budget:
        Approximate cap (bytes) for the total resident hash-table estimate.
        Spilling starts when the estimate (with a safety factor) crosses it.
    fanout:
        Number of co-partitions.  Larger fanout makes each replayed bucket
        smaller but creates more run files.
    spill_policy:
        ``"largest"`` (default) evicts the biggest resident bucket — best for
        skewed keys; ``"round_robin"`` cycles through resident buckets, which
        spreads disk writes more evenly under uniform data.
    workdir:
        Parent directory for the private temp directory holding run files.
    cancel_event:
        Optional object exposing ``is_set()`` (e.g. :class:`threading.Event`).
        When set, the generator raises :class:`IntersectionCancelled` and the
        scratch directory is removed before the exception propagates.
    """

    MAX_REPARTITION_DEPTH = 3

    def __init__(
        self,
        memory_budget: int = 4 * 1024 * 1024,
        fanout: int = 16,
        spill_policy: str = "largest",
        workdir: Optional[str] = None,
        cancel_event: Any = None,
    ) -> None:
        if memory_budget <= 0:
            raise ValueError("memory_budget must be positive")
        if fanout < 2:
            raise ValueError("fanout must be >= 2")
        if spill_policy not in ("largest", "round_robin"):
            raise ValueError("spill_policy must be 'largest' or 'round_robin'")
        self.memory_budget = memory_budget
        self.fanout = fanout
        self.spill_policy = spill_policy
        self.workdir = workdir
        self.cancel_event = cancel_event
        self.stats: Dict[str, Any] = {
            "records_left": 0,
            "records_right": 0,
            "spill_events": 0,
            "spill_bytes": 0,
            "replay_partitions": 0,
            "repartition_depth": 0,
            "external_sort_fallbacks": 0,
            "resident_emitted": 0,
            "spill_emitted": 0,
            "first_result_at_records": None,
            "peak_resident_bytes": 0,
        }
        self._tempdir: Optional[str] = None
        self._partitions: List[_Partition] = []
        self._rr_cursor = 0

    # -- public API ---------------------------------------------------------

    def run(self, left: Iterable[Any], right: Iterable[Any]) -> Iterator[Any]:
        """Yield the multiset intersection of *left* and *right* (single use)."""
        if self._tempdir is not None:
            raise RuntimeError("ExternalIntersection.run() is single-use")
        self._tempdir = tempfile.mkdtemp(prefix="extintersect_", dir=self.workdir)
        try:
            yield from self._run(iter(left), iter(right))
        finally:
            self._cleanup()

    def tempdir(self) -> Optional[str]:
        """Path of the live scratch directory (``None`` before/after a run)."""
        return self._tempdir

    # -- internals ----------------------------------------------------------

    def _check_cancelled(self) -> None:
        if self.cancel_event is not None and self.cancel_event.is_set():
            raise IntersectionCancelled("intersection cancelled by caller")

    def _cleanup(self) -> None:
        for p in self._partitions:
            p.close_writers()
        if self._tempdir is not None and os.path.isdir(self._tempdir):
            shutil.rmtree(self._tempdir, ignore_errors=True)
        self._tempdir = None

    def _new_partitions(self, fanout: int, dirpath: str) -> List[_Partition]:
        return [_Partition(pid=i, dirpath=dirpath) for i in range(fanout)]

    def _total_resident(self, parts: List[_Partition]) -> int:
        return sum(p.mem_bytes for p in parts if p.resident)

    def _track_peak(self, parts: List[_Partition]) -> None:
        total = self._total_resident(parts)
        if total > self.stats["peak_resident_bytes"]:
            self.stats["peak_resident_bytes"] = total

    def _relief(self, parts: List[_Partition]) -> None:
        """Spill buckets until the resident estimate fits the budget."""
        while self._total_resident(parts) * _SAFETY > self.memory_budget:
            self._check_cancelled()
            candidates = [p for p in parts if p.resident]
            if not candidates:
                return
            if self.spill_policy == "largest":
                victim = max(candidates, key=lambda p: p.mem_bytes)
            else:
                victim = candidates[0]
                for p in candidates:
                    if p.pid >= self._rr_cursor:
                        victim = p
                        break
                self._rr_cursor = victim.pid + 1
            self.stats["spill_bytes"] += victim.spill()
            self.stats["spill_events"] += 1

    def _record_first_result(self) -> None:
        if self.stats["first_result_at_records"] is None:
            self.stats["first_result_at_records"] = (
                self.stats["records_left"] + self.stats["records_right"]
            )

    def _run(self, lit: Iterator[Any], rit: Iterator[Any]) -> Iterator[Any]:
        parts = self._new_partitions(self.fanout, self._tempdir)
        self._partitions = parts
        ended_side: Optional[str] = None
        probe_side: Optional[str] = None

        def absorb(side: str, key: Any) -> None:
            self.stats[f"records_{side}"] += 1
            p = parts[hash(key) % self.fanout]
            if p.resident:
                p.add(side, key)
                if self._total_resident(parts) * _SAFETY > self.memory_budget:
                    self._relief(parts)
                self._track_peak(parts)
            else:
                self.stats["spill_bytes"] += p.append_spill(side, key)

        # Round-robin until at least one side is exhausted.
        while ended_side is None:
            self._check_cancelled()
            for side, it in (("left", lit), ("right", rit)):
                try:
                    key = next(it)
                except StopIteration:
                    ended_side = side
                    probe_side = "right" if side == "left" else "left"
                    break
                absorb(side, key)

        # One side has ended.  Two invariants keep the bookkeeping simple:
        #   * a bucket, once spilled, stays spilled — surviving-stream records
        #     are appended to its run file, so earlier aggregates are never
        #     overwritten and the resident estimate stays bounded;
        #   * resident buckets are NEVER evicted during probing, so each match
        #     is produced by exactly one path: the final resident flush, or the
        #     replay of a spilled bucket.  No double counting is possible.
        if probe_side is not None:
            probe_it = lit if probe_side == "left" else rit
            for key in probe_it:
                self._check_cancelled()
                self.stats[f"records_{probe_side}"] += 1
                p = parts[hash(key) % self.fanout]
                if p.resident:
                    p.add(probe_side, key)
                    self._track_peak(parts)
                else:
                    self.stats["spill_bytes"] += p.append_spill(probe_side, key)

        # Resident flush: emit the full multiset intersection of every bucket
        # that never left memory.  This is also where the FIRST result appears
        # when the short side ends early — before replay reads any run file.
        for p in parts:
            p.close_writers()
            if p.resident:
                if len(p.left) <= len(p.right):
                    small, other = p.left, p.right
                else:
                    small, other = p.right, p.left
                for key, count in small.items():
                    m = min(count, other.get(key, 0))
                    if m:
                        self._record_first_result()
                        self.stats["resident_emitted"] += m
                        for _ in range(m):
                            yield key
                continue
            self._check_cancelled()
            self.stats["replay_partitions"] += 1
            yield from self._replay(p.spill_left, p.spill_right, depth=1)

    # -- replay of spilled partitions --------------------------------------

    def _replay(
        self,
        left_path: Optional[str],
        right_path: Optional[str],
        depth: int,
    ) -> Iterator[Any]:
        if not left_path or not right_path:
            return
        if not (os.path.exists(left_path) and os.path.exists(right_path)):
            return

        # Load the smaller run as the build side.
        if os.path.getsize(left_path) <= os.path.getsize(right_path):
            build_path, probe_path = left_path, right_path
        else:
            build_path, probe_path = right_path, left_path

        # Aggregate the probe run as well: probe-phase appends wrote one
        # (key, 1) entry per record, so the same key appears many times.
        # Iterating raw entries would re-consume the build count for every
        # duplicate, which over-emits; a Counter gives one total per key.
        build: Counter = Counter()
        build_mem = 0
        probe: Counter = Counter()
        probe_mem = 0
        overflow = False
        for key, count in _iter_entries(build_path):
            if key not in build:
                build_mem += _key_cost(key) + _INT_COST
            build[key] += count
            if build_mem * _SAFETY > self.memory_budget:
                overflow = True
                break

        if not overflow:
            for key, count in _iter_entries(probe_path):
                if key not in probe:
                    probe_mem += _key_cost(key) + _INT_COST
                probe[key] += count
                if probe_mem * _SAFETY > self.memory_budget:
                    overflow = True
                    break

        if overflow:
            if depth > self.MAX_REPARTITION_DEPTH:
                # Data cannot be split further (e.g. every key is identical):
                # sort both runs externally and merge-join them.
                yield from self._external_intersection_sorted(left_path, right_path)
                return
            self.stats["repartition_depth"] = max(
                self.stats["repartition_depth"], depth
            )
            yield from self._repartition(left_path, right_path, depth)
            return

        # Iterate the smaller aggregate table.
        small, other = (build, probe) if len(build) <= len(probe) else (probe, build)
        for key, count in small.items():
            self._check_cancelled()
            n = other.get(key, 0)
            if n:
                m = min(count, n)
                self._record_first_result()
                self.stats["spill_emitted"] += m
                for _ in range(m):
                    yield key

    def _repartition(
        self,
        left_path: str,
        right_path: str,
        depth: int,
    ) -> Iterator[Any]:
        subdir = tempfile.mkdtemp(prefix=f"re{depth}_", dir=self._tempdir)
        sub = self._new_partitions(self.fanout, subdir)
        for p in sub:
            p.prepare_spill_writers()
        try:
            for path, side in ((left_path, "left"), (right_path, "right")):
                for key, count in _iter_entries(path):
                    self._check_cancelled()
                    p = sub[hash(key) % self.fanout]
                    self.stats["spill_bytes"] += p.append_spill(side, key, count)
            for p in sub:
                p.close_writers()
            for p in sub:
                yield from self._replay(p.spill_left, p.spill_right, depth + 1)
        finally:
            for p in sub:
                p.close_writers()
            shutil.rmtree(subdir, ignore_errors=True)

    # -- external sort fallback (unsplittable data) -------------------------

    def _external_intersection_sorted(
        self,
        left_path: str,
        right_path: str,
    ) -> Iterator[Any]:
        """Last-resort path: externally sort both runs, then merge-join."""
        self.stats["external_sort_fallbacks"] += 1
        left_sorted = self._external_sort(left_path, tag="sL")
        right_sorted = self._external_sort(right_path, tag="sR")
        try:
            lit = _aggregate_sorted(_iter_entries(left_sorted))
            rit = _aggregate_sorted(_iter_entries(right_sorted))
            l_next = next(lit, None)
            r_next = next(rit, None)
            while l_next is not None and r_next is not None:
                self._check_cancelled()
                lk, lc = l_next
                rk, rc = r_next
                if lk == rk:
                    m = min(lc, rc)
                    self._record_first_result()
                    self.stats["spill_emitted"] += m
                    for _ in range(m):
                        yield lk
                    l_next = next(lit, None)
                    r_next = next(rit, None)
                elif _sort_key(lk) < _sort_key(rk):
                    l_next = next(lit, None)
                else:
                    r_next = next(rit, None)
        finally:
            for path in (left_sorted, right_sorted):
                if path and os.path.exists(path):
                    os.unlink(path)

    def _external_sort(self, src_path: str, tag: str) -> str:
        """Sort a run file with bounded-memory chunk sort + k-way merge."""
        chunk_paths: List[str] = []
        chunk: List[Tuple[Any, int]] = []
        chunk_mem = 0

        def flush() -> None:
            if not chunk:
                return
            chunk.sort(key=lambda e: _sort_key(e[0]))
            path = os.path.join(
                self._tempdir, f"{tag}_chunk{len(chunk_paths):04d}.run"
            )
            _write_entries(path, chunk)
            chunk_paths.append(path)
            chunk.clear()

        for entry in _iter_entries(src_path):
            chunk.append(entry)
            chunk_mem += _key_cost(entry[0])
            if chunk_mem * _SAFETY > self.memory_budget:
                flush()
                chunk_mem = 0
        flush()

        if len(chunk_paths) == 1:
            return chunk_paths[0]

        out_path = os.path.join(self._tempdir, f"{tag}_merged.run")
        streams = [_iter_entries(p) for p in chunk_paths]
        merged = heapq.merge(*streams, key=lambda e: _sort_key(e[0]))
        _write_entries(out_path, merged)
        for p in chunk_paths:
            os.unlink(p)
        return out_path


def _sort_key(key: Any) -> Tuple[int, Any]:
    """Ordering that also works when keys have heterogeneous, unordered types."""
    try:
        return (0, key)
    except TypeError:
        return (1, repr(key))


def _aggregate_sorted(entries: Iterable[Tuple[Any, int]]) -> Iterator[Tuple[Any, int]]:
    """Collapse adjacent equal (key, count) entries into one."""
    cur = object()
    total = 0
    for key, count in entries:
        if total and key == cur:
            total += count
        else:
            if total:
                yield cur, total
            cur, total = key, count
    if total:
        yield cur, total


def intersection_all(
    left: Iterable[Any],
    right: Iterable[Any],
    **kwargs: Any,
) -> Iterator[Any]:
    """Convenience wrapper: ``ExternalIntersection(**kwargs).run(left, right)``."""
    return ExternalIntersection(**kwargs).run(left, right)
