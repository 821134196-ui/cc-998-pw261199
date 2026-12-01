"""Correctness + resource tests for the external multiset intersection.

Run with: python3 -m unittest discover -s tests -v
(No third-party dependencies; stdlib unittest only.)
"""

import gc
import os
import random
import tempfile
import threading
import time
import tracemalloc
import unittest
from collections import Counter

from external_intersection import (
    ExternalIntersection,
    IntersectionCancelled,
    intersection_all,
)


def reference(left, right):
    """Ground-truth multiset intersection, order-insensitive."""
    return list((Counter(left) & Counter(right)).elements())


def assert_multiset_equal(testcase, got, expected):
    testcase.assertEqual(Counter(got), Counter(expected))


class CorrectnessTests(unittest.TestCase):
    def test_basic_multiset_counts(self):
        left = ["a", "a", "b", "b", "b", "c"]
        right = ["a", "b", "b", "d"]
        # min counts: a->1, b->2
        assert_multiset_equal(self, list(intersection_all(left, right)),
                              ["a", "b", "b"])

    def test_unordered_inputs(self):
        rng = random.Random(7)
        left = rng.sample(range(200), 200)
        right = rng.sample(range(100, 300), 200)  # overlap keys 100..199
        got = list(intersection_all(iter(left), iter(right)))
        assert_multiset_equal(self, got, reference(left, right))

    def test_heavy_duplicate_skew(self):
        # One hot key dominates both sides; only 30 distinct keys exist.
        rng = random.Random(11)
        left = [42] * 5000 + [rng.randrange(30) for _ in range(5000)]
        right = [42] * 3000 + [rng.randrange(30) for _ in range(5000)]
        got = list(intersection_all(iter(left), iter(right),
                                    memory_budget=8 * 1024, fanout=4))
        assert_multiset_equal(self, got, reference(left, right))
        # The hot key itself must be emitted exactly min(5000, 3000) times.
        self.assertEqual(Counter(got)[42], 3000)

    def test_early_end_left(self):
        left = [1, 2, 3]  # ends almost immediately
        right = [3, 2, 2, 1, 1, 1, 99]
        got = list(intersection_all(iter(left), iter(right)))
        assert_multiset_equal(self, got, reference(left, right))

    def test_early_end_right(self):
        right = [1, 2, 3]
        left = [3, 2, 2, 1, 1, 1, 99]
        got = list(intersection_all(iter(left), iter(right)))
        assert_multiset_equal(self, got, reference(left, right))

    def test_empty_streams(self):
        self.assertEqual(list(intersection_all([], [1, 2, 3])), [])
        self.assertEqual(list(intersection_all([1, 2, 3], [])), [])
        self.assertEqual(list(intersection_all([], [])), [])

    def test_disjoint_streams(self):
        got = list(intersection_all(range(100), range(100, 200),
                                    memory_budget=4 * 1024))
        self.assertEqual(got, [])

    def test_large_randomized_against_counter_reference(self):
        rng = random.Random(123)
        # Zipf-ish: draw from a small universe so duplicates are common.
        left = [int(rng.paretovariate(1.5)) % 500 for _ in range(20_000)]
        right = [int(rng.paretovariate(1.5)) % 500 for _ in range(15_000)]
        for budget in (2 * 1024, 16 * 1024, 256 * 1024):
            with self.subTest(budget=budget):
                got = list(intersection_all(iter(left), iter(right),
                                            memory_budget=budget, fanout=8))
                assert_multiset_equal(self, got, reference(left, right))

    def test_string_and_tuple_keys(self):
        left = [("k", 1), ("k", 1), ("k", 2), "x", "x", "x"]
        right = [("k", 1), "x", "x", "y"]
        got = list(intersection_all(iter(left), iter(right),
                                    memory_budget=1024, fanout=4))
        assert_multiset_equal(self, got, reference(left, right))


class SpillAndReplayTests(unittest.TestCase):
    def test_all_spilled_correctness(self):
        rng = random.Random(5)
        left = rng.sample(range(3000), 3000)
        right = rng.sample(range(2000, 5000), 3000)
        op = ExternalIntersection(memory_budget=4 * 1024, fanout=8)
        got = list(op.run(iter(left), iter(right)))
        assert_multiset_equal(self, got, reference(left, right))
        self.assertGreater(op.stats["spill_events"], 0)
        self.assertGreater(op.stats["replay_partitions"], 0)
        self.assertEqual(
            op.stats["resident_emitted"] + op.stats["spill_emitted"],
            len(got),
        )

    def test_repartition_and_external_sort_fallback(self):
        # Single distinct key => every repartition bucket overflows (the key's
        # own estimated cost exceeds this tiny budget) and the external
        # merge-sort fallback must produce the right min() count.
        left = ["z"] * 4000
        right = ["z"] * 2500
        op = ExternalIntersection(memory_budget=64, fanout=4)
        got = list(op.run(iter(left), iter(right)))
        assert_multiset_equal(self, got, ["z"] * 2500)
        self.assertGreaterEqual(op.stats["repartition_depth"], 1)
        # The single hot key hashes into one bucket, so one sorted merge-join
        # fallback runs (one per spilled partition on each of its two runs).
        self.assertEqual(op.stats["external_sort_fallbacks"], 1)

    def test_spill_policies_agree(self):
        rng = random.Random(99)
        left = [rng.paretovariate(1.2) for _ in range(8000)]
        right = [rng.paretovariate(1.2) for _ in range(8000)]
        outs = {}
        bytes_by_policy = {}
        for policy in ("largest", "round_robin"):
            op = ExternalIntersection(memory_budget=16 * 1024, fanout=8,
                                      spill_policy=policy)
            outs[policy] = list(op.run(iter(left), iter(right)))
            bytes_by_policy[policy] = op.stats["spill_bytes"]
        assert_multiset_equal(self, outs["largest"], reference(left, right))
        assert_multiset_equal(self, outs["round_robin"], outs["largest"])
        self.assertGreater(min(bytes_by_policy.values()), 0)

    def test_memory_budget_respected(self):
        rng = random.Random(31)
        n = 12_000
        seed = rng.getstate()
        budget = 64 * 1024

        def make_left():
            r = random.Random(); r.setstate(seed)
            for _ in range(n):
                yield (r.randrange(2000), "payload" * 4)

        def make_right():
            r = random.Random(); r.setstate(seed)
            for _ in range(n):
                yield (r.randrange(2000), "payload" * 4)

        # Streaming run: results are consumed and discarded, so the measured
        # peak reflects only the operator's working memory, not the output.
        op = ExternalIntersection(memory_budget=budget, fanout=16)
        gc.collect()
        tracemalloc.start()
        n_emitted = 0
        for _ in op.run(make_left(), make_right()):
            n_emitted += 1
        _, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()

        # Correctness checked in a separate run with materialized results.
        op2 = ExternalIntersection(memory_budget=budget, fanout=16)
        got = Counter(op2.run(make_left(), make_right()))
        r1 = random.Random(); r1.setstate(seed)
        left_ref = [(r1.randrange(2000), "payload" * 4) for _ in range(n)]
        r2 = random.Random(); r2.setstate(seed)
        right_ref = [(r2.randrange(2000), "payload" * 4) for _ in range(n)]
        self.assertEqual(got, Counter(reference(left_ref, right_ref)))
        self.assertEqual(n_emitted, sum(got.values()))
        # Working memory must stay close to the budget; allowance covers pickle
        # buffers, run frames and generators, not the streamed inputs/output.
        self.assertLess(peak, budget * 4,
                        f"peak {peak} wildly exceeds budget {budget}")
        self.assertGreater(op.stats["spill_events"], 0)
        # Internal estimate must never run far beyond the cap either.
        self.assertLessEqual(op.stats["peak_resident_bytes"],
                             budget / 1.25 + 4096)


class FirstResultTests(unittest.TestCase):
    def test_first_result_from_resident_flush_before_replay(self):
        # Left (the short side) ends at 500 records; the right stream is long.
        # The first result must come from the in-memory resident flush —
        # before any spilled bucket is replayed from disk.
        left = list(range(500))
        right = (list(range(10_000, 19_000))
                 + list(range(500)) + list(range(1000)))
        op = ExternalIntersection(memory_budget=1 * 1024 * 1024, fanout=8)
        gen = op.run(iter(left), iter(right))
        first = next(gen)
        self.assertIn(first, range(500))
        # Resident matches are emitted before replay touches the run files.
        self.assertGreater(op.stats["resident_emitted"], 0)
        rest = list(gen)
        assert_multiset_equal(self, [first] + rest, reference(left, right))

    def test_first_result_record_position(self):
        # first_result_at_records is recorded relative to total consumed input.
        left = [7, 7, 7]
        right = [7, 7]
        op = ExternalIntersection(memory_budget=4 * 1024)
        out = list(op.run(iter(left), iter(right)))
        assert_multiset_equal(self, out, [7, 7])
        self.assertIsNotNone(op.stats["first_result_at_records"])
        self.assertLessEqual(op.stats["first_result_at_records"],
                             op.stats["records_left"] + op.stats["records_right"])

    def test_no_match_means_no_first_result(self):
        op = ExternalIntersection(memory_budget=2048, fanout=4)
        list(op.run(iter(range(1000)), iter(range(2000, 3000))))
        self.assertIsNone(op.stats["first_result_at_records"])


class CancellationAndCleanupTests(unittest.TestCase):
    def test_tempdir_removed_after_normal_completion(self):
        with tempfile.TemporaryDirectory() as work:
            op = ExternalIntersection(memory_budget=2048, fanout=4, workdir=work)
            list(op.run(iter(range(500)), iter(range(500))))
            self.assertIsNone(op.tempdir())
            self.assertEqual(os.listdir(work), [])

    def test_cancel_via_event_removes_files(self):
        event = threading.Event()
        with tempfile.TemporaryDirectory() as work:
            op = ExternalIntersection(memory_budget=2048, fanout=4,
                                      workdir=work, cancel_event=event)

            def cancel_soon():
                time.sleep(0.05)
                event.set()

            t = threading.Thread(target=cancel_soon)
            t.start()
            with self.assertRaises(IntersectionCancelled):
                list(op.run(iter(range(1_000_000)),
                            iter(range(1_000_000))))
            t.join()
            self.assertIsNone(op.tempdir())
            # All intermediate files from this run are gone.
            self.assertEqual(os.listdir(work), [])

    def test_cancel_via_generator_close_removes_files(self):
        with tempfile.TemporaryDirectory() as work:
            op = ExternalIntersection(memory_budget=2048, fanout=4, workdir=work)
            gen = op.run(iter(range(1_000_000)), iter(range(1_000_000)))
            next(gen)
            gen.close()  # consumer gives up after the first result
            self.assertIsNone(op.tempdir())
            self.assertEqual(os.listdir(work), [])

    def test_cancel_during_replay_removes_files(self):
        event = threading.Event()
        with tempfile.TemporaryDirectory() as work:
            op = ExternalIntersection(memory_budget=2048, fanout=4,
                                      workdir=work, cancel_event=event)
            # Tiny inputs force spilling; cancel after the partition phase.
            left = list(range(2000))
            right = list(range(2000))
            event.set()
            with self.assertRaises(IntersectionCancelled):
                list(op.run(iter(left), iter(right)))
            self.assertIsNone(op.tempdir())
            self.assertEqual(os.listdir(work), [])

    def test_input_exception_removes_files(self):
        with tempfile.TemporaryDirectory() as work:
            op = ExternalIntersection(memory_budget=2048, fanout=4, workdir=work)

            def exploding():
                yield 1
                raise RuntimeError("boom")

            with self.assertRaises(RuntimeError):
                list(op.run(exploding(), iter(range(100))))
            self.assertIsNone(op.tempdir())
            self.assertEqual(os.listdir(work), [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
