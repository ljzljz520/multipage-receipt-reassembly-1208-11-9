"""End-to-end checks for the continuation-page merge and reconciliation."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from posmerge.dataset import generate_dataset
from posmerge.engine import (
    MergeEngine,
    deliver_worker_batches,
    line_posteriors,
    parse_page,
)
from posmerge.pipeline import run_pipeline
from posmerge.reconcile import reconcile


class CorpusTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.ds = generate_dataset()

    def test_corpus_shape(self):
        self.assertEqual(len(self.ds.specs), 50)
        self.assertEqual(len(self.ds.manifest), 50)
        self.assertGreater(len(self.ds.pages), 1000)
        self.assertEqual(len(self.ds.resend_batch), 7)

    def test_frozen_tickets_never_printed(self):
        printed = {p.ticket_key for p in self.ds.pages}
        for frozen in ("T-002", "T-003", "T-004"):
            self.assertNotIn(frozen, printed)

    def test_shared_root_two_stores(self):
        s1 = [p for p in self.ds.pages if p.store_id == "S1" and p.ticket_key == "R-7777"]
        s2 = [p for p in self.ds.pages if p.store_id == "S2" and p.ticket_key == "R-7777"]
        self.assertTrue(s1)
        self.assertTrue(s2)
        self.assertEqual({p.store_id for p in s1}, {"S1"})
        self.assertEqual({p.store_id for p in s2}, {"S2"})


class MergeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.ds = generate_dataset()

    def _results(self, pages):
        eng = MergeEngine()
        eng.ingest(pages)
        return eng.flush()

    def test_all_printed_tickets_complete(self):
        results = self._results(self.ds.pages)
        self.assertEqual(len(results), 47)
        for key, res in results.items():
            self.assertFalse(res.missing_pages, key)
            self.assertFalse(res.duplicate_pages, key)
            self.assertTrue(res.complete, key)

    def test_loner_last_page_is_kept(self):
        results = self._results(self.ds.pages)
        loner = results[("S1", "T-000")]
        spec = self.ds.spec_map()["T-000"]
        self.assertEqual(loner.page_order, list(range(1, spec.total_pages + 1)))
        # The final page prints exactly one product row; it must still count.
        self.assertGreater(loner.merged_total_fen, 0)
        self.assertTrue(loner.balanced)

    def test_spill_ticket_balances(self):
        results = self._results(self.ds.pages)
        spill = results[("S2", "T-001")]
        spec = self.ds.spec_map()["T-001"]
        self.assertEqual(spill.spill_fen, spec.spill_fen)
        self.assertEqual(spill.merged_total_fen + spill.spill_fen, spill.ledger_total_fen)
        self.assertTrue(spill.balanced)

    def test_swap_of_worker_batches_is_byte_identical(self):
        a = self._results(deliver_worker_batches(self.ds.pages, swap=False))
        b = self._results(deliver_worker_batches(self.ds.pages, swap=True))
        self.assertEqual(set(a), set(b))
        for k in a:
            self.assertEqual(a[k].page_order, b[k].page_order, k)
            self.assertEqual(a[k].line_count, b[k].line_count, k)
            self.assertEqual(a[k].merged_total_fen, b[k].merged_total_fen, k)

    def test_shared_root_stores_never_cross(self):
        results = self._results(self.ds.pages)
        s1 = results[("S1", "R-7777")]
        s2 = results[("S2", "R-7777")]
        self.assertTrue(all(
            ln.ticket_key == "R-7777" for ln in self._rows("S1", "R-7777")))
        self.assertTrue(all(
            ln.ticket_key == "R-7777" for ln in self._rows("S2", "R-7777")))
        self.assertGreater(len(s1.page_order), len(s2.page_order))
        self.assertTrue(s1.balanced and s2.balanced)

    def _rows(self, store, key):
        eng = MergeEngine()
        eng.ingest(self.ds.pages)
        eng.flush()
        for pp in eng._tickets[(store, key)].values():
            if pp is not None:
                yield from pp.rows

    def test_mixed_vs_single_posterior_within_tolerance(self):
        mixed = {}
        for p in self.ds.pages:
            pp = parse_page(p)
            for row, q in zip(pp.rows, line_posteriors(pp)):
                mixed[(p.page_uid, row.text)] = q
        worst = 0.0
        for key in ("T-000", "T-001", "T-005"):
            single = {}
            for p in self.ds.pages:
                if p.ticket_key != key:
                    continue
                pp = parse_page(p)
                for row, q in zip(pp.rows, line_posteriors(pp)):
                    single[(p.page_uid, row.text)] = q
            for k, v in single.items():
                worst = max(worst, abs(v - mixed[k]))
        self.assertLessEqual(worst, 0.0003)


class ReconcileTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.ds = generate_dataset()
        cls.rec = reconcile(cls.ds).as_dict()

    def test_store_ledgers_balance(self):
        self.assertTrue(self.rec["balanced"])
        for s in self.rec["stores"]:
            self.assertTrue(s["balanced"], s["store_id"])
            self.assertEqual(s["booked_fen"] + s["spill_fen"], s["ledger_fen"])

    def test_frozen_tickets_not_booked(self):
        for s in self.rec["stores"]:
            for t in s["tickets"]:
                if t["status"] == "frozen":
                    self.assertTrue(t["in_manifest_only"])
                    self.assertFalse(t["complete"])
                    self.assertEqual(t["received_pages"], 0)

    def test_resend_refused_and_traced_to_physical_page(self):
        resend = [e for e in self.rec["review"] if e["reason"] == "resend_refused_balanced"]
        self.assertEqual(len(resend), len(self.ds.resend_batch))
        self.assertIn("R-7777", self.rec["rebook_blocked"])
        for e in resend:
            f = e["frames"][0]
            # Delivered by the wrong counter, but traced back to the store's
            # real page and the worker that actually booked it.
            self.assertEqual(f["delivered_by"], "w1")
            self.assertEqual(f["worker_id"], "w2")
            self.assertIsNotNone(f["page_no"])
            self.assertGreater(f["n_lines"], 0)

    def test_nothing_missing_after_clean_run(self):
        missing = [e for e in self.rec["review"] if e["reason"] == "missing_pages"]
        self.assertEqual(missing, [])


class ResourceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.ds = generate_dataset()

    def test_tight_buffer_spills_but_result_is_unchanged(self):
        from posmerge.engine import ResourceBudget

        base = MergeEngine()
        base.ingest(self.ds.pages)
        base_res = base.flush()

        tight = MergeEngine(ResourceBudget(max_buffered_pages=32, max_open_tickets=2))
        tight.ingest(deliver_worker_batches(self.ds.pages, swap=True))
        tight_res = tight.flush()

        self.assertGreater(tight.stats.pages_spilled, 0)
        self.assertEqual(set(base_res), set(tight_res))
        for k in base_res:
            self.assertEqual(base_res[k].page_order, tight_res[k].page_order, k)
            self.assertEqual(base_res[k].merged_total_fen, tight_res[k].merged_total_fen, k)


class ThroughputTests(unittest.TestCase):
    def test_four_workers_sustain_1800_pages_per_minute(self):
        ds = generate_dataset()
        pages = ds.pages * 4
        _eng, rep = run_pipeline(pages, workers=4, target_per_minute=1800, merge=True)
        self.assertTrue(rep.passed, rep.as_dict())
        self.assertGreaterEqual(rep.pages_per_minute, 1800)


if __name__ == "__main__":
    unittest.main(verbosity=2)
