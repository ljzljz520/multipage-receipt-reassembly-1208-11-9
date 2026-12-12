"""Acceptance checks for the cashier-shift daily settlement page.

Every number in the task statement is pinned here:

* 3 shifts x 300 = 900 finance payment records; cash and electronic books
  each close to the fen against the recognized continuation-page figures;
* cross-hand-over long tickets are booked to the final-collection shift and
  carry a reverse lookup of the previous shift's proxy continuation pages;
* reprints / supplements / repeated runs never create a second posting;
* two processes splitting front/back pages and swapping inputs score every
  page's payment-method probability within 0.0002 of the single-ticket ref;
* a dual-core recompute of 500k shift rows finishes in under 2 seconds.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import time
import unittest
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from posmerge.engine import ResourceBudget, parse_page
from posmerge.shift import (
    DEFAULT_SHIFTS,
    DailySettlementEngine,
    PostingJournal,
    aggregate_compact,
    benchmark_recompute,
    generate_compact_rows,
    generate_shift_corpus,
    iter_reprint_interleaved,
    payment_order_check,
    recompute_shift_records,
    score_pages_single,
    score_payment_procs,
    settle_shift_corpus,
    worst_probability_drift,
)

CORPUS = None
SETTLEMENT = None


def setUpModule() -> None:
    global CORPUS, SETTLEMENT
    CORPUS = generate_shift_corpus()
    SETTLEMENT = settle_shift_corpus(CORPUS)


class CorpusShapeTests(unittest.TestCase):
    def test_three_shifts_nine_hundred_records(self):
        self.assertEqual(len(CORPUS.shifts), 3)
        self.assertEqual([s.shift_id for s in CORPUS.shifts],
                         ["SH-1", "SH-2", "SH-3"])
        self.assertEqual(len(CORPUS.records), 900)
        counts = {s.shift_id: 0 for s in CORPUS.shifts}
        for rec in CORPUS.records:
            counts[rec.shift_id] += 1
        self.assertEqual(counts, {"SH-1": 300, "SH-2": 300, "SH-3": 300})
        self.assertEqual(len({r.record_id for r in CORPUS.records}), 900)
        self.assertEqual(len({r.ticket_key for r in CORPUS.records}), 900)

    def test_finance_books_cover_cash_and_electronic(self):
        books = CORPUS.expected_books()
        recomputed_cash = sum(r.amount_fen for r in CORPUS.records if r.method == "cash")
        recomputed_elec = sum(
            r.amount_fen for r in CORPUS.records if r.method != "cash")
        self.assertEqual(books["cash_fen"], recomputed_cash)
        self.assertEqual(books["electronic_fen"], recomputed_elec)
        self.assertEqual(books["cash_fen"] + books["electronic_fen"],
                         sum(r.amount_fen for r in CORPUS.records))
        self.assertGreater(books["cash_fen"], 0)
        self.assertGreater(books["electronic_fen"], 0)

    def test_cross_shift_tickets_cross_each_handover(self):
        cross = CORPUS.cross_records()
        self.assertEqual(len(cross), 30)
        by_booked = {}
        for rec in cross:
            by_booked.setdefault(rec.shift_id, []).append(rec)
        self.assertEqual({k: len(v) for k, v in by_booked.items()},
                         {"SH-1": 10, "SH-2": 10, "SH-3": 10})
        # SH-2 tickets are proxied by SH-1 cashiers across the 08:00 node;
        # SH-3 by SH-2 across 16:00; SH-1 (after midnight) by SH-3 whose
        # pages carry negative absolute minutes from the previous day.
        for rec in by_booked["SH-2"]:
            self.assertTrue(rec.proxy_pages)
            self.assertTrue(all(p["shift_id"] == "SH-1" for p in rec.proxy_pages))
            self.assertTrue(all(p["printed_at"] < 480 for p in rec.proxy_pages))
        for rec in by_booked["SH-3"]:
            self.assertTrue(all(p["shift_id"] == "SH-2" for p in rec.proxy_pages))
            self.assertTrue(all(480 <= p["printed_at"] < 960 for p in rec.proxy_pages))
        for rec in by_booked["SH-1"]:
            self.assertTrue(all(p["shift_id"] == "SH-3" for p in rec.proxy_pages))
            self.assertTrue(all(p["printed_at"] < 0 for p in rec.proxy_pages))
            self.assertTrue(all(p["cashier_id"] == "C3" for p in rec.proxy_pages))

    def test_reprint_batch_covers_mid_and_supplement(self):
        reasons = {e.reason for e in CORPUS.reprint_events}
        self.assertIn("midway_reprint", reasons)
        self.assertIn("supplement_after_close", reasons)
        self.assertGreaterEqual(len(CORPUS.reprint_batch), 18)
        self.assertEqual(len(CORPUS.reprint_batch), len(CORPUS.reprint_events))
        for clone in CORPUS.reprint_batch:
            self.assertTrue(clone.reprint_of)
        # At least one reprint targets the final payment page.
        rmap = CORPUS.record_map()
        self.assertTrue(any(
            e.page_no == rmap[e.ticket_key].total_pages
            for e in CORPUS.reprint_events))

    def test_payment_footer_is_printed_and_parseable(self):
        for rec in CORPUS.records[:20]:
            last = CORPUS.ticket_pages[rec.ticket_key][-1]
            text = "\n".join(ln.text for ln in last.lines)
            self.assertIn("收款方式", text)
            self.assertIn("尾款", text)
            self.assertIn("收款流水", text)
            self.assertIn("收款时间", text)
            pp = parse_page(last)
            self.assertEqual(pp.pay_method, rec.method)
            self.assertEqual(pp.pay_tail_fen, rec.amount_fen)
            self.assertEqual(pp.pay_txn, f"PAY20261212-{int(rec.record_id.split('-')[1]):04d}")
            self.assertEqual(pp.paid_at, rec.paid_at)


class DailyPageBalanceTests(unittest.TestCase):
    def test_nine_hundred_postings_and_clean_audit(self):
        self.assertTrue(SETTLEMENT.balanced, SETTLEMENT.audit)
        self.assertEqual(SETTLEMENT.posting_count, 900)
        self.assertEqual(sum(len(p.entries) for p in SETTLEMENT.pages), 900)
        self.assertEqual(SETTLEMENT.audit, [])

    def test_each_shift_cash_and_electronic_books_balance_cent_exact(self):
        books = CORPUS.expected_books()
        for page in SETTLEMENT.pages:
            d = page.as_dict(books)
            self.assertEqual(d["count"], 300, page.shift_id)
            self.assertEqual(d["cash_fen"], books["by_shift"][page.shift_id]["cash"],
                             page.shift_id)
            self.assertEqual(d["electronic_fen"],
                             books["by_shift"][page.shift_id]["electronic"], page.shift_id)
            self.assertTrue(d["balanced"], page.shift_id)
            # Integer fen arithmetic: cash + electronic == shift total.
            self.assertEqual(page.cash_fen + page.electronic_fen, page.total_fen)

    def test_grand_books_match_finance(self):
        books = CORPUS.expected_books()
        self.assertEqual(SETTLEMENT.cash_fen, books["cash_fen"])
        self.assertEqual(SETTLEMENT.electronic_fen, books["electronic_fen"])
        self.assertEqual(SETTLEMENT.total_fen, books["total_fen"])

    def test_attribution_and_final_amount_match_records(self):
        rmap = CORPUS.record_map()
        for page in SETTLEMENT.pages:
            for entry in page.entries:
                rec = rmap[entry.ticket_key]
                self.assertEqual(entry.shift_id, rec.shift_id, entry.ticket_key)
                self.assertEqual(entry.amount_fen, rec.amount_fen, entry.ticket_key)
                self.assertEqual(entry.method, rec.method, entry.ticket_key)
                self.assertEqual(entry.paid_at, rec.paid_at, entry.ticket_key)

    def test_daily_page_reverse_looks_up_other_shift_proxy_pages(self):
        for rec in CORPUS.cross_records():
            page = SETTLEMENT.page(rec.shift_id)
            trace = next(t for t in page.cross_shift_tickets
                         if t["ticket_key"] == rec.ticket_key)
            self.assertEqual(trace["proxy_count"], len(rec.proxy_pages))
            got = [(p["page_no"], p["shift_id"], p["cashier_id"])
                   for p in trace["proxy_pages"]]
            want = [(p["page_no"], p["shift_id"], p["cashier_id"])
                    for p in rec.proxy_pages]
            self.assertEqual(got, want)
            # The reverse lookup is reachable from the booked shift's page:
            # every proxy frame is a physical page of the same ticket and is
            # stamped with the other shift's cashier.
            proxy_nos = {p["page_no"] for p in trace["proxy_pages"]}
            all_nos = {p.page_no for p in CORPUS.ticket_pages[rec.ticket_key]}
            self.assertTrue(proxy_nos.issubset(all_nos))
            self.assertTrue(all(p["shift_id"] != rec.shift_id
                                for p in trace["proxy_pages"]))

    def test_swap_delivery_order_is_settlement_identical(self):
        swapped = settle_shift_corpus(CORPUS, swap=True)
        self.assertTrue(swapped.balanced, swapped.audit)
        base = {
            e.ticket_key: (e.shift_id, e.method, e.amount_fen, e.booking_key)
            for p in SETTLEMENT.pages for e in p.entries
        }
        again = {
            e.ticket_key: (e.shift_id, e.method, e.amount_fen, e.booking_key)
            for p in swapped.pages for e in p.entries
        }
        self.assertEqual(base, again)
        self.assertEqual(swapped.cash_fen, SETTLEMENT.cash_fen)
        self.assertEqual(swapped.electronic_fen, SETTLEMENT.electronic_fen)
        for a, b in zip(SETTLEMENT.pages, swapped.pages):
            self.assertEqual(a.cash_fen, b.cash_fen)
            self.assertEqual(a.electronic_fen, b.electronic_fen)


class IdempotencyTests(unittest.TestCase):
    def _engine_with_reprints(self, *, budget=None, interleaved=False):
        eng = DailySettlementEngine(CORPUS.shifts, store_id=CORPUS.store_id, budget=budget)
        if interleaved:
            eng.ingest(iter_reprint_interleaved(CORPUS))
        else:
            eng.ingest(CORPUS.pages)
            eng.ingest_reprints(CORPUS.reprint_batch)
        return eng

    def test_reprint_batch_books_each_payment_once(self):
        eng = self._engine_with_reprints()
        first = eng.build()
        self.assertEqual(first.posting_count, 900)
        self.assertEqual(sum(len(p.entries) for p in first.pages), 900)
        self.assertEqual(first.cash_fen, CORPUS.expected_books()["cash_fen"])
        self.assertEqual(first.electronic_fen, CORPUS.expected_books()["electronic_fen"])

        # Re-feed every reprint frame twice and rebuild: the journal rejects
        # the 900 re-post attempts; the posting ledger never grows.
        eng.ingest_reprints(CORPUS.reprint_batch)
        eng.ingest_reprints(CORPUS.reprint_batch)
        second = eng.build()
        self.assertEqual(second.posting_count, 900)
        self.assertGreaterEqual(second.blocked_count, 900)
        self.assertEqual(second.cash_fen, first.cash_fen)
        self.assertEqual(second.electronic_fen, first.electronic_fen)

    def test_interleaved_midway_reprints_do_not_double_book(self):
        eng = self._engine_with_reprints(interleaved=True)
        st = eng.build()
        self.assertEqual(st.posting_count, 900)
        books = CORPUS.expected_books()
        self.assertEqual(st.cash_fen, books["cash_fen"])
        self.assertEqual(st.electronic_fen, books["electronic_fen"])
        # Content-digest dedup or frozen-roll refusal absorbed every clone.
        absorbed = eng.merge.stats.duplicates + len(eng.merge.rebook_refused())
        self.assertGreaterEqual(absorbed, len(CORPUS.reprint_batch))

    def test_tight_buffer_with_reprints_still_balances(self):
        budget = ResourceBudget(max_buffered_pages=64, max_open_tickets=8,
                                max_spill_pages=200_000)
        eng = self._engine_with_reprints(budget=budget, interleaved=True)
        st = eng.build()
        self.assertGreater(eng.merge.stats.pages_spilled, 0)
        self.assertGreater(eng.merge.stats.pages_reloaded, 0)
        self.assertEqual(st.posting_count, 900)
        books = CORPUS.expected_books()
        self.assertEqual(st.cash_fen, books["cash_fen"])
        self.assertEqual(st.electronic_fen, books["electronic_fen"])
        for page in st.pages:
            self.assertEqual(page.cash_fen + page.electronic_fen, page.total_fen)

    def test_posting_journal_keys_on_transaction_id(self):
        journal = PostingJournal()
        kw = dict(ticket_key="SH-T0001", store_id="S1", shift_id="SH-2",
                  method="cash", amount_fen=12345, paid_at=500)
        p1, ok1 = journal.post_once("PAY-1", **kw)
        p2, ok2 = journal.post_once("PAY-1", **kw)
        self.assertTrue(ok1)
        self.assertFalse(ok2)
        self.assertIs(p1, p2)
        self.assertEqual(len(journal), 1)
        self.assertEqual(len(journal.blocked), 1)
        p3, ok3 = journal.post_once("PAY-2", **{**kw, "ticket_key": "SH-T0002"})
        self.assertTrue(ok3)
        self.assertEqual(p3.seq, 2)
        self.assertEqual(len(journal), 2)


class PaymentOrderInvarianceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rec = max(CORPUS.cross_records(), key=lambda r: r.total_pages)
        cls.pages = sorted(CORPUS.ticket_pages[cls.rec.ticket_key],
                           key=lambda p: p.page_no)
        mid = len(cls.pages) // 2
        cls.front, cls.back = cls.pages[:mid], cls.pages[mid:]
        cls.reference = score_pages_single(cls.pages)

    def test_two_process_front_back_swap_within_0_0002(self):
        split = score_payment_procs(self.front, self.back, swap=False)
        swapped = score_payment_procs(self.front, self.back, swap=True)
        self.assertEqual(set(split), set(self.reference))
        self.assertEqual(set(swapped), set(self.reference))
        drift_split = worst_probability_drift(self.reference, split)
        drift_swap = worst_probability_drift(self.reference, swapped)
        self.assertLess(drift_split, 0.0002, drift_split)
        self.assertLess(drift_swap, 0.0002, drift_swap)
        # Stable content hashing makes the two process layouts bit-identical.
        self.assertEqual(split, swapped)
        self.assertEqual(drift_split, 0.0)
        self.assertEqual(drift_swap, 0.0)

    def test_subprocess_scores_are_hashseed_independent(self):
        request = json.dumps({"pages": [p.as_dict() for p in self.pages]})
        worst = 0.0
        for seed in ("0", "random"):
            env = dict(os.environ, PYTHONPATH=str(ROOT))
            if seed != "random":
                env["PYTHONHASHSEED"] = seed
            proc = subprocess.run(
                [sys.executable, "-m", "posmerge.payprobe"],
                input=request, capture_output=True, text=True,
                env=env, cwd=str(ROOT), timeout=60)
            self.assertEqual(proc.returncode, 0, proc.stderr[-2000:])
            results = json.loads(proc.stdout)["results"]
            self.assertEqual(len(results), len(self.pages))
            for row in results:
                ref = self.reference[row["page_uid"]]
                for method, p in ref.items():
                    worst = max(worst, abs(row["probs"][method] - round(p, 12)))
        self.assertLess(worst, 0.0002, worst)

    def test_cross_shift_attribution_and_amount_match_in_all_runs(self):
        check = payment_order_check(CORPUS)
        self.assertTrue(check["passed"], check["worst_drift"])
        self.assertLess(check["worst_drift"], 0.0002)
        ref = check["single_reference"]
        self.assertEqual(check["ticket_key"], self.rec.ticket_key)
        self.assertTrue(ref["attribution_match"])
        self.assertTrue(ref["amount_match"])
        self.assertEqual(ref["shift_id"], self.rec.shift_id)
        self.assertEqual(ref["amount_fen"], self.rec.amount_fen)
        # The split/swap payloads cover every page of the ticket.
        self.assertEqual(set(check["runs"]["split"]), set(check["reference"]))
        self.assertEqual(set(check["runs"]["swapped"]), set(check["reference"]))


class BulkRecomputeTests(unittest.TestCase):
    def test_500k_dual_core_under_two_seconds_and_exact(self):
        rows = generate_compact_rows(500_000, seed=20261212)
        t0 = time.perf_counter()
        report = recompute_shift_records(rows, workers=2)
        elapsed = time.perf_counter() - t0
        self.assertEqual(report.records, 500_000)
        self.assertEqual(report.workers, 2)
        self.assertLess(report.seconds, 2.0)
        self.assertLess(elapsed, 2.0)
        self.assertTrue(report.passed)
        # Exact agreement with the single-process reference aggregation.
        acc, counts, total = aggregate_compact(rows)
        cash = sum(v for (si, kind), v in acc.items() if kind == 0)
        electronic = sum(v for (si, kind), v in acc.items() if kind == 1)
        self.assertEqual(report.cash_fen, cash)
        self.assertEqual(report.electronic_fen, electronic)
        self.assertEqual(report.counts, total)
        self.assertEqual(sum(s["count"] for s in report.by_shift.values()), 500_000)

    def test_benchmark_helper_reports_dual_core(self):
        rep = benchmark_recompute(500_000, workers=2)
        self.assertEqual(rep.workers, 2)
        self.assertLess(rep.seconds, 2.0)
        self.assertEqual(rep.records, 500_000)

    def test_recompute_accepts_mixed_record_shapes(self):
        from posmerge.shift import LedgerRow

        rows = [
            ("SH-1", "cash", 100),
            {"shift_id": "SH-1", "method": "wechat", "amount_fen": 200},
            LedgerRow("SH-2", "card", 300),
            (1, 1, 400),  # canonical compact: shift idx 1, electronic
        ]
        rep = recompute_shift_records(rows, workers=2)
        self.assertEqual(rep.cash_fen, 100)
        self.assertEqual(rep.electronic_fen, 200 + 300 + 400)
        self.assertEqual(rep.by_shift["SH-1"]["cash_fen"], 100)
        self.assertEqual(rep.by_shift["SH-1"]["electronic_fen"], 200)
        self.assertEqual(rep.by_shift["SH-2"]["electronic_fen"], 300 + 400)
        self.assertEqual(rep.by_shift["SH-3"]["cash_fen"], 0)
        self.assertEqual(rep.by_shift["SH-3"]["electronic_fen"], 0)


class ServerApiTests(unittest.TestCase):
    server = None
    thread = None
    base = ""

    @classmethod
    def setUpClass(cls):
        from posmerge.server import Handler
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        cls.base = f"http://127.0.0.1:{cls.server.server_address[1]}"
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join(timeout=5)

    def _get(self, path):
        with urllib.request.urlopen(self.base + path, timeout=60) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def test_daily_endpoint_balances(self):
        d = self._get("/api/daily")
        self.assertEqual(d["posting_count"], 900)
        self.assertTrue(d["balanced"])
        self.assertEqual(len(d["shifts"]), 3)
        self.assertEqual(d["cash_fen"] + d["electronic_fen"], d["total_fen"])
        self.assertGreaterEqual(sum(len(s["cross_shift_tickets"]) for s in d["shifts"]), 30)

    def test_daily_ticket_reverse_lookup_endpoint(self):
        rec = max(CORPUS.cross_records(), key=lambda r: r.total_pages)
        d = self._get(f"/api/daily/ticket?ticket={rec.ticket_key}")
        self.assertEqual(d["finance_record"]["ticket_key"], rec.ticket_key)
        self.assertIsNotNone(d["settled_entry"])
        self.assertEqual(len(d["pages"]), rec.total_pages)
        proxy = [p for p in d["pages"]
                 if p["cashier_id"] != d["settled_entry"]["cashier_id"] and not p["reprint_of"]]
        self.assertEqual(len(proxy), len(rec.proxy_pages))

    def test_order_check_endpoint(self):
        d = self._get("/api/payment-order-check")
        self.assertTrue(d["passed"], d["worst_drift"])
        self.assertLess(d["worst_drift"], 0.0002)

    def test_recompute_endpoint_under_two_seconds(self):
        t0 = time.perf_counter()
        d = self._get("/api/recompute?n=500000&workers=2")
        elapsed = time.perf_counter() - t0
        self.assertEqual(d["records"], 500_000)
        self.assertEqual(d["workers"], 2)
        self.assertTrue(d["passed"])
        self.assertLess(elapsed, 2.0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
