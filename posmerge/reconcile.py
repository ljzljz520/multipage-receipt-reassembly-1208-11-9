"""Reconciliation against the cashier ledger and the pending-review list.

Two sources are cross-checked per ticket:

* 收款底签 -- the store ledger: which stubs were published, their expected
  page count and booked total.
* 逐页推断 -- the merge engine: pages rebuilt from the actual line boxes.

A ticket is only booked once.  If a roll is already balanced, later re-sent
frames (including a partner store's tail set arriving under the shared root)
must not put it back into the books.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional

from .dataset import Dataset
from .engine import MergeEngine, ResourceBudget, deliver_worker_batches
from .model import TicketResult, fen_to_str


@dataclass
class TicketAudit:
    ticket_key: str
    store_id: str
    expected_pages: int
    received_pages: int
    missing_pages: list[int]
    duplicate_pages: list[int]
    complete: bool
    balanced: bool
    merged_fen: int
    spill_fen: int
    ledger_fen: int
    overflow_fen: int          # booked beyond merged+spill (>=0), or overprint
    rebooked: bool
    in_manifest_only: bool     # declared in stubs, no physical pages
    status: str

    def as_dict(self) -> dict:
        return {
            "ticket_key": self.ticket_key,
            "store_id": self.store_id,
            "expected_pages": self.expected_pages,
            "received_pages": self.received_pages,
            "missing_pages": self.missing_pages,
            "duplicate_pages": self.duplicate_pages,
            "complete": self.complete,
            "balanced": self.balanced,
            "merged_fen": self.merged_fen,
            "merged": fen_to_str(self.merged_fen),
            "spill_fen": self.spill_fen,
            "ledger_fen": self.ledger_fen,
            "ledger": fen_to_str(self.ledger_fen),
            "overflow_fen": self.overflow_fen,
            "rebooked": self.rebooked,
            "in_manifest_only": self.in_manifest_only,
            "status": self.status,
        }


@dataclass
class StoreAudit:
    store_id: str
    ledger_fen: int
    booked_fen: int
    spill_fen: int
    overflow_fen: int
    balanced: bool
    tickets: list[TicketAudit] = field(default_factory=list)

    def as_dict(self) -> dict:
        return {
            "store_id": self.store_id,
            "ledger_fen": self.ledger_fen,
            "ledger": fen_to_str(self.ledger_fen),
            "booked_fen": self.booked_fen,
            "booked": fen_to_str(self.booked_fen),
            "spill_fen": self.spill_fen,
            "overflow_fen": self.overflow_fen,
            "balanced": self.balanced,
            "tickets": [t.as_dict() for t in self.tickets],
        }


@dataclass
class Reconciliation:
    stores: list[StoreAudit]
    review: list[dict]
    conflicts: list[dict]
    stats: dict
    rebook_blocked: list[str]

    def as_dict(self) -> dict:
        return {
            "stores": [s.as_dict() for s in self.stores],
            "review": self.review,
            "conflicts": self.conflicts,
            "stats": self.stats,
            "rebook_blocked": self.rebook_blocked,            "balanced": all(s.balanced for s in self.stores),
        }


def reconcile(
    dataset: Dataset,
    *,
    swap: bool = False,
    budget: Optional[ResourceBudget] = None,
    engine: Optional[MergeEngine] = None,
) -> Reconciliation:
    eng = engine or MergeEngine(budget)

    # 1) the ordinary run: both counters deliver from their own page 1.  Pages
    #    are attributed to a roll by their printed rows, so the two stores can
    #    share a stub root without ever crossing.
    ordered = deliver_worker_batches(dataset.pages, swap=swap)
    eng.ingest(ordered, finalize_ready=True)
    results = eng.flush()

    # 2) supplement re-delivery, after the books closed.  The partner store's
    #    complete tail set is handed over first, still stamped with the shared
    #    root and routed at the wrong counter.  Any frame landing on an
    #    already-balanced roll is refused -- the roll is not re-booked -- but it
    #    stays visible in the review list, traced back to the physical page of
    #    the worker that actually delivered its line boxes.
    if dataset.resend_batch:
        eng.ingest(dataset.resend_batch, finalize_ready=False)
        results = eng.flush()

    refused = eng.rebook_refused()
    rebook_blocked = sorted({r["ticket_key"] for r in refused})
    resend_review: list[dict] = []
    for r in refused:
        resend_review.append({
            "worker_id": r["worker_id"],
            "store_id": r["store_id"],
            "ticket_key": r["ticket_key"],
            "reason": "resend_refused_balanced",
            "expected_pages": None,
            "received_pages": [],
            "missing_pages": [],
            "frames": [{
                "worker_id": r["booked_worker_id"] or r["worker_id"],
                "delivered_by": r["worker_id"],
                "page_no": r["booked_page_no"] if r["booked_page_no"] is not None else r["page_no"],
                "page_uid": r["page_uid"],
                "frame_digest": r["frame_digest"],
                "n_lines": r["n_lines"],
                "identity_source": r["identity_source"],
                "conflicts": r["conflicts"],
            }],
        })

    spec_map = dataset.spec_map()
    stores: list[StoreAudit] = []
    for store_id, ledger in sorted(dataset.ledgers.items()):
        ticket_audits: list[TicketAudit] = []
        booked_fen = spill_fen = overflow_fen = 0
        for tkey, tledger in sorted(ledger.tickets.items()):
            spec = spec_map.get(tkey)
            expected_pages = spec.total_pages if spec else 0
            result: Optional[TicketResult] = results.get((store_id, tkey))

            if result is None:
                # declared in the stub manifest but no physical frames: frozen
                # or void.  Must not be booked.
                ticket_audits.append(TicketAudit(
                    ticket_key=tkey, store_id=store_id,
                    expected_pages=expected_pages, received_pages=0,
                    missing_pages=list(range(1, expected_pages + 1)),
                    duplicate_pages=[], complete=False, balanced=False,
                    merged_fen=0, spill_fen=0, ledger_fen=tledger.total_fen,
                    overflow_fen=0, rebooked=False,
                    in_manifest_only=not tledger.published,
                    status="frozen" if not tledger.published else "absent",
                ))
                continue

            overflow = max(0, result.ledger_total_fen - (result.merged_total_fen + result.spill_fen))
            negative = result.ledger_total_fen and (result.merged_total_fen + result.spill_fen) > result.ledger_total_fen
            balanced = (
                result.complete
                and not result.missing_pages
                and (result.merged_total_fen + result.spill_fen == result.ledger_total_fen)
            )
            status = "balanced" if balanced else (
                "missing_pages" if result.missing_pages else "unbalanced")
            if result.duplicate_pages:
                status = "duplicate_pages"

            if tledger.published and balanced:
                booked_fen += result.merged_total_fen
                spill_fen += result.spill_fen
                overflow_fen += overflow
            ticket_audits.append(TicketAudit(
                ticket_key=tkey, store_id=store_id,
                expected_pages=expected_pages,
                received_pages=len(result.page_order),
                missing_pages=result.missing_pages,
                duplicate_pages=result.duplicate_pages,
                complete=result.complete, balanced=balanced,
                merged_fen=result.merged_total_fen,
                spill_fen=result.spill_fen,
                ledger_fen=result.ledger_total_fen,
                overflow_fen=overflow, rebooked=False,
                in_manifest_only=False, status=status,
            ))

        stores.append(StoreAudit(
            store_id=store_id,
            ledger_fen=ledger.total_fen,
            booked_fen=booked_fen,
            spill_fen=spill_fen,
            overflow_fen=overflow_fen,
            balanced=(booked_fen + spill_fen == ledger.total_fen),
            tickets=ticket_audits,
        ))

    review = [e.as_dict() for e in eng.review_entries(results)]
    review.extend(resend_review)
    return Reconciliation(
        stores=stores, review=review, conflicts=eng.conflict_log(),
        stats={
            "pages_in": eng.stats.pages_in,
            "duplicates": eng.stats.duplicates,
            "conflicts": eng.stats.conflicts,
            "spilled": eng.stats.pages_spilled,
            "reloaded": eng.stats.pages_reloaded,
            "peak_buffered": eng.stats.peak_buffered,
            "resource_hits": eng.stats.resource_hits,
        },
        rebook_blocked=rebook_blocked,
    )


def results_for_display(results: dict[tuple[str, str], TicketResult]) -> list[dict]:
    return [r.as_dict() for _, r in sorted(results.items())]
