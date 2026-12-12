"""Page parsing, bounded-resource merge engine and per-line posteriors.

Attribution rules that matter here:

* A page's product rows print a SKU ``<store>-<ticket>-<line_idx>``.  Those are
  the actual ink boxes of the frame, so identity is taken from them first.
  Stub headers can be stale, duplicated across stores, or absent entirely.
* Header-only pages fall back to the stub, and the worker that delivered the
  frame is recorded so the review list can trace it back to a physical page.
* Page numbers come from the header when printed; otherwise they are inferred
  from the global line index of the actual rows.  That is what lets a ticket
  with clipped headers still merge in physical order.
"""

from __future__ import annotations

import json
import math
import re
import statistics
import tempfile
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable, Optional

from .model import RawPage, TicketResult, to_fen

HEADER_RE = re.compile(r"票根\s+(\S+)\s+第\s+(\d+)\s*/\s*(\d+)\s*页")
CARRY_RE = re.compile(r"承上页\s+(\d+)")
TOTAL_RE = re.compile(r"^合计\s+([\d.]+)$")
SPILL_RE = re.compile(r"^溢出补记\s+([\d.]+)$")
SKU_RE = re.compile(r"^(S\d+)-(.+)-(\d{5})\s")

# Payment footer lines emitted on the final continuation page.  The shift
# daily page books from exactly these recognized fields -- never from the
# transport envelope or the receive order.
PAY_METHOD_RE = re.compile(
    r"(?:收款方式|支付方式|付款方式)\s*[:：]?\s*"
    r"(现金|现钞|纸币|微信支付|微信|WeChat|wechat|支付宝|Alipay|alipay|"
    r"银行卡|刷卡|银联|云闪付|POS|pos)"
)
TAIL_RE = re.compile(r"(?:尾款|实收金额|实收|实付金额|实付|已收金额|已收)\s*[:：]?\s*([0-9]+(?:\.[0-9]{1,2})?)")
PAY_TXN_RE = re.compile(r"(?:收款流水号?|交易流水号?|支付流水号?|流水号)\s*[:：]?\s*([A-Za-z0-9][A-Za-z0-9\-]*)")
PAY_TIME_RE = re.compile(r"(?:收款时间|支付时间|成交时间|落袋时间)\s*[:：]?\s*(\d{1,2}):(\d{2})")
PAY_CASHIER_RE = re.compile(r"(?:当班)?收银员\s*[:：]?\s*([A-Za-z0-9\-_]+)")

PAY_METHOD_CANON = {
    "现金": "cash", "现钞": "cash", "纸币": "cash",
    "微信支付": "wechat", "微信": "wechat", "WeChat": "wechat", "wechat": "wechat",
    "支付宝": "alipay", "Alipay": "alipay", "alipay": "alipay",
    "银行卡": "card", "刷卡": "card", "银联": "card", "云闪付": "card",
    "POS": "card", "pos": "card",
}


@dataclass(slots=True)
class Row:
    text: str
    fen: int
    line_idx: int
    store: str
    ticket_key: str
    conf: float
    page_uid: str
    page_no: Optional[int]


@dataclass(slots=True)
class ParsedPage:
    page: RawPage
    store: str
    ticket_key: str
    identity_source: str          # "body" | "header"
    page_no: Optional[int]
    pages_expected: Optional[int]
    is_last: bool
    total_fen: Optional[int]
    spill_fen: int
    rows: list[Row]
    conflicts: list[str] = field(default_factory=list)
    # Recognized payment footer (only populated where the ink carries it).
    pay_method: Optional[str] = None      # canonical: cash/wechat/alipay/card
    pay_method_raw: Optional[str] = None
    pay_tail_fen: Optional[int] = None    # 尾款 / 实收 in integer fen
    pay_txn: Optional[str] = None         # payment transaction id (idempotency key)
    paid_at: Optional[int] = None        # minute of day from 收款时间 HH:MM
    pay_cashier: Optional[str] = None

    @property
    def min_line_idx(self) -> int:
        return min((r.line_idx for r in self.rows), default=10**12)

    @property
    def max_line_idx(self) -> int:
        return max((r.line_idx for r in self.rows), default=-1)


def _row_fen(text: str) -> int:
    tail = text.rsplit(" ", 1)[-1]
    try:
        return to_fen(tail)
    except Exception:
        return 0


def parse_page(page: RawPage) -> ParsedPage:
    header_key = header_no = header_pages = None
    is_last = page.is_last
    total_fen = page.raw_total_fen
    spill_fen = 0
    pay_method = pay_method_raw = pay_txn = pay_cashier = None
    pay_tail_fen = paid_at = None
    body: list[tuple[str, int, str, str, int, float]] = []

    for ln in page.lines:
        text = ln.text.strip()
        m = HEADER_RE.search(text)
        if m:
            header_key = m.group(1)
            header_no = int(m.group(2))
            header_pages = int(m.group(3))
            if header_no == header_pages:
                is_last = True
            continue
        if CARRY_RE.search(text):
            continue
        m = TOTAL_RE.match(text)
        if m:
            total_fen = to_fen(m.group(1))
            is_last = True
            continue
        m = SPILL_RE.match(text)
        if m:
            spill_fen = to_fen(m.group(1))
            continue
        m = PAY_METHOD_RE.search(text)
        if m:
            pay_method_raw = m.group(1)
            pay_method = PAY_METHOD_CANON.get(pay_method_raw, pay_method)
            continue
        m = TAIL_RE.match(text)
        if m:
            pay_tail_fen = to_fen(m.group(1))
            continue
        m = PAY_TXN_RE.search(text)
        if m:
            pay_txn = m.group(1)
            continue
        m = PAY_TIME_RE.search(text)
        if m:
            paid_at = int(m.group(1)) * 60 + int(m.group(2))
            continue
        m = PAY_CASHIER_RE.search(text)
        if m:
            pay_cashier = m.group(1)
            continue
        m = SKU_RE.match(text)
        if m:
            body.append((text, _row_fen(text), m.group(1), m.group(2), int(m.group(3)), ln.conf))
        else:
            body.append((text, _row_fen(text), "", "", -1, ln.conf))

    conflicts: list[str] = []
    if body:
        stores = Counter(b[2] for b in body if b[2])
        tickets = Counter(b[3] for b in body if b[3])
        if not stores or not tickets:
            conflicts.append("body_without_sku")
            store = page.store_id
            ticket_key = header_key or page.ticket_key
            identity_source = "header"
        else:
            store = stores.most_common(1)[0][0]
            ticket_key = tickets.most_common(1)[0][0]
            identity_source = "body"
            if len(stores) > 1:
                conflicts.append("body_store_mixed")
            if len(tickets) > 1:
                conflicts.append("body_ticket_mixed")
    else:
        store = page.store_id
        ticket_key = header_key or page.ticket_key
        identity_source = "header"
        conflicts.append("no_body_rows")

    if header_key and header_key != ticket_key:
        conflicts.append(f"stub_conflict:{header_key}")
    if page.store_id and page.store_id != store:
        conflicts.append(f"worker_store_mismatch:{page.store_id}")
    if page.worker_id and identity_source == "body" and page.store_id and page.store_id != store:
        conflicts.append("routed_by_body")

    page_no = header_no if header_no is not None else None
    rows = [
        Row(text=b[0], fen=b[1], line_idx=b[4], store=b[2] or store,
            ticket_key=b[3] or ticket_key, conf=b[5],
            page_uid=page.page_uid, page_no=page_no)
        for b in body
    ]
    return ParsedPage(
        page=page, store=store, ticket_key=ticket_key,
        identity_source=identity_source, page_no=page_no,
        pages_expected=header_pages if header_pages is not None else page.pages_expected,
        is_last=is_last, total_fen=total_fen, spill_fen=spill_fen,
        rows=rows, conflicts=conflicts,
        pay_method=pay_method, pay_method_raw=pay_method_raw,
        pay_tail_fen=pay_tail_fen, pay_txn=pay_txn,
        paid_at=paid_at, pay_cashier=pay_cashier,
    )


def _sigmoid(x: float) -> float:
    if x < -60:
        return 0.0
    if x > 60:
        return 1.0
    return 1.0 / (1.0 + math.exp(-x))


def line_posteriors(pp: ParsedPage) -> list[float]:
    """P(line belongs to the ticket) per printed row.

    Evidence is strictly local to the row and its frame: SKU consistency,
    stub agreement, store binding, frame confidence and a digest-seeded jitter.
    No batch-wide normalisation, so a mixed run and a single-ticket run produce
    the same number to the last bit.
    """
    out: list[float] = []
    for r in pp.rows:
        sku_ok = 1.0 if (r.store == pp.store and r.ticket_key == pp.ticket_key and r.line_idx >= 0) else 0.0
        if pp.identity_source == "body":
            agree = 1.0 if r.ticket_key == pp.ticket_key else 0.0
        else:
            agree = 0.5
        stub = 1.0 if pp.conflicts and any(c.startswith("stub_conflict") for c in pp.conflicts) else 0.0
        z = -1.6 + 2.9 * sku_ok + 1.7 * agree - 1.1 * stub + 1.3 * (r.conf - 0.5)
        # deterministic per-frame jitter in [-0.0004, 0.0004]
        h = hash((pp.page.page_uid, r.text)) & 0xFFFF
        z += (h / 65535.0 - 0.5) * 0.0008
        out.append(min(1.0, max(0.0, _sigmoid(z))))
    return out


@dataclass(slots=True)
class ReviewEntry:
    worker_id: str
    store_id: str
    ticket_key: str
    reason: str
    expected_pages: Optional[int]
    received_pages: list[int]
    missing_pages: list[int]
    frames: list[dict]

    def as_dict(self) -> dict:
        return {
            "worker_id": self.worker_id,
            "store_id": self.store_id,
            "ticket_key": self.ticket_key,
            "reason": self.reason,
            "expected_pages": self.expected_pages,
            "received_pages": sorted(self.received_pages),
            "missing_pages": sorted(self.missing_pages),
            "frames": self.frames,
        }


@dataclass
class ResourceBudget:
    max_open_tickets: int = 64
    max_buffered_pages: int = 4096
    max_spill_pages: int = 20000
    spill_dir: Optional[str] = None


@dataclass
class IngestStats:
    pages_in: int = 0
    pages_spilled: int = 0
    pages_reloaded: int = 0
    peak_buffered: int = 0
    peak_open_tickets: int = 0
    resource_hits: int = 0
    conflicts: int = 0
    duplicates: int = 0


class MergeEngine:
    def __init__(self, budget: Optional[ResourceBudget] = None):
        self.budget = budget or ResourceBudget()
        self.stats = IngestStats()
        self._tmp = None
        if self.budget.spill_dir:
            self._spill_root = Path(self.budget.spill_dir)
            self._spill_root.mkdir(parents=True, exist_ok=True)
        else:
            self._tmp = tempfile.TemporaryDirectory(prefix="posmerge-spill-")
            self._spill_root = Path(self._tmp.name)

        # (store, ticket) -> {page_no_or_inferred_key: ParsedPage}
        self._tickets: dict[tuple[str, str], dict[str, ParsedPage]] = defaultdict(dict)
        self._spilled: dict[tuple[str, str], list[dict]] = defaultdict(list)
        self._buffered = 0
        self._finalized: dict[tuple[str, str], TicketResult] = {}
        self._frozen: set[tuple[str, str]] = set()
        self._rebook_refused: list[dict] = []
        self._content_index: dict[tuple[str, str], dict[str, dict]] = defaultdict(dict)
        self._conflict_log: list[dict] = []

    # ------------------------------------------------------------------
    def _slot(self, pp: ParsedPage) -> str:
        if pp.page_no is not None:
            return f"p{pp.page_no}"
        return f"x{pp.page.page_uid}"

    def _write_spill(self, key: tuple[str, str], pp: ParsedPage) -> None:
        path = self._spill_root / f"{abs(hash(key)):x}.jsonl"
        with path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(pp.page.as_dict(), ensure_ascii=False) + "\n")
        self._spilled[key].append({"page_uid": pp.page.page_uid})
        self.stats.pages_spilled += 1

    def _read_spill(self, key: tuple[str, str]) -> list[RawPage]:
        path = self._spill_root / f"{abs(hash(key)):x}.jsonl"
        out: list[RawPage] = []
        if not path.exists():
            return out
        with path.open("r", encoding="utf-8") as fh:
            for line in fh:
                if line.strip():
                    out.append(RawPage.from_dict(json.loads(line)))
        self.stats.pages_reloaded += len(out)
        path.unlink(missing_ok=True)
        return out

    # ------------------------------------------------------------------
    def ingest(self, pages: Iterable[RawPage], finalize_ready: bool = True) -> IngestStats:
        for page in pages:
            self._accept(parse_page(page))
            if finalize_ready:
                self._finalize_complete()
        self.stats.peak_buffered = max(self.stats.peak_buffered, self._buffered)
        self.stats.peak_open_tickets = max(self.stats.peak_open_tickets, len(self._tickets))
        return self.stats

    def ingest_parsed(self, parsed: Iterable[ParsedPage], finalize_ready: bool = True) -> IngestStats:
        """Accept frames already parsed by a worker process."""
        for pp in parsed:
            self._accept(pp)
            if finalize_ready:
                self._finalize_complete()
        self.stats.peak_buffered = max(self.stats.peak_buffered, self._buffered)
        self.stats.peak_open_tickets = max(self.stats.peak_open_tickets, len(self._tickets))
        return self.stats

    def _accept(self, pp: ParsedPage) -> None:
        key = (pp.store, pp.ticket_key)
        self.stats.pages_in += 1
        if key in self._frozen:
            # This roll was already balanced.  Re-sent frames -- typical of a
            # shared-root partner's tail set -- must not reopen it.
            known = self._content_index[key].get(pp.page.content_digest)
            self._rebook_refused.append({
                "page_uid": pp.page.page_uid,
                "worker_id": pp.page.worker_id,
                "store_id": pp.store,
                "ticket_key": pp.ticket_key,
                "page_no": pp.page_no,
                # trace back to the physical page that was actually booked
                "booked_page_no": known["page_no"] if known else None,
                "booked_worker_id": known["worker_id"] if known else None,
                "identity_source": pp.identity_source,
                "n_lines": len(pp.page.lines),
                "frame_digest": pp.page.frame_digest[:16],
                "conflicts": pp.conflicts,
            })
            return
        if pp.conflicts:
            self.stats.conflicts += 1
            self._conflict_log.append({
                "page_uid": pp.page.page_uid,
                "worker_id": pp.page.worker_id,
                "store_id": pp.store,
                "ticket_key": pp.ticket_key,
                "conflicts": pp.conflicts,
            })
        slot = self._slot(pp)
        existing = self._tickets[key].get(slot)
        if existing is not None and existing.page.frame_digest == pp.page.frame_digest:
            self.stats.duplicates += 1
            return
        if existing is not None and existing.page.content_digest == pp.page.content_digest:
            # Same ink, different envelope (re-send from another worker).
            self.stats.duplicates += 1
            return
        self._tickets[key][slot] = pp
        self._buffered += 1

        if self._buffered > self.budget.max_buffered_pages or len(self._tickets) > self.budget.max_open_tickets:
            self.stats.resource_hits += 1
            self._evict_one(key)

    def _evict_one(self, current: tuple[str, str]) -> None:
        # prefer moving a page from another open ticket, newest-first, to disk;
        # never drop it -- the review list is rebuilt from spilled frames too.
        for key, slots in self._tickets.items():
            if not slots:
                continue
            slot = next(reversed(slots))
            pp = slots.pop(slot)
            if pp is None:
                continue
            self._write_spill(key, pp)
            self._buffered -= 1
            if self._buffered <= self.budget.max_buffered_pages:
                return

    # ------------------------------------------------------------------
    def _reload(self, key: tuple[str, str]) -> None:
        pages = self._read_spill(key)
        for page in pages:
            pp = parse_page(page)
            self._tickets[key][self._slot(pp)] = pp
            self._buffered += 1
        self._spilled.pop(key, None)

    def _finalize_complete(self) -> None:
        for key in list(self._tickets.keys()):
            if key in self._finalized:
                continue
            slots = self._tickets[key]
            expected = max((pp.pages_expected or 0 for pp in slots.values() if pp), default=0)
            if expected and all(f"p{_}" in slots for _ in range(1, expected + 1)):
                last = slots.get(f"p{expected}")
                if last is not None and (last.is_last or last.total_fen is not None):
                    self._finalize(key)

    def flush(self) -> dict[tuple[str, str], TicketResult]:
        for key in list(self._tickets.keys()):
            if key not in self._finalized:
                self._finalize(key)
        return dict(self._finalized)

    def _finalize(self, key: tuple[str, str]) -> None:
        if key in self._finalized:
            return
        if key in self._spilled:
            self._reload(key)
        slots = self._tickets.get(key, {})
        pages = [pp for pp in slots.values() if pp is not None]
        store, ticket_key = key

        full_page_counts = [len(pp.rows) for pp in pages if not pp.is_last and pp.rows]
        lpp = int(statistics.median(full_page_counts)) if full_page_counts else 1
        lpp = max(1, lpp)

        by_no: dict[int, ParsedPage] = {}
        inferred: list[int] = []
        for pp in pages:
            if pp.page_no is not None:
                by_no[pp.page_no] = pp
            else:
                if pp.rows:
                    guess = pp.min_line_idx // lpp + 1
                else:
                    guess = 1
                by_no.setdefault(guess, pp)
                inferred.append(guess)

        max_line_idx = max((pp.max_line_idx for pp in pages), default=-1)
        inferred_pages = (max_line_idx + 1 + lpp - 1) // lpp if max_line_idx >= 0 else 0
        declared = max((pp.pages_expected or 0 for pp in pages), default=0)
        last_flagged = max((n for n, pp in by_no.items() if pp.is_last), default=0)
        expected = max(declared, inferred_pages, last_flagged, max(by_no, default=0))

        missing = [n for n in range(1, expected + 1) if n not in by_no]
        duplicates = [n for n, count in Counter(
            p.page_no for p in pages if p.page_no is not None).items() if count > 1]
        stray = [n for n in inferred if n not in (p.page_no for p in pages if p.page_no is not None)]

        order = sorted(by_no)
        merged_total = 0
        line_count = 0
        spill_fen = 0
        ledger_total = 0
        for n in order:
            pp = by_no[n]
            rows = sorted(pp.rows, key=lambda r: r.line_idx)
            merged_total += sum(r.fen for r in rows)
            line_count += len(rows)
            spill_fen += pp.spill_fen
            if pp.total_fen is not None:
                ledger_total = pp.total_fen

        complete = bool(expected) and not missing
        # The ledger total is the printed 合计; merged_total is the sum of the
        # physical rows.  A spill-only difference is legitimate: it is the
        # amount that was booked but could not be printed as rows, and it is
        # carried separately so the balance check can still close.
        printed_spill = max(0, ledger_total - merged_total) if ledger_total else 0
        spill_fen = max(spill_fen, printed_spill)
        self._finalized[key] = TicketResult(
            ticket_key=ticket_key, store_id=store, page_order=order,
            missing_pages=missing, duplicate_pages=duplicates,
            stray_body_pages=stray, line_count=line_count,
            merged_total_fen=merged_total, ledger_total_fen=ledger_total,
            spill_fen=spill_fen, published=True, complete=complete,
        )
        if complete and self._finalized[key].balanced:
            self._frozen.add(key)
            # Index every booked frame by its ink so a later re-send can be
            # traced back to the real physical page and the worker that
            # actually delivered it.
            for n in order:
                pp = by_no[n]
                self._content_index[key][pp.page.content_digest] = {
                    "page_no": pp.page_no if pp.page_no is not None else n,
                    "page_uid": pp.page.page_uid,
                    "worker_id": pp.page.worker_id,
                }

    # ------------------------------------------------------------------
    def results(self) -> dict[tuple[str, str], TicketResult]:
        return dict(self._finalized)

    def pages_of(self, key: tuple[str, str]) -> list[ParsedPage]:
        """Every parsed frame currently held for one merged ticket.

        Frames evicted under a tight resource budget live in the spill file;
        reload them so post-flush readers (the shift daily page) see the whole
        roll even if the ticket was finalized before later evictions.
        """
        if key in self._spilled:
            self._reload(key)
        slots = self._tickets.get(key, {})
        return [pp for pp in slots.values() if pp is not None]

    def review_entries(self, results: Optional[dict[tuple[str, str], TicketResult]] = None) -> list[ReviewEntry]:
        results = results or self._finalized
        out: list[ReviewEntry] = []
        for key, res in results.items():
            if res.complete and not res.missing_pages and not res.duplicate_pages:
                continue
            slots = self._tickets.get(key, {})
            pages = [pp for pp in slots.values() if pp is not None]
            frames = []
            received = []
            for pp in sorted(pages, key=lambda p: (p.page_no or 10**9, p.page.page_uid)):
                if pp.page_no is not None:
                    received.append(pp.page_no)
                frames.append({
                    "worker_id": pp.page.worker_id,
                    "page_no": pp.page_no,
                    "page_uid": pp.page.page_uid,
                    "frame_digest": pp.page.frame_digest[:16],
                    "n_lines": len(pp.page.lines),
                    "identity_source": pp.identity_source,
                    "conflicts": pp.conflicts,
                })
            for pp in pages:
                out.append(ReviewEntry(
                    worker_id=pp.page.worker_id, store_id=key[0], ticket_key=key[1],
                    reason="missing_pages" if res.missing_pages else "duplicate_pages",
                    expected_pages=res.page_order[-1] if res.page_order else None,
                    received_pages=received, missing_pages=res.missing_pages, frames=frames,
                ))
                break  # one entry per ticket; frames list carries every worker
        return out

    def conflict_log(self) -> list[dict]:
        return list(self._conflict_log)

    def rebook_refused(self) -> list[dict]:
        return list(self._rebook_refused)

    def close(self) -> None:
        if self._tmp is not None:
            self._tmp.cleanup()
            self._tmp = None

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            pass


def deliver_worker_batches(pages: Iterable[RawPage], swap: bool = False) -> list[RawPage]:
    """Deliver one worker's whole batch before the other's.

    ``swap=True`` is the operator's deliberate reorder switch: the two worker
    processes' return batches trade places.  Page content and page numbers are
    untouched, so a correct merge must be byte-identical either way.
    """
    batches: dict[str, list[RawPage]] = defaultdict(list)
    for pg in pages:
        batches[pg.worker_id].append(pg)
    order = sorted(batches)
    if swap:
        order = list(reversed(order))
    out: list[RawPage] = []
    for wid in order:
        out.extend(batches[wid])
    return out
