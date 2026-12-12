"""Cashier-shift daily settlement built on the continuation-page reader.

The daily page does not invent its own figures.  It consumes exactly the two
things ``parse_page``/``payment_posteriors`` pull out of the merged long
receipts:

* the payment method printed in the final payment footer (cash vs the
  electronic family wechat/alipay/card);
* the final collected amount (尾款 / 实收), kept as integer fen.

Attribution rules
-----------------
* A long ticket that crosses a hand-over node is booked into the shift that
  owns the *final collection* time (落袋时间), parsed from the last page's
  ``收款时间``.  Pages physically printed by the previous shift's cashier are
  kept as reverse-lookup ``proxy_pages`` on that shift's daily page.
* Every payment carries its printed transaction id (收款流水).  The posting
  journal keys on it, so mid-run reprints and after-close supplement prints
  -- and re-running the whole settlement -- can never book a second entry.
* Payment posteriors are pure functions of one frame's ink plus a stable
  content digest (``hashlib``, never the salted built-in ``hash``), so two
  processes splitting front/back pages and swapping the inputs score every
  page identically to the single-ticket reference.

The bulk recompute path is a small two-process fan-out over compact
``(shift_idx, kind, fen)`` rows; 500k rows stay well under two seconds on
two cores.
"""

from __future__ import annotations

import hashlib
import math
import multiprocessing as mp
import random
import re
import time
from dataclasses import dataclass, field
from typing import Any, Iterable, Optional, Sequence

from .engine import (
    MergeEngine,
    ParsedPage,
    ResourceBudget,
    deliver_worker_batches,
    parse_page,
)
from .model import RawLine, RawPage, fen_to_str

# ---------------------------------------------------------------------------
# Shift calendar
# ---------------------------------------------------------------------------

DAY_MINUTES = 24 * 60

METHOD_CASH = "cash"
METHOD_WECHAT = "wechat"
METHOD_ALIPAY = "alipay"
METHOD_CARD = "card"
PAY_METHODS: tuple[str, ...] = (METHOD_CASH, METHOD_WECHAT, METHOD_ALIPAY, METHOD_CARD)
ELECTRONIC_METHODS: tuple[str, ...] = (METHOD_WECHAT, METHOD_ALIPAY, METHOD_CARD)
METHOD_GROUP: dict[str, str] = {
    METHOD_CASH: "cash",
    METHOD_WECHAT: "electronic",
    METHOD_ALIPAY: "electronic",
    METHOD_CARD: "electronic",
}
METHOD_LABELS: dict[str, str] = {
    METHOD_CASH: "现金",
    METHOD_WECHAT: "微信支付",
    METHOD_ALIPAY: "支付宝",
    METHOD_CARD: "银行卡",
}
METHOD_FROM_LABEL: dict[str, str] = {v: k for k, v in METHOD_LABELS.items()}

SHIFT_IDS: tuple[str, ...] = ("SH-1", "SH-2", "SH-3")


@dataclass(frozen=True, slots=True)
class Shift:
    shift_id: str
    name: str
    cashier_id: str
    start: int          # minute of day, inclusive
    end: int            # minute of day, exclusive (1440 = midnight)

    @property
    def window(self) -> str:
        return f"{hhmm(self.start)}-{hhmm(self.end % DAY_MINUTES)}"

    def as_dict(self) -> dict:
        return {
            "shift_id": self.shift_id,
            "name": self.name,
            "cashier_id": self.cashier_id,
            "start_minute": self.start,
            "end_minute": self.end,
            "window": self.window,
        }


DEFAULT_SHIFTS: tuple[Shift, ...] = (
    Shift("SH-1", "夜班", "C1", 0, 480),     # 00:00-08:00
    Shift("SH-2", "早班", "C2", 480, 960),   # 08:00-16:00
    Shift("SH-3", "中班", "C3", 960, 1440),  # 16:00-24:00
)


def hhmm(minute: int) -> str:
    m = minute % DAY_MINUTES
    return f"{m // 60:02d}:{m % 60:02d}"


def shift_at_minute(minute_of_day: int, shifts: Sequence[Shift] = DEFAULT_SHIFTS) -> Shift:
    """Shift owning a minute-of-day timestamp (circular at midnight)."""
    m = minute_of_day % DAY_MINUTES
    for s in shifts:
        if s.start <= m < s.end:
            return s
    return shifts[-1]


def shift_at_abs(abs_minute: int, shifts: Sequence[Shift] = DEFAULT_SHIFTS) -> Shift:
    """Shift owning an absolute minute axis (negative = before day zero)."""
    return shift_at_minute(abs_minute, shifts)


def method_group(method: str) -> str:
    return METHOD_GROUP.get(method, "electronic")


# ---------------------------------------------------------------------------
# Payment-method recognition: local, deterministic per-frame posteriors
# ---------------------------------------------------------------------------

_KEYWORD_RE = re.compile(
    r"微信支付|微信|WeChat|wechat|支付宝|Alipay|alipay|银行卡|刷卡|银联|云闪付|POS|pos|现金|现钞|纸币"
)
_KEYWORD_METHOD: dict[str, str] = {}
for _m, _kws in {
    METHOD_CASH: ("现金", "现钞", "纸币"),
    METHOD_WECHAT: ("微信支付", "微信", "WeChat", "wechat"),
    METHOD_ALIPAY: ("支付宝", "Alipay", "alipay"),
    METHOD_CARD: ("银行卡", "刷卡", "银联", "云闪付", "POS", "pos"),
}.items():
    for _kw in _kws:
        _KEYWORD_METHOD[_kw] = _m

_PRIOR: dict[str, float] = {
    METHOD_CASH: -0.15,
    METHOD_WECHAT: 0.25,
    METHOD_ALIPAY: 0.10,
    METHOD_CARD: -0.35,
}


def _stable_unit(seed: bytes) -> float:
    digest = hashlib.sha256(seed).digest()
    return int.from_bytes(digest[:8], "big") / float(1 << 64)


def _evidence_logits(pp: ParsedPage) -> dict[str, float]:
    """Only the payment ink visible on this one frame.

    No batch state, no normalization across pages: this is what makes a mixed
    two-process run and a single-ticket reference score every page alike.
    """
    z = {m: 0.0 for m in PAY_METHODS}
    for ln in pp.page.lines:
        for tok in _KEYWORD_RE.findall(ln.text):
            m = _KEYWORD_METHOD.get(tok)
            if m is not None:
                z[m] += 2.6
    if pp.pay_method in z:
        # parse_page already read the canonical footer label from the ink.
        z[pp.pay_method] += 1.5
    return z


def _payment_logits(pp: ParsedPage) -> dict[str, float]:
    z = dict(_PRIOR)
    for m, v in _evidence_logits(pp).items():
        z[m] += v
    confs = [ln.conf for ln in pp.page.lines if ln.conf]
    conf = sum(confs) / len(confs) if confs else 0.5
    for m in PAY_METHODS:
        z[m] += 0.9 * (conf - 0.5)
        # deterministic per-frame jitter in [-0.0004, 0.0004] logit units;
        # hashlib-seeded so PYTHONHASHSEED / process split cannot move it.
        u = _stable_unit(f"{pp.page.page_uid}\x00pay\x00{m}".encode("utf-8"))
        z[m] += (u - 0.5) * 0.0008
    return z


def _softmax4(z: dict[str, float]) -> dict[str, float]:
    mx = max(z.values())
    ex = {m: math.exp(z[m] - mx) for m in PAY_METHODS}
    total = sum(ex.values())
    probs = {m: ex[m] / total for m in PAY_METHODS}
    probs["electronic"] = sum(probs[m] for m in ELECTRONIC_METHODS)
    return probs


def payment_posteriors(pp: ParsedPage) -> dict[str, float]:
    """Per-page P(method) over the four payment families plus ``electronic``.

    The four family probabilities sum to 1; ``electronic`` is the grouped
    electronic-book probability (wechat+alipay+card == 1 - cash).
    """
    return _softmax4(_payment_logits(pp))


# Descriptive aliases for callers that name the recognition entrypoint.
payment_method_posteriors = payment_posteriors
page_payment_posteriors = payment_posteriors


def cash_electronic_posteriors(pp: ParsedPage) -> dict[str, float]:
    p_cash = payment_posteriors(pp)[METHOD_CASH]
    return {"cash": p_cash, "electronic": 1.0 - p_cash}


def cash_probability(pp: ParsedPage) -> float:
    return payment_posteriors(pp)[METHOD_CASH]


def dominant_payment_method(pp: ParsedPage) -> str:
    probs = payment_posteriors(pp)
    return max(PAY_METHODS, key=lambda m: probs[m])


def score_page(page: RawPage) -> dict[str, Any]:
    pp = parse_page(page)
    probs = payment_posteriors(pp)
    return {
        "page_uid": page.page_uid,
        "page_no": pp.page_no,
        "probs": probs,
        "cash_prob": probs[METHOD_CASH],
        "method": max(PAY_METHODS, key=lambda m: probs[m]),
        "recognized_method": pp.pay_method,
        "tail_fen": pp.pay_tail_fen,
        "txn": pp.pay_txn,
        "paid_at": pp.paid_at,
    }


def score_pages_single(pages: Iterable[RawPage]) -> dict[str, dict[str, float]]:
    """Single-process reference: one process reads the whole ticket."""
    return {r["page_uid"]: r["probs"] for r in (score_page(p) for p in pages)}


def _pay_score_worker(pages: list[RawPage], q: "mp.Queue") -> None:
    q.put([score_page(p) for p in pages])
    q.put(None)


def score_payment_procs(
    front: Sequence[RawPage],
    back: Sequence[RawPage],
    *,
    swap: bool = False,
) -> dict[str, dict[str, float]]:
    """Two processes eat the front/back page groups, then merge scores.

    With ``swap=True`` the two groups are exchanged between the processes;
    the merged per-page probabilities must be identical either way.
    """
    if swap:
        front, back = back, front
    ctx = mp.get_context("fork") if "fork" in mp.get_all_start_methods() else mp.get_context()
    q: "mp.Queue" = ctx.Queue()
    procs = [
        ctx.Process(target=_pay_score_worker, args=(list(front), q), daemon=True),
        ctx.Process(target=_pay_score_worker, args=(list(back), q), daemon=True),
    ]
    for p in procs:
        p.start()
    records: list[list[dict]] = []
    sentinels = 0
    while sentinels < len(procs):
        item = q.get()
        if item is None:
            sentinels += 1
        else:
            records.append(item)
    for p in procs:
        p.join()
    merged: dict[str, dict[str, float]] = {}
    for batch in records:
        for r in batch:
            merged[r["page_uid"]] = r["probs"]
    return merged


def worst_probability_drift(
    reference: dict[str, dict[str, float]],
    *runs: dict[str, dict[str, float]],
    keys: Sequence[str] = ("cash", "wechat", "alipay", "card", "electronic"),
) -> float:
    worst = 0.0
    for run in runs:
        for uid, ref in reference.items():
            got = run.get(uid, {})
            for k in keys:
                worst = max(worst, abs(float(got.get(k, 0.0)) - float(ref.get(k, 0.0))))
    return worst


# ---------------------------------------------------------------------------
# Ticket-level payment facts consumed by the daily page
# ---------------------------------------------------------------------------

@dataclass(slots=True)
class TicketPayment:
    ticket_key: str
    store_id: str
    method: str
    probs: dict[str, float]
    amount_fen: Optional[int]
    txn: Optional[str]
    paid_at: Optional[int]
    cashier_id: Optional[str]
    source_page_no: Optional[int]
    page_probs: list[dict[str, float]]

    def as_dict(self) -> dict:
        return {
            "ticket_key": self.ticket_key,
            "store_id": self.store_id,
            "method": self.method,
            "method_label": METHOD_LABELS.get(self.method, self.method),
            "probs": {k: round(v, 12) for k, v in self.probs.items()},
            "amount_fen": self.amount_fen,
            "amount": fen_to_str(self.amount_fen) if self.amount_fen is not None else None,
            "txn": self.txn,
            "paid_at": self.paid_at,
            "paid_hhmm": hhmm(self.paid_at) if self.paid_at is not None else None,
            "cashier_id": self.cashier_id,
            "source_page_no": self.source_page_no,
            "page_probs": self.page_probs,
        }


def _ticket_softmax(pages: Sequence[ParsedPage]) -> dict[str, float]:
    agg = dict(_PRIOR)
    for pp in pages:
        for m, v in _evidence_logits(pp).items():
            agg[m] += v
    return _softmax4(agg)


def extract_ticket_payment(pages: Sequence[ParsedPage]) -> TicketPayment:
    ordered = sorted(
        pages,
        key=lambda p: (p.page_no if p.page_no is not None else 10**9, p.page.page_uid),
    )
    probs = _ticket_softmax(ordered)
    method = max(PAY_METHODS, key=lambda m: probs[m])

    tail_fen = txn = paid_at = cashier = source_no = None
    for pp in reversed(ordered):
        if tail_fen is None and pp.pay_tail_fen is not None:
            tail_fen = pp.pay_tail_fen
        if txn is None and pp.pay_txn is not None:
            txn = pp.pay_txn
        if paid_at is None and pp.paid_at is not None:
            paid_at = pp.paid_at
        if cashier is None and pp.pay_cashier is not None:
            cashier = pp.pay_cashier
        if source_no is None and (pp.pay_method is not None or pp.pay_tail_fen is not None):
            source_no = pp.page_no
    if paid_at is None and ordered:
        last = ordered[-1]
        if last.page.printed_at:
            paid_at = last.page.printed_at % DAY_MINUTES
    return TicketPayment(
        ticket_key=ordered[0].ticket_key if ordered else "",
        store_id=ordered[0].store if ordered else "",
        method=method,
        probs=probs,
        amount_fen=tail_fen,
        txn=txn,
        paid_at=paid_at,
        cashier_id=cashier,
        source_page_no=source_no,
        page_probs=[payment_posteriors(pp) for pp in ordered],
    )


# ---------------------------------------------------------------------------
# Finance-review corpus: 3 shifts x 300 payments = 900 records
# ---------------------------------------------------------------------------

@dataclass(slots=True)
class PaymentRecord:
    """One independent finance 收款记录 (the book the daily page is checked
    against, cent by cent)."""

    record_id: str
    store_id: str
    shift_id: str
    cashier_id: str
    ticket_key: str
    method: str
    amount_fen: int
    paid_at: int                      # minute of day
    cross_shift: bool = False
    proxy_pages: list[dict] = field(default_factory=list)
    total_pages: int = 0
    reprint_count: int = 0

    def as_dict(self) -> dict:
        return {
            "record_id": self.record_id,
            "store_id": self.store_id,
            "shift_id": self.shift_id,
            "cashier_id": self.cashier_id,
            "ticket_key": self.ticket_key,
            "method": self.method,
            "method_label": METHOD_LABELS.get(self.method, self.method),
            "method_group": method_group(self.method),
            "amount_fen": self.amount_fen,
            "amount": fen_to_str(self.amount_fen),
            "paid_at": self.paid_at,
            "paid_hhmm": hhmm(self.paid_at),
            "cross_shift": self.cross_shift,
            "proxy_pages": self.proxy_pages,
            "total_pages": self.total_pages,
            "reprint_count": self.reprint_count,
        }


@dataclass(slots=True)
class ReprintEvent:
    ticket_key: str
    page_no: int
    original_uid: str
    reprint_uid: str
    at_minute: int
    reason: str                      # midway_reprint | supplement_after_close | duplicate_reprint
    cashier_id: str

    def as_dict(self) -> dict:
        return {
            "ticket_key": self.ticket_key,
            "page_no": self.page_no,
            "original_uid": self.original_uid,
            "reprint_uid": self.reprint_uid,
            "at_minute": self.at_minute,
            "at_hhmm": hhmm(self.at_minute),
            "reason": self.reason,
            "cashier_id": self.cashier_id,
        }


@dataclass
class ShiftCorpus:
    store_id: str
    date: str
    shifts: tuple[Shift, ...]
    records: list[PaymentRecord]
    pages: list[RawPage]
    reprint_batch: list[RawPage]
    reprint_events: list[ReprintEvent]
    ticket_pages: dict[str, list[RawPage]]

    def record_map(self) -> dict[str, PaymentRecord]:
        return {r.ticket_key: r for r in self.records}

    def cross_records(self) -> list[PaymentRecord]:
        return [r for r in self.records if r.cross_shift]

    def expected_books(self) -> dict[str, Any]:
        by_shift: dict[str, dict[str, int]] = {
            s.shift_id: {"cash": 0, "electronic": 0, "count": 0} for s in self.shifts
        }
        cash = electronic = 0
        for r in self.records:
            grp = method_group(r.method)
            by_shift[r.shift_id][grp] += r.amount_fen
            by_shift[r.shift_id]["count"] += 1
            if grp == "cash":
                cash += r.amount_fen
            else:
                electronic += r.amount_fen
        return {"cash_fen": cash, "electronic_fen": electronic,
                "total_fen": cash + electronic, "by_shift": by_shift}

    def as_dict(self) -> dict:
        return {
            "store_id": self.store_id,
            "date": self.date,
            "shifts": [s.as_dict() for s in self.shifts],
            "record_count": len(self.records),
            "physical_pages": len(self.pages),
            "reprint_frames": len(self.reprint_batch),
            "reprint_events": [e.as_dict() for e in self.reprint_events],
            "cross_shift_tickets": len(self.cross_records()),
            "expected_books": self.expected_books(),
            "records": [r.as_dict() for r in self.records],
        }


_PRODUCT_WORDS = [
    "牛奶", "面包", "鸡蛋", "大米", "洗衣液", "牙膏", "纸巾", "酱油", "食用油",
    "苹果", "香蕉", "猪肉", "鲈鱼", "酸奶", "薯片", "矿泉水", "电池", "灯泡",
    "毛巾", "牙刷", "咖啡", "茶叶", "白糖", "食盐", "挂面", "火腿", "豆腐",
]
_METHOD_WEIGHTS = (
    (METHOD_CASH, 0.38),
    (METHOD_WECHAT, 0.34),
    (METHOD_ALIPAY, 0.20),
    (METHOD_CARD, 0.08),
)


def _choose_method(rng: random.Random) -> str:
    x = rng.random()
    acc = 0.0
    for m, w in _METHOD_WEIGHTS:
        acc += w
        if x <= acc:
            return m
    return METHOD_CARD


def _timing_plan(
    pages_n: int,
    booked: Shift,
    rng: random.Random,
    *,
    cross: bool,
    shifts: Sequence[Shift],
) -> tuple[list[tuple[int, str]], int, int, Optional[Shift]]:
    """Return [(abs_minute, cashier_id) per page], paid abs minute, proxy
    count and the previous shift (None for ordinary tickets)."""
    b = booked.start
    if cross:
        idx = list(shifts).index(booked)
        prev = shifts[(idx - 1) % len(shifts)]
        q = rng.randint(3, min(8, pages_n - 4))
        gap = rng.randint(2, 4)
        plan: list[tuple[int, str]] = []
        for p in range(1, pages_n + 1):
            if p <= q:
                t = b - (q - p + 1) * gap
                cid = prev.cashier_id
            else:
                t = b + (p - q) * gap
                cid = booked.cashier_id
            plan.append((t, cid))
        paid = plan[-1][0] + rng.randint(0, 2)
        return plan, paid, q, prev

    gap = rng.randint(1, 3)
    paid = rng.randint(booked.start + 60, booked.end - 60)
    plan = [(paid - 1 - (pages_n - p) * gap, booked.cashier_id) for p in range(1, pages_n + 1)]
    return plan, paid, 0, None


def _build_shift_ticket(
    *,
    store: str,
    ticket_key: str,
    txn: str,
    record_id: str,
    method: str,
    spill_fen: int,
    pages_n: int,
    lines_per_page: int,
    plan: list[tuple[int, str]],
    paid_abs: int,
    rng: random.Random,
) -> tuple[list[RawPage], int]:
    """Build one long ticket's physical pages with the payment footer."""
    total = 0
    page_objs: list[RawPage] = []
    line_idx = 0
    for p in range(1, pages_n + 1):
        printed_at, cashier_id = plan[p - 1]
        body: list[RawLine] = []
        for _ in range(lines_per_page):
            amount = rng.randint(50, 6800)
            word = _PRODUCT_WORDS[(line_idx * 7) % len(_PRODUCT_WORDS)]
            sku = f"{store}-{ticket_key}-{line_idx:05d}"
            text = f"{sku} {word} {rng.randint(1, 4)} {fen_to_str(amount)}"
            total += amount
            body.append(RawLine(text=text, bbox=(2.0, 5.0 + 6.0 * (_ % 12), 78.0, 11.0 + 6.0 * (_ % 12)), conf=0.97))
            line_idx += 1

        lines: list[RawLine] = []
        if p > 1:
            lines.append(RawLine(text=f"承上页 {p - 1}  第 {p}/{pages_n} 页", conf=0.95))
        lines.append(RawLine(text=f"票根 {ticket_key} 第 {p}/{pages_n} 页", conf=0.96))
        lines.extend(body)
        is_last = p == pages_n
        if is_last:
            ledger_total = total + spill_fen
            lines.append(RawLine(text=f"合计 {fen_to_str(ledger_total)}", conf=0.96))
            if spill_fen:
                lines.append(RawLine(text=f"溢出补记 {fen_to_str(spill_fen)}", conf=0.93))
            lines.append(RawLine(text=f"收款方式：{METHOD_LABELS[method]}", conf=0.98))
            lines.append(RawLine(text=f"尾款 {fen_to_str(ledger_total)}", conf=0.98))
            lines.append(RawLine(text=f"收款流水：{txn}", conf=0.99))
            lines.append(RawLine(text=f"收款时间：{hhmm(paid_abs)}", conf=0.98))
            lines.append(RawLine(text=f"收银员：{cashier_id}", conf=0.97))
        page_objs.append(RawPage(
            page_uid=f"{ticket_key}-{store}-p{p}",
            ticket_key=ticket_key,
            store_id=store,
            worker_id=cashier_id,
            page_no=p,
            pages_expected=pages_n,
            is_last=is_last,
            raw_total_fen=(total + spill_fen) if is_last else None,
            raw_carry_fen=None,
            dotmatrix=(p == 1 and rng.random() < 0.3),
            send_seq=0,
            margin_hint=0.0 if p == 1 else float(rng.randint(2, 9)),
            lines=lines,
            printed_at=printed_at,
            cashier_id=cashier_id,
        ))
    return page_objs, total + spill_fen


def generate_shift_corpus(
    seed: int = 20261212,
    n_records: int = 900,
    shifts: Sequence[Shift] = DEFAULT_SHIFTS,
    cross_per_shift: int = 10,
    store_id: str = "S1",
    date: str = "2026-12-12",
) -> ShiftCorpus:
    """Build the finance-review corpus.

    Exactly ``n_records`` payments (default 900 = 3 shifts x 300).  The first
    ``cross_per_shift`` payments of each shift are deliberately long tickets
    whose first pages were printed at the previous hand-over node by the other
    shift's cashier.  A separate reprint batch covers mid-run page reprints,
    after-close final-page supplements and one repeated reprint.
    """
    if n_records % len(shifts):
        raise ValueError("n_records must divide evenly across shifts")
    per_shift = n_records // len(shifts)
    if cross_per_shift > per_shift:
        raise ValueError("cross_per_shift cannot exceed records per shift")

    rng = random.Random(seed)
    records: list[PaymentRecord] = []
    pages: list[RawPage] = []
    ticket_pages: dict[str, list[RawPage]] = {}

    for si, shift in enumerate(shifts):
        for j in range(per_shift):
            i = si * per_shift + j
            record_id = f"REC-{i + 1:04d}"
            ticket_key = f"SH-T{i:04d}"
            txn = f"PAY{date.replace('-', '')}-{i + 1:04d}"
            cross = j < cross_per_shift
            method = _choose_method(rng)
            spill_fen = rng.choice([0, 0, 0, 0, 0, 199, 732, 1500])

            if cross:
                pages_n = rng.randint(10, 20)
                lpp = rng.randint(8, 16)
            else:
                pages_n = rng.randint(2, 7)
                lpp = rng.randint(4, 10)

            plan, paid_abs, proxy_n, prev_shift = _timing_plan(
                pages_n, shift, rng, cross=cross, shifts=shifts)
            built, amount_fen = _build_shift_ticket(
                store=store_id, ticket_key=ticket_key, txn=txn, record_id=record_id,
                method=method, spill_fen=spill_fen, pages_n=pages_n,
                lines_per_page=lpp, plan=plan, paid_abs=paid_abs, rng=rng)

            proxy_pages: list[dict] = []
            if cross and prev_shift is not None:
                for p in range(1, proxy_n + 1):
                    t, cid = plan[p - 1]
                    proxy_pages.append({
                        "page_no": p,
                        "page_uid": f"{ticket_key}-{store_id}-p{p}",
                        "printed_at": t,
                        "printed_hhmm": hhmm(t),
                        "shift_id": prev_shift.shift_id,
                        "cashier_id": cid,
                        "worker_id": cid,
                    })

            rec = PaymentRecord(
                record_id=record_id, store_id=store_id, shift_id=shift.shift_id,
                cashier_id=shift.cashier_id, ticket_key=ticket_key, method=method,
                amount_fen=amount_fen, paid_at=paid_abs % DAY_MINUTES,
                cross_shift=cross, proxy_pages=proxy_pages, total_pages=pages_n,
            )
            records.append(rec)
            ticket_pages[ticket_key] = built
            pages.extend(built)

    # Wild arrival order; page numbers (not receive order) are the truth.
    order_rng = random.Random(seed + 1)
    order_rng.shuffle(pages)
    for seq, pg in enumerate(pages):
        pg.send_seq = seq

    # ---- reprint / supplement batch ------------------------------------
    reprint_batch: list[RawPage] = []
    reprint_events: list[ReprintEvent] = []
    rp_rng = random.Random(seed + 2)
    record_map = {r.ticket_key: r for r in records}
    event_seq = 0

    def add_reprint(ticket_key: str, target: RawPage, at_minute: int,
                    reason: str, cashier_id: str) -> None:
        nonlocal event_seq
        event_seq += 1
        clone = RawPage.from_dict(target.as_dict())
        uid = f"{target.page_uid}-RP{event_seq:02d}"
        clone.page_uid = uid
        clone.send_seq = -1000 + event_seq
        clone.printed_at = at_minute
        clone.cashier_id = cashier_id
        clone.reprint_of = target.page_uid
        reprint_batch.append(clone)
        reprint_events.append(ReprintEvent(
            ticket_key=ticket_key, page_no=target.page_no,
            original_uid=target.page_uid, reprint_uid=uid,
            at_minute=at_minute, reason=reason, cashier_id=cashier_id))
        record_map[ticket_key].reprint_count += 1

    # 10 mid-run reprints of a middle continuation page.
    mid_indices = list(range(0, n_records, max(1, n_records // 10)))[:10]
    for idx in mid_indices:
        rec = records[idx]
        tp = ticket_pages[rec.ticket_key]
        middle = tp[1:-1] or tp
        target = rp_rng.choice(middle)
        last_t = tp[-1].printed_at
        at = min(target.printed_at + rp_rng.randint(1, 4), max(target.printed_at, last_t - 1))
        add_reprint(rec.ticket_key, target, at, "midway_reprint", target.cashier_id)

    # 8 after-close supplements of the final page.
    supp_indices = list(range(5, n_records, max(1, n_records // 8)))[:8]
    for idx in supp_indices:
        rec = records[idx]
        shift = next(s for s in shifts if s.shift_id == rec.shift_id)
        target = ticket_pages[rec.ticket_key][-1]
        at = shift.end + rp_rng.randint(5, 40)
        add_reprint(rec.ticket_key, target, at, "supplement_after_close", shift.cashier_id)

    # 3 extra duplicate reprints of one already-reprinted middle page.
    for ev in reprint_events[:3]:
        target = next(p for p in ticket_pages[ev.ticket_key] if p.page_no == ev.page_no)
        add_reprint(ev.ticket_key, target, ev.at_minute + 2, "duplicate_reprint", ev.cashier_id)

    return ShiftCorpus(
        store_id=store_id, date=date, shifts=tuple(shifts), records=records,
        pages=pages, reprint_batch=reprint_batch, reprint_events=reprint_events,
        ticket_pages=ticket_pages,
    )


# Alias matching the dataset-module naming convention.
generate_shift_dataset = generate_shift_corpus


# ---------------------------------------------------------------------------
# Idempotent posting journal + daily settlement engine
# ---------------------------------------------------------------------------

@dataclass(slots=True)
class Posting:
    seq: int
    booking_key: str
    ticket_key: str
    store_id: str
    shift_id: str
    method: str
    amount_fen: int
    paid_at: int


class PostingJournal:
    """One posting per payment transaction id, for the life of the engine."""

    def __init__(self) -> None:
        self._by_key: dict[str, Posting] = {}
        self.postings: list[Posting] = []
        self.blocked: list[dict[str, Any]] = []

    def post_once(self, booking_key: str, *, ticket_key: str, store_id: str,
                  shift_id: str, method: str, amount_fen: int,
                  paid_at: int) -> tuple[Posting, bool]:
        existing = self._by_key.get(booking_key)
        if existing is not None:
            self.blocked.append({
                "booking_key": booking_key,
                "ticket_key": ticket_key,
                "existing_seq": existing.seq,
                "reason": "duplicate_booking_blocked",
            })
            return existing, False
        posting = Posting(
            seq=len(self.postings) + 1, booking_key=booking_key,
            ticket_key=ticket_key, store_id=store_id, shift_id=shift_id,
            method=method, amount_fen=amount_fen, paid_at=paid_at,
        )
        self._by_key[booking_key] = posting
        self.postings.append(posting)
        return posting, True

    def __len__(self) -> int:
        return len(self.postings)


@dataclass(slots=True)
class ShiftEntry:
    booking_key: str
    ticket_key: str
    store_id: str
    shift_id: str
    method: str
    probs: dict[str, float]
    amount_fen: int
    paid_at: int
    cashier_id: Optional[str]
    txn: Optional[str]
    page_count: int
    proxy_pages: list[dict]
    record_id: Optional[str] = None
    cross_shift: bool = False

    def as_dict(self) -> dict:
        return {
            "booking_key": self.booking_key,
            "record_id": self.record_id,
            "ticket_key": self.ticket_key,
            "store_id": self.store_id,
            "shift_id": self.shift_id,
            "method": self.method,
            "method_label": METHOD_LABELS.get(self.method, self.method),
            "method_group": method_group(self.method),
            "probs": {k: round(v, 12) for k, v in self.probs.items()},
            "amount_fen": self.amount_fen,
            "amount": fen_to_str(self.amount_fen),
            "paid_at": self.paid_at,
            "paid_hhmm": hhmm(self.paid_at),
            "cashier_id": self.cashier_id,
            "txn": self.txn,
            "page_count": self.page_count,
            "cross_shift": self.cross_shift,
            "proxy_pages": self.proxy_pages,
        }


@dataclass(slots=True)
class DailyPage:
    store_id: str
    shift: Shift
    entries: list[ShiftEntry]

    @property
    def shift_id(self) -> str:
        return self.shift.shift_id

    @property
    def cash_fen(self) -> int:
        return sum(e.amount_fen for e in self.entries if method_group(e.method) == "cash")

    @property
    def electronic_fen(self) -> int:
        return sum(e.amount_fen for e in self.entries if method_group(e.method) == "electronic")

    @property
    def total_fen(self) -> int:
        return sum(e.amount_fen for e in self.entries)

    @property
    def method_totals(self) -> dict[str, int]:
        out = {m: 0 for m in PAY_METHODS}
        for e in self.entries:
            out[e.method] += e.amount_fen
        return out

    @property
    def cross_shift_tickets(self) -> list[dict]:
        return [
            {
                "ticket_key": e.ticket_key,
                "record_id": e.record_id,
                "amount_fen": e.amount_fen,
                "amount": fen_to_str(e.amount_fen),
                "booked_shift": e.shift_id,
                "booked_cashier": e.cashier_id,
                "proxy_count": len(e.proxy_pages),
                "proxy_pages": e.proxy_pages,
            }
            for e in self.entries if e.proxy_pages
        ]

    def as_dict(self, finance: Optional[dict] = None) -> dict:
        cash = self.cash_fen
        electronic = self.electronic_fen
        fin = (finance or {}).get("by_shift", {}).get(self.shift_id, {})
        balanced = (
            not fin
            or (fin.get("cash", cash) == cash
                and fin.get("electronic", electronic) == electronic
                and fin.get("count", len(self.entries)) == len(self.entries))
        )
        return {
            "store_id": self.store_id,
            "shift_id": self.shift.shift_id,
            "name": self.shift.name,
            "cashier_id": self.shift.cashier_id,
            "window": self.shift.window,
            "start_minute": self.shift.start,
            "end_minute": self.shift.end,
            "count": len(self.entries),
            "cash_fen": cash,
            "cash": fen_to_str(cash),
            "electronic_fen": electronic,
            "electronic": fen_to_str(electronic),
            "total_fen": self.total_fen,
            "total": fen_to_str(self.total_fen),
            "method_totals": self.method_totals,
            "finance_cash_fen": fin.get("cash"),
            "finance_electronic_fen": fin.get("electronic"),
            "finance_count": fin.get("count"),
            "balanced": balanced,
            "cross_shift_tickets": self.cross_shift_tickets,
            "entries": [e.as_dict() for e in self.entries],
        }


@dataclass
class DailySettlement:
    store_id: str
    date: str
    shifts: tuple[Shift, ...]
    pages: list[DailyPage]
    journal: PostingJournal
    audit: list[dict] = field(default_factory=list)
    balanced: bool = False
    finance_books: Optional[dict] = None
    swap: bool = False
    reprint_events: int = 0
    merge_stats: dict = field(default_factory=dict)

    @property
    def cash_fen(self) -> int:
        return sum(p.cash_fen for p in self.pages)

    @property
    def electronic_fen(self) -> int:
        return sum(p.electronic_fen for p in self.pages)

    @property
    def total_fen(self) -> int:
        return sum(p.total_fen for p in self.pages)

    @property
    def posting_count(self) -> int:
        return len(self.journal)

    @property
    def blocked_count(self) -> int:
        return len(self.journal.blocked)

    def page(self, shift_id: str) -> Optional[DailyPage]:
        return next((p for p in self.pages if p.shift_id == shift_id), None)

    def as_dict(self) -> dict:
        return {
            "store_id": self.store_id,
            "date": self.date,
            "swap": self.swap,
            "shifts": [p.as_dict(self.finance_books) for p in self.pages],
            "cash_fen": self.cash_fen,
            "cash": fen_to_str(self.cash_fen),
            "electronic_fen": self.electronic_fen,
            "electronic": fen_to_str(self.electronic_fen),
            "total_fen": self.total_fen,
            "total": fen_to_str(self.total_fen),
            "posting_count": self.posting_count,
            "blocked_duplicate_postings": self.blocked_count,
            "reprint_events": self.reprint_events,
            "balanced": self.balanced,
            "audit": self.audit,
            "finance_books": self.finance_books,
            "merge_stats": self.merge_stats,
        }


class DailySettlementEngine:
    """Runs the long-receipt merge, recognizes payment footers and books the
    shift daily page through an idempotent journal."""

    def __init__(
        self,
        shifts: Sequence[Shift] = DEFAULT_SHIFTS,
        *,
        store_id: str = "S1",
        date: str = "2026-12-12",
        budget=None,
    ) -> None:
        self.shifts = tuple(shifts)
        self.store_id = store_id
        self.date = date
        # The finance corpus is 900 tickets / a few thousand frames; the
        # daily page reads every merged frame afterwards for the reverse
        # lookup, so keep the whole roll resident by default.  Callers that
        # want the bounded-resource path can pass a tight ResourceBudget.
        if budget is None:
            budget = ResourceBudget(max_buffered_pages=200_000, max_open_tickets=100_000)
        self.merge = MergeEngine(budget)
        self.journal = PostingJournal()

    def ingest(self, pages: Iterable[RawPage], *, finalize_ready: bool = True) -> None:
        self.merge.ingest(pages, finalize_ready=finalize_ready)

    def ingest_reprints(self, pages: Iterable[RawPage]) -> None:
        # Reprints arrive after the rolls closed; the merge engine's frozen
        # roll / content-digest dedup is the first gate, the journal the
        # second.  Either way no second posting is created here.
        self.merge.ingest(pages, finalize_ready=False)

    def build(self, *, swap: bool = False) -> DailySettlement:
        results = self.merge.flush()
        entries: list[ShiftEntry] = []
        for key in sorted(results):
            res = results[key]
            pps = self.merge.pages_of(key)
            if not pps:
                continue
            payment = extract_ticket_payment(pps)
            paid_at = payment.paid_at if payment.paid_at is not None else 0
            booked = shift_at_minute(paid_at, self.shifts)
            booking_key = payment.txn or f"{key[0]}:{key[1]}"

            _posting, accepted = self.journal.post_once(
                booking_key,
                ticket_key=key[1], store_id=key[0],
                shift_id=booked.shift_id, method=payment.method,
                amount_fen=payment.amount_fen if payment.amount_fen is not None
                else res.ledger_total_fen,
                paid_at=paid_at,
            )

            proxy_pages: list[dict] = []
            for pp in sorted(pps, key=lambda p: (p.page_no or 10**9, p.page.page_uid)):
                pg = pp.page
                # Reprint/supplement envelopes carry their own later print
                # time; they are not the previous shift's original proxy pages.
                if pg.reprint_of:
                    continue
                print_shift = shift_at_abs(pg.printed_at, self.shifts) if pg.printed_at else booked
                if print_shift.shift_id != booked.shift_id:
                    proxy_pages.append({
                        "page_no": pp.page_no if pp.page_no is not None else pg.page_no,
                        "page_uid": pg.page_uid,
                        "printed_at": pg.printed_at,
                        "printed_hhmm": hhmm(pg.printed_at) if pg.printed_at else None,
                        "shift_id": print_shift.shift_id,
                        "cashier_id": pg.cashier_id or pp.pay_cashier or "",
                        "worker_id": pg.worker_id,
                        "identity_source": pp.identity_source,
                    })

            entries.append(ShiftEntry(
                booking_key=booking_key,
                record_id=None,
                ticket_key=key[1],
                store_id=key[0],
                shift_id=booked.shift_id,
                method=payment.method,
                probs=payment.probs,
                amount_fen=payment.amount_fen if payment.amount_fen is not None
                else res.ledger_total_fen,
                paid_at=paid_at,
                cashier_id=payment.cashier_id,
                txn=payment.txn,
                page_count=len(res.page_order),
                proxy_pages=proxy_pages,
                cross_shift=bool(proxy_pages),
            ))

        pages_out: list[DailyPage] = []
        for s in self.shifts:
            pages_out.append(DailyPage(
                store_id=self.store_id, shift=s,
                entries=[e for e in entries if e.shift_id == s.shift_id],
            ))

        return DailySettlement(
            store_id=self.store_id, date=self.date, shifts=self.shifts,
            pages=pages_out, journal=self.journal, swap=swap,
            merge_stats={
                "pages_in": self.merge.stats.pages_in,
                "duplicates": self.merge.stats.duplicates,
                "rebook_refused": len(self.merge.rebook_refused()),
                "conflicts": self.merge.stats.conflicts,
                "pages_spilled": self.merge.stats.pages_spilled,
                "pages_reloaded": self.merge.stats.pages_reloaded,
                "resource_hits": self.merge.stats.resource_hits,
            },
        )


def settle_shift_corpus(
    corpus: ShiftCorpus,
    *,
    swap: bool = False,
    budget=None,
) -> DailySettlement:
    """Run the full daily settlement from physical pages and check it against
    the finance 900-record book, cent for cent."""
    engine = DailySettlementEngine(
        corpus.shifts, store_id=corpus.store_id, date=corpus.date, budget=budget)
    ordered = deliver_worker_batches(corpus.pages, swap=swap)
    engine.ingest(ordered)
    engine.ingest_reprints(corpus.reprint_batch)
    settlement = engine.build(swap=swap)
    settlement.reprint_events = len(corpus.reprint_events)

    rmap = corpus.record_map()
    seen: set[str] = set()
    audit: list[dict] = []

    for page in settlement.pages:
        for entry in page.entries:
            seen.add(entry.ticket_key)
            rec = rmap.get(entry.ticket_key)
            entry.record_id = rec.record_id if rec else None
            if rec is None:
                audit.append({"ticket_key": entry.ticket_key, "problem": "no_finance_record"})
                continue
            if entry.shift_id != rec.shift_id:
                audit.append({"ticket_key": entry.ticket_key, "problem": "shift_mismatch",
                              "recognized": entry.shift_id, "finance": rec.shift_id})
            if entry.method != rec.method:
                audit.append({"ticket_key": entry.ticket_key, "problem": "method_mismatch",
                              "recognized": entry.method, "finance": rec.method})
            if entry.amount_fen != rec.amount_fen:
                audit.append({"ticket_key": entry.ticket_key, "problem": "amount_mismatch",
                              "recognized_fen": entry.amount_fen,
                              "finance_fen": rec.amount_fen})
            if entry.paid_at != rec.paid_at:
                audit.append({"ticket_key": entry.ticket_key, "problem": "paid_at_mismatch",
                              "recognized": entry.paid_at, "finance": rec.paid_at})
            if bool(entry.proxy_pages) != rec.cross_shift:
                audit.append({"ticket_key": entry.ticket_key, "problem": "cross_flag_mismatch",
                              "recognized": bool(entry.proxy_pages), "finance": rec.cross_shift})

    for rec in corpus.records:
        if rec.ticket_key not in seen:
            audit.append({"ticket_key": rec.ticket_key, "problem": "ticket_not_settled"})

    books = corpus.expected_books()
    settlement.finance_books = books
    books_ok = (
        settlement.cash_fen == books["cash_fen"]
        and settlement.electronic_fen == books["electronic_fen"]
        and settlement.posting_count == len(corpus.records)
    )
    pages_ok = all(p.as_dict(books)["balanced"] for p in settlement.pages)
    settlement.audit = audit
    settlement.balanced = not audit and books_ok and pages_ok
    return settlement


# ---------------------------------------------------------------------------
# Two-process front/back order-invariance check (used by tests and the UI)
# ---------------------------------------------------------------------------

def iter_reprint_interleaved(corpus: ShiftCorpus) -> list[RawPage]:
    """Arrival stream with mid-run reprints inserted right after their target
    original frame (before the ticket finishes), and after-close supplements
    appended last.  Mirrors a real counter feed where a page is reprinted
    while the long ticket is still coming out."""
    by_original: dict[str, list[RawPage]] = {}
    supplements: list[RawPage] = []
    for clone, event in zip(corpus.reprint_batch, corpus.reprint_events):
        if event.reason == "supplement_after_close":
            supplements.append(clone)
        else:
            by_original.setdefault(event.original_uid, []).append(clone)
    stream: list[RawPage] = []
    for ticket_key, tps in corpus.ticket_pages.items():
        for pg in sorted(tps, key=lambda p: p.page_no):
            stream.append(pg)
            stream.extend(by_original.get(pg.page_uid, []))
    stream.extend(supplements)
    return stream


def designated_cross_ticket(corpus: ShiftCorpus) -> PaymentRecord:
    crosses = corpus.cross_records()
    return max(crosses, key=lambda r: r.total_pages)


def payment_order_check(corpus: Optional[ShiftCorpus] = None) -> dict[str, Any]:
    """Exactly the acceptance scenario: two processes split one cross-shift
    ticket into front/back pages, swap the groups and rerun, against a single
    process reference."""
    corpus = corpus or generate_shift_corpus()
    rec = designated_cross_ticket(corpus)
    pages = sorted(corpus.ticket_pages[rec.ticket_key], key=lambda p: p.page_no)
    mid = len(pages) // 2
    front, back = pages[:mid], pages[mid:]

    reference = score_pages_single(pages)
    run_split = score_payment_procs(front, back, swap=False)
    run_swap = score_payment_procs(front, back, swap=True)
    drift = worst_probability_drift(reference, run_split, run_swap)

    pps = [parse_page(p) for p in pages]
    payment = extract_ticket_payment(pps)
    booked = shift_at_minute(payment.paid_at or 0, corpus.shifts)
    return {
        "ticket_key": rec.ticket_key,
        "record_id": rec.record_id,
        "total_pages": len(pages),
        "front_pages": [p.page_no for p in front],
        "back_pages": [p.page_no for p in back],
        "threshold": 0.0002,
        "worst_drift": drift,
        "passed": drift < 0.0002,
        "single_reference": {
            "shift_id": booked.shift_id,
            "finance_shift_id": rec.shift_id,
            "method": payment.method,
            "amount_fen": payment.amount_fen,
            "finance_amount_fen": rec.amount_fen,
            "attribution_match": booked.shift_id == rec.shift_id,
            "amount_match": payment.amount_fen == rec.amount_fen,
        },
        "runs": {
            "split": {uid: {k: round(v, 12) for k, v in probs.items()}
                      for uid, probs in sorted(run_split.items())},
            "swapped": {uid: {k: round(v, 12) for k, v in probs.items()}
                        for uid, probs in sorted(run_swap.items())},
        },
        "reference": {uid: {k: round(v, 12) for k, v in probs.items()}
                      for uid, probs in sorted(reference.items())},
    }


# ---------------------------------------------------------------------------
# Dual-core recompute of bulk shift-account rows
# ---------------------------------------------------------------------------

@dataclass(slots=True)
class LedgerRow:
    shift_id: str
    method: str
    amount_fen: int
    record_id: str = ""


def generate_ledger_rows(n: int = 500_000, seed: int = 20261212) -> list[LedgerRow]:
    rng = random.Random(seed)
    return [
        LedgerRow(
            shift_id=SHIFT_IDS[rng.randrange(len(SHIFT_IDS))],
            method=PAY_METHODS[rng.randrange(len(PAY_METHODS))],
            amount_fen=rng.randint(1, 98000),
            record_id=f"L{i:07d}",
        )
        for i in range(n)
    ]


def generate_compact_rows(n: int = 500_000, seed: int = 20261212) -> list[tuple[int, int, int]]:
    """Fast canonical rows: ``(shift_idx, kind 0=cash/1=electronic, fen)``."""
    rng = random.Random(seed)
    return [(rng.randrange(3), rng.randrange(2), rng.randint(1, 98000)) for _ in range(n)]


def _shift_index(value: Any, index: dict[str, int], shifts: Sequence[str]) -> int:
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    text = str(value)
    if text in index:
        return index[text]
    if text in shifts:
        return list(shifts).index(text)
    idx = len(index)
    index[text] = idx
    return idx


def _to_compact(row: Any, shift_index: dict[str, int], shifts: Sequence[str]) -> tuple[int, int, int]:
    if isinstance(row, tuple):
        if len(row) == 3 and isinstance(row[0], int) and isinstance(row[1], int):
            return row[0], row[1], int(row[2])
        a, b, c = row
        return (
            _shift_index(a, shift_index, shifts),
            0 if method_group(str(b)) == "cash" else 1,
            int(c),
        )
    if isinstance(row, LedgerRow):
        return _to_compact((row.shift_id, row.method, row.amount_fen), shift_index, shifts)
    if isinstance(row, PaymentRecord):
        return _to_compact((row.shift_id, row.method, row.amount_fen), shift_index, shifts)
    if isinstance(row, dict):
        sid = row.get("shift_id", row.get("shift", row.get("shift_idx", "SH-1")))
        method = row.get("method", row.get("payment_method", row.get("pay_method", "cash")))
        fen = row.get("amount_fen", row.get("fen", row.get("amount", 0)))
        if isinstance(sid, int):
            return sid, (0 if str(method) in ("cash", "现金", "0") else 1), int(fen)
        return _to_compact((sid, method, fen), shift_index, shifts)
    # Generic attribute object.
    sid = getattr(row, "shift_id", getattr(row, "shift", "SH-1"))
    method = getattr(row, "method", getattr(row, "payment_method", "cash"))
    fen = getattr(row, "amount_fen", getattr(row, "fen", getattr(row, "amount", 0)))
    return _to_compact((sid, method, fen), shift_index, shifts)


def aggregate_compact(
    chunk: Sequence[tuple[int, int, int]],
) -> tuple[dict[tuple[int, int], int], dict[tuple[int, int], int], int]:
    acc: dict[tuple[int, int], int] = {}
    key_counts: dict[tuple[int, int], int] = {}
    count = 0
    for s, kind, fen in chunk:
        key = (s, kind)
        acc[key] = acc.get(key, 0) + fen
        key_counts[key] = key_counts.get(key, 0) + 1
        count += 1
    return acc, key_counts, count


@dataclass(slots=True)
class RecomputeReport:
    records: int
    workers: int
    seconds: float
    cash_fen: int
    electronic_fen: int
    total_fen: int
    counts: int
    by_shift: dict[str, dict[str, int]]
    rows_per_second: float
    target_seconds: float = 2.0
    passed: bool = True

    def as_dict(self) -> dict:
        return {
            "records": self.records,
            "workers": self.workers,
            "seconds": round(self.seconds, 4),
            "cash_fen": self.cash_fen,
            "cash": fen_to_str(self.cash_fen),
            "electronic_fen": self.electronic_fen,
            "electronic": fen_to_str(self.electronic_fen),
            "total_fen": self.total_fen,
            "total": fen_to_str(self.total_fen),
            "counts": self.counts,
            "by_shift": self.by_shift,
            "rows_per_second": int(self.rows_per_second),
            "target_seconds": self.target_seconds,
            "passed": self.passed,
        }


def recompute_shift_records(
    records: Iterable[Any],
    *,
    workers: int = 2,
    shifts: Sequence[str] = SHIFT_IDS,
    target_seconds: float = 2.0,
) -> RecomputeReport:
    """Re-aggregate shift/cash/electronic books from raw shift-account rows.

    Two worker processes each sum one half of the compacted stream; the parent
    merges the six ``(shift, book)`` totals.  The clock covers compaction too,
    so the reported number is the end-to-end recompute cost.
    """
    t0 = time.perf_counter()
    shift_index: dict[str, int] = {s: i for i, s in enumerate(shifts)}
    compact = [_to_compact(r, shift_index, shifts) for r in records]
    n = len(compact)
    workers = max(1, min(int(workers), n or 1))

    if workers == 1 or n < 20_000:
        parts = [aggregate_compact(compact)]
    else:
        cuts = [n * i // workers for i in range(workers + 1)]
        chunks = [compact[cuts[i]:cuts[i + 1]] for i in range(workers)]
        ctx = mp.get_context("fork") if "fork" in mp.get_all_start_methods() else mp.get_context()
        with ctx.Pool(processes=workers) as pool:
            parts = pool.map(aggregate_compact, chunks)

    totals: dict[tuple[int, int], int] = {}
    key_counts: dict[tuple[int, int], int] = {}
    counts = 0
    for acc, kc, cnt in parts:
        counts += cnt
        for k, v in acc.items():
            totals[k] = totals.get(k, 0) + v
        for k, c in kc.items():
            key_counts[k] = key_counts.get(k, 0) + c

    seconds = time.perf_counter() - t0
    by_shift: dict[str, dict[str, int]] = {}
    cash = electronic = 0
    for si, sid in enumerate(shifts):
        c = totals.get((si, 0), 0)
        e = totals.get((si, 1), 0)
        by_shift[sid] = {
            "cash_fen": c,
            "electronic_fen": e,
            "cash": fen_to_str(c),
            "electronic": fen_to_str(e),
            "count": key_counts.get((si, 0), 0) + key_counts.get((si, 1), 0),
        }
        cash += c
        electronic += e
    return RecomputeReport(
        records=n, workers=workers, seconds=seconds,
        cash_fen=cash, electronic_fen=electronic, total_fen=cash + electronic,
        counts=counts, by_shift=by_shift,
        rows_per_second=n / seconds if seconds else float("inf"),
        target_seconds=target_seconds, passed=seconds < target_seconds,
    )


def benchmark_recompute(n: int = 500_000, workers: int = 2) -> RecomputeReport:
    """Generate the standard 500k shift-account stream and recompute it."""
    return recompute_shift_records(generate_compact_rows(n), workers=workers)


# Aliases used by callers that prefer the ledger vocabulary.
recompute_shift_accounts = recompute_shift_records
rebuild_shift_ledger = recompute_shift_records
aggregate_shift_records = recompute_shift_records
