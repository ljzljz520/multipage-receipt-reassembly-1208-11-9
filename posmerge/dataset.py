"""Synthetic long-receipt corpus.

Every ticket is generated with ground truth so the reconciler can be scored
exactly: page count, per-page line boxes, the store ledger total, and a spill
amount that only shows up on the printed 合计 line.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field

from .model import RawLine, RawPage, TicketSpec, fen_to_str

PRODUCT_WORDS = [
    "牛奶", "面包", "鸡蛋", "大米", "洗衣液", "牙膏", "纸巾", "酱油", "食用油",
    "苹果", "香蕉", "猪肉", "鲈鱼", "酸奶", "薯片", "矿泉水", "电池", "灯泡",
    "毛巾", "牙刷", "咖啡", "茶叶", "白糖", "食盐", "挂面", "火腿", "豆腐",
]


@dataclass
class TicketLedger:
    ticket_key: str
    store_id: str
    published: bool
    total_fen: int
    spill_fen: int
    items: list[str] = field(default_factory=list)

    def as_dict(self) -> dict:
        return {
            "ticket_key": self.ticket_key,
            "store_id": self.store_id,
            "published": self.published,
            "total_fen": self.total_fen,
            "total": fen_to_str(self.total_fen),
            "spill_fen": self.spill_fen,
            "items": self.items,
        }


@dataclass
class StoreLedger:
    store_id: str
    tickets: dict[str, TicketLedger] = field(default_factory=dict)

    @property
    def total_fen(self) -> int:
        return sum(t.total_fen for t in self.tickets.values() if t.published)

    def as_dict(self) -> dict:
        return {
            "store_id": self.store_id,
            "total_fen": self.total_fen,
            "total": fen_to_str(self.total_fen),
            "tickets": {k: v.as_dict() for k, v in self.tickets.items()},
        }


@dataclass
class Dataset:
    pages: list[RawPage]
    resend_batch: list[RawPage]
    specs: list[TicketSpec]
    manifest: list[str]
    worker_store: dict[str, str]
    ledgers: dict[str, StoreLedger]

    def spec_map(self) -> dict[str, TicketSpec]:
        return {s.ticket_key: s for s in self.specs}


def _make_line_text(store: str, ticket_key: str, line_idx: int, rng: random.Random) -> tuple[str, int]:
    amount = rng.randint(50, 4800)
    qty = rng.randint(1, 4)
    word = PRODUCT_WORDS[(line_idx * 7) % len(PRODUCT_WORDS)]
    # The SKU prefix is the only identity token printed on every continuation
    # page, including pages whose stub header was clipped or skipped.
    sku = f"{store}-{ticket_key}-{line_idx:05d}"
    text = f"{sku} {word} {qty} {fen_to_str(amount)}"
    return text, amount


def _build_ticket(
    store: str,
    ticket_key: str,
    rng: random.Random,
    *,
    pages: int,
    lines_per_page: int,
    publish: bool = True,
    loner_last: bool = False,
    spill: int = 0,
    dotmatrix: bool = False,
    header_mode: str = "ends",
) -> tuple[list[RawPage], TicketSpec, TicketLedger]:
    """Return the physical pages of one ticket plus its spec and ledger row.

    ``header_mode``: "ends" -> header on first/last only, "all" -> every page,
    "sparse" -> some middle pages have no header at all (must merge by
    physical continuity, not by stub text).
    """
    store_rng = random.Random(rng.random())
    total_fen = 0
    items: list[str] = []
    all_lines: list[list[RawLine]] = []

    for p in range(pages):
        n_lines = lines_per_page
        if loner_last and p == pages - 1:
            n_lines = 1
        raw_lines: list[RawLine] = []
        for li in range(n_lines):
            text, amt = _make_line_text(store, ticket_key, p * lines_per_page + li, store_rng)
            total_fen += amt
            items.append(text)
            raw_lines.append(RawLine(text=text, bbox=(2.0, 5.0 + 6.0 * li, 78.0, 11.0 + 6.0 * li), conf=0.97))
        all_lines.append(raw_lines)

    if loner_last and total_fen == 0:
        text, amt = _make_line_text(store, ticket_key, 0, store_rng)
        total_fen += amt
        items.append(text)
        all_lines[-1].append(RawLine(text=text, bbox=(2.0, 5.0, 78.0, 11.0), conf=0.97))

    ledger_total = total_fen + spill
    out: list[RawPage] = []
    for p in range(pages):
        page_no = p + 1
        is_last = page_no == pages
        body = list(all_lines[p])
        header_present = (
            header_mode == "all"
            or (header_mode == "ends" and (page_no == 1 or is_last))
            or (header_mode == "sparse" and (page_no == 1 or is_last or rng.random() < 0.55))
        )
        lines: list[RawLine] = []
        if header_present and page_no > 1:
            lines.append(RawLine(text=f"承上页 {page_no - 1}  第 {page_no}/{pages} 页", conf=0.95))
        if header_present or page_no == 1:
            lines.append(RawLine(text=f"票根 {ticket_key} 第 {page_no}/{pages} 页", conf=0.96))
        lines.extend(body)
        if is_last:
            carry = fen_to_str(ledger_total) if p == pages - 1 else None
            lines.append(RawLine(text=f"合计 {carry}", conf=0.96))
            if spill:
                lines.append(RawLine(text=f"溢出补记 {fen_to_str(spill)}", conf=0.93))
        out.append(
            RawPage(
                page_uid=f"{ticket_key}-{store}-p{page_no}",
                ticket_key=ticket_key,
                store_id=store,
                worker_id="",
                page_no=page_no,
                pages_expected=pages,
                is_last=is_last,
                raw_total_fen=ledger_total if is_last else None,
                raw_carry_fen=None,
                dotmatrix=dotmatrix and (page_no == 1 or is_last),
                send_seq=0,
                margin_hint=0.0 if page_no == 1 else float(rng.randint(2, 9)),
                lines=lines,
            )
        )

    spec = TicketSpec(
        ticket_key=ticket_key,
        store_id=store,
        total_pages=pages,
        line_count=sum(len(v) for v in all_lines),
        store_total_fen=total_fen,
        tax_fen=0,
        spill_fen=spill,
        published=publish,
        dotmatrix_pages=(1, pages) if dotmatrix else (),
    )
    ledger = TicketLedger(
        ticket_key=ticket_key,
        store_id=store,
        published=publish,
        total_fen=ledger_total,
        spill_fen=spill,
        items=items,
    )
    return out, spec, ledger


def generate_dataset(seed: int = 20241211, declared: int = 50) -> Dataset:
    """Build the 50-ticket validation corpus.

    Layout of the declared tickets:
      * 1 loner-last-page ticket (last page holds exactly one body line)
      * 1 spill ticket (printed 合计 = line sum + spill)
      * 3 frozen/void tickets (declared in stub manifest, never printed,
        absent from the ledger -- must NOT be booked)
      * 2 shared-root tickets at different stores (roll-share re-delivery)
      * the rest ordinary multi-page tickets, mixed header density
    """
    rng = random.Random(seed)
    stores = ["S1", "S2"]
    worker_store = {"w1": "S1", "w2": "S2"}

    pages: list[RawPage] = []
    specs: list[TicketSpec] = []
    ledgers = {s: StoreLedger(s) for s in stores}
    manifest: list[str] = []

    shared_root = "R-7777"
    special = {
        0: dict(loner_last=True),
        1: dict(spill=732),
        2: dict(publish=False),
        3: dict(publish=False),
        4: dict(publish=False),
    }

    for i in range(declared):
        store = stores[i % 2]
        ticket_key = shared_root if i in (10, 11) else f"T-{i:03d}"
        manifest.append(ticket_key)
        if i in (10, 11):
            # same root, different store -- identical stub text on purpose
            store = "S1" if i == 10 else "S2"
        opts = special.get(i, {})
        n_pages = rng.randint(8, 96)
        if opts.get("loner_last"):
            n_pages = 24
        lpp = rng.randint(34, 44)
        header_mode = "sparse" if i % 3 == 0 else ("all" if i % 3 == 1 else "ends")

        tp, spec, ledger = _build_ticket(
            store,
            ticket_key,
            rng,
            pages=n_pages,
            lines_per_page=lpp,
            publish=opts.get("publish", True),
            loner_last=opts.get("loner_last", False),
            spill=opts.get("spill", 0),
            dotmatrix=(i % 7 == 0),
            header_mode=header_mode,
        )
        specs.append(spec)
        ledgers[store].tickets[ticket_key] = ledger
        if not opts.get("publish", True):
            # frozen: declared but never physically printed
            continue
        pages.extend(tp)

    # Assign workers by store, and a per-session physical page counter is
    # exactly the page_no generated above (each ticket is its own session).
    for pg in pages:
        pg.worker_id = "w1" if pg.store_id == "S1" else "w2"

    # Arrival order in the wild is arbitrary.  We shuffle it fully so the
    # engine cannot rely on receive order; page_no is the only ordering truth.
    rng.shuffle(pages)
    for seq, pg in enumerate(pages):
        pg.send_seq = seq

    # ---- poisoned re-delivery batch -----------------------------------
    # The roll-share partner's complete tail set is re-sent first, but the
    # stub bytes still carry the shared root number.  Body lines are untouched
    # and are the only trustworthy evidence of the true store.
    s2_tail = [pg for pg in pages if pg.store_id == "S2" and pg.ticket_key == shared_root]
    s2_tail.sort(key=lambda p: p.page_no)
    tail_pages = s2_tail[len(s2_tail) // 2:]
    resend_batch: list[RawPage] = []
    for k, pg in enumerate(tail_pages):
        clone = RawPage.from_dict(pg.as_dict())
        clone.page_uid = pg.page_uid + "-resend"
        clone.ticket_key = shared_root       # stub still says the shared root
        clone.worker_id = "w1"               # arrives on S1's counter
        clone.send_seq = -1000 + k
        resend_batch.append(clone)

    return Dataset(
        pages=pages,
        resend_batch=resend_batch,
        specs=specs,
        manifest=manifest,
        worker_store=worker_store,
        ledgers=ledgers,
    )


# Shift daily-settlement corpus (3 shifts x 300 = 900 payment records).  It
# lives in posmerge.shift alongside the settlement engine; re-exported here so
# ``from posmerge.dataset import generate_shift_dataset`` keeps working.
from .shift import (  # noqa: E402,F401
    PaymentRecord as ShiftPaymentRecord,
    Shift as ShiftDef,
    ShiftCorpus,
    generate_shift_corpus as generate_shift_dataset,
)
