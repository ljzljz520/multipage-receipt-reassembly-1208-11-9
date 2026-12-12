"""Core data model for page frames, tickets and reconciliation results."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from decimal import Decimal, ROUND_HALF_UP
from typing import Optional

# Money is kept as exact integers (fen).  This is the only representation that
# survives a 0.0003 tolerance check without float drift.


def to_fen(text: str) -> int:
    """Parse a decimal money string ("12.34") into integer fen, half-up."""
    d = Decimal(text)
    return int((d * 100).to_integral_value(rounding=ROUND_HALF_UP))


def fen_to_str(fen: int) -> str:
    sign = "-" if fen < 0 else ""
    a = abs(fen)
    return f"{sign}{a // 100}.{a % 100:02d}"


@dataclass(slots=True)
class RawLine:
    """One printed line box exactly as a worker transmitted it."""

    text: str
    bbox: tuple[float, float, float, float] = (0.0, 0.0, 0.0, 0.0)
    conf: float = 0.0

    def as_dict(self) -> dict:
        return {"text": self.text, "bbox": list(self.bbox), "conf": self.conf}


@dataclass(slots=True)
class RawPage:
    """A page frame returned by one worker process."""

    page_uid: str
    ticket_key: str              # 票根号 (root / stub number)
    store_id: str
    worker_id: str
    page_no: int                 # 1-based physical page number
    pages_expected: Optional[int]
    is_last: bool
    raw_total_fen: Optional[int] # printed 小计/合计 on this page
    raw_carry_fen: Optional[int] # printed 承上页 / 转入余额
    dotmatrix: bool = False      # 针式联: carries barcode + stub
    send_seq: int = 0            # arrival sequence, used for reordering tests
    margin_hint: float = 0.0     # top margin in mm, helps page_no inference
    lines: list[RawLine] = field(default_factory=list)
    # Shift settlement envelope: absolute minute axis from the business-day
    # 00:00 (negative = printed before midnight) and the cashier who printed
    # this physical frame.  The ink lines stay the identity evidence; these
    # fields only drive hand-over attribution and the reverse lookup.
    printed_at: int = 0
    cashier_id: str = ""
    # Non-empty when this frame is a reprint/supplement clone of the original
    # page uid.  Reprints are idempotent duplicates and must never be counted
    # as the other shift's original proxy pages.
    reprint_of: str = ""

    # ------------------------------------------------------------------
    @property
    def frame_digest(self) -> str:
        """Hash of the actual line boxes.

        The pending-review list is rebuilt from *this* hash, so a page only
        counts as delivered when its real content arrived -- a header stub with
        no body lines is a different frame.
        """
        h = hashlib.sha256()
        h.update(self.page_uid.encode())
        h.update(b"\x00")
        for ln in self.lines:
            h.update(ln.text.encode())
            h.update(b"\x01")
        return h.hexdigest()

    @property
    def body_line_count(self) -> int:
        return len(self.lines)

    @property
    def content_digest(self) -> str:
        """Hash of the printed content only.

        Unlike ``frame_digest`` this ignores the transport envelope
        (page_uid, worker, arrival seq), so the same physical frame re-sent by
        a different worker is recognised as a duplicate instead of a new page.
        """
        h = hashlib.sha256()
        h.update(f"{self.ticket_key}|{self.page_no}|{self.is_last}|".encode())
        for ln in self.lines:
            h.update(ln.text.encode())
            h.update(b"\x01")
        return h.hexdigest()

    def as_dict(self) -> dict:
        return {
            "page_uid": self.page_uid,
            "ticket_key": self.ticket_key,
            "store_id": self.store_id,
            "worker_id": self.worker_id,
            "page_no": self.page_no,
            "pages_expected": self.pages_expected,
            "is_last": self.is_last,
            "raw_total_fen": self.raw_total_fen,
            "raw_carry_fen": self.raw_carry_fen,
            "dotmatrix": self.dotmatrix,
            "send_seq": self.send_seq,
            "margin_hint": self.margin_hint,
            "printed_at": self.printed_at,
            "cashier_id": self.cashier_id,
            "reprint_of": self.reprint_of,
            "frame_digest": self.frame_digest,
            "lines": [ln.as_dict() for ln in self.lines],
        }

    @classmethod
    def from_dict(cls, d: dict) -> "RawPage":
        return cls(
            page_uid=d["page_uid"],
            ticket_key=d["ticket_key"],
            store_id=d["store_id"],
            worker_id=d["worker_id"],
            page_no=d["page_no"],
            pages_expected=d.get("pages_expected"),
            is_last=d.get("is_last", False),
            raw_total_fen=d.get("raw_total_fen"),
            raw_carry_fen=d.get("raw_carry_fen"),
            dotmatrix=d.get("dotmatrix", False),
            send_seq=d.get("send_seq", 0),
            margin_hint=d.get("margin_hint", 0.0),
            printed_at=d.get("printed_at", 0),
            cashier_id=d.get("cashier_id", ""),
            reprint_of=d.get("reprint_of", ""),
            lines=[RawLine(**ln) if isinstance(ln, dict) else ln for ln in d.get("lines", [])],
        )


@dataclass(slots=True)
class TicketSpec:
    """Ground-truth layout of one ticket, used by generator and checker."""

    ticket_key: str
    store_id: str
    total_pages: int
    line_count: int
    store_total_fen: int
    tax_fen: int
    spill_fen: int
    published: bool = True
    dotmatrix_pages: tuple[int, ...] = ()


@dataclass(slots=True)
class TicketResult:
    """Merged view of one ticket after all pages were consumed."""

    ticket_key: str
    store_id: str
    page_order: list[int]
    missing_pages: list[int]
    duplicate_pages: list[int]
    stray_body_pages: list[int]   # pages merged on body evidence, no header
    line_count: int
    merged_total_fen: int
    ledger_total_fen: int
    spill_fen: int
    published: bool
    complete: bool

    @property
    def balanced(self) -> bool:
        return (
            self.complete
            and not self.missing_pages
            and self.merged_total_fen + self.spill_fen == self.ledger_total_fen
        )

    def as_dict(self) -> dict:
        return {
            "ticket_key": self.ticket_key,
            "store_id": self.store_id,
            "page_order": self.page_order,
            "missing_pages": self.missing_pages,
            "duplicate_pages": self.duplicate_pages,
            "stray_body_pages": self.stray_body_pages,
            "line_count": self.line_count,
            "merged_total_fen": self.merged_total_fen,
            "merged_total": fen_to_str(self.merged_total_fen),
            "ledger_total_fen": self.ledger_total_fen,
            "ledger_total": fen_to_str(self.ledger_total_fen),
            "spill_fen": self.spill_fen,
            "spill": fen_to_str(self.spill_fen),
            "published": self.published,
            "complete": self.complete,
            "balanced": self.balanced,
        }
