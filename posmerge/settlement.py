"""Daily settlement facade.

The implementation lives in :mod:`posmerge.shift`; this module is a stable
entrypoint for callers that think of the feature as the settlement layer
(日结/结账).  Everything is re-exported unchanged.
"""

from __future__ import annotations

from .shift import (
    DAY_MINUTES,
    DEFAULT_SHIFTS,
    ELECTRONIC_METHODS,
    METHOD_ALIPAY,
    METHOD_CARD,
    METHOD_CASH,
    METHOD_LABELS,
    METHOD_WECHAT,
    PAY_METHODS,
    SHIFT_IDS,
    DailyPage,
    DailySettlement,
    DailySettlementEngine,
    LedgerRow,
    PaymentRecord,
    Posting,
    PostingJournal,
    RecomputeReport,
    ReprintEvent,
    Shift,
    ShiftCorpus,
    ShiftEntry,
    TicketPayment,
    aggregate_compact,
    benchmark_recompute,
    cash_electronic_posteriors,
    cash_probability,
    designated_cross_ticket,
    dominant_payment_method,
    extract_ticket_payment,
    generate_compact_rows,
    generate_ledger_rows,
    generate_shift_corpus,
    generate_shift_dataset,
    hhmm,
    payment_order_check,
    payment_posteriors,
    payment_method_posteriors,
    page_payment_posteriors,
    recompute_shift_accounts,
    recompute_shift_records,
    rebuild_shift_ledger,
    score_page,
    score_pages_single,
    score_payment_procs,
    settle_shift_corpus,
    shift_at_abs,
    shift_at_minute,
    worst_probability_drift,
)

__all__ = [name for name in list(globals()) if not name.startswith("_")]
