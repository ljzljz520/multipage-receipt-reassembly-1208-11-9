"""Daily-page facade (日结页).

Thin re-export of :mod:`posmerge.shift` for callers that import the feature
under the daily-page vocabulary.
"""

from __future__ import annotations

from .shift import (
    DEFAULT_SHIFTS,
    DailyPage,
    DailySettlement,
    DailySettlementEngine,
    PaymentRecord,
    PostingJournal,
    RecomputeReport,
    Shift,
    ShiftCorpus,
    ShiftEntry,
    generate_shift_corpus,
    generate_shift_dataset,
    payment_order_check,
    payment_posteriors,
    recompute_shift_records,
    settle_shift_corpus,
    score_payment_procs,
)

__all__ = [
    "DEFAULT_SHIFTS", "DailyPage", "DailySettlement", "DailySettlementEngine",
    "PaymentRecord", "PostingJournal", "RecomputeReport", "Shift", "ShiftCorpus",
    "ShiftEntry", "generate_shift_corpus", "generate_shift_dataset",
    "payment_order_check", "payment_posteriors", "recompute_shift_records",
    "settle_shift_corpus", "score_payment_procs",
]
