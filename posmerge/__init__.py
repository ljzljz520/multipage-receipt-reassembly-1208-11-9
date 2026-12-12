"""Continuation-page merge & reconciliation toolkit for long POS receipts."""

__version__ = "1.1.0"

from .shift import (  # noqa: F401
    DailyPage,
    DailySettlement,
    DailySettlementEngine,
    PaymentRecord,
    Shift,
    ShiftCorpus,
    generate_shift_corpus,
    generate_shift_dataset,
    payment_posteriors,
    recompute_shift_records,
    settle_shift_corpus,
)
