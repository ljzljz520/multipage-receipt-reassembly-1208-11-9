"""Multi-process receive path.

Two worker processes own the two counters.  Each worker parses its own page
frames (attribution is per-frame, so parallelism cannot change the outcome),
then hands parsed frames to a single merger process that owns the mutable
state.  That split keeps the merge deterministic while using every core for
the expensive part -- row parsing and posterior scoring.
"""

from __future__ import annotations

import multiprocessing as mp
import time
from dataclasses import dataclass
from typing import Iterable, Optional

from .engine import MergeEngine, ResourceBudget, parse_page
from .model import RawPage


def _parse_worker(pages: list[RawPage], q: "mp.Queue") -> None:
    for page in pages:
        q.put(parse_page(page))
    q.put(None)


@dataclass
class ThroughputReport:
    pages: int
    workers: int
    seconds: float
    pages_per_minute: float
    target_per_minute: int
    passed: bool
    per_worker: dict[str, int]

    def as_dict(self) -> dict:
        return {
            "pages": self.pages,
            "workers": self.workers,
            "seconds": round(self.seconds, 4),
            "pages_per_minute": round(self.pages_per_minute, 1),
            "target_per_minute": self.target_per_minute,
            "passed": self.passed,
            "per_worker": self.per_worker,
        }


def run_pipeline(
    pages: Iterable[RawPage],
    *,
    workers: Optional[int] = None,
    target_per_minute: int = 1800,
    budget: Optional[ResourceBudget] = None,
    merge: bool = True,
) -> tuple[Optional[MergeEngine], ThroughputReport]:
    """Push pages through ``workers`` parse processes into one merger."""
    pages = list(pages)
    workers = workers or min(4, mp.cpu_count())
    batches: dict[str, list[RawPage]] = {}
    for pg in pages:
        batches.setdefault(pg.worker_id, []).append(pg)
    worker_ids = sorted(batches)[:workers]

    ctx = mp.get_context("fork") if "fork" in mp.get_all_start_methods() else mp.get_context()
    queue: mp.Queue = ctx.Queue(maxsize=1024)
    engine = MergeEngine(budget) if merge else None

    t0 = time.perf_counter()
    procs = []
    for wid in worker_ids:
        p = ctx.Process(target=_parse_worker, args=(batches[wid], queue), daemon=True)
        p.start()
        procs.append(p)

    remaining = len(worker_ids)
    while remaining:
        item = queue.get()
        if item is None:
            remaining -= 1
            continue
        if engine is not None:
            engine.ingest_parsed([item], finalize_ready=False)
    for p in procs:
        p.join()
    if engine is not None:
        engine.flush()
    seconds = time.perf_counter() - t0
    ppm = len(pages) / seconds * 60 if seconds else float("inf")
    report = ThroughputReport(
        pages=len(pages), workers=len(worker_ids), seconds=seconds,
        pages_per_minute=ppm, target_per_minute=target_per_minute,
        passed=ppm >= target_per_minute,
        per_worker={wid: len(batches[wid]) for wid in worker_ids},
    )
    return engine, report
