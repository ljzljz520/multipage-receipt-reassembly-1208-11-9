"""Subprocess probe for per-page payment-method posteriors.

Reads one JSON request on stdin::

    {"pages": [RawPage-as-dict, ...]}

and writes ``{"results": [score_page(...), ...]}`` on stdout.  This gives the
two-process front/back swap check a stable child entrypoint that does not
depend on the caller's multiprocessing harness.

Run:  python3 -m posmerge.payprobe < request.json
"""

from __future__ import annotations

import json
import sys

from .model import RawPage
from .shift import score_page


def main(argv: list[str] | None = None) -> int:
    payload = json.loads(sys.stdin.read() or "{}")
    pages = [RawPage.from_dict(d) for d in payload.get("pages", [])]
    results = []
    for page in pages:
        scored = score_page(page)
        scored["probs"] = {k: round(v, 12) for k, v in scored["probs"].items()}
        results.append(scored)
    json.dump({"results": results}, sys.stdout, ensure_ascii=False)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
