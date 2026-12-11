"""HTTP surface for the continuation-page reader.

Endpoints
  GET  /api/state                 corpus summary + store ledgers
  POST /api/run                   {swap: bool, workers: int} -> merge + reconcile
  GET  /api/ticket?key=&store=    merged line-by-line detail for one roll
  GET  /api/review                pending-review list (frames traced to pages)
  GET  /api/benchmark?workers=4   throughput probe

Run:  python3 -m posmerge.server --port 8765
"""

from __future__ import annotations

import argparse
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from .dataset import generate_dataset
from .engine import MergeEngine, deliver_worker_batches, line_posteriors
from .model import fen_to_str
from .pipeline import run_pipeline
from .reconcile import reconcile

_DATASET = generate_dataset()
_LEDGERS = {s: l.as_dict() for s, l in _DATASET.ledgers.items()}


class Handler(BaseHTTPRequestHandler):
    server_version = "posmerge/1.0"

    def _send(self, obj: dict, status: int = 200) -> None:
        body = json.dumps(obj, ensure_ascii=False).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a) -> None:  # quiet
        return

    def do_GET(self) -> None:
        u = urlparse(self.path)
        q = parse_qs(u.query)
        if u.path in ("/", "/index.html"):
            return self._static()
        if u.path == "/api/state":
            return self._send({
                "declared_tickets": len(_DATASET.specs),
                "physical_pages": len(_DATASET.pages),
                "resend_pages": len(_DATASET.resend_batch),
                "manifest": _DATASET.manifest,
                "stores": _LEDGERS,
            })
        if u.path == "/api/ticket":
            key = (q.get("key") or [""])[0]
            store = (q.get("store") or [""])[0]
            return self._ticket(key, store)
        if u.path == "/api/review":
            return self._send(reconcile(_DATASET).as_dict())
        if u.path == "/api/benchmark":
            workers = int((q.get("workers") or ["4"])[0])
            mult = int((q.get("mult") or ["4"])[0])
            _eng, rep = run_pipeline(_DATASET.pages * mult, workers=workers, merge=False)
            return self._send(rep.as_dict())
        self._send({"error": "not found"}, 404)

    def do_POST(self) -> None:
        u = urlparse(self.path)
        if u.path != "/api/run":
            return self._send({"error": "not found"}, 404)
        n = int(self.headers.get("Content-Length", 0))
        try:
            payload = json.loads(self.rfile.read(n) or b"{}")
        except Exception:
            payload = {}
        swap = bool(payload.get("swap", False))
        res = reconcile(_DATASET, swap=swap)
        return self._send(res.as_dict())

    # ------------------------------------------------------------------
    def _ticket(self, key: str, store: str) -> None:
        eng = MergeEngine()
        eng.ingest(deliver_worker_batches(_DATASET.pages))
        results = eng.flush()
        targets = [k for k in results if k[1] == key and (not store or k[0] == store)]
        if not targets:
            return self._send({"error": "ticket not found", "key": key}, 404)
        out = []
        for k in sorted(targets):
            slots = eng._tickets.get(k, {})
            pages = [pp for pp in slots.values() if pp is not None]
            lines = []
            for pp in sorted(pages, key=lambda p: (p.page_no or 10**6)):
                for row, post in zip(pp.rows, line_posteriors(pp)):
                    lines.append({
                        "page_no": pp.page_no,
                        "line_idx": row.line_idx,
                        "text": row.text,
                        "fen": row.fen,
                        "amount": fen_to_str(row.fen),
                        "posterior": round(post, 6),
                        "worker_id": pp.page.worker_id,
                    })
            res = results[k]
            out.append({
                "ticket_key": k[1], "store_id": k[0],
                "page_order": res.page_order,
                "line_count": res.line_count,
                "merged_total": fen_to_str(res.merged_total_fen),
                "ledger_total": fen_to_str(res.ledger_total_fen),
                "spill": fen_to_str(res.spill_fen),
                "balanced": res.balanced,
                "lines": lines,
            })
        return self._send({"tickets": out})

    def _static(self) -> None:
        from pathlib import Path
        html = (Path(__file__).parent / "static" / "index.html").read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(html)))
        self.end_headers()
        self.wfile.write(html)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=8765)
    ap.add_argument("--host", default="127.0.0.1")
    args = ap.parse_args()
    srv = ThreadingHTTPServer((args.host, args.port), Handler)
    print(f"posmerge listening on http://{args.host}:{args.port}")
    srv.serve_forever()


if __name__ == "__main__":
    main()
