"""Separate-process entrypoint for the authoritative seeder worker.

Optional: the web service can run the same worker in-process
(WORKER_ENABLED=true), which avoids an extra paid service. Run this
only if a separate worker service is deliberately approved and paid
for. Gates default OFF; with WORKER_ENABLED=false it exits at once.
"""
import signal

from app import cfg, worker

if __name__ == "__main__":
    if not cfg.worker_enabled:
        raise SystemExit("WORKER_ENABLED is false; nothing started")
    signal.signal(signal.SIGTERM, lambda *a: worker.stop())
    signal.signal(signal.SIGINT, lambda *a: worker.stop())
    worker.run_forever()
