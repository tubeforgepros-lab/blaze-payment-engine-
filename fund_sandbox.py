"""Explicitly fund the sandbox pool with fake money.

Usage: python fund_sandbox.py <amount_cents> <unique-reference>
Refuses to run unless PLAID_ENV is sandbox (the default). The entry is
audited and idempotent by reference.
"""
import sys

from db import fund_pool
from tasks import plaid_env

if __name__ == "__main__":
    if plaid_env() != "sandbox":
        raise SystemExit("Refusing: PLAID_ENV is not sandbox.")
    if len(sys.argv) != 3:
        raise SystemExit(__doc__)
    created = fund_pool(int(sys.argv[1]), sys.argv[2])
    print("Sandbox funding recorded." if created else "Reference already recorded; no change.")
