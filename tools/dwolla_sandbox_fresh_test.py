#!/usr/bin/env python3
"""Dwolla SANDBOX fresh-identity test for 1 Push and Go (one-off).

WHY THIS EXISTS:

  The read-only sandbox inspection found that EVERY recent Customer
  under Meg's sandbox account sits in status `suspended` -- including
  fixture Customers that read `verified` immediately after creation.
  A suspended Customer cannot be modified, so the enrollment tool's
  bank funding-source create is refused with 403
  InvalidResourceState "Resource cannot be modified." The open
  question is whether Dwolla suspends EVERY API-created Customer
  under this account, or only the REPEATED fixture identity (the
  enroll fixtures reuse the same name / email shape / SSN / DOB /
  address / bank account on every run, which can trip a duplicate /
  fraud heuristic).

WHAT IT DOES (sandbox test values only):

  1. Creates ONE unverified-type Customer with a fully UNIQUE
     identity (random last name, unique tag email, unique first
     name), immediately attempts the standard bank funding-source
     create (Dwolla's published sandbox test routing number and a
     UNIQUE test account number), then GETs the Customer and
     records its status.
  2. Creates ONE personal Verified Customer with firstName exactly
     `verified` (Dwolla's sandbox status rule) but everything else
     unique: unique last name, unique tag email, a unique-format
     test SSN (NOT Dwolla's published 123-45-6789 fixture), a
     unique date of birth and a unique street address number.
     Immediately attempts the same funding-source create (another
     unique account number), then GETs the Customer and records
     its status.
  3. Waits 30 seconds, then GETs both Customers again and records
     their statuses -- to catch a DELAYED suspension flip.

  The result is ids, types, statuses and Dwolla's exact error
  code/message ONLY. The random identity values (SSN, DOB, address,
  account numbers, names, emails) are NEVER returned or printed.

SAFETY:

  - Refuses to run when DWOLLA_ENV=production, and when the Dwolla
    key/secret are not configured. Sandbox API hosts only.
  - The ONLY Dwolla writes are the two Customer creates and the two
    bank funding-source creates described above. No transfers, no
    gates, no service env changes. Every other call is a GET.
  - Runs in-service via the temporary nonce-gated route
    POST /v1/dwolla/fresh-test-sandbox (same door as the enroll and
    inspect routes), or standalone as a one-off Render Job the same
    way as tools/dwolla_sandbox_enroll.py.
"""
import json
import random
import string
import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from injector.config import Config
from injector.dwolla import DwollaPullClient
from injector.errors import (ProviderAmbiguous, ProviderDefinite, Refusal)

# Dwolla's published sandbox test routing number (developers.dwolla.com
# sandbox testing). Account numbers are generated UNIQUE per run (see
# _unique_account_number) so no two test Customers ever share one.
TEST_ROUTING_NUMBER = "222222226"

# Seconds to wait before the second status read (catches a delayed
# suspension flip). _sleep is a module global so tests can patch it
# out instead of really waiting.
WAIT_SECONDS = 30
_sleep = time.sleep


def _rand_letters(n):
    return "".join(random.choice(string.ascii_lowercase) for _ in range(n))


def _rand_digits(n):
    return "".join(random.choice(string.digits) for _ in range(n))


def _unique_account_number():
    """A unique 9-digit sandbox test account number (never a real
    account; uniqueness is what this test is about)."""
    return "98765" + _rand_digits(4)


def _unverified_payload(tag):
    return {
        "firstName": "Fresh" + _rand_letters(6),
        "lastName": "Test" + _rand_letters(8),
        "email": f"tubeforge-sandbox-fresh-unverified-{tag}@example.com",
        "type": "unverified",
    }


def _verified_payload(tag):
    # firstName `verified` is Dwolla's sandbox status trigger
    # (developers.dwolla.com, "Testing in the Sandbox"); EVERY other
    # field is unique per run -- deliberately NOT the published
    # 123-45-6789 / 1970-01-01 fixture identity the enroll tool uses.
    return {
        "firstName": "verified",
        "lastName": "Test" + _rand_letters(8),
        "email": f"tubeforge-sandbox-fresh-verified-{tag}@example.com",
        "type": "personal",
        "address1": f"{random.randint(100, 9999)} Main St",
        "city": "Some City",
        "state": "NY",
        "postalCode": "11101",
        "dateOfBirth": (f"{random.randint(1970, 2000)}-"
                        f"{random.randint(1, 12):02d}-"
                        f"{random.randint(1, 28):02d}"),
        "ssn": "123-45-67" + _rand_digits(2),
    }


def _probe(client, tag, role, payload):
    """Create ONE Customer from payload, immediately attempt the
    bank funding-source create, then GET the Customer's status.
    Provider failures are recorded as data (Dwolla's exact parsed
    code/message via the error string) -- a refusal is a result of
    this test, not a new failure. Returns the per-Customer entry
    (without status_after_30s, which fresh_test fills in)."""
    entry = {"id": None, "type": payload["type"],
             "status_after_create": None,
             "funding_source_created": False,
             "funding_source_id": None,
             "funding_source_error": None,
             "status_after_30s": None}
    try:
        customer_id = client.create_customer(
            payload,
            idempotency_key=f"sandbox-fresh-{tag}-{role}-customer")
    except (ProviderDefinite, ProviderAmbiguous, Refusal) as e:
        entry["create_error"] = str(e)
        return entry
    entry["id"] = customer_id
    try:
        entry["funding_source_id"] = client.create_bank_funding_source(
            customer_id, routing_number=TEST_ROUTING_NUMBER,
            account_number=_unique_account_number(),
            name="Fresh Checking",
            idempotency_key=f"sandbox-fresh-{tag}-{role}-funding-source")
        entry["funding_source_created"] = True
    except (ProviderDefinite, ProviderAmbiguous, Refusal) as e:
        entry["funding_source_error"] = str(e)
    try:
        entry["status_after_create"] = \
            client.customer(customer_id)["status"]
    except (ProviderDefinite, ProviderAmbiguous, Refusal) as e:
        entry["status_error"] = str(e)
    return entry


def _status_or_none(client, customer_id):
    if not customer_id:
        return None
    try:
        return client.customer(customer_id)["status"]
    except (ProviderDefinite, ProviderAmbiguous, Refusal):
        return None


def fresh_test(client, tag):
    """Run the fresh-identity probe against a Dwolla client. The
    ONLY writes are the two Customer creates and the two bank
    funding-source creates in _probe; every other call is a GET.
    Returns ids/types/statuses and Dwolla's exact errors only --
    never the generated identity values."""
    unverified = _probe(client, tag, "unverified", _unverified_payload(tag))
    verified = _probe(client, tag, "verified", _verified_payload(tag))
    _sleep(WAIT_SECONDS)
    unverified["status_after_30s"] = _status_or_none(client, unverified["id"])
    verified["status_after_30s"] = _status_or_none(client, verified["id"])
    return {"environment": "sandbox",
            "unverified_customer": unverified,
            "verified_customer": verified}


def main():
    cfg = Config.from_env()
    if cfg.dwolla_env == "production":
        print(json.dumps({"error": "refusing to run: DWOLLA_ENV is production"}),
              file=sys.stderr)
        return 2
    if not (cfg.dwolla_key and cfg.dwolla_secret):
        print(json.dumps({"error": "DWOLLA_KEY/DWOLLA_SECRET are not configured"}),
              file=sys.stderr)
        return 2
    result = fresh_test(DwollaPullClient(cfg), uuid.uuid4().hex[:12])
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
