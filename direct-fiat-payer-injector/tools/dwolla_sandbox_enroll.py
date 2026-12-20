#!/usr/bin/env python3
"""Dwolla SANDBOX enrollment for 1 Push and Go (one-off; test values only).

Creates the Dwolla sandbox objects a test-only end-to-end run needs,
using Dwolla's published sandbox test fixtures:

  1. ONE Verified Customer (personal test customer, Dwolla sandbox
     test data) -- this becomes DWOLLA_CUSTOMER_ID.
  2. A bank funding source on it, from the Dwolla sandbox test
     routing/account numbers -- this becomes DWOLLA_FUNDING_SOURCE_ID.
  3. Its Dwolla balance funding source, resolved read-only -- this
     becomes DWOLLA_BALANCE_FUNDING_SOURCE_ID.
  4. A SECOND sandbox Customer + bank funding source that stand in
     for the external destination in sandbox mode -- the funding
     source becomes DWOLLA_MERCURY_FUNDING_SOURCE_ID and the Customer
     becomes DWOLLA_SANDBOX_DESTINATION_CUSTOMER_ID.

HOW TO RUN IT (later -- NOT part of deploying this script):

  Run it as a one-off Render Job on the one-push-and-go service, so it
  executes inside the service image with the service's own env:
  DWOLLA_KEY / DWOLLA_SECRET are read in-process by the Dwolla client
  and are NEVER printed (neither is the OAuth access token). Only the
  resulting non-secret resource IDs are printed, as JSON, to stdout.

  With the Render helper (custom.render-new):

      python3 render.py create-job srv-dci6p18u01pc73c54tlg \
          --start-command "python tools/dwolla_sandbox_enroll.py"

  or directly against the Render API:

      POST https://api.render.com/v1/services/{serviceId}/jobs
      {"startCommand": "python tools/dwolla_sandbox_enroll.py"}

  Then read the printed JSON from the job's logs and wire the IDs
  into the service env (all non-secret) with the helper's env-set,
  e.g. DWOLLA_CUSTOMER_ID, DWOLLA_FUNDING_SOURCE_ID,
  DWOLLA_MERCURY_FUNDING_SOURCE_ID,
  DWOLLA_SANDBOX_DESTINATION_CUSTOMER_ID, DWOLLA_SANDBOX_MODE=true.

SAFETY:

  - Refuses to run when DWOLLA_ENV=production, and when the Dwolla
    key/secret are not configured. Sandbox API hosts only.
  - NOT idempotent by design: each run creates a fresh pair of
    sandbox Customers (duplicates in the sandbox are harmless test
    fixtures). The printed note field says so, and only the IDs from
    the run you actually wire into env are ever used.
  - Creates sandbox objects only: no transfers, no gates, no service
    env changes.
"""
import json
import sys
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from injector.config import Config
from injector.dwolla import DwollaPullClient

# Dwolla sandbox test fixtures (Dwolla's published sandbox examples:
# developers.dwolla.com sandbox testing uses routing number
# 222222226 and placeholder personal data / test SSN 123-45-6789).
# These are test values for the sandbox environment only -- they are
# not any real person's data and must never be used in production.
TEST_ROUTING_NUMBER = "222222226"
PRIMARY_ACCOUNT_NUMBER = "123456789"
DESTINATION_ACCOUNT_NUMBER = "987654321"


def _customer_payload(role, tag, first_name, last_name):
    return {
        "firstName": first_name,
        "lastName": last_name,
        "email": f"tubeforge-sandbox-{role}-{tag}@example.com",
        "type": "personal",
        "address1": "99-99 33rd St",
        "city": "Some City",
        "state": "NY",
        "postalCode": "11101",
        "dateOfBirth": "1970-01-01",
        "ssn": "123-45-6789",
    }


def enroll(client, tag):
    """Run the enrollment against a Dwolla client (transport is the
    client's own; in tests a mocked _request). Returns the printed
    result dict: non-secret IDs and statuses only."""
    primary_id = client.create_customer(
        _customer_payload("primary", tag, "Jane", "Doe"),
        idempotency_key=f"sandbox-enroll-{tag}-primary-customer")
    primary_fs_id = client.create_bank_funding_source(
        primary_id, routing_number=TEST_ROUTING_NUMBER,
        account_number=PRIMARY_ACCOUNT_NUMBER,
        name="TubeForge Sandbox Primary",
        idempotency_key=f"sandbox-enroll-{tag}-primary-funding-source")
    primary_balance_id = client.balance_funding_source_id(primary_id)
    primary_status = client.customer(primary_id)["status"]
    destination_id = client.create_customer(
        _customer_payload("destination", tag, "John", "Doe"),
        idempotency_key=f"sandbox-enroll-{tag}-destination-customer")
    destination_fs_id = client.create_bank_funding_source(
        destination_id, routing_number=TEST_ROUTING_NUMBER,
        account_number=DESTINATION_ACCOUNT_NUMBER,
        name="TubeForge Sandbox Destination",
        idempotency_key=f"sandbox-enroll-{tag}-destination-funding-source")
    destination_status = client.customer(destination_id)["status"]
    return {
        "environment": "sandbox",
        "primary_customer_id": primary_id,
        "primary_customer_status": primary_status,
        "primary_funding_source_id": primary_fs_id,
        "primary_balance_funding_source_id": primary_balance_id,
        "destination_customer_id": destination_id,
        "destination_customer_status": destination_status,
        "destination_funding_source_id": destination_fs_id,
        "suggested_env": {
            "DWOLLA_CUSTOMER_ID": primary_id,
            "DWOLLA_FUNDING_SOURCE_ID": primary_fs_id,
            "DWOLLA_BALANCE_FUNDING_SOURCE_ID": primary_balance_id,
            "DWOLLA_MERCURY_FUNDING_SOURCE_ID": destination_fs_id,
            "DWOLLA_SANDBOX_DESTINATION_CUSTOMER_ID": destination_id,
            "DWOLLA_SANDBOX_MODE": "true",
            "PULL_PROVIDER": "dwolla",
        },
        "note": ("Sandbox test objects only. Re-running this tool "
                 "creates duplicate sandbox Customers; only the IDs "
                 "from the run wired into the service env are used."),
    }


def main():
    cfg = Config.from_env()
    if cfg.dwolla_env == "production":
        print(json.dumps({"error": "refusing to enroll: DWOLLA_ENV is production"}),
              file=sys.stderr)
        return 2
    if not (cfg.dwolla_key and cfg.dwolla_secret):
        print(json.dumps({"error": "DWOLLA_KEY/DWOLLA_SECRET are not configured"}),
              file=sys.stderr)
        return 2
    result = enroll(DwollaPullClient(cfg), uuid.uuid4().hex[:12])
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
