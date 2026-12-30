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
  - Reuse-if-exists: before creating, each fixture Customer is looked
    up by its (tag-scoped) email and an existing match -- plus its
    existing bank funding source -- is REUSED, so re-running after a
    partial earlier run does not duplicate the objects that already
    exist. A NEW random tag still creates a fresh pair; only re-runs
    with the SAME tag reuse. (The in-service route passes a fresh tag
    per call, so route re-runs create fresh fixtures; reuse protects
    the standalone tool and any same-tag replay.)
  - Step pinpointing: every Dwolla call runs inside a named step; a
    failure raises ProviderStepError carrying step=<name> plus the
    HTTP method and PATH of the failed call (path only -- never
    request bodies, credentials, tokens, or account numbers), so a
    rejection says exactly WHICH call in the sequence failed.
  - Creates sandbox objects only: no transfers, no gates, no service
    env changes.
  - Two-theory diagnostic for the live funding-source refusal
    (Dwolla answers a bank funding-source create on a `verified`
    fixture Customer with 403 InvalidResourceState "Resource cannot
    be modified."):
      TIMING -- the create is retried exactly ONCE after a 20-second
      wait when (and only when) it fails with that definite 403 (a
      definite rejection created nothing, so the retry -- same
      Idempotency-Key -- cannot duplicate). The result records which
      attempt created each funding source.
      ISOLATION -- if the PRIMARY Customer's create still fails after
      the retry, the same enroll call also creates an UNVERIFIED-type
      Customer and attempts the same funding-source create on it,
      recording the outcome as diagnostic_unverified_funding_source.
      The diagnostic Customer is never wired into any env key.
"""
import json
import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from injector.config import Config
from injector.dwolla import DwollaPullClient
from injector.errors import (ProviderAmbiguous, ProviderDefinite,
                             ProviderStepError, Refusal)

# Dwolla sandbox test fixtures (Dwolla's published sandbox examples:
# developers.dwolla.com sandbox testing uses routing number
# 222222226 and placeholder personal data / test SSN 123-45-6789).
# These are test values for the sandbox environment only -- they are
# not any real person's data and must never be used in production.
#
# SANDBOX STATUS RULE (developers.dwolla.com, "Testing in the
# Sandbox"): a Verified Customer's resulting status is SIMULATED by
# the firstName value -- supplying `verified` as firstName makes the
# created Customer land in `verified` status (other trigger values:
# retry, kba, document, suspended). Both fixture Customers below are
# personal Verified Customers, so both use firstName `verified`; with
# any ordinary first name the Customer lands in a non-verified status
# and Dwolla refuses funding-source creation on it with
# 403 InvalidResourceState "Resource cannot be modified."
TEST_ROUTING_NUMBER = "222222226"
PRIMARY_ACCOUNT_NUMBER = "123456789"
DESTINATION_ACCOUNT_NUMBER = "987654321"

# TIMING TEST: seconds to wait before the single funding-source
# retry (see the module docstring). _sleep is a module global so
# tests can patch it out instead of really waiting.
RETRY_DELAY_SECONDS = 20
_sleep = time.sleep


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


def _step(step, method, path, fn):
    """Run ONE Dwolla call as a named step. Any provider failure is
    re-raised as ProviderStepError naming the step and the call's
    HTTP method + path (path only -- no bodies or secrets), wrapping
    the original error's message, which already carries Dwolla's
    parsed error code/message."""
    try:
        return fn()
    except ProviderStepError:
        raise
    except (ProviderDefinite, ProviderAmbiguous, Refusal) as e:
        raise ProviderStepError(
            step, method, path, f"step={step} {method} {path} failed: {e}",
            getattr(e, "status", None)) from e


def _find_customer(client, step, email):
    """Reuse lookup: the fixture Customer with this exact email, or
    None. Read-only (GET /customers)."""
    matches = _step(step, "GET", "/customers",
                    lambda: client.search_customers(email))
    for c in matches:
        if c.get("email") == email:
            return c
    return None


def _find_bank_funding_source(client, step, customer_id):
    """Reuse lookup: the customer's existing bank funding source id,
    or None. Read-only (GET /customers/{id}/funding-sources)."""
    sources = _step(step, "GET", f"/customers/{customer_id}/funding-sources",
                    lambda: client.funding_sources(customer_id))
    for fs in sources:
        if fs.get("type") == "bank":
            return fs.get("id")
    return None


def _with_customer_status(e, status, label="customer_status"):
    """Rebuild a step failure so its report also carries the fixture
    Customer's status (read immediately after that Customer was
    created/found): appended to the message and set as the
    customer_status attribute. Step/method/path/HTTP status are
    preserved, so the pinpointed call stays exact."""
    err = ProviderStepError(
        e.step, e.method, e.path, f"{e} ({label}={status})", e.status)
    err.customer_status = getattr(e, "customer_status", None) or status
    return err


def _is_invalid_resource_state(err):
    """True when a step failure is Dwolla's definite 403
    InvalidResourceState rejection -- the one refusal the TIMING
    retry applies to. The step error's HTTP status and message
    (which carries Dwolla's parsed code/message) are both ours, so
    this match is exact."""
    return (getattr(err, "status", None) == 403
            and "InvalidResourceState" in str(err))


def _attempt_detail(err):
    """The underlying provider error's message (Dwolla's parsed
    code/message), without the step wrapper's prefix."""
    cause = getattr(err, "__cause__", None)
    return str(cause) if cause is not None else str(err)


def _create_funding_source_with_retry(client, tag, role, customer_id,
                                      account_number, fs_name):
    """ONE bank funding-source create, plus the TIMING retry: when
    the create fails with Dwolla's definite 403 InvalidResourceState,
    wait RETRY_DELAY_SECONDS and retry that ONE create exactly once
    (same Idempotency-Key; a definite 403 created nothing, so the
    retry cannot duplicate -- this is sandbox enrollment, not a
    transfer). Returns (funding_source_id, attempt) with attempt 1
    or 2. When both attempts fail, the raised ProviderStepError
    carries BOTH attempts' exact Dwolla errors and is marked
    attempts_exhausted for the ISOLATION diagnostic."""
    step = f"create_{role}_funding_source"
    path = f"/customers/{customer_id}/funding-sources"

    def attempt_create():
        return client.create_bank_funding_source(
            customer_id, routing_number=TEST_ROUTING_NUMBER,
            account_number=account_number, name=fs_name,
            idempotency_key=f"sandbox-enroll-{tag}-{role}-funding-source")

    try:
        return _step(step, "POST", path, attempt_create), 1
    except ProviderStepError as first:
        if not _is_invalid_resource_state(first):
            raise
        _sleep(RETRY_DELAY_SECONDS)
        try:
            return _step(step, "POST", path, attempt_create), 2
        except ProviderStepError as second:
            err = ProviderStepError(
                step, "POST", path,
                f"step={step} POST {path} failed after 2 attempts: "
                f"attempt 1: {_attempt_detail(first)}; "
                f"attempt 2: {_attempt_detail(second)}",
                second.status)
            err.attempts_exhausted = True
            raise err from second


def _diagnose_unverified_funding_source(client, tag):
    """ISOLATION TEST: create an UNVERIFIED-type Customer (minimal
    fields only) and attempt the SAME bank funding-source create on
    it. Returns the outcome as data -- success ids, or Dwolla's
    exact error -- and never raises: a diagnostic failure is a
    result, not a new failure. The diagnostic Customer is never
    wired into any env key."""
    payload = {
        "firstName": "Diag",
        "lastName": "Unverified",
        "email": f"tubeforge-sandbox-diagnostic-{tag}@example.com",
        "type": "unverified",
    }
    try:
        customer_id = client.create_customer(
            payload,
            idempotency_key=f"sandbox-enroll-{tag}-diagnostic-customer")
    except (ProviderDefinite, ProviderAmbiguous, Refusal) as e:
        return {"customer_created": False, "error": str(e),
                "status": getattr(e, "status", None)}
    try:
        fs_id = client.create_bank_funding_source(
            customer_id, routing_number=TEST_ROUTING_NUMBER,
            account_number=PRIMARY_ACCOUNT_NUMBER,
            name="TubeForge Sandbox Diagnostic",
            idempotency_key=(
                f"sandbox-enroll-{tag}-diagnostic-funding-source"))
    except (ProviderDefinite, ProviderAmbiguous, Refusal) as e:
        return {"customer_id": customer_id, "customer_created": True,
                "funding_source_created": False, "error": str(e),
                "status": getattr(e, "status", None)}
    return {"customer_id": customer_id, "customer_created": True,
            "funding_source_created": True, "funding_source_id": fs_id}


def _enroll_one(client, tag, role, first_name, last_name, account_number,
                fs_name):
    """One fixture Customer + its bank funding source, reusing an
    existing email match and its existing bank source when present.
    Returns (customer_id, funding_source_id, status, reused,
    fs_attempt) where fs_attempt is 1 or 2 when this call created
    the funding source (see the TIMING retry) and None when an
    existing source was reused.

    The Customer's status is read IMMEDIATELY after the Customer is
    created/found -- before any funding-source call -- and any later
    step failure carries that status, so a rejection (e.g. Dwolla
    refusing a funding source on a non-verified Customer) shows the
    exact status the Customer was in when it was refused."""
    payload = _customer_payload(role, tag, first_name, last_name)
    email = payload["email"]
    existing = _find_customer(client, f"find_{role}_customer", email)
    reused = existing is not None
    if reused:
        customer_id = existing["id"]
    else:
        customer_id = _step(
            f"create_{role}_customer", "POST", "/customers",
            lambda: client.create_customer(
                payload,
                idempotency_key=f"sandbox-enroll-{tag}-{role}-customer"))
    status = _step(f"read_{role}_customer_status", "GET",
                   f"/customers/{customer_id}",
                   lambda: client.customer(customer_id))["status"]
    fs_attempt = None
    try:
        fs_id = _find_bank_funding_source(
            client, f"find_{role}_funding_source", customer_id)
        if not fs_id:
            fs_id, fs_attempt = _create_funding_source_with_retry(
                client, tag, role, customer_id, account_number, fs_name)
    except ProviderStepError as e:
        err = _with_customer_status(e, status)
        if (role == "primary"
                and e.step == "create_primary_funding_source"
                and getattr(e, "attempts_exhausted", False)):
            # ISOLATION TEST: the primary create failed even after
            # the TIMING retry -- probe an unverified Customer in the
            # same enroll call and record the outcome on the error,
            # so the route response carries it.
            err.diagnostic_unverified_funding_source = \
                _diagnose_unverified_funding_source(client, tag)
        raise err from e
    return customer_id, fs_id, status, reused, fs_attempt


def enroll(client, tag):
    """Run the enrollment against a Dwolla client (transport is the
    client's own; in tests a mocked _request). Returns the printed
    result dict: non-secret IDs and statuses only. On failure raises
    ProviderStepError naming the exact step + method + path."""
    # firstName `verified` is Dwolla's sandbox status trigger (see the
    # fixture note above): both fixture Customers are personal
    # Verified Customers and must land in `verified` status, or
    # Dwolla refuses their funding sources. primary_status is read
    # inside _enroll_one immediately after creation; every failure
    # from this point on carries it in its report.
    primary_id, primary_fs_id, primary_status, primary_reused, \
        primary_fs_attempt = _enroll_one(
            client, tag, "primary", "verified", "Doe", PRIMARY_ACCOUNT_NUMBER,
            "TubeForge Sandbox Primary")
    try:
        primary_balance_id = _step(
            "resolve_primary_balance_funding_source", "GET",
            f"/customers/{primary_id}/funding-sources",
            lambda: client.balance_funding_source_id(primary_id))
        destination_id, destination_fs_id, destination_status, \
            destination_reused, destination_fs_attempt = _enroll_one(
                client, tag, "destination", "verified", "Doe",
                DESTINATION_ACCOUNT_NUMBER, "TubeForge Sandbox Destination")
    except ProviderStepError as e:
        if "primary_customer_status=" not in str(e):
            raise _with_customer_status(
                e, primary_status,
                label="primary_customer_status") from e
        raise
    return {
        "environment": "sandbox",
        "primary_customer_id": primary_id,
        "primary_customer_status": primary_status,
        "primary_funding_source_id": primary_fs_id,
        "primary_balance_funding_source_id": primary_balance_id,
        "destination_customer_id": destination_id,
        "destination_customer_status": destination_status,
        "destination_funding_source_id": destination_fs_id,
        "reused": {"primary_customer": primary_reused,
                   "destination_customer": destination_reused},
        "funding_source_attempts": {"primary": primary_fs_attempt,
                                    "destination": destination_fs_attempt},
        "suggested_env": {
            "DWOLLA_CUSTOMER_ID": primary_id,
            "DWOLLA_FUNDING_SOURCE_ID": primary_fs_id,
            "DWOLLA_BALANCE_FUNDING_SOURCE_ID": primary_balance_id,
            "DWOLLA_MERCURY_FUNDING_SOURCE_ID": destination_fs_id,
            "DWOLLA_SANDBOX_DESTINATION_CUSTOMER_ID": destination_id,
            "DWOLLA_SANDBOX_MODE": "true",
            "PULL_PROVIDER": "dwolla",
        },
        "note": ("Sandbox test objects only. Re-running with the same "
                 "tag reuses the fixture Customers found by email; a "
                 "new tag creates a fresh pair. Only the IDs from the "
                 "run wired into the service env are used."),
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
    try:
        result = enroll(DwollaPullClient(cfg), uuid.uuid4().hex[:12])
    except ProviderStepError as e:
        failure = {"error": "enroll_step_failed", "step": e.step,
                   "method": e.method, "path": e.path,
                   "message": str(e)}
        if getattr(e, "customer_status", None):
            failure["customer_status"] = e.customer_status
        if getattr(e, "diagnostic_unverified_funding_source", None):
            failure["diagnostic_unverified_funding_source"] = \
                e.diagnostic_unverified_funding_source
        print(json.dumps(failure), file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
