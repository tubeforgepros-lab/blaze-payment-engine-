"""Dwolla sandbox mode + sandbox enrollment tool.

Sandbox mode (DWOLLA_SANDBOX_MODE, default OFF) lets a test-only
end-to-end run resolve the Dwolla flow's Mercury-binding requirements
against Dwolla sandbox stand-ins: a second sandbox Customer + bank
funding source wired in as DWOLLA_MERCURY_FUNDING_SOURCE_ID. Mercury
is never read or called (GuardMercury raises on any touch), and with
the flag off -- or in the production environment -- the production
Mercury binding requirements apply exactly as before.

The enrollment tool (tools/dwolla_sandbox_enroll.py) is exercised
against a mocked Dwolla HTTP layer: request shapes, test fixtures,
IDs-only output, and the production refusal. No network anywhere:
every test runs under a socket guard.
"""
import importlib.util
import json
import pathlib
import socket
import unittest
from unittest.mock import patch

from injector.config import Config
from injector.core import derive_key
from injector.dwolla import DwollaPullClient
from injector.errors import ProviderStepError, Refusal
from tests.test_injector import cycle, make

ROOT = pathlib.Path(__file__).resolve().parent.parent


def _load_enroll():
    spec = importlib.util.spec_from_file_location(
        "dwolla_sandbox_enroll", ROOT / "tools" / "dwolla_sandbox_enroll.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class GuardMercury:
    """Any Mercury touch in sandbox mode is a test failure."""
    def source_account(self): raise AssertionError("Mercury read in sandbox mode")
    def recipient(self): raise AssertionError("Mercury read in sandbox mode")
    def transaction_status(self, txn): raise AssertionError("Mercury read in sandbox mode")
    def send(self, **kw): raise AssertionError("Mercury write in sandbox mode")


class SandboxFakeDwolla:
    """The Dwolla client interface as core/worker use it in sandbox
    mode: pull, balance, credit leg, destination reads, sandbox push."""
    def __init__(self, status="pending", balance=50000,
                 credit_status="processed", credit_amount=100,
                 fs_status="verified", fs_type="bank"):
        self.writes = 0; self.credit_writes = 0; self.push_calls = []
        self.status = status; self.balance_amount = balance
        self.credit_status_value = credit_status; self.credit_amount = credit_amount
        self.fs_status = fs_status; self.fs_type = fs_type
    def available_cents(self): return None
    def pull(self, **kw):
        self.writes += 1
        return {"pull_transaction_id": "sb-debit-1", "pull_status": "pending"}
    def pull_evidence(self, txn):
        return {"pull_transaction_id": txn, "pull_status": self.status,
                "settled_at": None}
    def pull_status(self, txn): return self.status
    def balance(self): return {"available_cents": self.balance_amount}
    def credit_to_mercury(self, **kw):
        self.credit_writes += 1
        return {"credit_id": "sb-credit-1", "credit_status": "pending"}
    def credit_status(self, credit_id):
        return {"credit_id": credit_id, "credit_status": self.credit_status_value}
    def credit_evidence(self, credit_id):
        return {"credit_id": credit_id, "credit_status": self.credit_status_value,
                "amount_cents": self.credit_amount}
    def funding_source(self, fs_id):
        return {"id": fs_id, "status": self.fs_status, "type": self.fs_type,
                "name": "TubeForge Sandbox Destination"}
    def funding_sources(self, customer_id):
        return [{"id": "fs-dest", "status": "verified", "type": "bank"},
                {"id": "fs-dest-bal", "status": "verified", "type": "balance"}]
    def sandbox_push(self, **kw):
        self.push_calls.append(kw)
        return {"provider_transaction_id": "sb-push-1",
                "provider_status": "pending"}


def make_sandbox(dwolla=None, mercury=None, **over):
    """A Dwolla-rail injector with NO Mercury binding at all: sandbox
    mode must satisfy the binding from the Dwolla stand-ins alone."""
    base = dict(pull_provider="dwolla", dwolla_enabled=True,
                dwolla_pull_enabled=True, dwolla_key="k", dwolla_secret="s",
                dwolla_env="sandbox", dwolla_sandbox_mode=True,
                dwolla_customer_id="cust-1", dwolla_funding_source_id="fs-bank",
                dwolla_mercury_funding_source_id="fs-dest",
                dwolla_sandbox_destination_customer_id="cust-2",
                mercury_api_token="", mercury_source_account_id="",
                mercury_own_recipient_id="", ach_authorization_ref="")
    base.update(over)
    i, m, p = make(mercury=mercury if mercury is not None else GuardMercury(),
                   **base)
    i.dwolla = dwolla if dwolla is not None else SandboxFakeDwolla()
    return i, i.dwolla


class SandboxModeFlowTests(unittest.TestCase):
    def setUp(self):
        self.guard = patch.object(socket, "socket",
                                  side_effect=AssertionError("network escaped"))
        self.guard.start()

    def tearDown(self):
        self.guard.stop()

    def test_sandbox_end_to_end_never_touches_mercury(self):
        i, d = make_sandbox()
        key = "sandbox-e2e-1"
        r = i.one_push_and_go(amount_cents=100, idempotency_key=key)
        self.assertEqual((r["state"], r["pull_provider"]),
                         ("PULL_PENDING", "dwolla"))
        self.assertEqual(d.writes, 1)
        d.status = "processed"  # debit settled into the Dwolla balance
        cycle(i)  # settled -> balance read -> ONE credit (still pending)
        r = i.get(key)
        self.assertEqual((r["state"], r["dwolla_credit_id"],
                          r["dwolla_credit_status"]),
                         ("PULL_SETTLED", "sb-credit-1", "pending"))
        self.assertEqual((d.credit_writes, r["seed"]), (1, None))
        cycle(i)  # credit processed -> sandbox-evidence seed -> sandbox push
        r = i.get(key)
        self.assertEqual(r["state"], "SUBMITTED")
        self.assertEqual(r["provider_transaction_id"], "sb-push-1")
        self.assertEqual(d.push_calls[0]["idempotency_key"],
                         derive_key(key, "push"))
        seed = r["seed"]
        self.assertEqual((seed["sweep_reference"], seed["dwolla_credit_id"],
                          seed["mercury_available_cents"]),
                         ("sb-credit-1", "sb-credit-1", 100))
        for _ in range(3):  # replay + restarts: nothing duplicates
            cycle(i)
            i.one_push_and_go(amount_cents=100, idempotency_key=key)
        self.assertEqual((d.writes, d.credit_writes, len(d.push_calls),
                          len(i.store.seeds)), (1, 1, 1, 1))

    def test_sandbox_binding_still_requires_dwolla_ids(self):
        for over in (dict(dwolla_customer_id=""),
                     dict(dwolla_mercury_funding_source_id=""),
                     dict(dwolla_funding_source_id="",
                          dwolla_plaid_processor_token="")):
            i, d = make_sandbox(**over)
            with self.assertRaises(Refusal) as c:
                i.one_push_and_go(amount_cents=100,
                                  idempotency_key="sandbox-bind-1")
            self.assertEqual(c.exception.code, "binding_missing")
            self.assertEqual(d.writes, 0)

    def test_sandbox_destination_unverified_blocks_before_pull(self):
        d = SandboxFakeDwolla(fs_status="unverified")
        i, d = make_sandbox(dwolla=d)
        with self.assertRaises(Refusal) as c:
            i.one_push_and_go(amount_cents=100, idempotency_key="sandbox-dest-1")
        self.assertEqual(c.exception.code, "sandbox_destination_ineligible")
        self.assertEqual(d.writes, 0)

    def test_sandbox_credit_amount_short_no_seed_no_push(self):
        d = SandboxFakeDwolla(status="processed", credit_amount=50)
        i, d = make_sandbox(dwolla=d)
        i.one_push_and_go(amount_cents=100, idempotency_key="sandbox-short-1")
        cycle(i); cycle(i)
        r = i.get("sandbox-short-1")
        self.assertEqual(r["state"], "PULL_SETTLED")
        self.assertEqual((r["seed"], len(d.push_calls)), (None, 0))

    def test_flag_off_keeps_production_mercury_binding(self):
        # Same sandbox-shaped config but the flag OFF: the production
        # Mercury binding requirement applies exactly as before.
        i, d = make_sandbox(dwolla_sandbox_mode=False)
        self.assertFalse(i.dwolla_sandbox_mode())
        with self.assertRaises(Refusal) as c:
            i.one_push_and_go(amount_cents=100, idempotency_key="sandbox-off-1")
        self.assertEqual(c.exception.code, "binding_missing")
        self.assertEqual(d.writes, 0)

    def test_flag_ignored_in_production_environment(self):
        # Flag ON but DWOLLA_ENV=production: sandbox mode can never
        # activate; the production binding requirement applies.
        i, d = make_sandbox(dwolla_env="production")
        self.assertFalse(i.dwolla_sandbox_mode())
        with self.assertRaises(Refusal) as c:
            i.one_push_and_go(amount_cents=100, idempotency_key="sandbox-prod-1")
        self.assertEqual(c.exception.code, "binding_missing")
        self.assertEqual(d.writes, 0)


class SandboxClientTests(unittest.TestCase):
    def setUp(self):
        self.guard = patch.object(socket, "socket",
                                  side_effect=AssertionError("network escaped"))
        self.guard.start()

    def tearDown(self):
        self.guard.stop()

    def client(self, handler, **over):
        base = dict(dwolla_key="k", dwolla_secret="s", dwolla_env="sandbox",
                    dwolla_sandbox_mode=True, dwolla_customer_id="cust-1",
                    dwolla_funding_source_id="fs-bank",
                    dwolla_mercury_funding_source_id="fs-dest")
        base.update(over)
        c = DwollaPullClient(Config(**base))
        c._request = handler
        return c

    @staticmethod
    def transport(calls):
        def fake(method, url, body=None, form=None, headers=None):
            calls.append({"method": method, "url": url, "body": body,
                          "form": form, "headers": headers or {}})
            if url.endswith("/token"):
                return 200, '{"access_token":"tok-1","expires_in":3600}', {}
            if url.endswith("/transfers"):
                return 201, "", {"Location": "https://api-sandbox.dwolla.com/transfers/push-1"}
            if url.endswith("/funding-sources/fs-dest"):
                return 200, ('{"status":"verified","type":"bank","name":"Dest",'
                             '"_links":{"self":{"href":"%s"}}}' % url), {}
            if url.endswith("/customers/cust-2/funding-sources"):
                return 200, ('{"_embedded":{"funding-sources":['
                             '{"status":"verified","type":"bank",'
                             '"_links":{"self":{"href":"https://api-sandbox.dwolla.com/funding-sources/fs-dest"}}},'
                             '{"status":"verified","type":"balance",'
                             '"_links":{"self":{"href":"https://api-sandbox.dwolla.com/funding-sources/fs-dest-bal"}}}]}}'), {}
            if "/transfers/" in url:
                return 200, ('{"status":"processed","amount":{"value":"1.00","currency":"USD"},'
                             '"_links":{"self":{"href":"%s"}}}' % url), {}
            raise AssertionError(f"unexpected Dwolla call: {method} {url}")
        return fake

    def test_sandbox_push_request_shape(self):
        calls = []
        c = self.client(self.transport(calls))
        out = c.sandbox_push(amount_cents=100,
                             idempotency_key=derive_key("master-sb", "push"))
        self.assertEqual(out, {"provider_transaction_id": "push-1",
                               "provider_status": "pending"})
        transfer = calls[-1]
        self.assertTrue(transfer["body"]["_links"]["source"]["href"]
                        .endswith("/funding-sources/fs-dest"))
        self.assertTrue(transfer["body"]["_links"]["destination"]["href"]
                        .endswith("/funding-sources/fs-bank"))
        self.assertEqual(transfer["body"]["amount"],
                         {"currency": "USD", "value": "1.00"})
        self.assertEqual(transfer["headers"]["Idempotency-Key"],
                         derive_key("master-sb", "push"))

    def test_sandbox_push_refuses_without_mode_or_in_production(self):
        calls = []
        c = self.client(self.transport(calls), dwolla_sandbox_mode=False)
        with self.assertRaises(Refusal) as ctx:
            c.sandbox_push(amount_cents=100, idempotency_key="k" * 10)
        self.assertEqual(ctx.exception.code, "dwolla_sandbox_mode_off")
        c = self.client(self.transport(calls), dwolla_env="production")
        with self.assertRaises(Refusal) as ctx:
            c.sandbox_push(amount_cents=100, idempotency_key="k" * 10)
        self.assertEqual(ctx.exception.code, "dwolla_sandbox_mode_off")
        self.assertEqual(calls, [])  # refused before any HTTP

    def test_destination_reads_and_credit_evidence(self):
        calls = []
        c = self.client(self.transport(calls))
        fs = c.funding_source("fs-dest")
        self.assertEqual((fs["id"], fs["status"], fs["type"]),
                         ("fs-dest", "verified", "bank"))
        items = c.funding_sources("cust-2")
        self.assertEqual([i["id"] for i in items], ["fs-dest", "fs-dest-bal"])
        ev = c.credit_evidence("credit-9")
        self.assertEqual(ev, {"credit_id": "credit-9",
                              "credit_status": "processed",
                              "amount_cents": 100})


def _enroll_transport(calls):
    def fake(method, url, body=None, form=None, headers=None):
        calls.append({"method": method, "url": url, "body": body,
                      "form": form, "headers": headers or {}})
        if url.endswith("/token"):
            return 200, '{"access_token":"tok-1","expires_in":3600}', {}
        if method == "GET" and "/customers?" in url:
            return 200, '{"_embedded":{"customers":[]}}', {}
        if method == "POST" and url.endswith("/customers"):
            cid = ("cust-primary" if "primary" in (body or {}).get("email", "")
                   else "cust-destination")
            return 201, "", {"Location": f"https://api-sandbox.dwolla.com/customers/{cid}"}
        if method == "POST" and url.endswith("/funding-sources"):
            fid = ("fs-primary" if (body or {}).get("accountNumber") == "123456789"
                   else "fs-destination")
            return 201, "", {"Location": f"https://api-sandbox.dwolla.com/funding-sources/{fid}"}
        if method == "GET" and url.endswith("/funding-sources"):
            return 200, ('{"_embedded":{"funding-sources":['
                         '{"status":"verified","type":"balance",'
                         '"_links":{"self":{"href":"https://api-sandbox.dwolla.com/funding-sources/fs-balance"}}}]}}'), {}
        if method == "GET" and "/customers/" in url:
            return 200, ('{"status":"verified","type":"personal",'
                         '"_links":{"self":{"href":"%s"}}}' % url), {}
        raise AssertionError(f"unexpected Dwolla call: {method} {url}")
    return fake


class EnrollmentToolTests(unittest.TestCase):
    def setUp(self):
        self.guard = patch.object(socket, "socket",
                                  side_effect=AssertionError("network escaped"))
        self.guard.start()
        self.enroll = _load_enroll()
        # The TIMING retry really waits 20s in production code; no
        # test may actually wait -- the mock also records the waits.
        self.sleep_guard = patch.object(self.enroll, "_sleep")
        self.mock_sleep = self.sleep_guard.start()

    def tearDown(self):
        self.sleep_guard.stop()
        self.guard.stop()

    def test_enroll_request_shapes_and_ids_only_output(self):
        calls = []
        cfg = Config(dwolla_key="key-xyz", dwolla_secret="sekret-value",
                     dwolla_env="sandbox")
        client = DwollaPullClient(cfg)
        client._request = _enroll_transport(calls)
        out = self.enroll.enroll(client, "testtag123")
        # OAuth first, client-credentials, sandbox accounts host
        self.assertTrue(calls[0]["url"].startswith(
            "https://accounts-sandbox.dwolla.com"))
        self.assertEqual(calls[0]["form"], {"grant_type": "client_credentials"})
        # two Verified Customer creates with Dwolla sandbox test data
        customers = [c for c in calls
                     if c["method"] == "POST" and c["url"].endswith("/customers")]
        self.assertEqual(len(customers), 2)
        for c in customers:
            self.assertEqual(c["body"]["type"], "personal")
            self.assertEqual(c["body"]["ssn"], "123-45-6789")
            self.assertTrue(c["body"]["email"].endswith("@example.com"))
            # Dwolla sandbox status rule: firstName `verified` is what
            # makes a Verified Customer land in `verified` status.
            self.assertEqual(c["body"]["firstName"], "verified")
        # the primary Customer's status is read immediately after its
        # creation -- before its funding source is created
        status_read = next(i for i, c in enumerate(calls)
                           if c["method"] == "GET"
                           and c["url"].endswith("/customers/cust-primary"))
        fs_create = next(i for i, c in enumerate(calls)
                         if c["method"] == "POST"
                         and c["url"].endswith("/funding-sources"))
        self.assertLess(status_read, fs_create)
        # two bank funding sources with the sandbox test routing number
        sources = [c for c in calls
                   if c["method"] == "POST" and c["url"].endswith("/funding-sources")]
        self.assertEqual(len(sources), 2)
        self.assertEqual([s["body"]["routingNumber"] for s in sources],
                         ["222222226", "222222226"])
        self.assertEqual([s["body"]["accountNumber"] for s in sources],
                         ["123456789", "987654321"])
        # output: the non-secret IDs + the env wiring for the follow-up
        self.assertEqual(out["primary_customer_id"], "cust-primary")
        self.assertEqual(out["primary_customer_status"], "verified")
        self.assertEqual(out["primary_funding_source_id"], "fs-primary")
        self.assertEqual(out["primary_balance_funding_source_id"], "fs-balance")
        self.assertEqual(out["destination_customer_id"], "cust-destination")
        self.assertEqual(out["destination_funding_source_id"], "fs-destination")
        self.assertEqual(out["suggested_env"]["DWOLLA_CUSTOMER_ID"],
                         "cust-primary")
        self.assertEqual(out["suggested_env"]["DWOLLA_MERCURY_FUNDING_SOURCE_ID"],
                         "fs-destination")
        self.assertEqual(out["suggested_env"]
                         ["DWOLLA_SANDBOX_DESTINATION_CUSTOMER_ID"],
                         "cust-destination")
        # neither the key/secret nor the OAuth token ever reaches output
        blob = json.dumps(out)
        self.assertNotIn("sekret-value", blob)
        self.assertNotIn("key-xyz", blob)
        self.assertNotIn("tok-1", blob)

    def test_enroll_reuses_existing_primary_customer(self):
        # A previous partial run already created the primary fixture:
        # the search finds it by email and its bank source is reused --
        # only the destination pair is created fresh.
        def transport(calls):
            def fake(method, url, body=None, form=None, headers=None):
                calls.append({"method": method, "url": url, "body": body,
                              "form": form, "headers": headers or {}})
                if url.endswith("/token"):
                    return 200, '{"access_token":"tok-1","expires_in":3600}', {}
                if method == "GET" and "/customers?" in url:
                    if "primary" in url:
                        return 200, ('{"_embedded":{"customers":[{"email":'
                                     '"tubeforge-sandbox-primary-reusetag@example.com",'
                                     '"firstName":"verified","lastName":"Doe",'
                                     '"status":"verified","type":"personal",'
                                     '"_links":{"self":{"href":"https://api-sandbox.dwolla.com/customers/cust-existing"}}}]}}'), {}
                    return 200, '{"_embedded":{"customers":[]}}', {}
                if method == "POST" and url.endswith("/customers"):
                    return 201, "", {"Location": "https://api-sandbox.dwolla.com/customers/cust-destination"}
                if method == "POST" and url.endswith("/funding-sources"):
                    return 201, "", {"Location": "https://api-sandbox.dwolla.com/funding-sources/fs-destination"}
                if method == "GET" and url.endswith("/funding-sources"):
                    if "cust-existing" in url:
                        return 200, ('{"_embedded":{"funding-sources":['
                                     '{"status":"verified","type":"bank","name":"TubeForge Sandbox Primary",'
                                     '"_links":{"self":{"href":"https://api-sandbox.dwolla.com/funding-sources/fs-existing"}}},'
                                     '{"status":"verified","type":"balance",'
                                     '"_links":{"self":{"href":"https://api-sandbox.dwolla.com/funding-sources/fs-balance"}}}]}}'), {}
                    return 200, ('{"_embedded":{"funding-sources":['
                                 '{"status":"verified","type":"balance",'
                                 '"_links":{"self":{"href":"https://api-sandbox.dwolla.com/funding-sources/fs-dest-bal"}}}]}}'), {}
                if method == "GET" and "/customers/" in url:
                    return 200, ('{"status":"verified","type":"personal",'
                                 '"_links":{"self":{"href":"%s"}}}' % url), {}
                raise AssertionError(f"unexpected Dwolla call: {method} {url}")
            return fake
        calls = []
        cfg = Config(dwolla_key="key-xyz", dwolla_secret="sekret-value",
                     dwolla_env="sandbox")
        client = DwollaPullClient(cfg)
        client._request = transport(calls)
        out = self.enroll.enroll(client, "reusetag")
        self.assertEqual(out["primary_customer_id"], "cust-existing")
        self.assertEqual(out["primary_funding_source_id"], "fs-existing")
        self.assertEqual(out["primary_balance_funding_source_id"], "fs-balance")
        self.assertEqual(out["reused"], {"primary_customer": True,
                                         "destination_customer": False})
        self.assertEqual(out["destination_customer_id"], "cust-destination")
        creates = [c for c in calls if c["method"] == "POST"
                   and c["url"].endswith("/customers")]
        self.assertEqual(len(creates), 1)  # destination only
        fs_creates = [c for c in calls if c["method"] == "POST"
                      and c["url"].endswith("/funding-sources")]
        self.assertEqual(len(fs_creates), 1)  # destination only

    def test_enroll_step_failure_pinpoints_the_call(self):
        def fake(method, url, body=None, form=None, headers=None):
            if url.endswith("/token"):
                return 200, '{"access_token":"tok-1","expires_in":3600}', {}
            if method == "GET" and "/customers?" in url:
                return 200, '{"_embedded":{"customers":[]}}', {}
            if method == "POST" and url.endswith("/customers"):
                return 403, ('{"code":"InvalidResourceState",'
                             '"message":"Resource cannot be modified."}'), {}
            raise AssertionError(f"unexpected Dwolla call: {method} {url}")
        cfg = Config(dwolla_key="key-xyz", dwolla_secret="sekret-value",
                     dwolla_env="sandbox")
        client = DwollaPullClient(cfg)
        client._request = fake
        with self.assertRaises(ProviderStepError) as ctx:
            self.enroll.enroll(client, "failtag")
        e = ctx.exception
        self.assertEqual(e.step, "create_primary_customer")
        self.assertEqual((e.method, e.path), ("POST", "/customers"))
        self.assertEqual(e.status, 403)
        self.assertIn("InvalidResourceState", str(e))
        self.assertIn("Resource cannot be modified.", str(e))

    def test_enroll_funding_source_failure_carries_customer_status(self):
        # The pinpointed live failure shape: the primary Customer is
        # created, its status is read, and Dwolla then refuses the
        # funding-source create. The failure report must carry the
        # Customer's status read just before the refused call.
        def fake(method, url, body=None, form=None, headers=None):
            if url.endswith("/token"):
                return 200, '{"access_token":"tok-1","expires_in":3600}', {}
            if method == "GET" and "/customers?" in url:
                return 200, '{"_embedded":{"customers":[]}}', {}
            if method == "POST" and url.endswith("/customers"):
                return 201, "", {"Location": "https://api-sandbox.dwolla.com/customers/cust-primary"}
            if method == "GET" and url.endswith("/customers/cust-primary"):
                return 200, '{"status":"verified","type":"personal"}', {}
            if method == "GET" and url.endswith("/funding-sources"):
                return 200, '{"_embedded":{"funding-sources":[]}}', {}
            if method == "POST" and url.endswith("/funding-sources"):
                return 403, ('{"code":"InvalidResourceState",'
                             '"message":"Resource cannot be modified."}'), {}
            raise AssertionError(f"unexpected Dwolla call: {method} {url}")
        cfg = Config(dwolla_key="key-xyz", dwolla_secret="sekret-value",
                     dwolla_env="sandbox")
        client = DwollaPullClient(cfg)
        client._request = fake
        with self.assertRaises(ProviderStepError) as ctx:
            self.enroll.enroll(client, "fsfailtag")
        e = ctx.exception
        self.assertEqual(e.step, "create_primary_funding_source")
        self.assertEqual(e.status, 403)
        self.assertEqual(e.customer_status, "verified")
        self.assertIn("InvalidResourceState", str(e))
        self.assertIn("customer_status=verified", str(e))

    def test_enroll_funding_source_retry_after_403_succeeds(self):
        # TIMING TEST: the primary funding-source create is refused
        # once with 403 InvalidResourceState, the enroll waits 20s
        # and retries that ONE create, and the retry succeeds --
        # attempt 2 is recorded and the ISOLATION diagnostic never
        # runs.
        calls = []
        base = _enroll_transport(calls)
        state = {"primary_fs_posts": 0}

        def fake(method, url, body=None, form=None, headers=None):
            if (method == "POST" and url.endswith("/funding-sources")
                    and (body or {}).get("accountNumber") == "123456789"):
                state["primary_fs_posts"] += 1
                if state["primary_fs_posts"] == 1:
                    return 403, ('{"code":"InvalidResourceState",'
                                 '"message":"Resource cannot be modified."}'), {}
            return base(method, url, body=body, form=form, headers=headers)

        cfg = Config(dwolla_key="key-xyz", dwolla_secret="sekret-value",
                     dwolla_env="sandbox")
        client = DwollaPullClient(cfg)
        client._request = fake
        out = self.enroll.enroll(client, "retrytag")
        self.assertEqual(out["primary_funding_source_id"], "fs-primary")
        self.assertEqual(out["funding_source_attempts"],
                         {"primary": 2, "destination": 1})
        self.assertEqual(state["primary_fs_posts"], 2)
        self.mock_sleep.assert_called_once_with(20)
        # no diagnostic Customer was created
        self.assertFalse(any(
            c["method"] == "POST" and c["url"].endswith("/customers")
            and (c["body"] or {}).get("type") == "unverified"
            for c in calls))

    def test_enroll_diagnostic_runs_after_primary_retry_exhausted(self):
        # ISOLATION TEST: both primary funding-source attempts fail
        # with 403 InvalidResourceState, so the same enroll call
        # probes an UNVERIFIED-type Customer with the same create and
        # records the outcome on the raised step error.
        calls = []

        def fake(method, url, body=None, form=None, headers=None):
            calls.append({"method": method, "url": url, "body": body})
            if url.endswith("/token"):
                return 200, '{"access_token":"tok-1","expires_in":3600}', {}
            if method == "GET" and "/customers?" in url:
                return 200, '{"_embedded":{"customers":[]}}', {}
            if method == "POST" and url.endswith("/customers"):
                cid = ("cust-diagnostic"
                       if (body or {}).get("type") == "unverified"
                       else "cust-primary")
                return 201, "", {"Location":
                                 f"https://api-sandbox.dwolla.com/customers/{cid}"}
            if method == "GET" and url.endswith("/customers/cust-primary"):
                return 200, '{"status":"verified","type":"personal"}', {}
            if method == "GET" and url.endswith("/funding-sources"):
                return 200, '{"_embedded":{"funding-sources":[]}}', {}
            if method == "POST" and url.endswith("/funding-sources"):
                if "cust-diagnostic" in url:
                    return 201, "", {"Location":
                                     "https://api-sandbox.dwolla.com/funding-sources/fs-diagnostic"}
                return 403, ('{"code":"InvalidResourceState",'
                             '"message":"Resource cannot be modified."}'), {}
            raise AssertionError(f"unexpected Dwolla call: {method} {url}")

        cfg = Config(dwolla_key="key-xyz", dwolla_secret="sekret-value",
                     dwolla_env="sandbox")
        client = DwollaPullClient(cfg)
        client._request = fake
        with self.assertRaises(ProviderStepError) as ctx:
            self.enroll.enroll(client, "diagtag")
        e = ctx.exception
        self.assertEqual(e.step, "create_primary_funding_source")
        self.assertEqual(e.status, 403)
        self.assertEqual(e.customer_status, "verified")
        # both attempts' exact Dwolla errors are in the message
        self.assertIn("attempt 1: Dwolla rejected with 403 "
                      "(InvalidResourceState: Resource cannot be modified.)",
                      str(e))
        self.assertIn("attempt 2: Dwolla rejected with 403 "
                      "(InvalidResourceState: Resource cannot be modified.)",
                      str(e))
        primary_posts = [c for c in calls
                         if c["method"] == "POST"
                         and c["url"].endswith("/funding-sources")
                         and "cust-primary" in c["url"]]
        self.assertEqual(len(primary_posts), 2)
        self.mock_sleep.assert_called_once_with(20)
        # the diagnostic ran and its success is recorded verbatim
        diag = e.diagnostic_unverified_funding_source
        self.assertEqual(diag, {"customer_id": "cust-diagnostic",
                                "customer_created": True,
                                "funding_source_created": True,
                                "funding_source_id": "fs-diagnostic"})
        diag_creates = [c for c in calls
                        if c["method"] == "POST"
                        and c["url"].endswith("/customers")
                        and (c["body"] or {}).get("type") == "unverified"]
        self.assertEqual(len(diag_creates), 1)
        self.assertEqual(diag_creates[0]["body"]["email"],
                         "tubeforge-sandbox-diagnostic-diagtag@example.com")

    def test_enroll_diagnostic_skipped_for_other_failures(self):
        # The diagnostic runs ONLY after the primary funding-source
        # create exhausts its retry: a customer-create failure and a
        # non-InvalidResourceState funding-source failure both raise
        # without any retry, wait, or diagnostic Customer.
        def make_fake(fs_error=None):
            def fake(method, url, body=None, form=None, headers=None):
                fake.customer_posts = getattr(fake, "customer_posts", 0)
                if url.endswith("/token"):
                    return 200, '{"access_token":"tok-1","expires_in":3600}', {}
                if method == "GET" and "/customers?" in url:
                    return 200, '{"_embedded":{"customers":[]}}', {}
                if method == "POST" and url.endswith("/customers"):
                    fake.customer_posts += 1
                    if fs_error is None:
                        return 403, ('{"code":"InvalidResourceState",'
                                     '"message":"Resource cannot be modified."}'), {}
                    return 201, "", {"Location":
                                     "https://api-sandbox.dwolla.com/customers/cust-primary"}
                if method == "GET" and url.endswith("/customers/cust-primary"):
                    return 200, '{"status":"verified","type":"personal"}', {}
                if method == "GET" and url.endswith("/funding-sources"):
                    return 200, '{"_embedded":{"funding-sources":[]}}', {}
                if method == "POST" and url.endswith("/funding-sources"):
                    fake.fs_posts = getattr(fake, "fs_posts", 0) + 1
                    return fs_error
                raise AssertionError(f"unexpected Dwolla call: {method} {url}")
            return fake

        cfg = Config(dwolla_key="key-xyz", dwolla_secret="sekret-value",
                     dwolla_env="sandbox")
        # (a) the primary CUSTOMER create fails: no diagnostic.
        client = DwollaPullClient(cfg)
        fake_a = make_fake()
        client._request = fake_a
        with self.assertRaises(ProviderStepError) as ctx:
            self.enroll.enroll(client, "diagskipa")
        self.assertEqual(ctx.exception.step, "create_primary_customer")
        self.assertIsNone(getattr(
            ctx.exception, "diagnostic_unverified_funding_source", None))
        self.assertEqual(fake_a.customer_posts, 1)  # primary only
        # (b) the funding-source create fails with a DIFFERENT
        # definite error: no retry (one post, no wait), no diagnostic.
        client = DwollaPullClient(cfg)
        fake_b = make_fake(fs_error=(
            400, '{"code":"ValidationError","message":"Validation error."}', {}))
        client._request = fake_b
        with self.assertRaises(ProviderStepError) as ctx:
            self.enroll.enroll(client, "diagskipb")
        self.assertEqual(ctx.exception.step, "create_primary_funding_source")
        self.assertIsNone(getattr(
            ctx.exception, "diagnostic_unverified_funding_source", None))
        self.assertEqual(fake_b.fs_posts, 1)
        self.assertEqual(fake_b.customer_posts, 1)  # primary only
        self.mock_sleep.assert_not_called()

    def test_enroll_main_refuses_production(self):
        env = {"DWOLLA_ENV": "production", "DWOLLA_KEY": "k",
               "DWOLLA_SECRET": "s"}
        with patch.dict("os.environ", env, clear=False):
            self.assertEqual(self.enroll.main(), 2)

    def test_enroll_main_refuses_without_credentials(self):
        env = {"DWOLLA_ENV": "sandbox", "DWOLLA_KEY": "", "DWOLLA_SECRET": ""}
        with patch.dict("os.environ", env, clear=False):
            self.assertEqual(self.enroll.main(), 2)


if __name__ == "__main__":
    unittest.main()
