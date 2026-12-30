import pathlib, socket, unittest, urllib.error
from unittest.mock import patch

from injector.config import Config
from injector.core import Injector, derive_key
from injector.dwolla import DwollaPullClient
from injector.errors import ProviderAmbiguous, ProviderDefinite, Refusal
from injector.worker import SeederWorker, justification_hash
from tests.test_injector import FakeMercury, cycle, make

ROOT = pathlib.Path(__file__).resolve().parent.parent


class FakeDwolla:
    """Mock Dwolla rail: debit pull, balance read, Mercury credit leg."""
    def __init__(self, status="pending", balance=50000,
                 credit_statuses=("processed",), pull_error=None,
                 credit_error=None):
        self.writes = 0; self.credit_writes = 0; self.balance_reads = 0
        self.calls = []; self.credit_calls = []
        self.status = status; self.balance_amount = balance
        self.credit_statuses = list(credit_statuses)
        self.pull_error = pull_error; self.credit_error = credit_error
    def available_cents(self): return None  # Dwolla cannot read the bank balance
    def pull(self, **kw):
        self.writes += 1; self.calls.append(kw)
        if self.pull_error: raise self.pull_error
        return {"pull_transaction_id": "dwolla-debit-1", "pull_status": "pending"}
    def pull_evidence(self, txn):
        return {"pull_transaction_id": txn, "pull_status": self.status,
                "settled_at": None}
    def pull_status(self, txn): return self.status
    def balance(self):
        self.balance_reads += 1
        return {"available_cents": self.balance_amount}
    def credit_to_mercury(self, **kw):
        self.credit_writes += 1; self.credit_calls.append(kw)
        if self.credit_error: raise self.credit_error
        return {"credit_id": "dwolla-credit-1", "credit_status": "pending"}
    def credit_status(self, credit_id):
        status = (self.credit_statuses.pop(0) if len(self.credit_statuses) > 1
                  else self.credit_statuses[0])
        return {"credit_id": credit_id, "credit_status": status}


def make_dwolla(dwolla=None, mercury=None, **over):
    base = dict(pull_provider="dwolla", dwolla_enabled=True,
                dwolla_pull_enabled=True, dwolla_key="k", dwolla_secret="s",
                dwolla_customer_id="cust-1", dwolla_funding_source_id="fs-bank",
                dwolla_mercury_funding_source_id="fs-mercury")
    base.update(over)
    i, m, p = make(mercury=mercury, **base)
    i.dwolla = dwolla if dwolla is not None else FakeDwolla()
    return i, m, i.dwolla


class DwollaWorkerTests(unittest.TestCase):
    def setUp(self):
        self.guard = patch.object(socket, "socket",
                                  side_effect=AssertionError("network escaped"))
        self.guard.start()

    def tearDown(self):
        self.guard.stop()

    def test_new_gates_default_off(self):
        cfg = Config()
        self.assertFalse(cfg.dwolla_enabled or cfg.dwolla_pull_enabled)
        self.assertEqual(cfg.pull_provider, "plaid")
        self.assertEqual((cfg.dwolla_env, cfg.dwolla_key, cfg.dwolla_secret,
                          cfg.dwolla_customer_id, cfg.dwolla_funding_source_id,
                          cfg.dwolla_plaid_processor_token,
                          cfg.dwolla_balance_funding_source_id,
                          cfg.dwolla_mercury_funding_source_id),
                         ("sandbox", "", "", "", "", "", "", ""))
        self.assertFalse(cfg.dwolla_sandbox_mode)
        self.assertEqual(cfg.dwolla_sandbox_destination_customer_id, "")
        self.assertEqual((cfg.per_transfer_cap_cents, cfg.daily_cap_cents), (100, 100))

    def test_config_accepts_dwola_single_l_aliases(self):
        # Meg saved the sandbox credentials under the one-L spellings
        # DWOLA_KEY / DWOLA_SECRET; each alone must populate the config.
        env = {"DWOLLA_KEY": "", "DWOLA_API_KEY": "",
               "DWOLA_KEY": "alias-key-1",
               "DWOLLA_SECRET": "", "DWOLA_SECRET_KEY": "",
               "DWOLA_SECRET": "alias-secret-1"}
        with patch.dict("os.environ", env, clear=False):
            cfg = Config.from_env()
        self.assertEqual(cfg.dwolla_key, "alias-key-1")
        self.assertEqual(cfg.dwolla_secret, "alias-secret-1")
        app = (ROOT / "app.py").read_text()
        self.assertIn('"dwolla_enabled"', app)  # /health exposes the gates
        self.assertIn('"dwolla_pull_enabled"', app)
        self.assertIn('"dwolla_sandbox_mode"', app)

    def test_dwolla_gates_block_the_command(self):
        for over, code in [(dict(dwolla_enabled=False), "disabled"),
                           (dict(dwolla_pull_enabled=False), "pull_disabled")]:
            i, m, d = make_dwolla(**over)
            with self.assertRaises(Refusal) as c:
                i.one_push_and_go(amount_cents=100, idempotency_key="dwolla-gate-1")
            self.assertEqual(c.exception.code, code)
            self.assertEqual((d.writes, m.writes), (0, 0))

    def test_end_to_end_worker_cycle_with_dwolla_pull(self):
        i, m, d = make_dwolla()
        key = "dwolla-happy-1"
        r = i.one_push_and_go(amount_cents=100, idempotency_key=key)
        self.assertEqual((r["state"], r["pull_provider"]), ("PULL_PENDING", "dwolla"))
        self.assertEqual((d.writes, m.writes), (1, 0))
        self.assertEqual(d.calls[0]["idempotency_key"], derive_key(key, "pull"))
        # replay while pending: original record, no second debit
        self.assertEqual(i.one_push_and_go(amount_cents=100, idempotency_key=key), r)
        self.assertEqual(d.writes, 1)
        d.status = "processed"  # Dwolla waited out the return window
        cycle(i)  # settled -> balance read -> ONE credit (still pending)
        r = i.get(key)
        self.assertEqual((r["state"], r["dwolla_credit_id"],
                          r["dwolla_credit_status"], r["dwolla_balance_cents"]),
                         ("PULL_SETTLED", "dwolla-credit-1", "pending", 50000))
        self.assertEqual(d.credit_calls[0]["idempotency_key"],
                         derive_key(key, "credit"))
        self.assertEqual((d.credit_writes, r["seed"], m.writes), (1, None, 0))
        cycle(i)  # credit processed -> justified seed -> exactly one push
        r = i.get(key)
        self.assertEqual(r["state"], "SUBMITTED")
        seed = r["seed"]
        self.assertEqual((seed["sweep_reference"], seed["dwolla_credit_id"],
                          seed["dwolla_credit_status"],
                          seed["dwolla_balance_cents"],
                          seed["pull_transaction_id"]),
                         ("dwolla-credit-1", "dwolla-credit-1", "processed",
                          50000, "dwolla-debit-1"))
        self.assertTrue(seed["dwolla_observed_at"])
        self.assertEqual(seed["justification_hash"], justification_hash(seed))
        self.assertEqual(m.calls[0]["idempotency_key"], derive_key(key, "push"))
        for _ in range(3):  # replay + restarts: nothing duplicates
            cycle(i)
            i.one_push_and_go(amount_cents=100, idempotency_key=key)
        self.assertEqual((d.writes, d.credit_writes, m.writes, len(i.store.seeds)),
                         (1, 1, 1, 1))
        self.assertEqual(i.get(key)["seed"], seed)

    def test_failed_or_cancelled_debit_never_seeds_or_pushes(self):
        for status in ("failed", "cancelled"):
            i, m, d = make_dwolla(dwolla=FakeDwolla(status=status))
            key = f"dwolla-{status}-1"
            i.one_push_and_go(amount_cents=100, idempotency_key=key)
            cycle(i); cycle(i)
            r = i.get(key)
            self.assertEqual(r["state"], "PULL_RETURNED")
            self.assertEqual((d.credit_writes, r["seed"], m.writes), (0, None, 0))

    def test_dwolla_balance_short_no_credit_no_seed(self):
        i, m, d = make_dwolla(dwolla=FakeDwolla(status="processed", balance=50))
        i.one_push_and_go(amount_cents=100, idempotency_key="dwolla-short-1")
        cycle(i); cycle(i)
        r = i.get("dwolla-short-1")
        self.assertEqual(r["dwolla_balance_cents"], 50)
        self.assertEqual((d.credit_writes, r["seed"], m.writes), (0, None, 0))
        d.balance_amount = 50000  # the processed debit lands in the balance
        cycle(i); cycle(i)
        self.assertEqual(i.get("dwolla-short-1")["state"], "SUBMITTED")
        self.assertEqual(d.credit_writes, 1)

    def test_credit_gate_off_is_read_only(self):
        i, m, d = make_dwolla(dwolla=FakeDwolla(status="processed"))
        i.one_push_and_go(amount_cents=100, idempotency_key="dwolla-ro-1")
        self.assertEqual(i.advance("dwolla-ro-1")["state"], "PULL_SETTLED")
        cfg = Config(**{**i.cfg.__dict__, "dwolla_pull_enabled": False})
        i2 = Injector(cfg, i.store, m, i.plaid, dwolla=d)
        SeederWorker(i2).run_cycle()
        r = i.get("dwolla-ro-1")
        self.assertEqual(r["dwolla_balance_cents"], 50000)  # tracked read-only
        self.assertEqual((d.credit_writes, r["seed"], m.writes), (0, None, 0))

    def test_credit_unknown_blocks_worker_and_never_resends(self):
        i, m, d = make_dwolla(
            dwolla=FakeDwolla(status="processed",
                              credit_error=ProviderAmbiguous("timeout")),
            daily_cap_cents=1000)
        i.one_push_and_go(amount_cents=100, idempotency_key="dwolla-unk-1")
        cycle(i)
        r = i.get("dwolla-unk-1")
        self.assertEqual((r["state"], r["unknown_stage"]),
                         ("UNKNOWN", "dwolla_credit"))
        self.assertEqual(cycle(i)["claimed"], 0)  # UNKNOWN blocks the worker
        cycle(i)
        self.assertEqual(d.credit_writes, 1)  # never blindly resent
        with self.assertRaises(Refusal) as c:
            i.one_push_and_go(amount_cents=50, idempotency_key="dwolla-unk-2")
        self.assertEqual(c.exception.code, "unknown_blocking")
        self.assertEqual(m.writes, 0)

    def test_credit_definite_is_rejected(self):
        i, m, d = make_dwolla(
            dwolla=FakeDwolla(status="processed",
                              credit_error=ProviderDefinite("Dwolla rejected with 400", 400)))
        i.one_push_and_go(amount_cents=100, idempotency_key="dwolla-rej-1")
        cycle(i)
        r = i.get("dwolla-rej-1")
        self.assertEqual(r["state"], "REJECTED")
        self.assertEqual((r["seed"], m.writes, d.credit_writes), (None, 0, 1))

    def test_failed_credit_never_seeds_or_pushes(self):
        i, m, d = make_dwolla(dwolla=FakeDwolla(
            status="processed", credit_statuses=("failed",)))
        i.one_push_and_go(amount_cents=100, idempotency_key="dwolla-cfail-1")
        cycle(i); cycle(i); cycle(i)
        r = i.get("dwolla-cfail-1")
        self.assertEqual(r["dwolla_credit_status"], "failed")
        self.assertEqual((r["seed"], m.writes), (None, 0))
        self.assertNotEqual(r["state"], "SUBMITTED")


class DwollaClientTests(unittest.TestCase):
    def setUp(self):
        self.guard = patch.object(socket, "socket",
                                  side_effect=AssertionError("network escaped"))
        self.guard.start()

    def tearDown(self):
        self.guard.stop()

    def client(self, handler, **over):
        base = dict(dwolla_key="k", dwolla_secret="s", dwolla_env="sandbox",
                    dwolla_customer_id="cust-1", dwolla_funding_source_id="fs-bank",
                    dwolla_balance_funding_source_id="fs-balance",
                    dwolla_mercury_funding_source_id="fs-mercury")
        base.update(over)
        c = DwollaPullClient(Config(**base))
        c._request = handler
        return c

    @staticmethod
    def transport(calls, transfer_status="processed"):
        def fake(method, url, body=None, form=None, headers=None):
            calls.append({"method": method, "url": url, "body": body,
                          "form": form, "headers": headers or {}})
            if url.endswith("/token"):
                return 200, '{"access_token":"tok-1","expires_in":3600}', {}
            if url.endswith("/transfers"):
                rid = "credit-1" if (body or {}).get("_links", {}).get(
                    "destination", {}).get("href", "").endswith("fs-mercury") else "debit-1"
                return 201, "", {"Location": f"https://api-sandbox.dwolla.com/transfers/{rid}"}
            if url.endswith("/funding-sources") and method == "POST":
                return 201, "", {"Location": "https://api-sandbox.dwolla.com/funding-sources/fs-new"}
            if "/transfers/" in url:
                tid = url.rsplit("/", 1)[-1]
                return 200, ('{"status":"%s","amount":{"value":"1.00","currency":"USD"},'
                             '"_links":{"self":{"href":"%s"}}}' % (transfer_status, url)), {}
            if url.endswith("/funding-sources/fs-balance"):
                return 200, '{"balance":{"value":"500.00","currency":"USD"}}', {}
            raise AssertionError(f"unexpected Dwolla call: {method} {url}")
        return fake

    def test_token_debit_and_evidence(self):
        calls = []
        c = self.client(self.transport(calls))
        out = c.pull(amount_cents=100,
                     idempotency_key=derive_key("master-0004", "pull"))
        self.assertEqual(out, {"pull_transaction_id": "debit-1",
                               "pull_status": "pending"})
        token = calls[0]
        self.assertTrue(token["url"].startswith("https://accounts-sandbox.dwolla.com"))
        self.assertEqual(token["form"], {"grant_type": "client_credentials"})
        self.assertTrue(token["headers"]["Authorization"].startswith("Basic "))
        transfer = calls[1]
        self.assertEqual(transfer["headers"]["Idempotency-Key"],
                         derive_key("master-0004", "pull"))
        self.assertEqual(transfer["headers"]["Authorization"], "Bearer tok-1")
        self.assertTrue(transfer["body"]["_links"]["source"]["href"]
                        .endswith("/funding-sources/fs-bank"))
        self.assertTrue(transfer["body"]["_links"]["destination"]["href"]
                        .endswith("/funding-sources/fs-balance"))
        self.assertEqual(transfer["body"]["amount"],
                         {"currency": "USD", "value": "1.00"})
        ev = c.pull_evidence("debit-1")
        self.assertEqual((ev["pull_status"], ev["settled_at"]), ("processed", None))
        self.assertIsNone(c.available_cents())  # no bank-balance read on this rail

    def test_funding_source_creation_from_processor_token(self):
        calls = []
        c = self.client(self.transport(calls), dwolla_funding_source_id="",
                        dwolla_plaid_processor_token="processor-token-1")
        out = c.pull(amount_cents=100,
                     idempotency_key=derive_key("master-0005", "pull"))
        self.assertEqual(out["pull_transaction_id"], "debit-1")
        create = calls[1]
        self.assertTrue(create["url"].endswith("/customers/cust-1/funding-sources"))
        self.assertEqual(create["body"]["plaidToken"], "processor-token-1")
        transfer = calls[2]
        self.assertTrue(transfer["body"]["_links"]["source"]["href"]
                        .endswith("/funding-sources/fs-new"))
        # the standalone enrollment call returns the new source id
        calls2 = []
        c2 = self.client(self.transport(calls2))
        self.assertEqual(c2.create_funding_source("processor-token-1",
                                                  idempotency_key="enroll-1"),
                         "fs-new")

    def test_balance_and_credit_leg(self):
        calls = []
        c = self.client(self.transport(calls))
        self.assertEqual(c.balance(), {"available_cents": 50000})
        out = c.credit_to_mercury(
            amount_cents=100, idempotency_key=derive_key("master-0006", "credit"))
        self.assertEqual(out, {"credit_id": "credit-1", "credit_status": "pending"})
        transfer = calls[-1]
        self.assertEqual(transfer["headers"]["Idempotency-Key"],
                         derive_key("master-0006", "credit"))
        self.assertTrue(transfer["body"]["_links"]["source"]["href"]
                        .endswith("/funding-sources/fs-balance"))
        self.assertTrue(transfer["body"]["_links"]["destination"]["href"]
                        .endswith("/funding-sources/fs-mercury"))
        self.assertEqual(c.credit_status("credit-1"),
                         {"credit_id": "credit-1", "credit_status": "processed"})

    def test_write_failure_semantics(self):
        def with_transfer_response(response):
            def fake(method, url, body=None, form=None, headers=None):
                if url.endswith("/token"):
                    return 200, '{"access_token":"tok-1"}', {}
                return response(method, url) if callable(response) else response
            return fake
        c = self.client(with_transfer_response((400, '{"code":"BadRequest"}', {})))
        with self.assertRaises(ProviderDefinite):
            c.pull(amount_cents=100, idempotency_key="k" * 10)
        c = self.client(with_transfer_response((503, '{}', {})))
        with self.assertRaises(ProviderAmbiguous):
            c.pull(amount_cents=100, idempotency_key="k" * 10)
        c = self.client(with_transfer_response((201, '', {})))  # no Location
        with self.assertRaises(ProviderAmbiguous):
            c.pull(amount_cents=100, idempotency_key="k" * 10)
        def boom(method, url, body=None, form=None, headers=None):
            if url.endswith("/token"):
                return 200, '{"access_token":"tok-1"}', {}
            raise urllib.error.URLError("down")
        c = self.client(boom)
        with self.assertRaises(ProviderAmbiguous):
            c.pull(amount_cents=100, idempotency_key="k" * 10)
        # token failure happens before any write: a Refusal, never UNKNOWN
        c = self.client(lambda method, url, body=None, form=None, headers=None:
                        (401, '{}', {}))
        with self.assertRaises(Refusal):
            c.pull(amount_cents=100, idempotency_key="k" * 10)
        # reads fail as Refusal too
        c = self.client(with_transfer_response((500, '{}', {})))
        with self.assertRaises(Refusal):
            c.balance()

    @staticmethod
    def _failing_transport(status, body_text):
        def fake(method, url, body=None, form=None, headers=None):
            if url.endswith("/token"):
                return 200, '{"access_token":"tok-1"}', {}
            return status, body_text, {}
        return fake

    def test_write_403_surfaces_dwolla_error_body(self):
        import json as _json
        body = _json.dumps({"code": "Forbidden",
                            "message": "The application is not authorized "
                                       "to perform this action"})
        c = self.client(self._failing_transport(403, body))
        with self.assertRaises(ProviderDefinite) as ctx:
            c.create_customer({"firstName": "Jane"},
                              idempotency_key="enroll-surf-1")
        msg = str(ctx.exception)
        self.assertEqual(ctx.exception.status, 403)
        self.assertIn("403", msg)
        self.assertIn("Forbidden", msg)
        self.assertIn("not authorized", msg)
        self.assertNotIn("tok-1", msg)  # the bearer token never leaks

    def test_write_403_surfaces_embedded_validation_errors(self):
        import json as _json
        body = _json.dumps({
            "code": "ValidationError", "message": "Validation failed",
            "_embedded": {"errors": [
                {"code": "InvalidFormat", "message": "Invalid value",
                 "path": "/ssn"},
                {"code": "Required", "message": "Field is required",
                 "path": "/address1"}]}})
        c = self.client(self._failing_transport(403, body))
        with self.assertRaises(ProviderDefinite) as ctx:
            c.create_customer({"firstName": "Jane"},
                              idempotency_key="enroll-surf-2")
        msg = str(ctx.exception)
        self.assertIn("ValidationError", msg)
        self.assertIn("InvalidFormat", msg)
        self.assertIn("/ssn", msg)
        self.assertIn("Required", msg)
        self.assertIn("/address1", msg)

    def test_read_failure_surfaces_dwolla_error_body(self):
        import json as _json
        body = _json.dumps({"error": "access_denied",
                            "error_description": "Read access denied"})
        c = self.client(self._failing_transport(403, body))
        with self.assertRaises(Refusal) as ctx:
            c.balance()
        self.assertIn("access_denied", ctx.exception.message)
        self.assertIn("Read access denied", ctx.exception.message)

    def test_unparseable_error_body_keeps_plain_message(self):
        c = self.client(self._failing_transport(403, "not json at all"))
        with self.assertRaises(ProviderDefinite) as ctx:
            c.create_customer({"firstName": "Jane"},
                              idempotency_key="enroll-surf-3")
        self.assertEqual(str(ctx.exception), "Dwolla rejected with 403")


class _FakeHTTPResponse:
    """Minimal stand-in for the object urllib.request.urlopen returns."""
    def __init__(self, status, body=b"", headers=None):
        self.status = status
        self._body = body if isinstance(body, bytes) else body.encode()
        self.headers = headers or {}
    def read(self): return self._body
    def __enter__(self): return self
    def __exit__(self, *exc): return False


class DwollaTokenWireTests(unittest.TestCase):
    """Wire-shape tests: the REAL _request transport runs, with
    urllib.request.urlopen patched to capture the exact requests.
    The token endpoint must see a plain-JSON Accept + form body;
    API resource calls must keep the HAL Accept."""

    def setUp(self):
        self.guard = patch.object(socket, "socket",
                                  side_effect=AssertionError("network escaped"))
        self.guard.start()

    def tearDown(self):
        self.guard.stop()

    def client(self, urlopen):
        base = dict(dwolla_key="k", dwolla_secret="s", dwolla_env="sandbox",
                    dwolla_customer_id="cust-1", dwolla_funding_source_id="fs-bank",
                    dwolla_balance_funding_source_id="fs-balance",
                    dwolla_mercury_funding_source_id="fs-mercury")
        return DwollaPullClient(Config(**base))

    def test_token_request_shape_and_api_calls_keep_hal_accept(self):
        requests = []
        def fake_urlopen(req, timeout=None):
            requests.append(req)
            if req.full_url.endswith("/token"):
                return _FakeHTTPResponse(
                    200, '{"access_token":"tok-1","expires_in":3600}')
            if req.full_url.endswith("/transfers"):
                return _FakeHTTPResponse(201, "", {
                    "Location": "https://api-sandbox.dwolla.com/transfers/debit-1"})
            raise AssertionError(f"unexpected URL: {req.full_url}")
        c = self.client(fake_urlopen)
        with patch("urllib.request.urlopen", side_effect=fake_urlopen):
            out = c.pull(amount_cents=100, idempotency_key="wire-0001-pull")
        self.assertEqual(out["pull_transaction_id"], "debit-1")
        self.assertEqual(len(requests), 2)
        token_req, transfer_req = requests
        # -- the token request: form body, plain-JSON Accept ----------
        self.assertEqual(token_req.get_method(), "POST")
        self.assertTrue(token_req.full_url.startswith(
            "https://accounts-sandbox.dwolla.com"))
        self.assertTrue(token_req.full_url.endswith("/token"))
        self.assertEqual(token_req.get_header("Content-type"),
                         "application/x-www-form-urlencoded")
        self.assertEqual(token_req.get_header("Accept"), "application/json")
        self.assertEqual(token_req.data, b"grant_type=client_credentials")
        self.assertTrue(token_req.get_header("Authorization").startswith("Basic "))
        # -- the API resource call: HAL Accept unchanged ----------------
        self.assertEqual(transfer_req.get_header("Accept"),
                         "application/vnd.dwolla.v1.hal+json")
        self.assertEqual(transfer_req.get_header("Content-type"),
                         "application/vnd.dwolla.v1.hal+json")
        self.assertEqual(transfer_req.get_header("Authorization"), "Bearer tok-1")

    def test_token_failure_surfaces_dwolla_error_body(self):
        import io
        def fake_urlopen(req, timeout=None):
            raise urllib.error.HTTPError(
                req.full_url, 401, "Unauthorized", {},
                io.BytesIO(b'{"error":"invalid_client",'
                           b'"error_description":"Client authentication failed"}'))
        c = self.client(fake_urlopen)
        with patch("urllib.request.urlopen", side_effect=fake_urlopen):
            with self.assertRaises(Refusal) as ctx:
                c.pull(amount_cents=100, idempotency_key="wire-0002-pull")
        self.assertIn("401", ctx.exception.message)
        self.assertIn("invalid_client", ctx.exception.message)
        self.assertIn("Client authentication failed", ctx.exception.message)
        self.assertNotIn("azpz", ctx.exception.message)  # base64("k:s") never leaks


if __name__ == "__main__":
    unittest.main()
