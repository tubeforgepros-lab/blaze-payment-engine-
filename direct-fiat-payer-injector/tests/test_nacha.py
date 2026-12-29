import hashlib, json, os, pathlib, socket, tempfile, unittest
from unittest.mock import patch

from injector.config import Config
from injector.errors import ProviderDefinite, Refusal
from injector.nacha import (FIXTURE, MoovAchClient, NachaOriginator,
                            build_file_payload, file_id_for)
from injector.nacha.service import nacha_configured
from injector.store import InMemoryStore

ROOT = pathlib.Path(__file__).resolve().parent.parent
GOLDEN = (ROOT / "tests" / "fixtures" / "nacha"
          / "golden_ppd_debit_credit.ach").read_text()
GOLDEN_SHA256 = hashlib.sha256(GOLDEN.encode()).hexdigest()


class FakeAchTransport:
    """Mock moov-io/ach HTTP responses, in the documented API shapes
    (POST /files/{id} -> {"id", "file"}; a stored-but-invalid file
    answers 400 with {"error", "id"}; GET .../validate -> {"error"};
    GET .../contents -> the Nacha text)."""

    def __init__(self, contents=GOLDEN, create_error=None,
                 validate_error=None):
        self.calls = []
        self.contents = contents
        self.create_error = create_error
        self.validate_error = validate_error

    def __call__(self, method, url, body, headers, timeout):
        self.calls.append((method, url, body))
        if method == "POST":
            file_id = url.rsplit("/", 1)[1]
            if self.create_error:
                return 400, json.dumps({"error": self.create_error,
                                        "id": file_id})
            return 200, json.dumps({"id": file_id, "file": {}})
        if url.endswith("/validate"):
            return 200, json.dumps({"error": self.validate_error})
        if url.endswith("/contents"):
            return 200, self.contents
        raise AssertionError(f"unexpected call {method} {url}")


def fixture_inputs(**over):
    fx = FIXTURE
    inputs = dict(company_name=fx["company_name"],
                  company_id=fx["company_id"],
                  odfi_routing=fx["odfi_routing"],
                  odfi_name=fx["odfi_name"], origin_id=fx["origin_id"],
                  sec_code=fx["sec_code"],
                  entry_description=fx["entry_description"],
                  pull=dict(fx["pull"]), push=dict(fx["push"]),
                  effective_entry_date=fx["effective_entry_date"])
    inputs.update(over)
    return inputs


def live_cfg(outbound, **over):
    base = dict(nacha_enabled=True,
                moov_ach_base_url="http://localhost:8080",
                nacha_company_name="TEST ORIGINATOR",
                nacha_company_id="0123456789",
                nacha_odfi_routing="021000089",
                nacha_odfi_name="TEST ODFI BANK",
                nacha_sec_code="PPD", nacha_outbound_dir=outbound,
                nacha_pull_routing="021000089",
                nacha_pull_account="00000000000000001",
                nacha_pull_account_type="checking",
                nacha_pull_name="TEST PERSON",
                nacha_push_routing="021000089",
                nacha_push_account="00000000000000002",
                nacha_push_account_type="checking",
                nacha_push_name="TEST PERSON")
    base.update(over)
    return Config(**base)


def originator(cfg, transport, audit_store=None):
    return NachaOriginator(
        cfg, client=MoovAchClient(cfg, transport=transport),
        audit_store=audit_store)


class NachaConfigTests(unittest.TestCase):
    def test_gates_default_off_and_fields_blank(self):
        cfg = Config()
        self.assertFalse(cfg.nacha_enabled)
        self.assertFalse(cfg.nacha_test_mode)
        self.assertEqual(cfg.moov_ach_base_url, "")
        for value in (cfg.nacha_company_name, cfg.nacha_company_id,
                      cfg.nacha_odfi_routing, cfg.nacha_odfi_name,
                      cfg.nacha_origin_id, cfg.nacha_sec_code,
                      cfg.nacha_outbound_dir, cfg.nacha_pull_routing,
                      cfg.nacha_pull_account, cfg.nacha_pull_name,
                      cfg.nacha_push_routing, cfg.nacha_push_account,
                      cfg.nacha_push_name, cfg.nacha_gateway_sftp_host,
                      cfg.nacha_gateway_sftp_username,
                      cfg.nacha_gateway_sftp_remote_dir):
            self.assertEqual(value, "")
        self.assertFalse(nacha_configured(cfg))
        app = (ROOT / "app.py").read_text()
        self.assertIn('"nacha_enabled"', app)  # /health exposes the gate
        self.assertIn('"nacha_configured"', app)

    def test_from_env_parses_nacha(self):
        env = {"NACHA_ENABLED": "true", "NACHA_TEST_MODE": "true",
               "MOOV_ACH_BASE_URL": "http://localhost:8080/",
               "NACHA_COMPANY_ID": "0123456789",
               "NACHA_ODFI_ROUTING": "021000089",
               "NACHA_SEC_CODE": "ppd"}
        with patch.dict(os.environ, env, clear=False):
            cfg = Config.from_env()
        self.assertTrue(cfg.nacha_enabled and cfg.nacha_test_mode)
        self.assertEqual(cfg.moov_ach_base_url, "http://localhost:8080")
        self.assertEqual(cfg.nacha_sec_code, "PPD")
        self.assertTrue(nacha_configured(cfg))


class NachaGateTests(unittest.TestCase):
    def setUp(self):
        self.guard = patch.object(
            socket, "socket",
            side_effect=AssertionError("network escaped"))
        self.guard.start()

    def tearDown(self):
        self.guard.stop()

    def test_generate_refused_while_gate_off(self):
        transport = FakeAchTransport()
        org = originator(Config(), transport)
        with self.assertRaises(Refusal) as c:
            org.generate({"idempotency_key": "m1", "amount_cents": 100})
        self.assertEqual(c.exception.code, "nacha_disabled")
        self.assertEqual(transport.calls, [])  # refused before any call

    def test_generate_refused_when_not_configured(self):
        transport = FakeAchTransport()
        org = originator(Config(nacha_enabled=True), transport)
        with self.assertRaises(Refusal) as c:
            org.generate({"idempotency_key": "m1", "amount_cents": 100})
        self.assertEqual(c.exception.code, "nacha_not_configured")
        self.assertEqual(transport.calls, [])

    def test_fixture_refused_without_test_mode(self):
        transport = FakeAchTransport()
        org = originator(Config(moov_ach_base_url="http://x"), transport)
        with self.assertRaises(Refusal) as c:
            org.generate_fixture()
        self.assertEqual(c.exception.code, "nacha_test_mode_off")
        self.assertEqual(transport.calls, [])


class NachaCompositionTests(unittest.TestCase):
    def test_payload_structure(self):
        payload = build_file_payload(master_key="master-1",
                                     amount_cents=100,
                                     **fixture_inputs())
        self.assertEqual(payload["id"], file_id_for("master-1"))
        header = payload["fileHeader"]
        self.assertEqual(header["immediateDestination"], "021000089")
        self.assertEqual(header["immediateOrigin"], " 021000089")
        self.assertEqual(len(payload["batches"]), 2)
        debit, credit = payload["batches"]
        self.assertEqual(debit["batchHeader"]["serviceClassCode"], 225)
        self.assertEqual(credit["batchHeader"]["serviceClassCode"], 220)
        for batch in (debit, credit):
            self.assertEqual(
                batch["batchHeader"]["standardEntryClassCode"], "PPD")
            self.assertEqual(
                batch["batchHeader"]["effectiveEntryDate"], "270102")
        d = debit["entryDetails"][0]
        c = credit["entryDetails"][0]
        self.assertEqual(d["transactionCode"], 27)   # checking debit
        self.assertEqual(c["transactionCode"], 22)   # checking credit
        for entry in (d, c):
            self.assertEqual(entry["RDFIIdentification"], "02100008")
            self.assertEqual(entry["checkDigit"], "9")
            self.assertEqual(entry["amount"], 100)
        self.assertEqual(d["DFIAccountNumber"], "00000000000000001")
        self.assertEqual(c["DFIAccountNumber"], "00000000000000002")
        self.assertNotEqual(d["traceNumber"], c["traceNumber"])

    def test_payload_is_deterministic_per_master_key(self):
        a = build_file_payload(master_key="master-1", amount_cents=100,
                               **fixture_inputs())
        b = build_file_payload(master_key="master-1", amount_cents=100,
                               **fixture_inputs())
        self.assertEqual(a, b)
        other = build_file_payload(master_key="master-2",
                                   amount_cents=100, **fixture_inputs())
        self.assertNotEqual(a["id"], other["id"])

    def test_savings_transaction_codes(self):
        inputs = fixture_inputs()
        inputs["pull"] = {**inputs["pull"], "account_type": "savings"}
        inputs["push"] = {**inputs["push"], "account_type": "savings"}
        payload = build_file_payload(master_key="m", amount_cents=100,
                                     **inputs)
        self.assertEqual(
            payload["batches"][0]["entryDetails"][0]["transactionCode"],
            37)
        self.assertEqual(
            payload["batches"][1]["entryDetails"][0]["transactionCode"],
            32)

    def test_payload_rejects_bad_inputs(self):
        for over, code in [
                (dict(amount_cents=0), "nacha_amount_invalid"),
                (dict(amount_cents=-5), "nacha_amount_invalid"),
                (dict(sec_code=""), "nacha_sec_invalid"),
                (dict(sec_code="XXX"), "nacha_sec_invalid"),
                (dict(company_id="short"), "nacha_not_configured"),
                (dict(odfi_routing="12345"), "nacha_routing_invalid"),
                (dict(effective_entry_date="2027-01-02"),
                 "nacha_date_invalid")]:
            args = dict(master_key="m", amount_cents=100,
                        **fixture_inputs())
            args.update(over)
            with self.assertRaises(Refusal) as c:
                build_file_payload(**args)
            self.assertEqual(c.exception.code, code, over)


class NachaServiceTests(unittest.TestCase):
    def setUp(self):
        self.guard = patch.object(
            socket, "socket",
            side_effect=AssertionError("network escaped"))
        self.guard.start()
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def tearDown(self):
        self.guard.stop()

    def fixture_org(self, transport, audit_store=None):
        cfg = Config(nacha_test_mode=True,
                     moov_ach_base_url="http://localhost:8080",
                     nacha_outbound_dir=self.tmp.name)
        return originator(cfg, transport, audit_store)

    def test_fixture_generate_stages_golden_file_and_audits(self):
        store = InMemoryStore()
        org = self.fixture_org(FakeAchTransport(), audit_store=store)
        record = org.generate_fixture()
        self.assertEqual(record["state"], "STAGED")
        self.assertEqual(record["sha256"], GOLDEN_SHA256)
        self.assertEqual(record["file_id"], file_id_for("fixture-master"))
        staged = pathlib.Path(record["staged_path"])
        self.assertEqual(staged.read_text(), GOLDEN)
        self.assertEqual(len(store.audits), 1)
        audit = store.audits[0]
        self.assertEqual(audit["event"], "nacha_file_staged")
        self.assertEqual(audit["idempotency_key"], "fixture-master")
        self.assertIn(GOLDEN_SHA256, audit["detail"])

    def test_generate_is_idempotent_per_master_key(self):
        transport = FakeAchTransport()
        org = self.fixture_org(transport)
        first = org.generate_fixture()
        calls = len(transport.calls)
        self.assertEqual(calls, 3)  # create + validate + contents
        second = org.generate_fixture()
        self.assertEqual(second, first)
        self.assertEqual(len(transport.calls), calls)  # nothing rebuilt

    def test_create_already_exists_is_the_same_file(self):
        transport = FakeAchTransport(
            create_error="file with this id already exists")
        record = self.fixture_org(transport).generate_fixture()
        self.assertTrue(record["already_existed"])
        self.assertEqual(record["sha256"], GOLDEN_SHA256)

    def test_create_validation_error_is_definite(self):
        transport = FakeAchTransport(
            create_error="batchHeader: companyIdentification is invalid")
        with self.assertRaises(ProviderDefinite):
            self.fixture_org(transport).generate_fixture()

    def test_validate_failure_stages_nothing(self):
        transport = FakeAchTransport(
            validate_error="fileHeader immediateDestination is invalid")
        org = self.fixture_org(transport)
        with self.assertRaises(ProviderDefinite):
            org.generate_fixture()
        self.assertEqual(list(pathlib.Path(self.tmp.name).glob("*.ach")),
                         [])
        self.assertIsNone(org.records.get("fixture-master"))

    def test_contents_with_bad_record_length_are_refused(self):
        transport = FakeAchTransport(contents="101 too short\n")
        with self.assertRaises(Refusal) as c:
            self.fixture_org(transport).generate_fixture()
        self.assertEqual(c.exception.code, "moov_ach_malformed")

    def test_live_generate_uses_config_inputs(self):
        transport = FakeAchTransport()
        org = originator(live_cfg(self.tmp.name), transport)
        record = org.generate({"idempotency_key": "live-1",
                               "amount_cents": 250},
                              effective_entry_date="270105")
        self.assertEqual(record["state"], "STAGED")
        self.assertEqual(record["amount_cents"], 250)
        create_body = json.loads(transport.calls[0][2])
        self.assertEqual(create_body["id"], record["file_id"])
        self.assertEqual(
            create_body["batches"][0]["entryDetails"][0]["amount"], 250)
        # replay returns the original record; a changed amount refuses
        again = org.generate({"idempotency_key": "live-1",
                               "amount_cents": 250})
        self.assertEqual(again, record)
        with self.assertRaises(Refusal) as c:
            org.generate({"idempotency_key": "live-1",
                          "amount_cents": 300})
        self.assertEqual(c.exception.code, "idempotency_hash_mismatch")

    def test_gateway_plan_refused_without_sftp_then_described(self):
        transport = FakeAchTransport()
        org = originator(live_cfg(self.tmp.name), transport)
        org.generate({"idempotency_key": "live-1", "amount_cents": 100})
        with self.assertRaises(Refusal) as c:
            org.gateway_upload_plan("live-1")
        self.assertEqual(c.exception.code, "nacha_gateway_not_configured")
        cfg = live_cfg(self.tmp.name,
                       nacha_gateway_sftp_host="sftp.odfi.example",
                       nacha_gateway_sftp_username="originator",
                       nacha_gateway_sftp_remote_dir="/outbound")
        org2 = originator(cfg, transport)
        org2.generate({"idempotency_key": "live-1", "amount_cents": 100})
        plan = org2.gateway_upload_plan("live-1")
        self.assertEqual(plan["method"], "achgateway-sftp")
        self.assertEqual(plan["host"], "sftp.odfi.example")
        self.assertEqual(plan["remote_dir"], "/outbound")
        self.assertEqual(plan["sha256"], GOLDEN_SHA256)


class NachaGoldenFileTests(unittest.TestCase):
    def test_golden_file_structure(self):
        lines = GOLDEN.splitlines()
        self.assertEqual(len(lines), 10)  # one full Nacha block
        self.assertTrue(all(len(line) == 94 for line in lines))
        self.assertTrue(lines[0].startswith("101"))
        self.assertEqual(lines[0][3:13], " 021000089")
        debits = [l for l in lines if l.startswith("627")]
        credits = [l for l in lines if l.startswith("622")]
        self.assertEqual(len(debits), 1)
        self.assertEqual(len(credits), 1)
        self.assertEqual(debits[0][29:39], "0000000100")
        self.assertEqual(credits[0][29:39], "0000000100")
        control = [l for l in lines if l.startswith("9")
                   and not set(l) == {"9"}]
        self.assertEqual(len(control), 1)
        # file control: total debit then total credit, $1.00 each
        self.assertEqual(control[0][31:43], "000000000100")
        self.assertEqual(control[0][43:55], "000000000100")
        self.assertEqual(GOLDEN_SHA256,
                         "0488295814bed03a48c6639305de84e131b5f4a8"
                         "c8b1cfaeb7fefa3811422224")


if __name__ == "__main__":
    unittest.main()
