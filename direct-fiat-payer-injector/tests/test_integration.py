import json, os, threading, unittest, urllib.request
from http.server import ThreadingHTTPServer

os.environ.update({
    "ALLOW_INMEMORY_STORE": "true",
    "DIRECT_INJECTOR_ENABLED": "true",   # test process only; providers mocked below
    "ACH_PULL_ENABLED": "true", "PUSH_ENABLED": "true",
    "WORKER_ENABLED": "true", "SEEDER_ENABLED": "true",
    "OPERATOR_API_TOKEN": "test-operator",
    "MERCURY_API_TOKEN": "test-token",
    "MERCURY_SOURCE_ACCOUNT_ID": "private-source",
    "MERCURY_OWN_RECIPIENT_ID": "private-recipient",
    "PRIVATE_PUSH_METHOD": "ach",
    "PLAID_CLIENT_ID": "c", "PLAID_SECRET": "s", "PLAID_ACCESS_TOKEN": "a",
    "PLAID_ACCOUNT_ID": "acct", "PLAID_LEGAL_NAME": "Meg",
    "PLAID_DEBIT_ACH_CLASS": "ppd", "ACH_AUTHORIZATION_REF": "consent-1",
})
import app
from injector.core import derive_key

class IntegrationTests(unittest.TestCase):
    def test_1_push_and_go_http_end_to_end(self):
        mercury_calls, plaid_calls = [], []
        def fake_mercury(method, path, body=None):
            mercury_calls.append((method, path, body))
            if path == "/accounts":
                return 200, json.dumps({"accounts": [{"id": "private-source", "availableBalance": 500.00, "canSendRealTimePayments": True}]})
            if path == "/recipients":
                return 200, json.dumps({"recipients": [{"id": "private-recipient", "status": "active", "electronicRoutingInfo": {"accountNumberLast4": "9804"}}]})
            if method == "GET":
                return 200, json.dumps({"status": "sent"})
            return 200, json.dumps({"id": "mock-txn-1", "status": "pending"})
        def fake_plaid(path, body):
            plaid_calls.append((path, body))
            if path == "/accounts/balance/get":
                return 200, json.dumps({"accounts": [{"account_id": "acct", "balances": {"available": 500.00, "iso_currency_code": "USD"}}]})
            if path.endswith("authorization/create"):
                return 200, json.dumps({"authorization": {"id": "auth-1", "decision": "approved"}})
            status = "settled" if path == "/transfer/get" else "pending"
            return 200, json.dumps({"transfer": {"id": "pull-1", "status": status, "type": "debit", "network": "ach", "amount": "1.00"}})
        app.injector.mercury._request = fake_mercury
        app.injector.plaid._request = fake_plaid
        server = ThreadingHTTPServer(("127.0.0.1", 0), app.Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True); thread.start()
        base = f"http://127.0.0.1:{server.server_address[1]}"
        def post(path, body, key=None):
            headers = {"Authorization": "Bearer test-operator", "Content-Type": "application/json"}
            if key: headers["Idempotency-Key"] = key
            req = urllib.request.Request(base + path, method="POST",
                data=json.dumps(body).encode(), headers=headers)
            with urllib.request.urlopen(req) as r: return json.loads(r.read())
        try:
            with urllib.request.urlopen(base + "/health") as r:
                health = json.loads(r.read())
            self.assertEqual((health["structure"], health["account"]), ("1 Push and Go", "Chase ••9804"))
            first = post("/v1/1-push-and-go", {"amount_cents": 100}, "integration-0001")
            replay = post("/v1/1-push-and-go", {"amount_cents": 100}, "integration-0001")
            self.assertEqual(first, replay)
            self.assertEqual(first["state"], "PULL_PENDING")
            settled = post("/v1/injections/integration-0001/advance", {"sweep_reference": "mercury-deposit-1"})
            self.assertEqual((settled["state"], settled["seed"]), ("PULL_SETTLED", None))
            app.worker.run_cycle()  # authoritative seeder, then the one push
            done = post("/v1/injections/integration-0001/advance", {})
            self.assertEqual(done["state"], "SUBMITTED")
            self.assertEqual(done["seed"]["sweep_reference"], "mercury-deposit-1")
            self.assertTrue(done["seed"]["justification_hash"])
            again = post("/v1/1-push-and-go", {"amount_cents": 100}, "integration-0001")
            self.assertEqual(again["state"], "SUBMITTED")
            pulls = [c for c in plaid_calls if c[0] == "/transfer/create"]
            auths = [c for c in plaid_calls if c[0].endswith("authorization/create")]
            pushes = [c for c in mercury_calls if c[0] == "POST"]
            self.assertEqual((len(auths), len(pulls), len(pushes)), (1, 1, 1))
            self.assertEqual(auths[0][1]["idempotency_key"], derive_key("integration-0001", "pull"))
            self.assertEqual(pushes[0][2]["idempotencyKey"], derive_key("integration-0001", "push"))
            self.assertEqual(pushes[0][2]["amount"], 1.0)
        finally:
            server.shutdown(); server.server_close()

if __name__ == "__main__": unittest.main()
