import json, os, threading, unittest, urllib.request
from http.server import ThreadingHTTPServer

os.environ.update({
    "ALLOW_INMEMORY_STORE": "true",
    "DIRECT_INJECTOR_ENABLED": "true",  # test process only; provider is mocked below
    "OPERATOR_API_TOKEN": "test-operator",
    "MERCURY_API_TOKEN": "test-token",
    "MERCURY_SOURCE_ACCOUNT_ID": "private-source",
    "MERCURY_OWN_RECIPIENT_ID": "private-recipient",
    "PRIVATE_PUSH_METHOD": "ach",
})
import app

class IntegrationTests(unittest.TestCase):
    def test_1_push_and_go_http_end_to_end(self):
        calls = []
        def fake_provider(method, path, body=None):
            calls.append((method, path, body))
            if path == "/accounts":
                return 200, json.dumps({"accounts": [{"id": "private-source", "availableBalance": 500.00, "canSendRealTimePayments": True}]})
            if path == "/recipients":
                return 200, json.dumps({"recipients": [{"id": "private-recipient", "status": "active", "electronicRoutingInfo": {"accountNumberLast4": "9804"}}]})
            return 200, json.dumps({"id": "mock-txn-1", "status": "pending"})
        app.injector.mercury._request = fake_provider
        server = ThreadingHTTPServer(("127.0.0.1", 0), app.Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True); thread.start()
        base = f"http://127.0.0.1:{server.server_address[1]}"
        try:
            with urllib.request.urlopen(base + "/health") as r:
                health = json.loads(r.read())
            self.assertEqual((health["structure"], health["account"]), ("1 Push and Go", "Chase ••9804"))
            def push():
                req = urllib.request.Request(base + "/v1/1-push-and-go", method="POST",
                    data=json.dumps({"amount_cents": 100}).encode(),
                    headers={"Authorization": "Bearer test-operator", "Idempotency-Key": "integration-0001", "Content-Type": "application/json"})
                with urllib.request.urlopen(req) as r: return json.loads(r.read())
            first = push(); replay = push()
            self.assertEqual(first, replay)
            self.assertEqual((first["account"], first["state"], first["amount_cents"]), ("Chase ••9804", "SUBMITTED", 100))
            self.assertNotIn("method", first); self.assertNotIn("source", first)
            writes = [c for c in calls if c[0] == "POST"]
            self.assertEqual(len(writes), 1)
            self.assertEqual(writes[0][2]["idempotencyKey"], "integration-0001")
            self.assertEqual(writes[0][2]["amount"], 1.0)
        finally:
            server.shutdown(); server.server_close()

if __name__ == "__main__": unittest.main()
