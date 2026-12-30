import base64
import hashlib
import hmac
import json
import unittest

from injector.store import InMemoryStore
from injector.webhooks import event_summary, verify_straddle_signature

SECRET = "whsec_" + base64.b64encode(b"test-signing-key-0123456789").decode()
NOW = 1797679000


def sign(webhook_id, timestamp, raw, secret=SECRET):
    key = base64.b64decode(secret[len("whsec_"):])
    signed = f"{webhook_id}.{timestamp}.".encode() + raw
    return "v1," + base64.b64encode(
        hmac.new(key, signed, hashlib.sha256).digest()).decode()


class StraddleWebhookSignatureTests(unittest.TestCase):
    def setUp(self):
        self.raw = json.dumps(
            {"type": "charge.event.v1",
             "data": {"id": "01testcharge", "status": "paid"}}).encode()

    def test_valid_signature(self):
        sig = sign("msg_1", NOW, self.raw)
        self.assertTrue(verify_straddle_signature(
            SECRET, "msg_1", str(NOW), self.raw, sig, now=NOW))

    def test_tampered_body_rejected(self):
        sig = sign("msg_1", NOW, self.raw)
        self.assertFalse(verify_straddle_signature(
            SECRET, "msg_1", str(NOW), self.raw + b" ", sig, now=NOW))

    def test_stale_timestamp_rejected(self):
        sig = sign("msg_1", NOW - 3600, self.raw)
        self.assertFalse(verify_straddle_signature(
            SECRET, "msg_1", str(NOW - 3600), self.raw, sig, now=NOW))

    def test_wrong_secret_rejected(self):
        other = "whsec_" + base64.b64encode(b"another-key-0123456789ab").decode()
        sig = sign("msg_1", NOW, self.raw, secret=other)
        self.assertFalse(verify_straddle_signature(
            SECRET, "msg_1", str(NOW), self.raw, sig, now=NOW))

    def test_missing_headers_rejected(self):
        self.assertFalse(verify_straddle_signature(
            SECRET, "", str(NOW), self.raw, "v1,x", now=NOW))
        self.assertFalse(verify_straddle_signature(
            "", "msg_1", str(NOW), self.raw, "v1,x", now=NOW))

    def test_multiple_signatures_one_valid(self):
        sig = "v1,invalid " + sign("msg_1", NOW, self.raw)
        self.assertTrue(verify_straddle_signature(
            SECRET, "msg_1", str(NOW), self.raw, sig, now=NOW))


class StraddleWebhookRecordTests(unittest.TestCase):
    def test_record_once_dedupes_redelivery(self):
        store = InMemoryStore()
        self.assertTrue(store.record_webhook(
            "straddle", "msg_1", "charge.event.v1", "01testcharge"))
        self.assertFalse(store.record_webhook(
            "straddle", "msg_1", "charge.event.v1", "01testcharge"))
        self.assertTrue(store.record_webhook(
            "straddle", "msg_2", "payout.event.v1", "01testpayout"))

    def test_event_summary_reads_identifiers_only(self):
        event_type, entity_id = event_summary(
            {"type": "payout.event.v1", "data": {"id": "01abc"}})
        self.assertEqual((event_type, entity_id), ("payout.event.v1", "01abc"))
        self.assertEqual(event_summary("nope"), ("", ""))


if __name__ == "__main__":
    unittest.main()
