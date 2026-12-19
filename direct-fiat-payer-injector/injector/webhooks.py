"""Straddle webhook receiver helpers (notification only).

Verified against Straddle's official manual-verification guide
(docs.straddle.com/webhooks/security/manual, checked 2026-12-19):
each delivery carries webhook-id, webhook-timestamp and
webhook-signature headers; the signed content is
"{id}.{timestamp}.{raw_body}"; the key is the Base64-decoded portion
of the signing secret after the "whsec_" prefix; the signature is
HMAC-SHA256, Base64-encoded, sent as space-delimited "v1,<sig>"
entries. Timestamps more than five minutes from now are rejected.

A verified webhook NEVER seeds, pushes, or advances money state in
this design. It is recorded once (deduped by webhook-id) and
audit-logged; the background worker's read-only polling of Straddle
funding events remains the authoritative settlement evidence.
"""
import base64
import hashlib
import hmac
import time

TOLERANCE_SECONDS = 300

# Event types to subscribe to in the Straddle dashboard
# (docs.straddle.com/webhooks/overview/events, checked 2026-12-19).
STRADDLE_EVENT_TYPES = (
    "charge.created.v1",
    "charge.event.v1",
    "payout.created.v1",
    "payout.event.v1",
)


def verify_straddle_signature(secret, webhook_id, timestamp,
                              raw_body, signature_header, now=None):
    """True only for a fresh, correctly signed delivery.

    raw_body must be the exact request bytes; re-serializing parsed
    JSON changes the signed content and fails verification.
    """
    if not (secret and webhook_id and timestamp and signature_header):
        return False
    try:
        ts = int(timestamp)
    except (TypeError, ValueError):
        return False
    current = int(time.time()) if now is None else int(now)
    if abs(current - ts) > TOLERANCE_SECONDS:
        return False
    key_material = secret[len("whsec_"):] if secret.startswith("whsec_") else secret
    try:
        key = base64.b64decode(key_material, validate=True)
    except Exception:
        return False
    if isinstance(raw_body, str):
        raw_body = raw_body.encode()
    signed = webhook_id.encode() + b"." + str(timestamp).encode() + b"." + raw_body
    expected = base64.b64encode(
        hmac.new(key, signed, hashlib.sha256).digest()).decode()
    for entry in signature_header.split():
        version, _, candidate = entry.partition(",")
        if version == "v1" and candidate and hmac.compare_digest(candidate, expected):
            return True
    return False


def event_summary(payload):
    """Best-effort (event_type, entity_id) from a verified payload.

    Straddle payloads wrap the entity under "data" in some event
    families and at top level in others; only identifiers are read,
    never amounts or bank details, and nothing here is trusted for
    money movement.
    """
    if not isinstance(payload, dict):
        return "", ""
    event_type = str(payload.get("type") or payload.get("event_type") or "")
    data = payload.get("data") if isinstance(payload.get("data"), dict) else payload
    entity_id = str(data.get("id") or "")
    if not event_type:
        event_type = str(data.get("type") or data.get("event_type") or "")
    return event_type[:100], entity_id[:200]
