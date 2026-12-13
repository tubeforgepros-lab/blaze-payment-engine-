"""Rebuild hardening regressions (mock-only, no provider calls).

Non-ASCII credentials/signatures must be rejected cleanly, not crash
hmac.compare_digest (which refuses non-ASCII str) into a 500.
"""
import os
import sys
import time

import pytest
from fastapi import HTTPException

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import mercury_services
import server
import stripe_depositor
from movements import MovementError


def test_non_ascii_operator_key_is_401_not_500(monkeypatch):
    monkeypatch.setenv("BLAZE_API_KEY", "test-operator-key")
    with pytest.raises(HTTPException) as exc:
        server.require_operator(x_api_key="clé-invalide")
    assert exc.value.status_code == 401


def test_non_ascii_stripe_signature_rejected_cleanly(monkeypatch):
    monkeypatch.setenv("STRIPE_WEBHOOK_SECRET", "whsec_testonly")
    ts = int(time.time())
    with pytest.raises(stripe_depositor.StripeError):
        stripe_depositor.verify_signature(
            b"{}", f"t={ts},v1=signäture", now=ts)


def test_non_ascii_mercury_signature_rejected_cleanly(monkeypatch):
    monkeypatch.setenv("MERCURY_WEBHOOK_SECRET", "test-only-secret")
    ts = int(time.time())
    with pytest.raises(MovementError):
        mercury_services.receive_webhook(
            b"{}", f"t={ts},v1=signäture", now=ts)


def test_fake_demo_shell_is_gone():
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    assert not os.path.exists(os.path.join(root, "index.html"))


def test_money_gates_default_off(monkeypatch):
    for name in ("PAYOUTS_ENABLED", "MERCURY_TRANSFERS_ENABLED",
                 "MOVEMENTS_EXTERNAL_ENABLED", "STRIPE_DEPOSITOR_ENABLED",
                 "PLAID_READONLY_ENABLED", "INJECTOR_AUTOMATION_ENABLED"):
        monkeypatch.delenv(name, raising=False)
    assert server.payouts_enabled() is False
    assert server.mercury.transfers_enabled() is False
