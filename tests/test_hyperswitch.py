"""Tests for the Hyperswitch card-routing integration.

No network calls: requests.request / requests.get in hyperswitch_service are
monkeypatched. The key safety property under test is the flag: with
HYPERSWITCH_ENABLED unset/false, no payment can be created and the API
routes refuse with 503 before any network traffic happens.
"""
import pytest
from fastapi.testclient import TestClient

import hyperswitch_service
import server


class _FakeResponse:
    def __init__(self, status_code=200, body=None):
        self.status_code = status_code
        self._body = body if body is not None else {}
        self.content = b"{}" if body is not None else b""

    def json(self):
        return self._body


def _enable(monkeypatch):
    monkeypatch.setenv("HYPERSWITCH_ENABLED", "true")
    monkeypatch.setenv("HYPERSWITCH_API_KEY", "test_hs_key")
    monkeypatch.setenv("HYPERSWITCH_BASE_URL", "http://hyperswitch.test:8080")
    monkeypatch.delenv("HYPERSWITCH_PROFILE_ID", raising=False)


# --------------------------------------------------------------------- flags
def test_disabled_by_default(monkeypatch):
    monkeypatch.delenv("HYPERSWITCH_ENABLED", raising=False)
    monkeypatch.delenv("HYPERSWITCH_API_KEY", raising=False)
    assert hyperswitch_service.is_enabled() is False

    result = hyperswitch_service.healthcheck()
    assert result["ok"] is False
    assert result["code"] == "HYPERSWITCH_DISABLED"

    with pytest.raises(hyperswitch_service.HyperswitchServiceError) as exc:
        hyperswitch_service.create_payment(amount_cents=500, payment_id="pay_test_1")
    assert exc.value.code == "HYPERSWITCH_DISABLED"
    assert exc.value.status == 503


def test_enabled_but_not_configured(monkeypatch):
    monkeypatch.setenv("HYPERSWITCH_ENABLED", "true")
    monkeypatch.delenv("HYPERSWITCH_API_KEY", raising=False)
    assert hyperswitch_service.is_enabled() is True
    assert hyperswitch_service.is_configured() is False

    result = hyperswitch_service.healthcheck()
    assert result["ok"] is False
    assert result["code"] == "HYPERSWITCH_NOT_CONFIGURED"

    with pytest.raises(hyperswitch_service.HyperswitchServiceError) as exc:
        hyperswitch_service.get_payment("pay_test_1")
    assert exc.value.code == "HYPERSWITCH_NOT_CONFIGURED"


# -------------------------------------------------------------------- client
def test_create_payment_sends_expected_request(monkeypatch):
    _enable(monkeypatch)
    monkeypatch.setenv("HYPERSWITCH_PROFILE_ID", "pro_test")
    captured = {}

    def fake_request(method, url, headers=None, json=None, timeout=None):
        captured.update(method=method, url=url, headers=headers, json=json)
        return _FakeResponse(200, {"payment_id": json["payment_id"], "status": "requires_confirmation"})

    monkeypatch.setattr(hyperswitch_service.requests, "request", fake_request)

    out = hyperswitch_service.create_payment(
        amount_cents=1299, currency="USD", payment_id="pay_order_42", description="Order 42"
    )
    assert out["payment_id"] == "pay_order_42"
    assert captured["method"] == "POST"
    assert captured["url"] == "http://hyperswitch.test:8080/payments"
    assert captured["headers"]["api-key"] == "test_hs_key"
    assert captured["json"]["amount"] == 1299
    assert captured["json"]["currency"] == "USD"
    assert captured["json"]["payment_id"] == "pay_order_42"
    assert captured["json"]["profile_id"] == "pro_test"


def test_create_payment_rejects_non_positive_amount(monkeypatch):
    _enable(monkeypatch)
    with pytest.raises(hyperswitch_service.HyperswitchServiceError) as exc:
        hyperswitch_service.create_payment(amount_cents=0)
    assert exc.value.code == "HYPERSWITCH_INVALID_AMOUNT"
    assert exc.value.status == 400


def test_upstream_error_is_mapped(monkeypatch):
    _enable(monkeypatch)

    def fake_request(method, url, headers=None, json=None, timeout=None):
        return _FakeResponse(
            400, {"error": {"code": "IR_01", "message": "Missing required field: currency"}}
        )

    monkeypatch.setattr(hyperswitch_service.requests, "request", fake_request)
    with pytest.raises(hyperswitch_service.HyperswitchServiceError) as exc:
        hyperswitch_service.create_payment(amount_cents=100)
    assert exc.value.code == "IR_01"
    assert exc.value.status == 400


def test_healthcheck_ok(monkeypatch):
    _enable(monkeypatch)
    monkeypatch.setattr(
        hyperswitch_service.requests,
        "get",
        lambda url, headers=None, timeout=None: _FakeResponse(200, {}),
    )
    result = hyperswitch_service.healthcheck()
    assert result["ok"] is True
    assert result["code"] == "OK"


# -------------------------------------------------------------------- routes
def test_routes_refuse_while_flag_off(monkeypatch):
    monkeypatch.delenv("HYPERSWITCH_ENABLED", raising=False)
    monkeypatch.delenv("HYPERSWITCH_API_KEY", raising=False)
    with TestClient(server.app) as c:
        r = c.post(
            "/v1/hyperswitch/payments",
            json={"payment_id": "pay_test_1", "amount_cents": 500},
        )
        h = c.get("/v1/hyperswitch/health")
    assert r.status_code == 503
    assert r.json()["detail"]["code"] == "HYPERSWITCH_DISABLED"
    assert h.status_code == 200
    assert h.json()["code"] == "HYPERSWITCH_DISABLED"


def test_routes_create_payment_when_enabled(monkeypatch):
    _enable(monkeypatch)
    monkeypatch.setattr(
        server.hyperswitch_service,
        "create_payment",
        lambda **kwargs: {"payment_id": kwargs["payment_id"], "status": "requires_confirmation"},
    )
    with TestClient(server.app) as c:
        r = c.post(
            "/v1/hyperswitch/payments",
            json={"payment_id": "pay_route_1", "amount_cents": 2500},
        )
    assert r.status_code == 200
    assert r.json()["payment_id"] == "pay_route_1"
