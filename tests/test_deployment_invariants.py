"""Deployment invariants: local files and mocks only, no network.

A deploy must never be the thing that turns money on, invents a secret,
or drifts from the env names the code actually reads.
"""
import os
import re
import sys
import threading

import pytest
from fastapi import HTTPException

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import db  # noqa: E402
import injector_automation  # noqa: E402
import mercury  # noqa: E402
import movements  # noqa: E402
import plaid_readonly  # noqa: E402
import server  # noqa: E402
import stripe_depositor  # noqa: E402

MONEY_GATES = (
    "PAYOUTS_ENABLED", "MERCURY_TRANSFERS_ENABLED",
    "MOVEMENTS_EXTERNAL_ENABLED", "MOVEMENT_APPROVAL_ENABLED",
    "MOVEMENT_ACH_ENABLED", "MOVEMENT_DOMESTIC_WIRE_ENABLED",
    "MOVEMENT_REAL_TIME_PAYMENT_ENABLED", "MOVEMENT_CHECK_ENABLED",
    "MOVEMENT_INTERNATIONAL_WIRE_ENABLED",
    "MOVEMENT_INTERNAL_TRANSFER_APPROVAL_ENABLED",
    "RECIPIENTS_ENABLED", "INVOICES_ENABLED", "WEBHOOKS_ENABLED",
    "STRIPE_DEPOSITOR_ENABLED", "STRIPE_MANUAL_PAYOUTS_ENABLED",
    "INJECTOR_AUTOMATION_ENABLED", "PLAID_READONLY_ENABLED",
    "WORKER_AGGREGATOR_ENABLED", "PAYER_INJECTOR_ENABLED",
    "PAYER_WISE_ENABLED", "PAYER_WISE_APPROVED", "PAYER_WISE_LIVE_ENABLED",
    "PAYER_RTP_ENABLED", "PAYER_RTP_APPROVED",
    "PLAID_AUTH_FUNDING_ENABLED", "PLAID_TRANSFER_ENABLED",
    "ACH_ORIGINATOR_APPROVED", "PLAID_TRANSFER_LIVE_ENABLED",
    "NO_FUNDING_RULE_ENABLED",
)


def _read(name):
    with open(os.path.join(ROOT, name)) as handle:
        return handle.read()


def test_every_money_gate_defaults_false(monkeypatch):
    for name in MONEY_GATES:
        monkeypatch.delenv(name, raising=False)
    assert server.payouts_enabled() is False
    assert mercury.transfers_enabled() is False
    assert not any(movements.gates().values())
    assert stripe_depositor.enabled() is False
    assert stripe_depositor.manual_payouts_enabled() is False
    assert injector_automation.automation_enabled() is False
    assert plaid_readonly.enabled() is False


def test_missing_operator_key_fails_closed(monkeypatch):
    monkeypatch.delenv("BLAZE_API_KEY", raising=False)
    with pytest.raises(HTTPException) as exc:
        server.require_operator(x_api_key="anything")
    assert exc.value.status_code == 503


def test_missing_provider_secrets_fail_closed(monkeypatch):
    monkeypatch.setenv("MERCURY_ENV", "sandbox")
    monkeypatch.delenv("MERCURY_SANDBOX_TOKEN", raising=False)
    with pytest.raises(mercury.MercuryConfigError):
        mercury._token()
    monkeypatch.delenv("STRIPE_SECRET_KEY", raising=False)
    with pytest.raises(stripe_depositor.StripeDisabled):
        stripe_depositor._api_key()


def test_production_refuses_sandbox_fake_funding(monkeypatch):
    monkeypatch.setenv("MERCURY_ENV", "production")
    monkeypatch.setenv("PLAID_ENV", "sandbox")
    with pytest.raises(db.LedgerCreditRefused):
        db.fund_pool(100, "deployment-invariant-fake-funding")


def test_env_example_covers_code_read_vars():
    prefixes = ("BLAZE_", "DATABASE_", "DOCS_", "INJECTOR_", "INVOICES_",
                "MAX_", "MERCURY_", "MOVEMENT", "PAYOUTS_", "PLAID_",
                "RECIPIENTS_", "RECONCILIATION_", "STRIPE_", "WEBHOOKS_")
    suffixes = ("_ENABLED", "_TOKEN", "_SECRET", "_CENTS", "_ENV", "_URL",
                "_PATH", "_KEY", "_ID", "_DAYS", "_SECONDS", "_ATTEMPTS",
                "_ITEMS", "_MULTIPLIER", "_JITTER", "_SIZE", "_PAGES", "_MS",
                "_NAME", "_MINUTE")
    code = set()
    for name in os.listdir(ROOT):
        if name.endswith(".py"):
            code |= {v for v in re.findall(r'"([A-Z][A-Z0-9_]+)"', _read(name))
                     if v.startswith(prefixes) and v.endswith(suffixes)}
    example = set(re.findall(r"(?m)^#?\s*([A-Z][A-Z0-9_]*)=", _read(".env.example")))
    assert code <= example, sorted(code - example)
    assert "PORT" in example


def test_render_templates_never_enable_a_money_gate():
    for name in ("render.yaml", "render.production.yaml"):
        text = _read(name)
        pairs = dict(re.findall(
            r'key:\s*([A-Z_]+)[,}\s]*(?:value:\s*)?"?(true|false)"?', text))
        pairs.update(re.findall(
            r'- key: ([A-Z_]+)\s+value: "?(true|false)"?', text))
        for gate in MONEY_GATES:
            assert pairs.get(gate) != "true", (name, gate)
        assert "healthCheckPath: /health" in text
        assert "BLAZE_RATE_LIMIT_PER_MINUTE" in text and '"60"' in text
        if name == "render.yaml":
            assert "--host 0.0.0.0 --port $PORT" in text
            assert "requirements.lock" in text
        else:  # production reuses the existing Dockerfile, no parallel build
            assert "env: docker" in text and "dockerfilePath: ./Dockerfile" in text
            for gate in ("PAYER_WISE_LIVE_ENABLED", "PAYER_WISE_ENABLED",
                         "PAYER_WISE_APPROVED", "WORKER_AGGREGATOR_ENABLED",
                         "PAYER_RTP_ENABLED", "PAYER_RTP_APPROVED",
                         "PLAID_AUTH_FUNDING_ENABLED",
                         "PLAID_TRANSFER_ENABLED", "ACH_ORIGINATOR_APPROVED",
                         "PLAID_TRANSFER_LIVE_ENABLED",
                         "NO_FUNDING_RULE_ENABLED"):
                assert pairs.get(gate) == "false", gate
            assert 'PAYER_INJECTOR_MAX_CENTS, value: "100"' in text
    # Existing middleware limits every path except /health (operator
    # and webhook receivers included; Wise itself has no HTTP route).
    server_text = _read("server.py")
    assert 'request.url.path != "/health"' in server_text
    assert "BLAZE_RATE_LIMIT_PER_MINUTE" in server_text


def test_sandbox_and_production_templates_stay_separate():
    sandbox, production = _read("render.yaml"), _read("render.production.yaml")
    assert "MERCURY_PRODUCTION_TOKEN" not in sandbox
    assert "PLAID_SECRET" not in production
    assert "MERCURY_SANDBOX_TOKEN" not in production


def test_dockerfile_and_ignores_are_secret_safe():
    dockerfile = _read("Dockerfile")
    assert "USER blaze" in dockerfile
    assert "HEALTHCHECK" in dockerfile and "/health" in dockerfile
    assert "exec uvicorn" in dockerfile  # host stop signal reaches uvicorn
    assert "--require-hashes -r requirements.lock" in dockerfile
    for name in (".dockerignore", ".gitignore"):
        lines = _read(name).splitlines()
        assert ".env" in lines and ".env.*" in lines
        assert "!.env.example" in lines
        assert "*.db" in lines and "*.pem" in lines and "*.key" in lines


def test_requirements_lock_matches_requirements():
    def pins(text):
        return {k.lower(): v for k, v in re.findall(
            r"(?m)^([A-Za-z0-9_.-]+)(?:\[[^]]+\])?==(\S+)", text)}
    required, locked = pins(_read("requirements.txt")), pins(_read("requirements.lock"))
    assert required and all(locked.get(k) == v for k, v in required.items())
    assert "--hash=sha256:" in _read("requirements.lock")


def test_concurrent_first_init_sqlite(tmp_path, monkeypatch):
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("BLAZE_DB_PATH", str(tmp_path / "init.db"))
    errors = []

    def init():
        try:
            mercury.init_mercury_db()
        except Exception as exc:  # collected and asserted below
            errors.append(exc)

    threads = [threading.Thread(target=init) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert errors == []
    assert db.balances()["accounts"]
