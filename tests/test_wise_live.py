"""Wise live client: mock transport + socket guard, zero provider calls."""
import os, sys, urllib.request
import pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import wise_payout_live as live, wise_payout_sandbox as wps
from test_wise_payout import MockWiseTransport, PROFILE, RECIPIENT, TOKEN_NAME, refs

@pytest.fixture(autouse=True)
def guard(monkeypatch):
    monkeypatch.setattr(urllib.request, "urlopen",
        lambda *a, **k: (_ for _ in ()).throw(AssertionError("network")))
    for n in list(os.environ):
        if n.startswith(("WISE_", "PAYER_")): monkeypatch.delenv(n, raising=False)

class T:
    def __init__(self, balance="5.00", country="US", kind="BUSINESS", bal_status=200):
        self.inner, self.balance, self.country = MockWiseTransport(), balance, country
        self.kind, self.bal_status, self.urls = kind, bal_status, []
    def __call__(self, method, url, headers, payload, timeout):
        assert url.startswith(live.LIVE_BASE + "/"); self.urls.append(url)
        path = url.removeprefix(live.LIVE_BASE)
        if path == "/profiles":
            return 200, [{"id": int(PROFILE), "type": self.kind,
                          "details": {"address": {"country": self.country}}}], {}
        if "/balances" in path:
            if self.bal_status != 200: return self.bal_status, {}, {}
            return 200, [{"currency": "USD", "type": "STANDARD",
                "investmentState": "NOT_INVESTED",
                "amount": {"value": self.balance, "currency": "USD"}}], {}
        return self.inner(method, wps.SANDBOX_BASE + path, headers, payload, timeout)

def client(monkeypatch, t=None):
    for n in live._GATES: monkeypatch.setenv(n, "true")
    monkeypatch.setenv("WISE_ENV", "production")
    monkeypatch.setenv("WISE_LIVE_PROFILE_ID", PROFILE)
    monkeypatch.setenv("WISE_LIVE_RECIPIENT_ID", RECIPIENT)
    monkeypatch.setenv(TOKEN_NAME, "fake-wise-token")
    return live.LiveWisePayoutClient(transport=t or T())

def test_default_off_and_factory_none(monkeypatch):
    assert live.client_if_enabled() is None and live.status()["all_gates_on"] is False
    with pytest.raises(live.WiseLiveError): live.LiveWisePayoutClient(transport=T())

def test_us_business_balance_quote_create_replay_sca(monkeypatch):
    t=T(); c=client(monkeypatch,t)
    q=c.authorize(idempotency_key="k:a", amount_cents=100, **refs())
    assert (q["total_cents"],q["fee_cents"])==(100,40)
    args=dict(idempotency_key="k:c", amount_cents=100,
        provider_authorization_ref=wps._ref("provider-authorization",q["authorization_id"]),
        fee_cents=40,target_cents=60,**refs())
    first=c.create_transfer(**args); writes=len(t.inner.writes())
    assert c.create_transfer(**args)==first and len(t.inner.writes())==writes
    assert first["status"]=="pending"
    t2=T(); t2.inner.fail["/payments"]=(403,{},{"x-2fa-approval":"x"}); c2=client(monkeypatch,t2)
    q2=c2.authorize(idempotency_key="k:a",amount_cents=100,**refs())
    with pytest.raises(live.WiseApprovalRequired):
        c2.create_transfer(**{**args,"provider_authorization_ref":wps._ref("provider-authorization",q2["authorization_id"])})

@pytest.mark.parametrize("t", [T(balance="0.99"),T(country="GB"),T(kind="PERSONAL"),T(bal_status=403),T(bal_status=404)])
def test_fail_closed(monkeypatch,t):
    c=client(monkeypatch,t)
    with pytest.raises(Exception): c.authorize(idempotency_key="k",amount_cents=100,**refs())
    assert not t.inner.calls  # no quote/write without proof

def test_topup_and_webhook_never_credit_or_settle():
    r=live.reconcile_topup_evidence(mercury_debit_ref="m1",wise_credit_ref="w1",
        amount_cents=100,mercury_status="settled",wise_status="completed")
    assert r["credits_ledger"] is False and "m1" not in str(r.values())
    with pytest.raises(live.WiseLiveError):
        live.reconcile_topup_evidence(mercury_debit_ref="m",wise_credit_ref="w",
            amount_cents=100,mercury_status="pending",wise_status="completed")
    assert live.webhook_evidence({"event_type":"transfers#refund"})["action"]=="poll_only"
