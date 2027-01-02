"""Parallel push router (PUSH_ROUTER_ENABLED, default OFF): Meg's
design instruction -- make the push design parallel so no single
blocked rail can stop the machine from running.

Covered here:
  - registry + readiness: every push-capable rail that exists in
    this codebase registers (straddle, moov, plaid, hyperswitch,
    nacha) with gate/config readiness computed without any network
    call, surfaced on /health and worker status;
  - routing: PUSH_RAIL_ORDER priority; a not-ready rail is SKIPPED
    and audited, never blocking; a definite failure falls through
    to the next ready rail exactly once; an ambiguous (UNKNOWN)
    outcome stops everything -- parallel never double-sends; zero
    ready rails refuse once ("no_ready_rail") with every rail's
    reason, before any provider call;
  - composition: the router is the ledger orchestrator's push path
    only when PUSH_ONLY_MODE and PUSH_ROUTER_ENABLED are both on
    (select_push_rail); replay returns the original record with
    zero new provider calls, and the record stores the carrying
    rail, the executed method, and the effective date;
  - transfer-capability tweaks: fastest-method selection by
    PUSH_PREFERRED_METHOD, recorded on the record and in the audit
    trail; amount-aware skips (a rail whose limits do not fit is
    skipped with the reason, falling through to a fitting rail);
    the status refresh pass (a transition applies exactly once,
    final states are never re-queried, UNKNOWN is never queried);
    cutoff honesty (a rail-reported effective date is stored on
    the record, never presented as instant).
Router gate OFF: the pre-existing suite is the regression proof;
this file adds the config defaults and the composition rule.
"""
import os, pathlib, socket, unittest
from dataclasses import replace
from unittest.mock import patch

from injector.config import Config
from injector.double_entry import LedgerOrchestrator
from injector.double_entry.orchestrator import RailExecutor
from injector.errors import ProviderAmbiguous, ProviderDefinite, Refusal
from injector.push_router import (PushRouter, RailRegistration,
                                  build_push_router, normalize_status,
                                  parse_rail_order, push_rail_readiness,
                                  select_push_rail)
from injector.push_router.adapters import (AssignedRailAdapter,
                                           HyperswitchRouterAdapter,
                                           MoovRailAdapter,
                                           NachaRailAdapter)
from injector.store import InMemoryStore
from injector.worker import SeederWorker
from tests.test_hyperswitch import (FakeHyperswitchTransport, hs_cfg,
                                    hs_service)
from tests.test_injector import make
from tests.test_push_only import mode_on_cfg, settled_ledger

KEY = "router-push-key-001"
LEG = "leg-key-router-001"


def router_cfg(**over):
    base = dict(push_router_enabled=True, per_transfer_cap_cents=100_000)
    base.update(over)
    return replace(Config(), **base)


class FakeAdapter(RailExecutor):
    """Router-level rail double: records pushes, optionally fails,
    optionally answers status reads."""

    def __init__(self, name, error=None, result=None, accepts_method=False,
                 status_result=None):
        self.name = name
        self.error = error
        self.result = result or {"provider_transaction_id": f"{name}-tx-1",
                                 "provider_status": "submitted"}
        self.accepts_method = accepts_method
        self.status_result = status_result
        self.pushes = []
        self.status_calls = []

    def pull(self, *, amount_cents, idempotency_key):
        raise Refusal("push_only_rail", "fake rail never pulls", 403)

    def push(self, *, amount_cents, idempotency_key, method=None):
        self.pushes.append({"amount_cents": amount_cents,
                            "idempotency_key": idempotency_key,
                            "method": method})
        if self.error is not None:
            raise self.error
        return dict(self.result)

    def status(self, *, idempotency_key, provider_transaction_id):
        self.status_calls.append(provider_transaction_id)
        if isinstance(self.status_result, Exception):
            raise self.status_result
        return self.status_result


def make_reg(name, adapter, *, enabled=True, configured=True,
             methods=("ach",), min_cents=1, max_cents=None,
             with_status=False):
    return RailRegistration(
        name, adapter, enabled_fn=lambda: enabled,
        configured_fn=lambda: configured, methods_fn=lambda: methods,
        min_cents=min_cents, max_cents=max_cents,
        status_fn=adapter.status if with_status else None)


def make_router(regs, store=None, **cfg_over):
    return PushRouter(router_cfg(**cfg_over), regs,
                      audit_store=store or InMemoryStore())


class SocketGuard(unittest.TestCase):
    def setUp(self):
        self.guard = patch.object(socket, "socket",
                                  side_effect=AssertionError("network escaped"))
        self.guard.start()

    def tearDown(self):
        self.guard.stop()


class PushRouterConfigTests(unittest.TestCase):
    def test_defaults(self):
        cfg = Config()
        self.assertFalse(cfg.push_router_enabled)
        self.assertEqual(cfg.push_rail_order, "")
        self.assertEqual(cfg.push_preferred_method, "fastest")

    def test_from_env(self):
        env = {"PUSH_ROUTER_ENABLED": "true",
               "PUSH_RAIL_ORDER": "moov, straddle",
               "PUSH_PREFERRED_METHOD": "RTP"}
        with patch.dict(os.environ, env, clear=False):
            cfg = Config.from_env()
        self.assertTrue(cfg.push_router_enabled)
        self.assertEqual(cfg.push_rail_order, "moov, straddle")
        self.assertEqual(cfg.push_preferred_method, "rtp")


class PushRouterRoutingTests(SocketGuard):
    def test_no_ready_rails_refuses_with_reasons_zero_calls(self):
        a = FakeAdapter("alpha")
        b = FakeAdapter("beta")
        store = InMemoryStore()
        router = make_router([make_reg("alpha", a, enabled=False),
                              make_reg("beta", b, configured=False)],
                             store=store)
        with self.assertRaises(Refusal) as c:
            router.push(amount_cents=100, idempotency_key=LEG)
        self.assertEqual(c.exception.code, "no_ready_rail")
        self.assertEqual(c.exception.status, 503)
        for fragment in ("alpha", "gate_off", "beta", "not_configured"):
            self.assertIn(fragment, c.exception.message)
        self.assertEqual((a.pushes, b.pushes), ([], []))  # zero calls
        skipped = [x for x in store.audits
                   if x["event"] == "push_rail_skipped"]
        self.assertEqual(len(skipped), 2)  # skips are in the audit trail

    def test_first_ready_rail_wins_skips_never_block(self):
        a, b = FakeAdapter("alpha"), FakeAdapter("beta")
        router = make_router([make_reg("alpha", a, enabled=False),
                              make_reg("beta", b)])
        out = router.push(amount_cents=100, idempotency_key=LEG)
        self.assertEqual(out["rail"], "beta")
        self.assertEqual(a.pushes, [])
        self.assertEqual(len(b.pushes), 1)

    def test_definite_failure_falls_through_exactly_once(self):
        a = FakeAdapter("alpha", error=ProviderDefinite("declined", 400))
        b = FakeAdapter("beta")
        out = make_router([make_reg("alpha", a), make_reg("beta", b)]) \
            .push(amount_cents=100, idempotency_key=LEG)
        self.assertEqual(out["rail"], "beta")
        self.assertEqual(len(a.pushes), 1)  # attempted exactly once
        self.assertEqual(len(b.pushes), 1)
        self.assertEqual(out["attempts"][0]["outcome"], "failed")

    def test_ambiguous_outcome_stops_no_second_rail(self):
        a = FakeAdapter("alpha", error=ProviderAmbiguous("timeout"))
        b = FakeAdapter("beta")
        router = make_router([make_reg("alpha", a), make_reg("beta", b)])
        with self.assertRaises(ProviderAmbiguous):
            router.push(amount_cents=100, idempotency_key=LEG)
        self.assertEqual(len(a.pushes), 1)
        self.assertEqual(b.pushes, [])  # never fired: no double send

    def test_all_ready_declined_is_definite(self):
        a = FakeAdapter("alpha", error=ProviderDefinite("no", 400))
        b = FakeAdapter("beta", error=ProviderDefinite("no", 422))
        router = make_router([make_reg("alpha", a), make_reg("beta", b)])
        with self.assertRaises(ProviderDefinite):
            router.push(amount_cents=100, idempotency_key=LEG)

    def test_rail_order_from_config(self):
        a, b = FakeAdapter("alpha"), FakeAdapter("beta")
        router = make_router([make_reg("alpha", a), make_reg("beta", b)],
                             push_rail_order="beta, alpha")
        out = router.push(amount_cents=100, idempotency_key=LEG)
        self.assertEqual(out["rail"], "beta")  # configured order wins
        self.assertEqual(a.pushes, [])

    def test_parse_order_appends_unlisted_rails(self):
        cfg = router_cfg(push_rail_order="nacha")
        self.assertEqual(parse_rail_order(cfg),
                         ["nacha", "straddle", "moov", "plaid",
                          "hyperswitch"])

    def test_router_pull_refused(self):
        router = make_router([make_reg("alpha", FakeAdapter("alpha"))])
        with self.assertRaises(Refusal) as c:
            router.pull(amount_cents=100, idempotency_key=LEG)
        self.assertEqual(c.exception.code, "push_only_rail")


class PushRouterAmountTests(SocketGuard):
    def test_amount_above_rail_max_skips_to_fitting_rail(self):
        a, b = FakeAdapter("alpha"), FakeAdapter("beta")
        store = InMemoryStore()
        router = make_router([make_reg("alpha", a, max_cents=500),
                              make_reg("beta", b)], store=store)
        out = router.push(amount_cents=1_000, idempotency_key=LEG)
        self.assertEqual(out["rail"], "beta")
        self.assertEqual(a.pushes, [])  # skipped, never attempted
        skipped = [x for x in store.audits
                   if x["event"] == "push_rail_skipped"]
        self.assertTrue(any("amount_out_of_range" in x["detail"]
                            for x in skipped))

    def test_amount_below_rail_min_skips(self):
        a, b = FakeAdapter("alpha"), FakeAdapter("beta")
        router = make_router([make_reg("alpha", a, min_cents=5_000),
                              make_reg("beta", b)])
        out = router.push(amount_cents=100, idempotency_key=LEG)
        self.assertEqual(out["rail"], "beta")
        self.assertEqual(a.pushes, [])

    def test_amount_unfit_everywhere_refuses(self):
        a = FakeAdapter("alpha")
        router = make_router([make_reg("alpha", a, max_cents=500)])
        with self.assertRaises(Refusal) as c:
            router.push(amount_cents=1_000, idempotency_key=LEG)
        self.assertEqual(c.exception.code, "no_ready_rail")
        self.assertIn("amount_out_of_range", c.exception.message)
        self.assertEqual(a.pushes, [])


class PushRouterMethodTests(SocketGuard):
    def test_fastest_method_chosen_recorded_and_audited(self):
        a = FakeAdapter("alpha", accepts_method=True)
        store = InMemoryStore()
        router = make_router(
            [make_reg("alpha", a, methods=("ach", "rtp"))], store=store)
        out = router.push(amount_cents=100, idempotency_key=LEG)
        self.assertEqual(out["method"], "rtp")  # fastest wins
        self.assertEqual(a.pushes[0]["method"], "rtp")
        succeeded = [x for x in store.audits
                     if x["event"] == "push_rail_succeeded"]
        self.assertIn("rtp", succeeded[0]["detail"])

    def test_pinned_method_preference(self):
        a = FakeAdapter("alpha", accepts_method=True)
        router = make_router([make_reg("alpha", a, methods=("rtp", "ach"))],
                             push_preferred_method="ach")
        out = router.push(amount_cents=100, idempotency_key=LEG)
        self.assertEqual(out["method"], "ach")
        self.assertEqual(a.pushes[0]["method"], "ach")

    def test_pinned_method_not_offered_skips_rail(self):
        a = FakeAdapter("alpha", accepts_method=True)
        b = FakeAdapter("beta", accepts_method=True)
        store = InMemoryStore()
        router = make_router(
            [make_reg("alpha", a, methods=("ach",)),
             make_reg("beta", b, methods=("rtp",))],
            store=store, push_preferred_method="rtp")
        out = router.push(amount_cents=100, idempotency_key=LEG)
        self.assertEqual(out["rail"], "beta")
        self.assertEqual(a.pushes, [])
        skipped = [x for x in store.audits
                   if x["event"] == "push_rail_skipped"]
        self.assertTrue(any("method_not_offered" in x["detail"]
                            for x in skipped))

    def test_moov_adapter_rebuilds_client_for_chosen_method(self):
        built = []

        class FakeMoovClient:
            def __init__(self, marker):
                self.marker = marker
                self.pushes = []

            def push(self, *, assigned_account, amount_cents,
                     idempotency_key):
                self.pushes.append(amount_cents)
                return {"provider_transaction_id": "moov-tx-1",
                        "provider_status": "pending"}

        base_client = FakeMoovClient("base")

        def factory(cfg):
            built.append(cfg.moov_push_method)
            return FakeMoovClient(cfg.moov_push_method)

        cfg = replace(Config(), moov_push_method="ach")
        adapter = MoovRailAdapter(
            base_client, lambda provider: {"provider_customer_id": "acct"},
            cfg=cfg, client_factory=factory)
        out = adapter.push(amount_cents=100, idempotency_key=LEG,
                           method="rtp")
        self.assertEqual(built, ["rtp"])  # client rebuilt with rtp
        self.assertEqual(out["provider_transaction_id"], "moov-tx-1")
        self.assertEqual(base_client.pushes, [])  # ach client unused


class PushRouterOrchestratorTests(SocketGuard):
    def _orchestrator(self, router, store=None):
        led = settled_ledger(100_000, push_router_enabled=True)
        return LedgerOrchestrator(led.cfg, led, rail=router,
                                  audit_store=store), led

    def test_routed_push_records_rail_method_date_and_replays(self):
        b = FakeAdapter("beta", accepts_method=True,
                        result={"provider_transaction_id": "beta-tx-9",
                                "provider_status": "pending",
                                "effective_date": "270105"})
        router = make_router(
            [make_reg("alpha", FakeAdapter("alpha"), enabled=False),
             make_reg("beta", b, methods=("rtp", "ach"))])
        orch, led = self._orchestrator(router)
        r = orch.execute_settled_push(master_key=KEY, amount_cents=40_000,
                                      rail="")
        self.assertEqual(r["state"], "PUSHED")
        self.assertEqual(r["carried_by"], "beta")
        self.assertEqual(r["method"], "rtp")
        self.assertEqual(r["effective_date"], "270105")  # rail-reported
        self.assertEqual(r["provider_transaction_id"], "beta-tx-9")
        self.assertEqual(led.balance("blaze_pool"), 60_000)
        again = orch.execute_settled_push(master_key=KEY,
                                          amount_cents=40_000, rail="")
        self.assertEqual(again["pushed_entry_id"], r["pushed_entry_id"])
        self.assertEqual(len(b.pushes), 1)  # replay: zero new calls
        self.assertEqual(orch.complete(KEY)["state"], "COMPLETED")

    def test_routed_ambiguous_lands_unknown_and_stops(self):
        a = FakeAdapter("alpha", error=ProviderAmbiguous("timeout"))
        b = FakeAdapter("beta")
        router = make_router([make_reg("alpha", a), make_reg("beta", b)])
        orch, led = self._orchestrator(router)
        r = orch.execute_settled_push(master_key=KEY, amount_cents=10_000,
                                      rail="")
        self.assertEqual((r["state"], r["unknown_stage"]),
                         ("UNKNOWN", "push"))
        self.assertEqual(b.pushes, [])
        self.assertEqual(led.entries(KEY), [])  # nothing posted

    def test_select_push_rail_composition(self):
        single, router = object(), object()
        both = replace(Config(), push_only_mode=True,
                       push_router_enabled=True)
        self.assertIs(select_push_rail(both, single, router), router)
        router_off = replace(Config(), push_only_mode=True)
        self.assertIs(select_push_rail(router_off, single, router), single)
        not_push_only = replace(Config(), push_router_enabled=True)
        self.assertIs(select_push_rail(not_push_only, single, router),
                      single)
        self.assertIs(select_push_rail(both, single, None), single)


class PushRouterRefreshTests(SocketGuard):
    def _pushed(self, adapter, *, with_status=True, status_result=None):
        if status_result is not None:
            adapter.status_result = status_result
        router = make_router(
            [make_reg("beta", adapter, with_status=with_status)])
        led = settled_ledger(100_000, push_router_enabled=True)
        orch = LedgerOrchestrator(led.cfg, led, rail=router,
                                  audit_store=InMemoryStore())
        r = orch.execute_settled_push(master_key=KEY, amount_cents=10_000,
                                      rail="")
        self.assertEqual(r["state"], "PUSHED")
        return router, orch, led

    def test_refresh_transitions_once_and_never_requeries_final(self):
        a = FakeAdapter("beta", status_result={"provider_status": "success",
                                               "effective_date": None})
        router, orch, led = self._pushed(a)
        summary = router.refresh_carried_records(orch)
        self.assertEqual(summary[0]["outcome"], "updated")
        rec = orch.records[KEY]
        self.assertEqual(rec["provider_status"], "success")
        self.assertEqual(len(a.status_calls), 1)
        # Second pass: the record is final -- never re-queried.
        summary = router.refresh_carried_records(orch)
        self.assertEqual(summary, [])
        self.assertEqual(len(a.status_calls), 1)

    def test_refresh_failure_flags_record_journal_untouched(self):
        a = FakeAdapter("beta", status_result={"provider_status": "failed",
                                               "effective_date": None})
        router, orch, led = self._pushed(a)
        entries_before = len(led.entries())
        router.refresh_carried_records(orch)
        rec = orch.records[KEY]
        self.assertEqual(rec["provider_status"], "failed")
        self.assertTrue(rec["refresh_failed"])
        self.assertEqual(rec["state"], "PUSHED")  # never rewritten here
        self.assertEqual(len(led.entries()), entries_before)
        router.refresh_carried_records(orch)
        self.assertEqual(len(a.status_calls), 1)  # final: not re-queried

    def test_refresh_stores_rail_reported_effective_date(self):
        a = FakeAdapter(
            "beta", status_result={"provider_status": "success",
                                   "effective_date": "270106"})
        router, orch, led = self._pushed(a)
        router.refresh_carried_records(orch)
        self.assertEqual(orch.records[KEY]["effective_date"], "270106")

    def test_refresh_unchanged_status_applies_nothing(self):
        a = FakeAdapter("beta", status_result={"provider_status": "pending",
                                               "effective_date": None})
        router, orch, led = self._pushed(a)
        summary = router.refresh_carried_records(orch)
        self.assertEqual(summary[0]["outcome"], "unchanged")
        refreshed = [x for x in orch.audit_store.audits
                     if x["event"] == "push_status_refreshed"]
        self.assertEqual(refreshed, [])  # no transition, no audit

    def test_refresh_skips_unknown_records(self):
        a = FakeAdapter("beta", error=ProviderAmbiguous("timeout"),
                        status_result={"provider_status": "success",
                                       "effective_date": None})
        router = make_router([make_reg("beta", a, with_status=True)])
        led = settled_ledger(100_000, push_router_enabled=True)
        orch = LedgerOrchestrator(led.cfg, led, rail=router)
        r = orch.execute_settled_push(master_key=KEY, amount_cents=10_000,
                                      rail="")
        self.assertEqual(r["state"], "UNKNOWN")
        self.assertEqual(router.refresh_carried_records(orch), [])
        self.assertEqual(a.status_calls, [])  # manual recovery only

    def test_refresh_rail_without_status_read(self):
        a = FakeAdapter("beta")
        router, orch, led = self._pushed(a, with_status=False)
        summary = router.refresh_carried_records(orch)
        self.assertEqual(summary[0]["outcome"], "no_status_read")


class AdapterTests(SocketGuard):
    def test_assigned_adapter_requires_account(self):
        calls = []

        class FakeClient:
            def push(self, *, assigned_account, amount_cents,
                     idempotency_key):
                calls.append(assigned_account)
                return {"provider_transaction_id": "tx-1",
                        "provider_status": "pending"}

        adapter = AssignedRailAdapter("straddle", FakeClient(),
                                      lambda provider: None)
        with self.assertRaises(ProviderDefinite):
            adapter.push(amount_cents=100, idempotency_key=LEG)
        self.assertEqual(calls, [])
        adapter = AssignedRailAdapter(
            "straddle", FakeClient(),
            lambda provider: {"provider_customer_id": "cust-1"})
        out = adapter.push(amount_cents=100, idempotency_key=LEG)
        self.assertEqual(out["provider_transaction_id"], "tx-1")
        self.assertEqual(calls, [{"provider_customer_id": "cust-1"}])

    def test_nacha_adapter_maps_refusals_and_reports_date(self):
        class FakeOriginator:
            def __init__(self, error=None):
                self.error = error
                self.kwargs = None

            def generate(self, record, *, effective_entry_date=None):
                self.kwargs = effective_entry_date
                if self.error is not None:
                    raise self.error
                return {"file_id": "nacha-file-1", "state": "STAGED"}

        adapter = NachaRailAdapter(FakeOriginator())
        out = adapter.push(amount_cents=100, idempotency_key=LEG)
        self.assertEqual(out["provider_transaction_id"], "nacha-file-1")
        # The reported date is the very date handed to the file.
        self.assertEqual(out["effective_date"],
                         adapter.originator.kwargs)
        self.assertEqual(len(out["effective_date"]), 6)  # YYMMDD
        adapter = NachaRailAdapter(FakeOriginator(
            error=Refusal("moov_ach_unreachable", "down", 502)))
        with self.assertRaises(ProviderAmbiguous):
            adapter.push(amount_cents=100, idempotency_key=LEG)
        adapter = NachaRailAdapter(FakeOriginator(
            error=Refusal("nacha_not_configured", "missing", 500)))
        with self.assertRaises(ProviderDefinite):
            adapter.push(amount_cents=100, idempotency_key=LEG)

    def test_hyperswitch_adapter_push_and_status(self):
        transport = FakeHyperswitchTransport(
            create_status="requires_fulfillment", get_statuses=["success"])
        adapter = HyperswitchRouterAdapter(hs_service(hs_cfg(), transport))
        out = adapter.push(amount_cents=500, idempotency_key=LEG)
        self.assertEqual(out["provider_status"], "pending")
        res = adapter.status(idempotency_key=LEG,
                             provider_transaction_id=out[
                                 "provider_transaction_id"])
        self.assertEqual(res["provider_status"], "succeeded")
        self.assertEqual(len(transport.gets()), 1)


class FakeAssigned:
    def __init__(self, configured_providers=()):
        self._configured = set(configured_providers)

    def configured(self, provider):
        return provider in self._configured

    def get_account(self, provider):
        if provider in self._configured:
            return {"provider_customer_id": f"{provider}-cust",
                    "status": "active"}
        return None


class FactoryAndReadinessTests(SocketGuard):
    def test_factory_registers_only_supplied_rails(self):
        cfg = router_cfg()
        router = build_push_router(cfg, straddle=object(), moov=None,
                                   plaid=None, assigned=FakeAssigned())
        self.assertEqual(list(router.registrations), ["straddle"])
        router = build_push_router(
            cfg, straddle=object(), moov=object(), plaid=object(),
            hyperswitch_service=object(), nacha_originator=object(),
            assigned=FakeAssigned())
        self.assertEqual(sorted(router.registrations),
                         ["hyperswitch", "moov", "nacha", "plaid",
                          "straddle"])

    def test_readiness_defaults_all_gate_off_in_order(self):
        table = push_rail_readiness(Config())
        self.assertEqual([r["rail"] for r in table],
                         ["straddle", "moov", "plaid", "hyperswitch",
                          "nacha", "sequence", "lithic"])
        self.assertTrue(all(not r["ready"] and r["reason"] == "gate_off"
                            for r in table))

    def test_readiness_reflects_gates_and_config(self):
        cfg = replace(Config(), straddle_enabled=True,
                      straddle_api_key="sk-test", straddle_paykey="pk-test",
                      hyperswitch_enabled=True,
                      hyperswitch_push_enabled=True)
        table = {r["rail"]: r for r in push_rail_readiness(cfg)}
        self.assertTrue(table["straddle"]["ready"])
        self.assertEqual(table["hyperswitch"]["reason"], "not_configured")
        self.assertEqual(table["moov"]["reason"], "gate_off")

    def test_readiness_with_assigned_accounts(self):
        cfg = replace(Config(), straddle_enabled=True, moov_enabled=True)
        table = {r["rail"]: r for r in push_rail_readiness(
            cfg, assigned=FakeAssigned({"straddle"}))}
        self.assertTrue(table["straddle"]["ready"])
        self.assertEqual(table["moov"]["reason"], "not_configured")

    def test_health_and_worker_status_surface_the_router(self):
        app = (pathlib.Path(__file__).resolve().parent.parent
               / "app.py").read_text()
        self.assertIn('"push_router_enabled"', app)
        self.assertIn('"push_rails"', app)
        i, m, p = make()
        status = SeederWorker(i).status()
        self.assertIn("push_router_enabled", status)
        self.assertEqual([r["rail"] for r in status["push_rails"]],
                         ["straddle", "moov", "plaid", "hyperswitch",
                          "nacha", "sequence", "lithic"])

    def test_normalize_status(self):
        self.assertEqual(normalize_status("processed"), "SUCCEEDED")
        self.assertEqual(normalize_status("Success"), "SUCCEEDED")
        self.assertEqual(normalize_status("reversed"), "FAILED")
        self.assertEqual(normalize_status("pending"), "PENDING")
        self.assertEqual(normalize_status(None), "PENDING")


if __name__ == "__main__":
    unittest.main()
