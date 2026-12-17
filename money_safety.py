"""Shared fail-closed gate for pool-reconciliation findings.

One classification, used by every money stage, so no caller can
quietly disagree about what is safe. This module imports nothing
from Blaze at module level: ``pool_reconciliation`` is imported
lazily, only when a caller asks this module to run it, so
``pool_reconciliation``, the workers and automation can all import
this module without a cycle. It reads no environment, opens no
database of its own, calls no provider, and moves, queues, credits
and enables nothing.

Exactly three things do not block, because blocking them would
deadlock the very cycle that remedies them or punish money that was
never counted:

- ``manual_seed_ignored`` -- never funding, by construction;
- ``stuck_claim`` -- automation resumes the same exactly-once claim;
- a stuck ``QUEUED`` or ``SUBMITTED`` transfer -- the worker claims
  or polls it, under every existing gate and check.

Everything else blocks: every mismatch, ``unknown_transfer``
(UNKNOWN is manual-only, never resent or worked around),
``submitting_transfer`` (a SUBMITTING job of any age is an
ambiguous in-flight write), ``reconciliation_truncated`` (an
incomplete feed proves nothing), malformed or duplicate evidence,
a stuck transfer with any other or no recognised status, a
malformed finding or report, and any finding type this module does
not recognise. A report that says ``truncated`` blocks even if its
findings list forgot to say so.
"""

from __future__ import annotations

# Finding types pool reconciliation is known to produce that stop
# the money stages. The set is documentation and a test surface,
# not the gate: is_blocking blocks unrecognised types too.
BLOCKING_FINDINGS = frozenset({
    "amount_mismatch", "account_mismatch", "direction_mismatch",
    "status_mismatch", "claim_amount_mismatch", "job_amount_mismatch",
    "unknown_transfer", "submitting_transfer",
    "reconciliation_truncated", "malformed_transaction",
    "duplicate_in_feed", "duplicate_pool_seed", "missing_at_mercury",
    "claim_missing_pool_seed", "queued_claim_missing_job",
    "malformed_finding", "malformed_reconciliation",
    "payer_submitting", "payer_unknown", "payer_returned_unacknowledged",
    "payer_hold_mismatch", "payer_missing_leg", "payer_amount_mismatch",
    "payer_unknown_rail",
})
NONBLOCKING_FINDINGS = frozenset({"manual_seed_ignored", "stuck_claim"})
# Stuck statuses the worker itself is the remedy for.
NONBLOCKING_STUCK_STATUSES = frozenset({"QUEUED", "SUBMITTED"})


class ReconciliationBlocked(RuntimeError):
    """Reconciliation did not prove a money stage safe to run.

    Carries the report and its blocking findings (``blockers`` is
    the same list); the message carries finding types only, never
    a full account, transaction, job or rule identifier.
    """

    def __init__(self, report, blockers):
        self.report = report
        self.blocking_findings = list(blockers)
        self.blockers = self.blocking_findings
        self.types = sorted({
            str(f.get("type")) if isinstance(f, dict)
            else "malformed_finding" for f in self.blocking_findings})
        super().__init__(
            "Pool reconciliation blocks this money stage: "
            + (", ".join(self.types) or "malformed_reconciliation"))


def is_blocking(finding) -> bool:
    """True unless the finding is one of the three known exceptions
    in the module docstring. Unknown and malformed block."""
    if not isinstance(finding, dict):
        return True
    kind = finding.get("type")
    if kind in NONBLOCKING_FINDINGS:
        return False
    if kind == "stuck_transfer":
        # QUEUED/SUBMITTED are what the worker is for; SUBMITTING is
        # an ambiguous in-flight write, and no status proves nothing.
        return finding.get("status") not in NONBLOCKING_STUCK_STATUSES
    return True  # BLOCKING_FINDINGS, and anything unrecognised


def _findings(report_or_findings):
    """(findings list or None, report dict or None)."""
    if isinstance(report_or_findings, dict):
        findings = report_or_findings.get("findings")
        return (findings if isinstance(findings, list) else None,
                report_or_findings)
    if isinstance(report_or_findings, (list, tuple)):
        return list(report_or_findings), None
    return None, None


def blocking_findings(report_or_findings) -> list:
    """Blocking findings of a reconciliation report or findings list.

    Fail-closed on shape as well as content: a missing/non-list
    findings list, a non-dict report, or a report that is not clean
    yet lists no finding yields a ``malformed_reconciliation``
    blocker, and a ``truncated`` report yields a
    ``reconciliation_truncated`` blocker if it does not already
    carry one. Original findings are returned unchanged.
    """
    findings, report = _findings(report_or_findings)
    if findings is None:
        return [{"type": "malformed_reconciliation"}]
    blockers = [f for f in findings if is_blocking(f)]
    if report is not None:
        if report.get("truncated") and not any(
                isinstance(f, dict)
                and f.get("type") == "reconciliation_truncated"
                for f in findings):
            blockers.append({"type": "reconciliation_truncated"})
        if not findings and report.get("clean") is False \
                and not blockers:
            blockers.append({"type": "malformed_reconciliation"})
    return blockers


def nonblocking_findings(report_or_findings) -> list:
    """The known-safe findings of a report or findings list."""
    findings, _ = _findings(report_or_findings)
    return [f for f in findings or [] if not is_blocking(f)]


def check_reconciliation(report=None, *, reconcile=None,
                         **reconcile_kwargs) -> tuple[dict, list]:
    """``(report, blocking_findings)`` for a supplied report, or for
    a fresh ``pool_reconciliation.reconcile_pool()`` run.

    With no ``report``, ``reconcile`` (default: the real
    ``reconcile_pool``, imported lazily here) is called with
    ``reconcile_kwargs`` -- e.g. ``provider=``, ``now=`` or
    ``stuck_after_seconds=``. Passing those alongside a supplied
    report is a caller bug and raises ``TypeError`` rather than
    silently checking stale evidence. A non-dict report is replaced
    by a malformed, blocking one. This never enables, queues or
    sends anything; a fresh run backfills only what
    ``reconcile_pool`` itself already backfills.
    """
    if report is None:
        if reconcile is None:
            import pool_reconciliation  # lazy: no import cycle

            reconcile = pool_reconciliation.reconcile_pool
        report = reconcile(**reconcile_kwargs)
    elif reconcile is not None or reconcile_kwargs:
        raise TypeError(
            "reconcile/reconcile_kwargs apply only when no report "
            "is supplied")
    if not isinstance(report, dict):
        report = {"clean": False, "truncated": False,
                  "findings": [{"type": "malformed_reconciliation"}]}
    return report, blocking_findings(report)


def ensure_reconciliation_clear(report=None, *, reconcile=None,
                                **reconcile_kwargs) -> dict:
    """The report, or raise :class:`ReconciliationBlocked`.

    Same arguments as :func:`check_reconciliation`. For a money
    stage that must simply not run on unproven evidence.
    """
    report, blockers = check_reconciliation(
        report, reconcile=reconcile, **reconcile_kwargs)
    if blockers:
        raise ReconciliationBlocked(report, blockers)
    return report
