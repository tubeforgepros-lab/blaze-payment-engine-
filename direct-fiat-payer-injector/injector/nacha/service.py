"""Nacha origination service: build, validate, stage -- never submit.

This is the software half of originating ACH without a money-movement
vendor: injector/nacha/files.py composes the file, a self-hosted
moov-io/ach server (injector/nacha/client.py) builds and validates
it, and this service stages the rendered Nacha file into the outbound
directory that an achgateway-style uploader watches.

moov-io/achgateway (Apache License 2.0,
https://github.com/moov-io/achgateway) is Moov's open-source,
event-driven ACH gateway: it merges staged files, uploads them to
the ODFI over SFTP on the ODFI's cutoff schedule, and downloads the
return/acknowledgement files. This service deliberately implements
only the STAGING side of that handoff -- writing the validated file
to NACHA_OUTBOUND_DIR and describing the configured SFTP destination
(gateway_upload_plan). It contains no SFTP client and uploads
nothing: running achgateway itself, pointed at the ODFI's real SFTP
endpoint, is a deployment step behind the same gate, and the ODFI
agreement behind that endpoint does not exist yet (see the README's
Nacha section). A staged file moves NO money; only an ODFI
submitting it to the ACH network does.

Gates (injector/config.py, all default OFF/false):
  - NACHA_ENABLED is the master gate. While it is false, generate()
    refuses every live file ("nacha_disabled") before any config is
    read or any HTTP call is made.
  - NACHA_TEST_MODE is the fixtures-only mode: while it is on,
    generate_fixture() may build a file from files.FIXTURE (public
    test routing/account values) so the pipeline can be proven
    locally. It can never build from live inputs.
  - PUSH_ONLY_MODE (injector-wide, default OFF): while it is on,
    every file this service composes is CREDIT-ONLY (the 220 push
    batch to Chase ••9804, no 225 debit batch), and the pull leg's
    bank details are neither required nor read.

Idempotency: generation is keyed by the master idempotency key. The
record store (in-memory here; the durable audit trail is the app
store's audit log) holds one record per master key; a repeat call
returns the stored record and makes NO new moov-ach calls and NO new
file. The moov-ach file id also derives deterministically from the
master key, so even a cold restart re-creates the same file id --
and the server's "already exists" answer makes that safe.

Audit: every generated file is recorded with store.audit() (the same
injection_audit trail the other rails use) as event
"nacha_file_staged" / "nacha_file_built" with the SHA-256 of the
exact rendered file bytes in the detail -- the hash IS the audit
anchor: any later copy of the file can be checked against it.
"""
import hashlib, os, threading
from copy import deepcopy
from datetime import datetime, timedelta, timezone

from ..errors import Refusal
from . import files as nacha_files
from .client import MoovAchClient

RECORD_FIELDS = ("master_key", "file_id", "file_name", "sha256",
                 "amount_cents", "state", "staged_path",
                 "already_existed", "created_at")


def nacha_configured(cfg):
    """Health-safe boolean: the moov-ach endpoint and the originator
    identity are present in host config. Never exposes values."""
    return bool(cfg.moov_ach_base_url and cfg.nacha_company_id
                and cfg.nacha_odfi_routing)


class InMemoryNachaRecords:
    """One generation record per master idempotency key."""

    def __init__(self):
        self.records = {}
        self.lock = threading.Lock()

    def get(self, master_key):
        r = self.records.get(master_key)
        return deepcopy(r) if r else None

    def put(self, record):
        with self.lock:
            existing = self.records.get(record["master_key"])
            if existing is not None:
                return deepcopy(existing), False
            self.records[record["master_key"]] = deepcopy(record)
            return deepcopy(record), True


def _next_business_day(now=None):
    d = (now or datetime.now(timezone.utc)).date() + timedelta(days=1)
    while d.weekday() >= 5:  # Saturday/Sunday -> Monday
        d += timedelta(days=1)
    return d.strftime("%y%m%d")


class NachaOriginator:
    def __init__(self, cfg, client=None, records=None, audit_store=None):
        self.cfg = cfg
        self.client = client or MoovAchClient(cfg)
        self.records = records or InMemoryNachaRecords()
        self.audit_store = audit_store

    # -- gate + config ------------------------------------------------
    def _require_live_ready(self):
        cfg = self.cfg
        if not cfg.nacha_enabled:
            raise Refusal("nacha_disabled",
                          "NACHA_ENABLED is off; no Nacha file is generated")
        missing = [name for name, ok in (
            ("MOOV_ACH_BASE_URL", bool(cfg.moov_ach_base_url)),
            ("NACHA_COMPANY_NAME", bool(cfg.nacha_company_name)),
            ("NACHA_COMPANY_ID", bool(cfg.nacha_company_id)),
            ("NACHA_ODFI_ROUTING", bool(cfg.nacha_odfi_routing)),
            ("NACHA_SEC_CODE", bool(cfg.nacha_sec_code)),
            ("NACHA_OUTBOUND_DIR", bool(cfg.nacha_outbound_dir)),
            # Push-only mode composes credit-only files: the pull
            # (debit) leg is never composed, so its bank details are
            # not required (and never read) in that mode.
            ("NACHA_PULL_ROUTING", bool(cfg.nacha_pull_routing)
             or cfg.push_only_mode),
            ("NACHA_PULL_ACCOUNT", bool(cfg.nacha_pull_account)
             or cfg.push_only_mode),
            ("NACHA_PUSH_ROUTING", bool(cfg.nacha_push_routing)),
            ("NACHA_PUSH_ACCOUNT", bool(cfg.nacha_push_account)),
        ) if not ok]
        if missing:
            raise Refusal("nacha_not_configured",
                          "Nacha origination is not configured: "
                          + ", ".join(missing), 500)

    def _origin_id(self):
        if self.cfg.nacha_origin_id:
            return self.cfg.nacha_origin_id
        # Nacha immediate origin is 10 characters; the common ODFI
        # assignment is a blank plus the ODFI's 9-digit routing.
        return " " + self.cfg.nacha_odfi_routing

    def _live_inputs(self):
        cfg = self.cfg
        return dict(
            company_name=cfg.nacha_company_name,
            company_id=cfg.nacha_company_id,
            odfi_routing=cfg.nacha_odfi_routing,
            odfi_name=cfg.nacha_odfi_name,
            origin_id=self._origin_id(),
            sec_code=cfg.nacha_sec_code,
            entry_description=cfg.nacha_entry_description,
            pull={"routing": cfg.nacha_pull_routing,
                  "account": cfg.nacha_pull_account,
                  "account_type": cfg.nacha_pull_account_type,
                  "name": cfg.nacha_pull_name},
            push={"routing": cfg.nacha_push_routing,
                  "account": cfg.nacha_push_account,
                  "account_type": cfg.nacha_push_account_type,
                  "name": cfg.nacha_push_name})

    # -- generation ---------------------------------------------------
    def generate(self, record, *, effective_entry_date=None):
        """Build + validate + stage the Nacha file for one injection
        record ({"idempotency_key", "amount_cents"}). Idempotent: a
        repeat call for the same master key returns the original
        generation record and builds nothing new."""
        self._require_live_ready()
        master_key = record["idempotency_key"]
        existing = self.records.get(master_key)
        if existing is not None:
            if existing["amount_cents"] != record["amount_cents"]:
                raise Refusal("idempotency_hash_mismatch",
                              "Idempotency key was used with a different "
                              "request", 409)
            return existing
        return self._build(master_key, record["amount_cents"],
                           self._live_inputs(),
                           effective_entry_date
                           or _next_business_day(),
                           stage=True)

    def generate_fixture(self, master_key="fixture-master",
                         amount_cents=100):
        """Fixtures-only build for local proofs (NACHA_TEST_MODE).
        Uses ONLY files.FIXTURE values; refuses unless test mode is
        on, whatever NACHA_ENABLED says."""
        if not self.cfg.nacha_test_mode:
            raise Refusal("nacha_test_mode_off",
                          "Fixture generation requires NACHA_TEST_MODE")
        if not self.cfg.moov_ach_base_url:
            raise Refusal("nacha_not_configured",
                          "MOOV_ACH_BASE_URL is not configured", 500)
        fx = nacha_files.FIXTURE
        inputs = dict(company_name=fx["company_name"],
                      company_id=fx["company_id"],
                      odfi_routing=fx["odfi_routing"],
                      odfi_name=fx["odfi_name"],
                      origin_id=fx["origin_id"],
                      sec_code=fx["sec_code"],
                      entry_description=fx["entry_description"],
                      pull=dict(fx["pull"]), push=dict(fx["push"]))
        existing = self.records.get(master_key)
        if existing is not None:
            return existing
        return self._build(master_key, amount_cents, inputs,
                           fx["effective_entry_date"],
                           stage=bool(self.cfg.nacha_outbound_dir))

    def _build(self, master_key, amount_cents, inputs,
               effective_entry_date, *, stage):
        payload = nacha_files.build_file_payload(
            master_key=master_key, amount_cents=amount_cents,
            effective_entry_date=effective_entry_date,
            credit_only=bool(self.cfg.push_only_mode),
            push_only=bool(self.cfg.push_only_mode), **inputs)
        file_id = payload["id"]
        created = self.client.create_file(file_id, payload)
        self.client.validate_file(file_id)
        contents = self.client.file_contents(file_id)
        digest = hashlib.sha256(contents.encode()).hexdigest()
        file_name = f"{file_id}.ach"
        staged_path = None
        if stage and self.cfg.nacha_outbound_dir:
            staged_path = self._stage(file_name, contents)
        record = {"master_key": master_key, "file_id": file_id,
                  "file_name": file_name, "sha256": digest,
                  "amount_cents": amount_cents,
                  "state": "STAGED" if staged_path else "BUILT",
                  "staged_path": staged_path,
                  "already_existed": bool(created["already_exists"]),
                  "created_at": datetime.now(timezone.utc).isoformat()}
        record, fresh = self.records.put(record)
        if fresh and self.audit_store is not None:
            self.audit_store.audit(
                "nacha_file_staged" if staged_path else "nacha_file_built",
                master_key,
                f"{file_name} sha256:{digest} "
                f"amount_cents:{amount_cents}")
        return record

    def _stage(self, file_name, contents):
        out = self.cfg.nacha_outbound_dir
        os.makedirs(out, exist_ok=True)
        path = os.path.join(out, file_name)
        tmp = path + ".tmp"
        with open(tmp, "w", newline="\n") as f:
            f.write(contents)
        os.replace(tmp, path)  # atomic: a gateway never sees a partial file
        return path

    # -- achgateway handoff (description only; no upload) -------------
    def gateway_upload_plan(self, master_key):
        """Describe the achgateway SFTP handoff for a staged file.
        This performs NO network I/O and uploads nothing: running
        moov-io/achgateway against the ODFI's SFTP endpoint is a
        separate deployment step. While no SFTP destination is
        configured the plan is refused, so a staged file can never be
        mistaken for a submitted one."""
        cfg = self.cfg
        if not cfg.nacha_gateway_sftp_host:
            raise Refusal("nacha_gateway_not_configured",
                          "No ODFI SFTP destination is configured; the "
                          "file is staged only and has not been submitted")
        record = self.records.get(master_key)
        if record is None or not record.get("staged_path"):
            raise Refusal("nacha_file_not_staged",
                          "No staged Nacha file exists for this key")
        return {"method": "achgateway-sftp",
                "host": cfg.nacha_gateway_sftp_host,
                "username": cfg.nacha_gateway_sftp_username,
                "remote_dir": cfg.nacha_gateway_sftp_remote_dir,
                "local_path": record["staged_path"],
                "file_name": record["file_name"],
                "sha256": record["sha256"]}
