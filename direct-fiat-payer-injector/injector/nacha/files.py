"""Nacha file composition for the 1 Push and Go flow (pure functions).

One injection becomes ONE Nacha file with TWO batches, mirroring the
two legs the core derives from the master idempotency key:

  - batch 1 (service class 225, debits only): the PULL -- one debit
    entry against Meg's own authorized account (the account she
    recorded Nacha consent for), amount = the injection amount.
  - batch 2 (service class 220, credits only): the PUSH -- one credit
    entry to her Chase destination account, same amount.

PUSH-ONLY MODE (PUSH_ONLY_MODE): with credit_only=True the file
carries ONLY the 220 credit batch -- the injector is taga-tulak,
hindi taga-hatak, so no debit batch exists in the file at all (the
pull leg is not even validated). Composing a debit batch while
push-only is in force (push_only=True without credit_only=True) is
refused outright ("push_only_mode"). With both flags off (the
default), the composed payload is exactly the two-batch file above.

The payload is the JSON form the moov-io/ach server accepts on
POST /files/{fileID} (see client.py). The server recalculates the
batch and file control records, so this module sends the file header,
the batch headers and the entry details only -- totals are never
hand-computed here, which removes a whole class of balancing errors.

Determinism: the file id and the entry trace numbers derive from the
master idempotency key via injector.core.derive_key, so the same
master key always composes the same file id and the same entries.
Amounts are integer cents, as everywhere in this codebase. Routing
numbers must be 9 digits (the entry splits them into the 8-digit RDFI
identification + the check digit, as Nacha requires).

Account numbers enter ONLY through host-only config (see
injector/config.py) or, in tests, through the FIXTURE below. The
FIXTURE values are the standard public test values (routing
021000089, sequential fake account numbers) and are used only when
NACHA_TEST_MODE is on -- never for a live file.
"""
from ..core import derive_key
from ..errors import Refusal

SEC_CODES = {"PPD", "CCD", "WEB", "TEL", "CTX", "ARC", "BOC", "POP",
             "RCK", "CIE", "ENR", "DNE", "POS", "SHR", "MTE", "ADV"}
ACCOUNT_TYPES = {"checking", "savings"}
# Nacha transaction codes: 22/27 checking credit/debit, 32/37 savings.
TRANSACTION_CODES = {("checking", "credit"): 22, ("checking", "debit"): 27,
                     ("savings", "credit"): 32, ("savings", "debit"): 37}

FIXTURE = {
    "company_name": "TEST ORIGINATOR",
    "company_id": "0123456789",
    "odfi_routing": "021000089",
    "odfi_name": "TEST ODFI BANK",
    "origin_id": " 021000089",
    "sec_code": "PPD",
    "entry_description": "1PUSHGO",
    "pull": {"routing": "021000089", "account": "00000000000000001",
             "account_type": "checking", "name": "TEST PERSON"},
    "push": {"routing": "021000089", "account": "00000000000000002",
             "account_type": "checking", "name": "TEST PERSON"},
    "effective_entry_date": "270102",
}


def file_id_for(master_key):
    """Deterministic moov-ach file id for a master idempotency key."""
    return "nacha-" + derive_key(master_key, "nacha")[:40]


def _routing_parts(routing, field):
    if not (isinstance(routing, str) and len(routing) == 9
            and routing.isdigit()):
        raise Refusal("nacha_routing_invalid",
                      f"{field} must be a 9-digit routing number")
    return routing[:8], routing[8]


def _leg(leg, field):
    if not isinstance(leg, dict):
        raise Refusal("nacha_not_configured", f"{field} leg is not configured")
    routing = leg.get("routing", "")
    _routing_parts(routing, field)
    account = leg.get("account", "")
    if not account or not str(account).isdigit() or len(str(account)) > 17:
        raise Refusal("nacha_not_configured",
                      f"{field} account is missing or malformed")
    if leg.get("account_type") not in ACCOUNT_TYPES:
        raise Refusal("nacha_not_configured",
                      f"{field} account type must be checking or savings")
    if not leg.get("name"):
        raise Refusal("nacha_not_configured", f"{field} name is missing")
    return {"routing": routing, "account": str(account),
            "account_type": leg["account_type"], "name": leg["name"][:22]}


def _entry(leg, direction, amount_cents, leg_key, sequence, odfi_routing):
    rdfi, check_digit = _routing_parts(leg["routing"], "entry")
    # The trace number is prefixed with the ORIGINATING DFI's
    # identification (the batch's ODFI), not the receiving bank's.
    odfi8 = odfi_routing[:8]
    return {
        "transactionCode": TRANSACTION_CODES[(leg["account_type"], direction)],
        "RDFIIdentification": rdfi,
        "checkDigit": check_digit,
        "DFIAccountNumber": leg["account"],
        "amount": amount_cents,
        # Nacha identification number: the leg key, truncated to the
        # field's 15 characters -- ties the bank statement line back
        # to this operation's leg without exposing the master key.
        "identificationNumber": leg_key[:15],
        "individualName": leg["name"],
        "traceNumber": f"{odfi8}{sequence:07d}",
    }


def _batch(service_class, leg, direction, amount_cents, leg_key, sequence,
           *, company_name, company_id, sec_code, entry_description,
           effective_entry_date, odfi_routing, batch_number):
    return {
        "batchHeader": {
            "serviceClassCode": service_class,
            "companyName": company_name[:16],
            "companyIdentification": company_id,
            "standardEntryClassCode": sec_code,
            "companyEntryDescription": entry_description[:10],
            "effectiveEntryDate": effective_entry_date,
            "originatorStatusCode": "1",
            "ODFIIdentification": odfi_routing[:8],
            "batchNumber": batch_number,
        },
        "entryDetails": [_entry(leg, direction, amount_cents, leg_key,
                                sequence, odfi_routing)],
    }


def build_file_payload(*, master_key, amount_cents, company_name,
                       company_id, odfi_routing, odfi_name, origin_id,
                       sec_code, entry_description, pull, push,
                       effective_entry_date, credit_only=False,
                       push_only=False):
    """Compose the moov-io/ach CreateFile JSON for one injection.
    Raises Refusal on any malformed input -- a file is never composed
    from partial data. credit_only=True composes ONLY the 220 credit
    (push) batch; push_only=True records that PUSH_ONLY_MODE is in
    force, in which case anything but credit-only composition is
    refused -- a debit (225) batch is never composed in that mode."""
    if not isinstance(amount_cents, int) or isinstance(amount_cents, bool) \
            or amount_cents <= 0:
        raise Refusal("nacha_amount_invalid",
                      "amount_cents must be a positive integer")
    if push_only and not credit_only:
        raise Refusal("push_only_mode",
                      "Push-only mode is ON (PUSH_ONLY_MODE): a debit "
                      "(225) batch is never composed", 403)
    if not company_name or not company_id:
        raise Refusal("nacha_not_configured",
                      "originator company name/id are not configured")
    if len(str(company_id)) != 10:
        raise Refusal("nacha_not_configured",
                      "company identification must be 10 characters")
    _routing_parts(odfi_routing, "ODFI")
    if not origin_id or len(str(origin_id)) != 10:
        raise Refusal("nacha_not_configured",
                      "immediate origin must be 10 characters")
    sec = str(sec_code or "").strip().upper()
    if sec not in SEC_CODES:
        # The SEC code is a Nacha authorization fact (it records HOW
        # the debit was authorized); it is never defaulted here.
        raise Refusal("nacha_sec_invalid",
                      "a valid SEC code must be configured explicitly")
    if not (isinstance(effective_entry_date, str)
            and len(effective_entry_date) == 6
            and effective_entry_date.isdigit()):
        raise Refusal("nacha_date_invalid",
                      "effective entry date must be YYMMDD")
    # In credit-only composition the pull leg is not validated at
    # all: no debit entry exists in the file, so no pull account is
    # needed (or read) to compose it.
    pull_leg = None if credit_only else _leg(pull, "pull")
    push_leg = _leg(push, "push")
    pull_key = derive_key(master_key, "pull")
    push_key = derive_key(master_key, "push")
    common = dict(company_name=company_name, company_id=company_id,
                  sec_code=sec, entry_description=entry_description or "",
                  effective_entry_date=effective_entry_date,
                  odfi_routing=odfi_routing)
    batches = []
    if not credit_only:
        batches.append(_batch(225, pull_leg, "debit", amount_cents,
                              pull_key, 1, batch_number=1, **common))
    batches.append(_batch(220, push_leg, "credit", amount_cents,
                          push_key, 1 if credit_only else 2,
                          batch_number=1 if credit_only else 2, **common))
    return {
        "id": file_id_for(master_key),
        "fileHeader": {
            "immediateDestination": odfi_routing,
            "immediateOrigin": origin_id,
            "immediateDestinationName": (odfi_name or "")[:23],
            "immediateOriginName": company_name[:23],
        },
        "batches": batches,
    }
