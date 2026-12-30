"""Nacha origination via Moov's open-source ACH stack (default OFF).

Two Apache License 2.0 components from the moov-io project do the
file work; neither is Moov Financial's hosted platform and neither
moves money by itself:

  - moov-io/ach (https://github.com/moov-io/ach): the Nacha file
    reader/writer/validator. Run as a self-hosted HTTP service
    (Docker image moov/ach); injector/nacha/client.py talks to it,
    injector/nacha/files.py composes the 1 Push and Go file (one PPD
    debit batch for the pull, one credit batch for the push).
  - moov-io/achgateway (https://github.com/moov-io/achgateway): the
    event-driven gateway that merges staged files and uploads them
    to an ODFI over SFTP. injector/nacha/service.py implements only
    the staging side of that handoff (NACHA_OUTBOUND_DIR) and
    describes the upload plan; it uploads nothing.

Submitting a file to the ACH network still requires an ODFI -- a
bank (or bank-sponsored originator) with an ACH origination agreement
that accepts the file upload. That agreement is external to this
code and does not exist yet; until it does, NACHA_ENABLED stays off
and the module generates nothing live. See the README's Nacha
section.
"""
from .client import MoovAchClient
from .files import FIXTURE, build_file_payload, file_id_for
from .service import InMemoryNachaRecords, NachaOriginator, nacha_configured

__all__ = ["MoovAchClient", "FIXTURE", "build_file_payload",
           "file_id_for", "InMemoryNachaRecords", "NachaOriginator",
           "nacha_configured"]
