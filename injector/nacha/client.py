"""HTTP client for a self-hosted moov-io/ach server.

moov-io/ach (Apache License 2.0, https://github.com/moov-io/ach) is
Moov's open-source Nacha file library; its HTTP server (Docker image
moov/ach, API on :8080, admin on :9090) creates, validates and renders
ACH files. This client uses exactly the endpoints documented in the
project's OpenAPI spec (openapi.yaml in the moov-io/ach repo) and its
"ACH file setup" docs (moov-io.github.io/ach/create-file/):

  - POST /files/{fileID}        create a file from its JSON form; the
                                server recalculates the batch/file
                                control records. 200 -> {"id", "file"}.
                                A file that fails validation is still
                                stored and the 400 body carries
                                {"error", "id", "file"}; creating with
                                an id that already exists returns the
                                error "already exists" and keeps the
                                earlier file -- which is what makes a
                                retried create with the same
                                deterministic id safe.
  - GET  /files/{fileID}/validate
                                validation read: 200 with a body whose
                                "error" is null when the file is valid,
                                else the error text.
  - GET  /files/{fileID}/contents
                                the rendered Nacha text (94-character
                                records).

The moov-ach server is a LOCAL component of this system (self-hosted,
typically on the same host/network as the injector): it is not Moov
Financial's hosted platform, takes no Moov account or API keys, and
moves no money. It only builds and checks the file. Submitting the
file to the ACH network is the ODFI's job (see service.py).

Failure semantics: this is a pre-submission build step -- nothing
external is committed by any call here, so failures never block in
UNKNOWN the way provider money writes do. A 400 validation rejection
is ProviderDefinite (the file as composed is invalid; fix the inputs,
never blind-retry). Network / timeout / 5xx / malformed responses are
Refusal("moov_ach_unreachable" / "moov_ach_malformed", 502): no file
was produced and the caller may try the whole build again later.
The transport is injectable so tests mock the HTTP responses without
sockets.
"""
import json, socket, urllib.error, urllib.request

from ..errors import ProviderDefinite, Refusal

REJECTED_HTTP = {400}


def _default_transport(method, url, body, headers, timeout):
    req = urllib.request.Request(url, method=method, data=body,
                                 headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode(errors="replace")


def _error_text(text):
    """The server's error string from a JSON error body, else the raw
    body truncated. Never carries account data from this client: the
    server names the invalid field/rule, and the truncation bounds
    anything unexpected."""
    try:
        data = json.loads(text)
    except Exception:
        return text[:200]
    if isinstance(data, dict):
        err = data.get("error")
        if isinstance(err, str):
            return err[:200]
    return text[:200]


def _field(data, *names):
    for n in names:
        if isinstance(data, dict) and data.get(n) is not None:
            return data.get(n)
    return None


class MoovAchClient:
    def __init__(self, cfg, timeout=15, transport=None):
        self.cfg = cfg
        self.timeout = timeout
        self.base = cfg.moov_ach_base_url.rstrip("/")
        self._transport = transport or _default_transport

    def _call(self, method, path, body=None, headers=None):
        data = None
        hdrs = dict(headers or {})
        if body is not None:
            data = json.dumps(body).encode()
            hdrs.setdefault("Content-Type", "application/json")
        try:
            return self._transport(method, self.base + path, data, hdrs,
                                   self.timeout)
        except (TimeoutError, socket.timeout, urllib.error.URLError,
                OSError) as e:
            raise Refusal("moov_ach_unreachable",
                          f"moov-ach server unreachable during {method} "
                          f"{path}: {type(e).__name__}", 502)

    def create_file(self, file_id, payload):
        """Create the file under the caller's deterministic id.
        Returns {"file_id", "already_exists"}. A validation rejection
        is ProviderDefinite; "already exists" is success (the earlier
        file with this id is the one true file for the id)."""
        status, text = self._call("POST", f"/files/{file_id}", payload)
        if status == 200:
            try:
                data = json.loads(text)
            except Exception:
                raise Refusal("moov_ach_malformed",
                              "Malformed moov-ach create response", 502)
            got = _field(data, "id", "ID")
            if got != file_id:
                raise Refusal("moov_ach_malformed",
                              "moov-ach create returned a different file id",
                              502)
            return {"file_id": file_id, "already_exists": False}
        if status in REJECTED_HTTP:
            err = _error_text(text)
            if "already exists" in err.lower():
                return {"file_id": file_id, "already_exists": True}
            raise ProviderDefinite(f"moov-ach rejected the file: {err}",
                                   status)
        raise Refusal("moov_ach_unreachable",
                      f"moov-ach create returned {status}", 502)

    def validate_file(self, file_id):
        """Validation read: True when the stored file is valid, else
        ProviderDefinite carrying the server's validation error."""
        status, text = self._call("GET", f"/files/{file_id}/validate")
        if status == 404:
            raise Refusal("moov_ach_file_missing",
                          "moov-ach has no file with this id", 502)
        if status < 200 or status >= 300:
            raise Refusal("moov_ach_unreachable",
                          f"moov-ach validate returned {status}", 502)
        try:
            data = json.loads(text)
        except Exception:
            raise Refusal("moov_ach_malformed",
                          "Malformed moov-ach validate response", 502)
        err = _field(data, "error")
        if err:
            raise ProviderDefinite(f"moov-ach validation failed: "
                                   f"{str(err)[:200]}")
        return True

    def file_contents(self, file_id):
        """The rendered Nacha text. Every record must be exactly 94
        characters; anything else is malformed and refused -- a
        truncated or padded-wrong file is never staged."""
        status, text = self._call("GET", f"/files/{file_id}/contents",
                                  headers={"Accept": "text/plain"})
        if status == 404:
            raise Refusal("moov_ach_file_missing",
                          "moov-ach has no file with this id", 502)
        if status < 200 or status >= 300:
            raise Refusal("moov_ach_unreachable",
                          f"moov-ach contents returned {status}", 502)
        lines = text.splitlines()
        if not lines or any(len(line) != 94 for line in lines):
            raise Refusal("moov_ach_malformed",
                          "moov-ach contents are not 94-character records",
                          502)
        return text if text.endswith("\n") else text + "\n"
