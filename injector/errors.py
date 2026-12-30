class Refusal(Exception):
    def __init__(self, code, message, status=400):
        super().__init__(message); self.code=code; self.message=message; self.status=status
class ProviderDefinite(Exception):
    def __init__(self, message, status=None): super().__init__(message); self.status=status
class ProviderAmbiguous(Exception): pass
class ProviderStepError(Exception):
    """A provider call failed at a NAMED step of a multi-call sequence
    (enrollment tooling). Carries the step name plus the HTTP method
    and PATH of the failed call (path only -- never request bodies,
    credentials, tokens, or account numbers) so the caller can
    pinpoint exactly which call in the sequence was rejected."""
    def __init__(self, step, method, path, message, status=None):
        super().__init__(message)
        self.step=step; self.method=method; self.path=path; self.status=status
