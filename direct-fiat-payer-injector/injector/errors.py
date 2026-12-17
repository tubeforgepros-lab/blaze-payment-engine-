class Refusal(Exception):
    def __init__(self, code, message, status=400):
        super().__init__(message); self.code=code; self.message=message; self.status=status
class ProviderDefinite(Exception):
    def __init__(self, message, status=None): super().__init__(message); self.status=status
class ProviderAmbiguous(Exception): pass
