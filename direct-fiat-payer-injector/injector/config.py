import os
from dataclasses import dataclass
def _bool(v): return str(v).strip().lower() in {"1","true","yes","on"}
@dataclass(frozen=True)
class Config:
    enabled: bool=False
    per_transfer_cap_cents: int=100
    daily_cap_cents: int=100
    mercury_api_token: str=""
    mercury_source_account_id: str=""
    mercury_own_recipient_id: str=""
    expected_destination_last4: str="9804"
    private_push_method: str="ach"
    operator_api_token: str=""
    database_url: str=""
    allow_inmemory_store: bool=False
    port: int=8080
    mercury_base_url: str="https://api.mercury.com/api/v1"
    @classmethod
    def from_env(cls):
        return cls(
            enabled=_bool(os.getenv("DIRECT_INJECTOR_ENABLED","false")),
            per_transfer_cap_cents=int(os.getenv("PER_TRANSFER_CAP_CENTS","100")),
            daily_cap_cents=int(os.getenv("DAILY_CAP_CENTS","100")),
            mercury_api_token=os.getenv("MERCURY_API_TOKEN",""),
            mercury_source_account_id=os.getenv("MERCURY_SOURCE_ACCOUNT_ID",""),
            mercury_own_recipient_id=os.getenv("MERCURY_OWN_RECIPIENT_ID",""),
            expected_destination_last4=os.getenv("EXPECTED_DESTINATION_LAST4","9804"),
            private_push_method=os.getenv("PRIVATE_PUSH_METHOD","ach").strip().lower(),
            operator_api_token=os.getenv("OPERATOR_API_TOKEN",""),
            database_url=os.getenv("DATABASE_URL",""),
            allow_inmemory_store=_bool(os.getenv("ALLOW_INMEMORY_STORE","false")),
            port=int(os.getenv("PORT","8080")),
            mercury_base_url=os.getenv("MERCURY_BASE_URL","https://api.mercury.com/api/v1").rstrip("/"),
        )
