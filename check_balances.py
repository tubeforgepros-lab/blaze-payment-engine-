"""Print ledger balances using the same DB configuration as the API."""
import json

from db import balances

if __name__ == "__main__":
    print(json.dumps(balances(), indent=2, default=str))
