"""Disabled. Stripe is out of scope (Plaid only) and this standalone
SQLite webhook could credit the ledger on replay. Kept as a stub so old
start commands fail loudly instead of running money-mutating code.
"""
raise SystemExit("webhook_receiver is disabled: Blaze is Plaid-only.")
