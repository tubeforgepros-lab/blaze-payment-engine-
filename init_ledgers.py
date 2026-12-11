"""Create tables and a zero-balance pool. Seeds no money."""
from db import init_db

if __name__ == "__main__":
    init_db()
    print("Ledger tables initialized with a zero balance.")
