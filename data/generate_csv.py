"""Generate the three bank CSV files used by the simulator.

The output is reproducible: the seed, the time window and the Faker version
(simulator/requirements.txt) are all fixed, so every run writes identical files.

    docker compose run --rm --no-deps --user "$(id -u):$(id -g)" \
        -v ./data:/out simulator python /out/generate_csv.py
"""

import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

from faker import Faker

SEED = 42
N_CUSTOMERS = 100
N_ACCOUNTS = 150
N_TRANSACTIONS = 1500

# Fixed dates instead of "now", otherwise the output would change every day.
CUSTOMERS_FROM = datetime(2022, 1, 1)
CUSTOMERS_TO = datetime(2024, 12, 31)
ACCOUNTS_TO = datetime(2025, 6, 30)
TRANSACTIONS_FROM = datetime(2025, 7, 1)
TRANSACTIONS_TO = datetime(2025, 12, 31)

SEGMENTS = {"retail": 75, "premium": 18, "business": 7}
ACCOUNT_TYPES = {"checking": 60, "savings": 25, "credit": 15}
CURRENCIES = {"PLN": 75, "EUR": 18, "USD": 7}
CHANNELS = {"card": 50, "mobile": 25, "web": 15, "atm": 7, "branch": 3}
CATEGORIES = {
    "groceries": 30, "restaurants": 17, "transport": 14, "utilities": 10,
    "entertainment": 10, "health": 7, "travel": 7, "electronics": 5,
}
STATUSES = {"pending": 40, "completed": 55, "failed": 5}

OUT_DIR = Path(__file__).resolve().parent


def pick(rng: random.Random, weighted: dict[str, int]) -> str:
    return rng.choices(list(weighted), weights=list(weighted.values()))[0]


def between(rng: random.Random, start: datetime, end: datetime) -> datetime:
    return start + timedelta(seconds=rng.randint(0, int((end - start).total_seconds())))


def write_csv(name: str, rows: list[dict]) -> None:
    path = OUT_DIR / name
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    print(f"{path}: {len(rows)} rows")


def main() -> None:
    rng = random.Random(SEED)
    fake = Faker("pl_PL")
    fake.seed_instance(SEED)

    customers = [
        {
            "customer_id": i,
            "first_name": fake.first_name(),
            "last_name": fake.last_name(),
            "city": fake.city(),
            "segment": pick(rng, SEGMENTS),
            "created_at": between(rng, CUSTOMERS_FROM, CUSTOMERS_TO),
        }
        for i in range(1, N_CUSTOMERS + 1)
    ]

    accounts = []
    for i in range(1, N_ACCOUNTS + 1):
        # The first accounts cover every customer once, the rest are second accounts.
        owner = customers[i - 1] if i <= N_CUSTOMERS else rng.choice(customers)
        accounts.append({
            "account_id": 1000 + i,
            "customer_id": owner["customer_id"],
            "account_type": pick(rng, ACCOUNT_TYPES),
            "currency": pick(rng, CURRENCIES),
            "opened_at": between(rng, owner["created_at"], ACCOUNTS_TO),
        })

    times = sorted(
        between(rng, TRANSACTIONS_FROM, TRANSACTIONS_TO) for _ in range(N_TRANSACTIONS)
    )
    transactions = []
    for i, created_at in enumerate(times, start=1):
        account = rng.choice(accounts)
        transactions.append({
            "transaction_id": 100000 + i,
            "account_id": account["account_id"],
            # Log-normal: many small payments, few large ones.
            "amount": f"{min(rng.lognormvariate(4.8, 1.4), 50000):.2f}",
            "currency": account["currency"],
            "channel": pick(rng, CHANNELS),
            "merchant_category": pick(rng, CATEGORIES),
            "status": pick(rng, STATUSES),
            "created_at": created_at,
        })

    write_csv("customers.csv", customers)
    write_csv("accounts.csv", accounts)
    write_csv("transactions.csv", transactions)


if __name__ == "__main__":
    main()
