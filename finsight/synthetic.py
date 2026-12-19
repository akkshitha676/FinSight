"""Generate a daily INR snapshot with stable dimension keys and injected errors."""
import csv
import random
from contextlib import ExitStack
from datetime import date

FIELDS = {
    "customers": "customer_id region",
    "merchants": "merchant_id category",
    "accounts": "account_id customer_id",
    "transactions": "transaction_id business_date account_id merchant_id amount_paise status",
    "settlements": "settlement_id business_date transaction_id amount_paise",
}


def behavioral_row(index, account, merchant, rng, scenarios):
    """Inject changes only into ordinary approved rows. Settlement follows the new amount."""
    if index % 1000 == 0:
        scenarios.clear()
        for slot, (name, length) in enumerate((("amount", 2), ("velocity", 6),
                                               ("merchant", 10), ("account_pattern", 3))):
            start = index + slot * 240 + rng.randint(10, 220)
            anchor = rng.randrange(1000)
            for offset in range(length):
                scenarios[start + offset] = (name, anchor)
    label, anchor = scenarios.get(index, ("normal", 0))
    if label == "velocity":
        account = anchor
    # An account has a stable typical amount and a small set of familiar merchants.
    typical = 10000 + (account % 50) * 8000
    amount = max(1, round(rng.lognormvariate(0, 0.45) * typical))
    if rng.random() < 0.9:
        merchant = (account + rng.randrange(4)) % 100
    if label == "amount":
        amount *= rng.randint(5, 12)
    elif label == "merchant":
        merchant = anchor % 100
    elif label == "account_pattern":
        merchant = (account + 45) % 100
        amount = round(typical * rng.uniform(1.5, 3.0))
    return account, merchant, amount, label


def generate_snapshot(folder, day, count=10000, seed=42, *, behavioral=False):
    alternate = date.fromisoformat(day).strftime("%d/%m/%Y")
    if count < 10:
        raise ValueError("Need at least ten transactions")
    folder.mkdir(parents=True, exist_ok=True)
    rng = random.Random(f"behavior-v1:{seed}:{day}" if behavioral else seed)
    scenarios = {}
    with ExitStack() as stack:
        write = {}
        if behavioral:
            truth = stack.enter_context((folder / "behavior_labels.csv").open("w", newline="", encoding="utf8"))
            label_row = csv.writer(truth).writerow
            label_row(["business_date", "transaction_id", "scenario"])
        for name, fields in FIELDS.items():
            file = stack.enter_context((folder / f"{name}.csv").open("w", newline="", encoding="utf8"))
            write[name] = csv.writer(file).writerow
            write[name](fields.split())
        for i in range(1000):
            write["customers"]([f"C{i}", ("North", "South", "East", "West")[i % 4]])
            write["accounts"]([f"A{i}", f"C{i}"])
        for i in range(100):
            write["merchants"]([f"M{i}", ("Food", "Retail", "Travel")[i % 3]])
        for i in range(count):
            case = i % 1000
            amount = rng.randint(1, 5000000)
            status = "DECLINED" if case in (4, 5) else "APPROVED"
            account, merchant = rng.randrange(1000), rng.randrange(100)
            if behavioral:
                account, merchant, amount, label = behavioral_row(i, account, merchant, rng, scenarios)
                label_row([day, f"T{i}", label])
            row = [f"T{i}", day if i % 2 else alternate, f"A{account}",
                   f"M{merchant}", amount, status]
            write["transactions"](row)
            if case == 0:
                write["transactions"](row)
                write["transactions"]([f"bad{i}", day, "", "M0", amount, status])
                write["settlements"]([f"bad{i}", day, f"T{i}", "1.50"])
                write["settlements"]([f"O{i}", day, f"unknown{i}", amount])
            if case not in (1, 5):
                write["settlements"]([f"S{i}", day, f"T{i}", amount + int(case == 2)])
            if case == 3:
                write["settlements"]([f"D{i}", day, f"T{i}", amount])
