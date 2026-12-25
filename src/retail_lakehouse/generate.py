"""Synthetic data for MercaNova, a fictional supermarket chain, with errors planted on purpose.

The generator writes the files that tills, ERP and CRM would deliver, and counts every error it
plants in ``planted_errors.json``. The tests compare that count with what the pipeline catches.
It only uses the standard library, so the source of the data does not depend on Spark.
"""
import csv
import json
import random
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
from pathlib import Path

START = date(2026, 7, 1)

STORES = [  # id, city, region, relative size
    ("S01", "Málaga", "Andalucía", 1.5), ("S02", "Sevilla", "Andalucía", 1.6),
    ("S03", "Granada", "Andalucía", 0.9), ("S04", "Madrid", "Madrid", 2.0),
    ("S05", "Getafe", "Madrid", 0.9), ("S06", "Alcalá", "Madrid", 0.8),
    ("S07", "Barcelona", "Cataluña", 1.7), ("S08", "Girona", "Cataluña", 0.6),
    ("S09", "Valencia", "Valencia", 1.3), ("S10", "Alicante", "Valencia", 0.9),
    ("S11", "Bilbao", "País Vasco", 1.0), ("S12", "Vitoria", "País Vasco", 0.6),
]
CATALOGUE = {  # category: products and their base price in euros
    "Dairy": {"Milk 1 L": 1.05, "Yogurt 4 pack": 1.60, "Cheese 250 g": 3.40, "Butter 250 g": 2.70, "Eggs 12": 2.60},
    "Bakery": {"Bread": 1.20, "Baguette": 0.75, "Croissants 4": 2.10, "Toast": 1.70, "Muffins 6": 2.40},
    "Fruit and vegetables": {"Bananas 1 kg": 1.80, "Tomatoes 1 kg": 2.30, "Potatoes 2 kg": 2.90, "Apples 1 kg": 2.20, "Salad": 1.30},
    "Meat and fish": {"Chicken 500 g": 4.20, "Beef 400 g": 6.90, "Salmon 300 g": 7.50, "Ham 150 g": 3.10, "Hake 400 g": 5.80},
    "Pantry": {"Rice 1 kg": 1.50, "Pasta 500 g": 1.10, "Olive oil 1 L": 7.20, "Lentils 1 kg": 1.90, "Tuna 3 cans": 3.30},
    "Drinks": {"Water 6 pack": 2.10, "Orange juice 1 L": 1.95, "Cola 2 L": 1.85, "Beer 6 pack": 3.90, "Coffee 250 g": 4.10},
    "Household": {"Detergent": 6.50, "Dish soap": 1.75, "Paper towels": 2.80, "Bleach 2 L": 1.60, "Bin bags": 1.95},
    "Personal care": {"Shampoo": 3.20, "Toothpaste": 2.40, "Shower gel": 2.60, "Deodorant": 2.90, "Sun cream": 8.50},
}
RANGES = {"Basic": 0.85, "Classic": 1.0, "Light": 1.08, "Organic": 1.35, "Premium": 1.6}
FIRST_NAMES = "Lucía Hugo Martina Mateo Sofía Leo Valeria Daniel Julia Pablo Carmen Álvaro Elena Adrián Noa Diego".split()
LAST_NAMES = "García López Sánchez Romero Navarro Torres Ruiz Serrano Molina Ortega Castro Vega Campos Iglesias".split()

CORRUPT, NO_TICKET, BAD_DATE, BAD_AMOUNT, UNKNOWN_PRODUCT = TICKET_ERRORS = (
    "readable_json", "ticket_id_present", "valid_date", "amount_matches_type", "known_product")


def generate(landing, days=90, tickets=20_000, customers=2_000, error_rate=0.01, seed=7):
    """Write ``days`` of deliveries under ``landing`` and return the errors planted in them."""
    rng, landing, planted = random.Random(seed), Path(landing), Counter()
    _stores(landing)
    history = _products(landing, days, rng, planted)
    _customers(landing, days, customers, rng, planted)
    _tickets(landing, days, tickets, customers, error_rate, history, rng, planted)
    (landing / "planted_errors.json").write_text(json.dumps(planted, indent=2))
    return dict(planted)


def _write_csv(path, header, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as file:
        csv.writer(file).writerows([header, *rows])


def _stores(landing):
    rows = [(store, f"MercaNova {city}", city, region) for store, city, region, _ in STORES]
    _write_csv(landing / "stores" / "stores.csv", ["store_id", "name", "city", "region"], rows)


def _products(landing, days, rng, planted):
    """ERP change log: a first snapshot, then price changes that may arrive days late."""
    header = ["product_id", "name", "category", "supplier", "list_price", "changed_at"]
    files, history = defaultdict(list), {}
    products = [(f"{kind} {name}", category, price * factor)
                for category, items in CATALOGUE.items()
                for name, price in items.items() for kind, factor in RANGES.items()]
    for number, (name, category, price) in enumerate(products, 1):
        product, supplier = f"P{number:04d}", f"Supplier {rng.randint(1, 12):02d}"
        price, since = round(price, 2), datetime(2026, 6, 1)
        history[product] = [(since, price)]
        files[START - timedelta(1)].append((product, name, category, supplier, f"{price:.2f}", since.isoformat()))
        for day in sorted(rng.sample(range(5, days), k=min(rng.choices([0, 1, 2], [30, 45, 25])[0], days - 5))):
            factor = rng.uniform(1.03, 1.12) if rng.random() < 0.85 else rng.uniform(0.92, 0.97)
            price, since = round(price * factor, 2), datetime.combine(START + timedelta(day), datetime.min.time())
            history[product].append((since, price))
            row = (product, name, category, supplier, f"{price:.2f}", since.isoformat())
            files[since.date() + timedelta(rng.choice([0, 0, 0, 1, 5, 20]))].append(row)
            if rng.random() < 0.1:      # the ERP sends the same price again: not a new version
                again = (since + timedelta(days=2)).isoformat()
                files[since.date() + timedelta(2)].append((*row[:5], again))
    for product, bad_price in zip(rng.sample(sorted(history), 3), ["-1.20", "n/a", ""]):
        day = START + timedelta(rng.randrange(days))
        files[day].append((product, "Wrong price", "Pantry", "Supplier 01", bad_price, f"{day}T00:00:00"))
        planted["products.valid_price"] += 1
    for day, rows in files.items():
        rng.shuffle(rows)
        _write_csv(landing / "products" / f"{day}.csv", header, rows)
    return history


def _customers(landing, days, count, rng, planted):
    """CRM export with invented people: reserved email domain and impossible phone numbers."""
    header = ["customer_id", "full_name", "email", "phone", "birth_date", "postal_code", "updated_at"]
    files = defaultdict(list)
    for number in range(1, count + 1):
        first, last = rng.choice(FIRST_NAMES), rng.choice(LAST_NAMES)
        row = [f"C{number:05d}", f"{first} {last}", f"{first}.{last}{number}@example.com".lower(),
               f"+34 000 {rng.randrange(1000):03d} {rng.randrange(1000):03d}",
               str(date(1940, 1, 1) + timedelta(rng.randrange(24_800))),
               rng.choice(["29", "41", "18", "28", "08", "17", "46", "03", "48", "01"]) + f"{rng.randrange(1000):03d}",
               "2026-06-01T00:00:00"]
        files[START - timedelta(1)].append(tuple(row))
        if rng.random() < 0.05:
            day = START + timedelta(rng.randrange(days))
            row[2], row[6] = f"new.{row[2]}", f"{day}T08:00:00"
            files[day].append(tuple(row))
    snapshot = files[START - timedelta(1)]
    for index in range(4):
        snapshot.append(("", *snapshot[index][1:]))
        planted["customers.customer_id_present"] += 1
    for index in range(3):
        snapshot.append((f"C9999{index}", *snapshot[index][1:4], "1985-02-30", *snapshot[index][5:]))
        planted["customers.valid_birth_date"] += 1
    for day, rows in files.items():
        _write_csv(landing / "customers" / f"{day}.csv", header, rows)


def _tickets(landing, days, count, customers, error_rate, history, rng, planted):
    products, popularity = sorted(history), {}
    for product in products:
        popularity[product] = rng.paretovariate(1.3)
    weights = [min(popularity[p], 15) for p in products]
    week = [0.85, 0.85, 0.9, 0.95, 1.2, 1.5, 0.75]
    sizes = [size for *_, size in STORES]
    per_day = count / days

    resent = []
    for offset in range(days):
        day = START + timedelta(offset)
        texts, resent = resent, []
        for number in range(round(per_day * week[day.weekday()])):
            store = rng.choices(STORES, sizes)[0][0]
            sold_at = datetime.combine(day, datetime.min.time()) + timedelta(seconds=rng.randint(9 * 3600, 21 * 3600))
            is_return = rng.random() < 0.015
            lines = []
            for line, product in enumerate(rng.choices(products, weights, k=min(1 + int(rng.expovariate(0.24)), 20)), 1):
                quantity = rng.choices([1, 2, 3, 4], [70, 20, 6, 4])[0]
                price = [value for since, value in history[product] if since <= sold_at][-1]
                discount = rng.choice([0.1, 0.2, 0.3]) if rng.random() < 0.08 else 0
                amount = round(quantity * price * (1 - discount), 2)
                lines.append({"line_id": line, "product_id": product, "quantity": quantity,
                              "amount": f"{-amount if is_return else amount:.2f}"})
            ticket = {"ticket_id": f"T{day:%Y%m%d}-{number:04d}", "store_id": store,
                      "customer_id": f"C{rng.randint(1, customers):05d}" if rng.random() < 0.55 else None,
                      "sold_at": sold_at.isoformat(), "type": "RETURN" if is_return else "SALE", "lines": lines}
            if rng.random() < error_rate:
                texts.append(_plant(ticket, rng, planted))
                continue
            text = json.dumps(ticket)
            texts.append(text)
            if rng.random() < 0.01:     # the till retries: same file or the next day
                planted["duplicated_lines"] += len(lines)
                (texts if rng.random() < 0.5 or offset == days - 1 else resent).append(text)
        path = landing / "tickets" / f"{day}.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("\n".join(texts) + "\n", encoding="utf-8")


def _plant(ticket, rng, planted):
    """Break one ticket in one way and count how many lines should be rejected."""
    error, line, rejected = rng.choice(TICKET_ERRORS), rng.choice(ticket["lines"]), 1
    if error == NO_TICKET:
        ticket["ticket_id"], rejected = None, len(ticket["lines"])
    elif error == BAD_DATE:
        ticket["sold_at"], rejected = "2026-13-41T25:00:00", len(ticket["lines"])
    elif error == BAD_AMOUNT:
        line["amount"] = f"{-float(line['amount']):.2f}"
    elif error == UNKNOWN_PRODUCT:
        line["product_id"] = "P9999"
    planted[f"tickets.{error}"] += rejected
    text = json.dumps(ticket)
    return text[: int(len(text) * 0.6)] if error == CORRUPT else text
