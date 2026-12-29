"""Simulated shop database and its change feed (at-least-once, out of order, some bad messages)."""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

START = datetime(2026, 1, 1, tzinfo=UTC)
COUNTRIES = ("IT", "DE", "SE", "NL", "ES")
NEXT_STATUS = {"new": "paid", "paid": "shipped", "shipped": "refunded"}
Row = dict[str, Any]


@dataclass
class Shop:
    """State of the shop database after all changes."""

    orders: dict[int, Row] = field(default_factory=dict)
    customers: dict[int, Row] = field(default_factory=dict)

    def revenue(self) -> dict[tuple[str, str], int]:
        """Paid revenue in cents by day and country."""
        out: dict[tuple[str, str], int] = {}
        for o in self.orders.values():
            if o["status"] in ("paid", "shipped"):
                key = (o["ordered_at"][:10], self.customers[o["customer_id"]]["country"])
                out[key] = out.get(key, 0) + o["amount_cents"]
        return out


@dataclass
class Feed:
    messages: list[Row]
    shop: Shop
    malformed: int
    duplicates: int


def _message(lsn: int, table: str, op: str, key: int, row: Row | None, at: datetime) -> Row:
    return {"lsn": lsn, "table": table, "op": op, "key": key, "row": dict(row) if row else None, "at": at.isoformat()}


def generate(
    n_changes: int, seed: int = 0, *, duplicate: float = 0.08, disorder: int = 40, malformed: float = 0.01
) -> Feed:
    rng = random.Random(seed)
    shop, clean, bad = Shop(), [], []
    now, lsn = START, 0
    for cid in range(1, 41):
        lsn += 1
        shop.customers[cid] = {"id": cid, "country": rng.choice(COUNTRIES), "email": f"c{cid}@shop.example"}
        clean.append(_message(lsn, "customers", "insert", cid, shop.customers[cid], now))
    live: list[int] = []
    next_order = 1
    while len(clean) < n_changes:
        lsn += 1
        now += timedelta(seconds=rng.expovariate(1 / (14 * 86400 / n_changes)))
        roll = rng.random()
        if roll < 0.55 or len(live) < 20:
            row = {
                "id": next_order,
                "customer_id": rng.randint(1, 40),
                "amount_cents": rng.randint(500, 40_000),
                "status": "new",
                "ordered_at": now.isoformat(),
            }
            shop.orders[next_order] = row
            live.append(next_order)
            clean.append(_message(lsn, "orders", "insert", next_order, row, now))
            next_order += 1
        elif roll < 0.92:
            key = live[-rng.randint(1, min(len(live), 300))]
            row = shop.orders[key]
            cancel = row["status"] == "new" and rng.random() < 0.1
            row["status"] = "cancelled" if cancel else NEXT_STATUS.get(row["status"], row["status"])
            clean.append(_message(lsn, "orders", "update", key, row, now))
        elif roll < 0.97:
            key = live.pop(rng.randrange(len(live)))
            del shop.orders[key]
            clean.append(_message(lsn, "orders", "delete", key, None, now))
        else:  # address change, affects past days
            cid = rng.randint(1, 40)
            shop.customers[cid]["country"] = rng.choice(COUNTRIES)
            clean.append(_message(lsn, "customers", "update", cid, shop.customers[cid], now))
        if rng.random() < malformed:
            bad.append(_malform(rng, lsn, now))

    repeats = [m for m in clean if rng.random() < duplicate]
    # random delay per message, so some arrive late
    placed = [(i + rng.random() * disorder * (8 if rng.random() < 0.02 else 1), m) for i, m in enumerate(clean)]
    placed += [(m["lsn"] + rng.random() * disorder * 6, m) for m in repeats]
    placed += [(m["lsn"] + rng.random() * disorder, m) for m in bad]
    placed.sort(key=lambda p: p[0])
    return Feed([m for _, m in placed], shop, len(bad), len(repeats))


def _malform(rng: random.Random, lsn: int, now: datetime) -> Row:
    """Invalid message. Each kind breaks a different rule."""
    row: Row = {"id": 10**6 + lsn, "customer_id": 1, "amount_cents": 1000, "status": "paid"}
    row["ordered_at"] = now.isoformat()
    kind = rng.randrange(5)
    if kind == 0:
        row["amount_cents"] = -500
    elif kind == 1:
        row["status"] = "teleported"
    elif kind == 2:
        row["amount_cents"] = "12,50"
    elif kind == 3:
        del row["customer_id"]
    else:
        row["ordered_at"] = "yesterday"
    return _message(lsn * 1000 + 999_000_000, "orders", "insert", row["id"], row, now)


class Broker:
    """Append-only log read by offset."""

    def __init__(self, messages: list[Row]):
        self.messages = messages

    def poll(self, offset: int, limit: int) -> list[Row]:
        return self.messages[offset : offset + limit]

    def __len__(self) -> int:
        return len(self.messages)
