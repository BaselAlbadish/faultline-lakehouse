"""Bronze, silver and gold tables, updated in one commit per batch.

bronze: raw messages and quarantine. silver: current rows by LSN. gold: paid revenue by day
and country.
"""

from __future__ import annotations

import json
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa

from .contract import Contract, load
from .source import Broker
from .table import CommitConflict, Failpoint, Lake, Snapshot

ARROW = {"int": pa.int64(), "string": pa.string(), "timestamp": pa.timestamp("us")}
BRONZE = pa.schema(
    [
        ("offset", pa.int64()),
        ("lsn", pa.int64()),
        ("table", pa.string()),
        ("op", pa.string()),
        ("key", pa.int64()),
        ("payload", pa.string()),
    ]
)
QUARANTINE = pa.schema([("offset", pa.int64()), ("payload", pa.string()), ("reasons", pa.string())])
ROWS_PER_PARTITION = 20_000  # hash buckets, a batch only rewrites the ones it touches
GOLD = """
    SELECT strftime(o.ordered_at, '%Y-%m-%d') AS day, coalesce(c.country, 'unknown') AS country,
           sum(o.amount_cents)::BIGINT AS cents, count(*)::BIGINT AS orders
    FROM {orders} o LEFT JOIN {customers} c ON c.id = o.customer_id
    WHERE NOT o._deleted AND o.status IN ('paid', 'shipped') GROUP BY ALL ORDER BY ALL
"""


@dataclass(frozen=True)
class Design:
    offset: str = "with the data"  # or "before the data", "after the data"
    order_by: str = "lsn"  # or "arrival"


@dataclass(frozen=True)
class Report:
    read: int
    quarantined: int
    version: int


def silver_schema(contract: Contract) -> pa.Schema:
    return pa.schema(
        [(c.name, ARROW[c.type]) for c in contract.columns] + [("_version", pa.int64()), ("_deleted", pa.bool_())]
    )


def scan(files: list[str]) -> str:
    """DuckDB scan. Older files may miss newer columns."""
    return "read_parquet([" + ", ".join(f"'{f}'" for f in files) + "], union_by_name = true)"


class Pipeline:
    def __init__(
        self,
        root: Path,
        broker: Broker,
        *,
        batch: int = 500,
        design: Design | None = None,
        contracts: dict[str, Contract] | None = None,
        failpoint: Failpoint = lambda name: None,
    ):
        self.lake = Lake(root, failpoint)
        self.broker, self.batch, self.design = broker, batch, design or Design()
        self.contracts = contracts or load()
        self.sql = duckdb.connect(config={"threads": 1})

    def step(self) -> Report | None:
        """Process the next batch. Returns None at the end of the stream."""
        base = self.lake.snapshot()
        messages = self.broker.poll(base.offset, self.batch)
        if not messages:
            return None
        numbered = list(enumerate(messages, start=base.offset))
        good, broken = [], []
        for offset, m in numbered:
            problems = self.contracts[m["table"]].problems(m)
            if problems:
                broken.append({"offset": offset, "payload": json.dumps(m), "reasons": "; ".join(problems)})
            else:
                good.append((offset, m))

        raw = [
            {
                "offset": o,
                "lsn": m["lsn"],
                "table": m["table"],
                "op": m["op"],
                "key": m["key"],
                "payload": json.dumps(m["row"]),
            }
            for o, m in numbered
        ]
        changes = {"bronze": base.tables.get("bronze", ()) + (self._write("bronze", raw, BRONZE),)}
        if broken:
            changes["quarantine"] = base.tables.get("quarantine", ()) + (self._write("quarantine", broken, QUARANTINE),)
        changes |= self._merge(base, good)
        changes["gold"] = (self.lake.write("gold", self._gold({**base.tables, **changes})),)
        done = self._publish(base, changes, base.offset + len(messages))
        return Report(len(messages), len(broken), done.version)

    def run(self) -> Snapshot:
        while True:
            try:
                if self.step() is None:
                    return self.lake.snapshot()
            except CommitConflict:  # lost the race for this batch, reload and continue
                continue

    def _write(self, table: str, rows: list[dict[str, Any]], schema: pa.Schema) -> str:
        return self.lake.write(table, pa.Table.from_pylist(rows, schema=schema))

    def _merge(self, base: Snapshot, messages: list[tuple[int, dict[str, Any]]]) -> dict[str, tuple[str, ...]]:
        """Keep the highest LSN per row. Deletes are kept as tombstones."""
        touched: dict[str, dict[str, list[dict[str, Any]]]] = defaultdict(lambda: defaultdict(list))
        for offset, m in messages:
            version = m["lsn"] if self.design.order_by == "lsn" else offset
            row = dict(m["row"] or {}, id=m["key"], _version=version, _deleted=m["op"] == "delete")
            for c in self.contracts[m["table"]].columns:
                if c.type == "timestamp" and row.get(c.name):
                    row[c.name] = datetime.fromisoformat(row[c.name]).astimezone(UTC).replace(tzinfo=None)
            touched[m["table"]][f"{m['table']}#{m['key'] // ROWS_PER_PARTITION}"].append(row)
        out: dict[str, tuple[str, ...]] = {}
        for table, partitions in touched.items():
            schema = silver_schema(self.contracts[table])
            for partition, rows in partitions.items():
                incoming = pa.Table.from_pylist(rows, schema=schema)
                old = [str(self.lake.root / f) for f in base.tables.get(partition, ())]
                rows_so_far = f"SELECT * FROM {scan(old)} UNION ALL BY NAME" if old else ""
                self.sql.register("incoming", incoming)
                merged = self.sql.sql(f"""
                    SELECT * FROM ({rows_so_far} SELECT * FROM incoming)
                    QUALIFY row_number() OVER (PARTITION BY id ORDER BY _version DESC) = 1""").to_arrow_table()
                out[partition] = (self.lake.write(table, merged),)
        return out

    def _gold(self, tables: dict[str, tuple[str, ...]]) -> pa.Table:
        view = Snapshot(tables=tables)
        parts = {}
        for name in ("orders", "customers"):
            files = self.lake.files(view, name)
            if not files:
                self.sql.register(f"no_{name}", silver_schema(self.contracts[name]).empty_table())
            parts[name] = scan(files) if files else f"no_{name}"
        return self.sql.sql(GOLD.format(**parts)).to_arrow_table()

    def _publish(self, base: Snapshot, changes: dict[str, tuple[str, ...]], offset: int) -> Snapshot:
        if self.design.offset == "with the data":
            return self.lake.commit(base, changes, offset, f"messages {base.offset} to {offset - 1}")
        # Alternatives for the benchmark: tables and offset are saved separately.
        steps = [({k: v}, base.offset, k) for k, v in changes.items()]
        if self.design.offset == "before the data":
            steps = [({}, offset, "offset"), *((c, offset, n) for c, _, n in steps)]
        else:
            steps.append(({}, offset, "offset"))
        for change, at, note in steps:
            base = self.lake.commit(base, change, at, note)
        return base

    def compact(self) -> Snapshot:
        """Compact the raw files."""
        base, changes = self.lake.snapshot(), {}
        for table in ("bronze", "quarantine"):
            files = self.lake.files(base, table)
            if len(files) > 1:
                data = self.sql.sql(f'SELECT * FROM {scan(files)} ORDER BY "offset"').to_arrow_table()
                changes[table] = (self.lake.write(table, data),)
        return self.lake.commit(base, changes, base.offset, "compaction") if changes else base

    def replay_quarantine(self) -> int:
        """Re-validate quarantined messages and merge the ones that pass, with their original LSN."""
        base = self.lake.snapshot()
        files = self.lake.files(base, "quarantine")
        if not files:
            return 0
        held = self.sql.sql(f"SELECT * FROM {scan(files)}").to_arrow_table().to_pylist()
        messages = [(r["offset"], json.loads(r["payload"])) for r in held]
        fixed = [(o, m) for o, m in messages if not self.contracts[m["table"]].problems(m)]
        if not fixed:
            return 0
        left = [r for r in held if r["offset"] not in {o for o, _ in fixed}]
        changes = self._merge(base, fixed)
        changes["quarantine"] = (self._write("quarantine", left, QUARANTINE),) if left else ()
        changes["gold"] = (self.lake.write("gold", self._gold({**base.tables, **changes})),)
        self.lake.commit(base, changes, base.offset, f"replayed {len(fixed)} quarantined messages")
        return len(fixed)

    def revenue(self, version: int | None = None) -> dict[tuple[str, str], int]:
        files = self.lake.files(self.lake.snapshot(version), "gold")
        if not files:
            return {}
        return {(d, c): v for d, c, v in self.sql.sql(f"SELECT day, country, cents FROM {scan(files)}").fetchall()}

    def checks(self) -> dict[str, bool]:
        """Consistency checks a reader could run."""
        snap = self.lake.snapshot()
        gold = self.revenue()
        rebuilt = {(r["day"], r["country"]): r["cents"] for r in self._gold(snap.tables).to_pylist()}
        lost, doubled = self.raw_log_errors()
        return {"report_matches_tables": gold == rebuilt, "raw_log_exact": lost == doubled == 0}

    def raw_log_errors(self) -> tuple[int, int]:
        """Lost and duplicated messages."""
        snap = self.lake.snapshot()
        files = self.lake.files(snap, "bronze")
        if not files:
            return snap.offset, 0
        query = f'SELECT count(*), count(DISTINCT "offset") FROM {scan(files)}'
        rows, unique = self.sql.sql(query).fetchall()[0]
        return snap.offset - unique, rows - unique
