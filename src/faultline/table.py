"""Small table format: immutable Parquet files and a commit log.

A commit is a JSON file created with a hard link, which is atomic. Files that no commit refers
to are ignored.
"""

from __future__ import annotations

import json
import os
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

Failpoint = Callable[[str], None]


class CommitConflict(RuntimeError):
    """Another writer committed this version first."""


@dataclass(frozen=True)
class Snapshot:
    version: int = 0
    tables: dict[str, tuple[str, ...]] = field(default_factory=dict)
    offset: int = 0
    note: str = "empty"


class Lake:
    def __init__(self, root: Path, failpoint: Failpoint = lambda name: None):
        self.root = root
        self.commits = root / "_commits"
        self.commits.mkdir(parents=True, exist_ok=True)
        self.hit = failpoint

    def versions(self) -> list[int]:
        return sorted(int(p.stem) for p in self.commits.glob("[0-9]*.json"))

    def snapshot(self, version: int | None = None) -> Snapshot:
        known = self.versions()
        if not known:
            return Snapshot()
        raw = json.loads((self.commits / f"{version or known[-1]:08d}.json").read_text())
        return Snapshot(raw["version"], {k: tuple(v) for k, v in raw["tables"].items()}, raw["offset"], raw["note"])

    def files(self, snap: Snapshot, table: str) -> list[str]:
        """Files of a table. Partitions are named ``table#number``."""
        return [str(self.root / f) for key, names in snap.tables.items() if key.split("#")[0] == table for f in names]

    def write(self, table: str, data: pa.Table) -> str:
        """Write a data file and return its name. Not visible until committed."""
        name = f"{table}/{uuid.uuid4().hex}.parquet"
        path = self.root / name
        path.parent.mkdir(exist_ok=True)
        self.hit(f"before writing {table}")
        with open(path, "wb") as f:
            pq.write_table(data, f, compression="zstd")
            f.flush()
            os.fsync(f.fileno())
        self.hit(f"after writing {table}")
        return name

    def commit(self, base: Snapshot, tables: dict[str, tuple[str, ...]], offset: int, note: str) -> Snapshot:
        """Commit all changes atomically."""
        new = Snapshot(base.version + 1, {**base.tables, **tables}, offset, note)
        body = json.dumps({"version": new.version, "tables": new.tables, "offset": offset, "note": note})
        temp = self.commits / f".{uuid.uuid4().hex}.tmp"
        self.hit("before staging the commit")
        with open(temp, "w") as f:
            f.write(body)
            f.flush()
            os.fsync(f.fileno())
        self.hit("before publishing the commit")
        try:
            # link() fails if the target exists
            os.link(temp, self.commits / f"{new.version:08d}.json")
        except FileExistsError as err:
            temp.unlink()
            raise CommitConflict(f"version {new.version} already exists") from err
        self.hit("after publishing the commit")
        temp.unlink()
        return new

    def vacuum(self, keep: int = 5) -> dict[str, int]:
        """Delete files not used by recent versions."""
        versions = self.versions()
        for v in versions[:-keep]:
            (self.commits / f"{v:08d}.json").unlink()
        for t in self.commits.glob(".*.tmp"):
            t.unlink()
        live = {f for v in versions[-keep:] for files in self.snapshot(v).tables.values() for f in files}
        gone = [p for p in self.root.glob("*/*.parquet") if str(p.relative_to(self.root)) not in live]
        for p in gone:
            p.unlink()
        return {"files_deleted": len(gone), "files_kept": len(live)}
