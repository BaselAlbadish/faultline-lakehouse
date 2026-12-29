"""Message validation. Bad messages go to quarantine with the reasons."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import yaml

TYPES: dict[str, type | tuple[type, ...]] = {"int": int, "string": str, "timestamp": str}


@dataclass(frozen=True)
class Column:
    name: str
    type: str
    required: bool = True
    min: int | None = None
    allowed: tuple[str, ...] | None = None

    def problems(self, value: Any) -> list[str]:
        if value is None:
            return [f"{self.name} is missing"] if self.required else []
        if not isinstance(value, TYPES[self.type]) or isinstance(value, bool):
            return [f"{self.name} should be {self.type}, got {type(value).__name__}"]
        out = []
        if self.min is not None and value < self.min:
            out.append(f"{self.name} is below {self.min}")
        if self.allowed and value not in self.allowed:
            out.append(f"{self.name} has an unknown value")
        if self.type == "timestamp":
            try:
                datetime.fromisoformat(value)
            except ValueError:
                out.append(f"{self.name} is not a timestamp")
        return out


@dataclass(frozen=True)
class Contract:
    table: str
    version: int
    columns: tuple[Column, ...]

    def problems(self, message: dict[str, Any]) -> list[str]:
        if message["op"] == "delete":
            return []
        row = message.get("row") or {}
        found = [p for c in self.columns for p in c.problems(row.get(c.name))]
        extra = set(row) - {c.name for c in self.columns}
        return found + [f"{name} is not in the contract" for name in sorted(extra)]


def load(path: Path | None = None) -> dict[str, Contract]:
    raw = yaml.safe_load((path or Path(__file__).with_name("contracts.yaml")).read_text())
    return {
        name: Contract(
            name,
            spec["version"],
            tuple(
                Column(
                    c["name"],
                    c["type"],
                    c.get("required", True),
                    c.get("min"),
                    tuple(c["allowed"]) if "allowed" in c else None,
                )
                for c in spec["columns"]
            ),
        )
        for name, spec in raw.items()
    }


def breaking_changes(old: Contract, new: Contract) -> list[str]:
    """Breaking changes between two contract versions."""
    before, after = {c.name: c for c in old.columns}, {c.name: c for c in new.columns}
    out = [f"{n} was removed" for n in before if n not in after]
    for name, col in after.items():
        prev = before.get(name)
        if prev is None:
            if col.required:
                out.append(f"{name} is new and required, so old producers would fail")
            continue
        if prev.type != col.type:
            out.append(f"{name} changed from {prev.type} to {col.type}")
        if prev.required and not col.required:
            out.append(f"{name} became optional, so readers may now see nulls")
        if prev.allowed and col.allowed and not set(col.allowed) <= set(prev.allowed):
            out.append(f"{name} gained values that readers do not know")
    return out
