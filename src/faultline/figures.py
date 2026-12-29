"""Plots for the README."""

from __future__ import annotations

from pathlib import Path

import numpy as np

from .plotstyle import ACCENT, CONTEXT, INK, MUTED, figure, hbars, save

SHORT = {
    "Offset saved first": "Offset saved first",
    "Offset saved last, newest arrival wins": "Offset last,\nnewest arrival wins",
    "Offset saved last, newest change wins": "Offset last,\nnewest change wins",
    "Faultline: one commit for everything": "Faultline:\none commit",
}


def crashes(result: dict, out: Path) -> None:
    rows = result["designs"]
    total = sum(r["crashes"] for r in rows.values())
    fig, ax = figure(
        "Crashes recovered correctly, by design",
        f"Share of {total:,} injected crashes with a correct report, raw log and reader view.",
        left=0.19,
        bottom=0.05,
    )
    hbars(
        ax,
        [SHORT[k] for k in rows],
        [100 * r["all_right"] for r in rows.values()],
        highlight=(3,),
        xmax=112,
        fmt="{:.0f}%",
    )
    save(fig, out / "crashes.png")


def guarantees(result: dict, out: Path) -> None:
    rows = result["designs"]
    panels = {
        "revenue_right": "Final revenue is right",
        "raw_log_exact": "Raw log has each message once",
        "readers_consistent": "Readers saw consistent data",
    }
    fig, axes = figure(
        "Which guarantee holds after a crash",
        "Percent of injected crashes.",
        ncols=3,
        left=0.17,
        right=0.975,
        bottom=0.05,
        top=0.74,
        wspace=0.12,
    )
    y = np.arange(len(rows))
    for ax, (key, title) in zip(axes, panels.items(), strict=True):
        values = [100 * r[key] for r in rows.values()]
        ax.barh(y, values, height=0.4, color=[ACCENT if i == 3 else CONTEXT for i in y])
        for i, v in enumerate(values):
            ax.text(v + 2, i, f"{v:.0f}%", va="center", color=INK)
        ax.set_yticks(y, [SHORT[k] for k in rows] if key == "revenue_right" else [""] * len(rows), color=INK)
        ax.invert_yaxis()
        ax.set_xlim(0, 122)
        ax.set_xticks([])
        ax.spines["bottom"].set_visible(False)
        ax.set_title(title, loc="left", color=MUTED, fontsize=13, pad=12)
    save(fig, out / "guarantees.png")


def throughput(result: dict, out: Path) -> None:
    rows = {k: v for k, v in result["speed"].items() if k != "compaction"}
    fig, ax = figure(
        "Throughput by batch size",
        "Messages per second, one thread, 2018 laptop, fsync before each commit.",
        left=0.27,
        bottom=0.05,
    )
    labels = [f"{int(k):,} per batch ({v['batch_ms']:.0f} ms each)" for k, v in rows.items()]
    hbars(ax, labels, [v["per_second"] for v in rows.values()], highlight=(2,), fmt="{:,.0f}")
    save(fig, out / "throughput.png")


def write(root: Path, result: dict) -> None:
    out = root / "docs/assets"
    crashes(result, out)
    guarantees(result, out)
    throughput(result, out)
