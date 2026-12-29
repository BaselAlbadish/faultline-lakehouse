"""Compares four commit strategies under injected crashes."""

from __future__ import annotations

import json
import multiprocessing as mp
import random
import tempfile
import time
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from dataclasses import asdict
from functools import lru_cache
from pathlib import Path

from .chaos import Outcome, count_failpoints, crash_at, kill, storm
from .pipeline import Design, Pipeline, scan
from .source import Broker, Feed, generate

DESIGNS = {
    "Offset saved first": Design("before the data", "lsn"),
    "Offset saved last, newest arrival wins": Design("after the data", "arrival"),
    "Offset saved last, newest change wins": Design("after the data", "lsn"),
    "Faultline: one commit for everything": Design(),
}
OURS = list(DESIGNS)[-1]
CHANGES, BATCH = 2000, 450
SEEDS = {name: range(6 if name == OURS else 2) for name in DESIGNS}
STORMS, KILL_RUNS, KILLS_EACH = 60, 5, 8


@lru_cache(maxsize=4)
def feed_for(n: int, seed: int) -> Feed:
    return generate(n, seed)


def _crash(job: tuple[str, int, int]) -> Outcome:
    name, seed, k = job
    return crash_at(feed_for(CHANGES, seed), DESIGNS[name], BATCH, k)


def _storm(seed: int) -> tuple[int, Outcome]:
    return storm(feed_for(CHANGES, 100 + seed), Design(), BATCH, seed)


def _kill(seed: int) -> tuple[int, Outcome]:
    rng = random.Random(seed)
    return kill(
        feed_for(20_000, 200 + seed), 20_000, 200 + seed, 500, [rng.uniform(0.02, 0.3) for _ in range(KILLS_EACH)]
    )


def _together(folder: str) -> int:
    pipeline = Pipeline(Path(folder), Broker(feed_for(8000, 300).messages), batch=200)
    return pipeline.run().version


def summary(rows: list[Outcome]) -> dict[str, float]:
    n = len(rows)
    return {
        "crashes": n,
        "all_right": sum(r.passed for r in rows) / n,
        "revenue_right": sum(r.revenue_right for r in rows) / n,
        "raw_log_exact": sum(r.raw_log_exact for r in rows) / n,
        "readers_consistent": sum(r.readers_consistent for r in rows) / n,
        "worst_wrong_cents": max(r.wrong_cents for r in rows),
        "worst_lost": max(r.lost for r in rows),
        "worst_doubled": max(r.doubled for r in rows),
    }


def _raw_query(p: Pipeline) -> tuple[int, float]:
    """File count and median full-scan time."""
    files, runs = p.lake.files(p.lake.snapshot(), "bronze"), []
    for _ in range(15):
        t = time.perf_counter()
        p.sql.sql(f"SELECT count(*), max(lsn) FROM {scan(files)}").fetchall()
        runs.append(1000 * (time.perf_counter() - t))
    return len(files), sorted(runs)[7]


def speed() -> dict:
    """Single-threaded throughput, fsync on."""
    feed, out = generate(60_000, 9), {}
    for batch in (500, 2_000, 10_000):
        with tempfile.TemporaryDirectory() as d:
            p = Pipeline(Path(d), Broker(feed.messages[: 40 * batch]), batch=batch)
            t0, times = time.perf_counter(), []
            while True:
                t1 = time.perf_counter()
                if p.step() is None:
                    break
                times.append(time.perf_counter() - t1)
            read = p.lake.snapshot().offset
            out[batch] = {
                "messages": read,
                "per_second": read / (time.perf_counter() - t0),
                "batch_ms": 1000 * sorted(times)[len(times) // 2],
            }
            if batch == 500:
                before = _raw_query(p)
                p.compact()
                after = _raw_query(p)
                out["compaction"] = {"files": [before[0], after[0]], "query_ms": [before[1], after[1]]}
    return out


def quarantine() -> dict:
    feed = generate(20_000, 7)
    with tempfile.TemporaryDirectory() as d:
        p = Pipeline(Path(d), Broker(feed.messages), batch=5_000)
        snap = p.run()
        rows = p.sql.sql(f"SELECT payload, reasons FROM {scan(p.lake.files(snap, 'quarantine'))}").fetchall()
        reasons = Counter(r[1] for r in rows)
        caught = sum(json.loads(r[0])["lsn"] > 999_000_000 for r in rows)
    return {
        "messages": len(feed.messages),
        "malformed": feed.malformed,
        "caught": caught,
        "good_ones_held": len(rows) - caught,
        "reasons": dict(reasons.most_common()),
    }


def demo(pool: ProcessPoolExecutor) -> dict:
    """Crash results of one small run for the demo page."""
    feed, out = feed_for(CHANGES, 0), {}
    for name, design in DESIGNS.items():
        total = count_failpoints(feed, design, BATCH)
        rows = list(pool.map(_crash, [(name, 0, k) for k in range(1, total + 1)], chunksize=4))
        out[name] = [{**asdict(r), "ok": r.passed} for r in rows]
    truth = sum(feed.shop.revenue().values())
    return {"designs": out, "truth_cents": truth, "messages": len(feed.messages), "batch": BATCH}


def run(root: Path) -> dict:
    result: dict = {"speed": speed(), "quarantine": quarantine()}
    with ProcessPoolExecutor(5, mp_context=mp.get_context("spawn")) as pool:
        shown = demo(pool)
        jobs = []
        for name, seeds in SEEDS.items():
            for seed in seeds:
                if seed:  # seed 0 already ran above
                    n = count_failpoints(feed_for(CHANGES, seed), DESIGNS[name], BATCH)
                    jobs += [(name, seed, k) for k in range(1, n + 1)]
        crashed = list(pool.map(_crash, jobs, chunksize=4))
        storms = list(pool.map(_storm, range(STORMS), chunksize=2))
        kills = list(pool.map(_kill, range(KILL_RUNS)))
        with tempfile.TemporaryDirectory() as d:
            versions = list(pool.map(_together, [d] * 3))
            end, feed = Pipeline(Path(d), Broker([])), feed_for(8000, 300)
            lost, doubled = end.raw_log_errors()
            result["three_workers"] = {
                "revenue_right": end.revenue() == feed.shop.revenue(),
                "lost": lost,
                "doubled": doubled,
                "versions": max(versions),
            }
    keep = ("point", "wrong_cents", "lost", "doubled", "readers_consistent")
    result["designs"] = {
        name: summary(
            [Outcome(**{k: r[k] for k in keep}) for r in shown["designs"][name]]
            + [o for j, o in zip(jobs, crashed, strict=True) if j[0] == name]
        )
        for name in DESIGNS
    }
    result["storms"] = {
        "runs": len(storms),
        "crashes": sum(n for n, _ in storms),
        "right": sum(o.passed for _, o in storms),
    }
    result["kills"] = {"runs": len(kills), "kills": sum(n for n, _ in kills), "right": sum(o.passed for _, o in kills)}
    (root / "results").mkdir(exist_ok=True)
    (root / "results/metrics.json").write_text(json.dumps(result, indent=2) + "\n")
    (root / "docs/demo.js").write_text("window.DEMO = " + json.dumps(shown, separators=(",", ":")) + ";\n")
    return result
