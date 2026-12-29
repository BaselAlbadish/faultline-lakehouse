"""Crash tests.

``sweep`` crashes once at every failpoint, ``storm`` crashes at random, ``kill`` sends SIGKILL
to a real process.
"""

from __future__ import annotations

import contextlib
import os
import random
import signal
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path

from .pipeline import Design, Pipeline
from .source import Broker, Feed


class Crash(BaseException):
    """Simulated process death. BaseException, so ``except Exception`` does not catch it."""


@dataclass(frozen=True)
class Outcome:
    point: str
    wrong_cents: int  # absolute error of the report, summed
    lost: int  # marked as done but missing in the raw log
    doubled: int  # stored twice
    readers_consistent: bool  # report matched the tables right after the crash

    @property
    def revenue_right(self) -> bool:
        return self.wrong_cents == 0

    @property
    def raw_log_exact(self) -> bool:
        return self.lost == self.doubled == 0

    @property
    def passed(self) -> bool:
        return self.revenue_right and self.raw_log_exact and self.readers_consistent


def judge(point: str, end: Pipeline, feed: Feed, consistent: bool) -> Outcome:
    truth, reported = feed.shop.revenue(), end.revenue()
    gap = sum(abs(truth.get(k, 0) - reported.get(k, 0)) for k in truth.keys() | reported.keys())
    return Outcome(point, gap, *end.raw_log_errors(), consistent)


def count_failpoints(feed: Feed, design: Design, batch: int) -> int:
    hits = 0

    def count(name: str) -> None:
        nonlocal hits
        hits += 1

    with tempfile.TemporaryDirectory() as d:
        Pipeline(Path(d), Broker(feed.messages), batch=batch, design=design, failpoint=count).run()
    return hits


def crash_at(feed: Feed, design: Design, batch: int, k: int) -> Outcome:
    """Crash at failpoint k, restart, finish."""
    seen, where = 0, "no crash"

    def fail(name: str) -> None:
        nonlocal seen, where
        seen += 1
        if seen == k:
            where = name
            raise Crash(name)

    with tempfile.TemporaryDirectory() as d:
        with contextlib.suppress(Crash):
            Pipeline(Path(d), Broker(feed.messages), batch=batch, design=design, failpoint=fail).run()
        after = Pipeline(Path(d), Broker(feed.messages), batch=batch, design=design)
        consistent = after.checks()["report_matches_tables"]
        after.run()
        return judge(where, after, feed, consistent)


def storm(feed: Feed, design: Design, batch: int, seed: int, rate: float = 0.04) -> tuple[int, Outcome]:
    """Random crashes until the run completes. Returns the number of crashes."""
    rng, crashes, consistent = random.Random(seed), 0, True

    def fail(name: str) -> None:
        if rng.random() < rate:
            raise Crash(name)

    with tempfile.TemporaryDirectory() as d:
        while True:
            try:
                Pipeline(Path(d), Broker(feed.messages), batch=batch, design=design, failpoint=fail).run()
                break
            except Crash:
                crashes += 1
                consistent &= Pipeline(Path(d), Broker([]), design=design).checks()["report_matches_tables"]
        end = Pipeline(Path(d), Broker(feed.messages), design=design)
        return crashes, judge("storm", end, feed, consistent)


def kill(feed: Feed, n_changes: int, seed: int, batch: int, moments: list[float]) -> tuple[int, Outcome]:
    """Run the pipeline in a subprocess and SIGKILL it after each delay."""
    landed, consistent = 0, True
    with tempfile.TemporaryDirectory() as d:
        command = [sys.executable, "-m", "faultline", "ingest", d, str(n_changes), str(seed), str(batch)]
        for delay in moments:
            child = subprocess.Popen(command, stdout=subprocess.PIPE, env=os.environ)
            assert child.stdout is not None
            child.stdout.readline()  # printed when imports are done
            time.sleep(delay)
            child.send_signal(signal.SIGKILL)
            landed += child.wait() == -signal.SIGKILL
            consistent &= Pipeline(Path(d), Broker([])).checks()["report_matches_tables"]
        end = Pipeline(Path(d), Broker(feed.messages), batch=batch)
        end.run()
        return landed, judge("kill -9", end, feed, consistent)
