import json
import random
from dataclasses import replace

import pytest

from faultline.chaos import Crash, count_failpoints, crash_at, storm
from faultline.contract import Column, breaking_changes, load
from faultline.pipeline import Design, Pipeline, scan
from faultline.source import Broker, generate
from faultline.table import CommitConflict, Lake

FEED = generate(800, 3)


def order(lsn, op="insert", key=1, **row):
    base = {
        "id": key,
        "customer_id": 1,
        "amount_cents": 1000,
        "status": "paid",
        "ordered_at": "2026-01-05T10:00:00+00:00",
    }
    return {
        "lsn": lsn,
        "table": "orders",
        "op": op,
        "key": key,
        "row": None if op == "delete" else base | row,
        "at": "",
    }


CUSTOMER = {
    "lsn": 1,
    "table": "customers",
    "op": "insert",
    "key": 1,
    "at": "",
    "row": {"id": 1, "country": "IT", "email": "a@b.example"},
}


def load_all(tmp_path, messages, **kw):
    p = Pipeline(tmp_path, Broker(messages), **kw)
    p.run()
    return p


def test_matches_the_shop_without_crashes(tmp_path):
    p = load_all(tmp_path, FEED.messages, batch=97)
    assert p.revenue() == FEED.shop.revenue()
    assert p.checks() == {"report_matches_tables": True, "raw_log_exact": True}


@pytest.mark.parametrize("k", range(1, count_failpoints(FEED, Design(), 300) + 1))
def test_a_crash_anywhere_changes_nothing(k):
    outcome = crash_at(FEED, Design(), 300, k)
    assert outcome.point != "no crash" and outcome.passed, outcome


@pytest.mark.parametrize("seed", range(5))
def test_survives_many_crashes_in_one_run(seed):
    crashes, outcome = storm(FEED, Design(), 100, seed, rate=0.08)
    assert crashes > 0 and outcome.passed


def test_the_harness_can_tell_a_bad_design_from_a_good_one():
    design = Design("before the data")
    points = range(1, count_failpoints(FEED, design, 300) + 1)
    assert not all(crash_at(FEED, design, 300, k).passed for k in points)


def test_an_old_update_cannot_overwrite_a_new_one(tmp_path):
    p = load_all(tmp_path, [CUSTOMER, order(5, amount_cents=700), order(3, amount_cents=100)], batch=1)
    assert p.revenue() == {("2026-01-05", "IT"): 700}


def test_a_late_message_cannot_bring_back_a_deleted_row(tmp_path):
    p = load_all(tmp_path, [CUSTOMER, order(3), order(5, op="delete"), order(4, amount_cents=900)], batch=1)
    assert p.revenue() == {}


def test_an_order_may_arrive_before_its_customer(tmp_path):
    p = load_all(tmp_path, [order(3), CUSTOMER], batch=1)
    assert p.revenue(1) == {("2026-01-05", "unknown"): 1000}
    assert p.revenue() == {("2026-01-05", "IT"): 1000}


def test_message_order_does_not_matter(tmp_path):
    shuffled = FEED.messages[:]
    random.Random(1).shuffle(shuffled)
    assert load_all(tmp_path, shuffled, batch=150).revenue() == FEED.shop.revenue()


def test_old_versions_stay_readable(tmp_path):
    p = Pipeline(tmp_path, Broker(FEED.messages), batch=200)
    p.step()
    first = p.revenue()
    p.run()
    assert p.revenue(1) == first != p.revenue()


@pytest.mark.parametrize("row, reason", [
    ({"amount_cents": -1}, "below 0"), ({"status": "lost"}, "unknown value"), ({"amount_cents": "5"}, "should be int"),
    ({"ordered_at": "soon"}, "not a timestamp"), ({"customer_id": None}, "missing"),
    ({"coupon": "X"}, "not in the contract"),
    ({"amount_cents": True}, "should be int"),
])  # fmt: skip
def test_broken_messages_are_held_with_a_reason(tmp_path, row, reason):
    p = load_all(tmp_path, [CUSTOMER, order(3), order(4, key=2, **row)])
    files = p.lake.files(p.lake.snapshot(), "quarantine")
    held = p.sql.sql(f"SELECT reasons FROM {scan(files)}").fetchall()
    assert len(held) == 1 and reason in held[0][0]
    assert p.revenue() == {("2026-01-05", "IT"): 1000}


def test_quarantine_can_be_replayed_after_the_contract_grows(tmp_path):
    messages = [CUSTOMER, order(3), order(4, key=2, coupon="X")]
    load_all(tmp_path, messages)
    old = load()
    grown = replace(old["orders"], columns=(*old["orders"].columns, Column("coupon", "string", required=False)))
    assert breaking_changes(old["orders"], grown) == []
    p = Pipeline(tmp_path, Broker(messages), contracts=old | {"orders": grown})
    assert p.replay_quarantine() == 1 and p.replay_quarantine() == 0
    assert p.revenue() == {("2026-01-05", "IT"): 2000}


def test_breaking_changes_are_named():
    old = load()["orders"]
    fewer = replace(old, columns=old.columns[1:])
    assert breaking_changes(old, fewer) == ["id was removed"]
    needy = replace(old, columns=(*old.columns, Column("coupon", "string")))
    assert "required" in breaking_changes(old, needy)[0]
    retyped = replace(
        old, columns=tuple(replace(c, type="string") if c.name == "amount_cents" else c for c in old.columns)
    )
    assert "from int to string" in breaking_changes(old, retyped)[0]


def test_two_writers_cannot_both_publish_a_version(tmp_path):
    lake = Lake(tmp_path)
    base = lake.snapshot()
    lake.commit(base, {}, 1, "first")
    with pytest.raises(CommitConflict):
        lake.commit(base, {}, 2, "second")
    assert lake.snapshot().offset == 1


def test_compaction_and_vacuum_keep_the_answers(tmp_path):
    p = load_all(tmp_path, FEED.messages, batch=50)
    before = p.revenue()
    p.compact()
    assert len(p.lake.files(p.lake.snapshot(), "bronze")) == 1
    assert p.lake.vacuum(keep=1)["files_deleted"] > 0
    assert p.revenue() == before and p.checks()["raw_log_exact"]


def test_vacuum_removes_what_a_crash_left_behind(tmp_path):
    def fail(name):
        if name == "before publishing the commit":
            raise Crash(name)

    with pytest.raises(Crash):
        Pipeline(tmp_path, Broker(FEED.messages), failpoint=fail).run()
    lake = Lake(tmp_path)
    assert lake.versions() == [] and list(tmp_path.glob("*/*.parquet"))
    p = load_all(tmp_path, FEED.messages)
    p.lake.vacuum()
    live = {json.dumps(f) for v in p.lake.versions() for fs in p.lake.snapshot(v).tables.values() for f in fs}
    assert len(list(tmp_path.glob("*/*.parquet"))) == len(live)
