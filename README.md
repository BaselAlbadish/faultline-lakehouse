# Faultline

[![ci](https://github.com/BaselAlbadish/faultline-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/BaselAlbadish/faultline-lakehouse/actions/workflows/ci.yml)

A small CDC lakehouse pipeline in Python (Parquet, DuckDB) with exactly-once results, and a test rig that crashes it at every possible point to check that.

- 342 of 342 injected crash points recovered with correct results
- 40 runs killed with `kill -9` and 190 random crashes in 60 longer runs, all recovered
- 57,885 messages per second on one laptop thread

[Crash viewer](https://baselbadich.com/demos/faultline-lakehouse/index.html)

## Why

For every batch a pipeline writes data and saves its position in the stream. If it stops between those two steps, it repeats or skips a batch, usually without an error. In this benchmark a single crash caused a revenue error of up to €54,180 when the offset was saved first.

Faultline writes data files, tables and the stream offset in one atomic commit, similar to Iceberg and Delta.

![Architecture](docs/assets/architecture.svg)

- Data files are invisible until a commit refers to them. A commit is one JSON file created with an atomic hard link.
- Rows are merged by log sequence number, so late and repeated messages are safe. Deletes are kept as tombstones.
- Messages are validated against `contracts.yaml`. Invalid ones go to quarantine and can be replayed later.
- Old versions stay readable. There are commands to compact small files and to remove orphaned ones.

## Try it

```bash
git clone https://github.com/BaselAlbadish/faultline-lakehouse
cd faultline-lakehouse
python3.11 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

python -m faultline ingest /tmp/lake 50000    # kill it, then run the same line again
```

`python -m faultline bench` runs all experiments (about 2 minutes) and `pytest` runs 59 tests.

## Crash test results

The rig counts all failpoints of a run, then repeats the run once per failpoint, crashes there, restarts and compares the result with the source database.

| Design | Crashes | Revenue correct | No duplicates or gaps | Consistent reads | All |
|---|--:|--:|--:|--:|--:|
| Offset first | 240 | 57% | 88% | 78% | 48% |
| Offset last, last arrival wins | 240 | 0% | 48% | 78% | 0% |
| Offset last, highest LSN wins | 240 | 100% | 48% | 78% | 48% |
| Single commit (Faultline) | 342 | 100% | 100% | 100% | 100% |

![Which guarantee holds after a crash](docs/assets/guarantees.png)

The third design always ends with the right revenue and may be good enough, but its raw log contains duplicates and readers can see a report that does not match the tables.

Also tested:

- 190 of 190 invalid messages quarantined, no valid ones, out of 21,756
- three workers on the same stream, no lost or duplicated messages
- compaction of 40 raw files into 1: full scan 13 times faster (17 ms to 1.3 ms)

![Throughput by batch size](docs/assets/throughput.png)

## Source files

```
src/faultline/
  source.py      simulated shop and change feed
  table.py       files, commits, time travel, clean-up
  pipeline.py    bronze, silver, gold
  contract.py    message validation
  chaos.py       crash tests
  bench.py       comparison of the four designs
```

## Limits

- Tested against process crashes, not power loss.
- Local disk only. Object storage needs a conditional write or a catalogue for the commit.
- The gold table is recomputed from all current rows per batch.
- The feed is simulated in memory, there is no Kafka.

Meant for learning and testing. In production use Iceberg or Delta.

## License

MIT
