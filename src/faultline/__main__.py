"""Command line entry point: bench, figures, ingest."""

from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path

from .pipeline import Pipeline
from .source import Broker, generate


def main() -> None:
    parser = argparse.ArgumentParser(prog="faultline")
    sub = parser.add_subparsers(dest="cmd", required=True)
    for name in ("bench", "figures"):
        sub.add_parser(name).add_argument("--root", type=Path, default=Path("."))
    ingest = sub.add_parser("ingest", help="load a generated feed; kill it and run it again to see it resume")
    ingest.add_argument("lake", type=Path)
    for name, default in (("changes", 20_000), ("seed", 0), ("batch", 500)):
        ingest.add_argument(name, type=int, nargs="?", default=default)
    args = parser.parse_args()
    if args.cmd == "ingest":
        feed = generate(args.changes, args.seed)
        pipeline = Pipeline(args.lake, Broker(feed.messages), batch=args.batch)
        print(f"starting at message {pipeline.lake.snapshot().offset} of {len(feed.messages)}", flush=True)
        end = pipeline.run()
        print(
            f"version {end.version}, revenue correct: {pipeline.revenue() == feed.shop.revenue()}, {pipeline.checks()}"
        )
    elif args.cmd == "bench":
        from .bench import run

        result = run(args.root)
        for name, row in result["designs"].items():
            print(f"{name:40s} {row['crashes']:4d} crashes   everything right after {row['all_right']:6.1%}")
        print(json.dumps({k: v for k, v in result.items() if k != "designs"}, indent=2))
    else:
        from .figures import write

        logging.getLogger("matplotlib").setLevel(logging.ERROR)
        write(args.root, json.loads((args.root / "results/metrics.json").read_text()))


if __name__ == "__main__":
    main()
