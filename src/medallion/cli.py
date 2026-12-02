"""Local runner CLI.

Usage:
    medallion-run --workdir data            # ingest + build all layers
    medallion-run --workdir data --generate # generate synthetic landing files first

Prints the run summary as JSON on stdout; logs go to stderr.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from .config import load_config
from .generate_data import write_landing
from .logging_config import get_logger
from .pipeline import run_pipeline

log = get_logger(__name__)

DEFAULT_CONFIG = Path(__file__).resolve().parents[2] / "config" / "pipeline.json"


def main() -> int:
    parser = argparse.ArgumentParser(description="Run the medallion lakehouse locally.")
    parser.add_argument("--workdir", default="data", help="local lakehouse directory")
    parser.add_argument("--config", default=str(DEFAULT_CONFIG), help="pipeline config JSON")
    parser.add_argument(
        "--generate", action="store_true",
        help="write synthetic landing files into <workdir>/landing first",
    )
    args = parser.parse_args()

    config = load_config(args.config)
    workdir = Path(args.workdir)
    if args.generate:
        write_landing(workdir / "landing")
    summary = run_pipeline(config, workdir)
    print(json.dumps(summary.to_dict(), indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
