"""Command-line entry point for the backfill runner."""

from __future__ import annotations

import argparse
import sys

from .retry import RetryPolicy
from .runner import expand_partitions, run_backfill
from .state import StateStore


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="backfill-pipeline",
        description="Idempotent backfill runner for partitioned tables.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    run = sub.add_parser("run", help="Run a backfill over daily partitions")
    run.add_argument("--table", required=True, help="Target table name")
    run.add_argument("--start", required=True, help="First partition (YYYY-MM-DD)")
    run.add_argument("--end", required=True, help="Last partition, inclusive (YYYY-MM-DD)")
    run.add_argument("--state", default="state.json", help="Checkpoint file path")
    run.add_argument("--cmd", required=True, help="Shell command; {partition} is substituted")
    run.add_argument("--force", action="store_true", help="Re-run committed partitions")
    run.add_argument(
        "--continue-on-error",
        action="store_true",
        help="Keep going after a failed partition",
    )
    run.add_argument("--dry-run", action="store_true", help="Print the plan only")
    run.add_argument(
        "--retries",
        type=int,
        default=3,
        help="Total attempts per partition before marking it failed (default: 3)",
    )
    run.add_argument(
        "--retry-delay",
        type=float,
        default=0.5,
        help="Base delay in seconds for exponential backoff (default: 0.5)",
    )

    plan = sub.add_parser("plan", help="Show partitions that would run")
    plan.add_argument("--table", required=True)
    plan.add_argument("--start", required=True)
    plan.add_argument("--end", required=True)
    plan.add_argument("--state", default="state.json")
    plan.add_argument("--force", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.command == "plan":
        partitions = expand_partitions(args.start, args.end)
        store = StateStore(args.state)
        pending = [
            p for p in partitions if args.force or not store.is_committed(args.table, p)
        ]
        for partition in pending:
            print(partition)
        return 0

    store = StateStore(args.state)
    results = run_backfill(
        table=args.table,
        start=args.start,
        end=args.end,
        command=args.cmd,
        store=store,
        force=args.force,
        continue_on_error=args.continue_on_error,
        dry_run=args.dry_run,
        retry=RetryPolicy(attempts=args.retries, base_delay=args.retry_delay),
    )
    failed = 0
    for result in results:
        print(f"{result.partition}\t{result.status}")
        if result.status == "failed":
            failed += 1
    return 1 if failed and not args.continue_on_error else 0


if __name__ == "__main__":
    sys.exit(main())
