"""Partition expansion and checkpointed execution loop."""

from __future__ import annotations

import subprocess
import time
from dataclasses import dataclass
from datetime import date, timedelta

from .retry import RetryPolicy
from .state import StateStore


@dataclass(frozen=True)
class PartitionResult:
    partition: str
    status: str  # "committed", "skipped", "failed", "pending"
    returncode: int = 0


@dataclass(frozen=True)
class BackfillPlan:
    table: str
    partitions: list[str]


def parse_day(value: str) -> date:
    return date.fromisoformat(value)


def expand_partitions(start: str, end: str) -> list[str]:
    """Expand an inclusive [start, end] range into daily partition ids."""
    first, last = parse_day(start), parse_day(end)
    if last < first:
        raise ValueError(f"end {end} is before start {start}")
    days = (last - first).days
    return [(first + timedelta(days=offset)).isoformat() for offset in range(days + 1)]


def build_plan(
    table: str,
    start: str,
    end: str,
    store: StateStore | None = None,
    force: bool = False,
) -> BackfillPlan:
    partitions = expand_partitions(start, end)
    if store is not None and not force:
        partitions = [p for p in partitions if not store.is_committed(table, p)]
    return BackfillPlan(table=table, partitions=partitions)


def run_backfill(
    table: str,
    start: str,
    end: str,
    command: str,
    store: StateStore,
    *,
    force: bool = False,
    continue_on_error: bool = False,
    dry_run: bool = False,
    retry: RetryPolicy | None = None,
    sleep=time.sleep,
) -> list[PartitionResult]:
    """Execute the command once per pending partition, checkpointing each result.

    `command` may contain `{partition}` and is run through the shell so callers can
    pass arguments naturally. A partition already committed in `store` is skipped
    unless `force` is set. Transient failures are retried according to `retry`.
    """
    policy = retry or RetryPolicy(attempts=1)
    all_partitions = expand_partitions(start, end)
    results: list[PartitionResult] = []
    for partition in all_partitions:
        if not force and store.is_committed(table, partition):
            results.append(PartitionResult(partition, "skipped"))
            continue
        if dry_run:
            results.append(PartitionResult(partition, "pending"))
            continue
        rendered = command.replace("{partition}", partition)
        proc = None
        for attempt in range(1, policy.attempts + 1):
            proc = subprocess.run(rendered, shell=True, capture_output=True, text=True)
            if proc.returncode == 0:
                break
            if attempt < policy.attempts:
                sleep(policy.delay_for(attempt))
        if proc is not None and proc.returncode == 0:
            store.mark(table, partition, "committed")
            results.append(PartitionResult(partition, "committed"))
        else:
            detail = (proc.stderr or proc.stdout or "").strip()[-500:] if proc else ""
            store.mark(table, partition, "failed", detail)
            results.append(
                PartitionResult(partition, "failed", proc.returncode if proc else 1)
            )
            if not continue_on_error:
                break
    return results
