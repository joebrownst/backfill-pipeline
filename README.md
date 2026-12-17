# backfill-pipeline

An idempotent backfill runner for partitioned tables.

Backfills go wrong in boring ways: a job dies halfway through, a retry re-writes a
partition that already landed, or nobody can tell which date ranges actually made it.
`backfill-pipeline` runs one batch per partition, records a checkpoint after each
successful batch, and skips partitions that are already committed. Re-running the
same command is safe by construction.

## Install

Python 3.10+ required.

```bash
pip install -e .
```

No third-party dependencies for the runner itself.

## Usage

```bash
backfill-pipeline run \
  --table events \
  --start 2026-01-01 \
  --end 2026-01-07 \
  --state ./state.json \
  --cmd "python jobs/load_partition.py --date {partition}"
```

The runner expands `--start`/`--end` into daily partitions, executes `--cmd` once
per partition with `{partition}` substituted, and writes state after each success.
Use `--dry-run` to print the plan without executing it.

Resume after a failure with the same command; completed partitions are skipped.

## Data contract

Each partition is a day (`YYYY-MM-DD`) and the job command must be idempotent for
that partition: it may overwrite or replace the partition, but running it twice
must produce the same table contents.

- Input range is inclusive on both ends.
- A partition is committed only after the command exits `0` and its checkpoint is
  flushed to the state file.
- A non-zero exit marks the partition failed and stops the run by default;
  `--continue-on-error` records the failure and moves to the next partition.
- State is keyed by `(table, partition)`, so different tables in one state file do
  not collide.

## Sample Airflow DAG

```python
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="events_backfill",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
) as dag:
    BashOperator(
        task_id="backfill_events",
        bash_command=(
            "backfill-pipeline run --table events "
            "--start 2026-01-01 --end 2026-01-07 "
            "--state /opt/airflow/state/events.json "
            "--cmd 'python /opt/jobs/load_partition.py --date {partition}'"
        ),
    )
```

## Runbook

1. Check the plan: run with `--dry-run` and confirm the partition range.
2. Check the state file: `cat state.json` shows committed and failed partitions.
3. Start the backfill with a bounded range (one week first).
4. On failure: read the failing partition from state, fix the job, re-run the same
   command. Only failed and pending partitions execute.
5. To force a re-run of a committed partition, remove its entry from the state file
   or pass `--force`.

## Layout

```
src/backfill_pipeline/
  __init__.py   package exports
  state.py      atomic JSON checkpoint store
  runner.py     partition expansion and execution loop
  cli.py        command-line entry point
tests/
  test_runner.py
```

## License

MIT, see [LICENSE](LICENSE).
