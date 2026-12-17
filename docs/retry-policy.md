# Retry policy

Partition commands can fail for transient reasons: a warehouse queue timeout, a
brief network blip, or a lock held by a concurrent load. The runner now supports
bounded retries per partition with exponential backoff.

## Behaviour

- `--retries N` sets the total number of attempts per partition (default `3`).
- `--retry-delay S` sets the base delay in seconds (default `0.5`).
- Delay before attempt `k + 1` is `min(base * 2^(k-1), 10s)`.
- A partition is checkpointed as `committed` only after an attempt exits `0`.
- If every attempt fails, the partition is recorded as `failed` with the last
  attempt's stderr tail, and the run stops unless `--continue-on-error` is set.

## Data impact

The runner still assumes each partition command is idempotent, so a retried
attempt rewrites the same partition rather than appending to it. State only
moves to `committed` on success, which keeps resume semantics unchanged: a
later re-run skips committed partitions and retries the failed one from scratch.
