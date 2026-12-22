# Late-data streaming: how long should a pipeline wait?

Spark Structured Streaming job (dedupe, 5-minute event-time windows, watermark) fed a synthetic clickstream with realistic lateness, duplicates and a mid-stream schema change. Output is compared window-by-window to a batch-computed truth, so the cost of each watermark setting is measured, not guessed.

## Result (303,000 events incl. 3,000 duplicates; median lateness 2.4 s, p99 328 s, p99.9 3,406 s)
| Watermark | Events lost | Revenue lost | Earliest final result |
|---|---|---|---|
| 1 min | 0.648% | 0.656% | ~6 min after window start |
| 5 min | 0.526% | 0.488% | ~10 min |
| 10 min | 0.405% | 0.391% | ~15 min |
| 30 min | 0.172% | 0.139% | ~35 min |
| 2 hours | 0.003% | 0.000% | ~125 min |

Takeaway: the trade is latency vs completeness, and the lateness tail is heavy: going from 10 to 30 minutes of patience halves the loss, but only a 2-hour wait gets to ~0. Pick the watermark from the business cost of a missing event, not a default. Late events beyond the watermark should go to a correction/backfill path.

## What is in it
- `streamlate/gen.py`: seeded event generator (3-component lateness mixture, duplicates, `amount` renamed to `amount_usd` on half of producers after 70% of the stream)
- `streamlate/stream.py`: the streaming job (schema enforced on read, schema-drift tolerant via coalesce, `dropDuplicates` on event_id + event_time, so the watermark can evict old dedup state) and batch truth
- `run_study.py`: runs the sweep and writes `results/watermark_sweep.csv`; `pytest` covers the generator, the truth function, restart recovery and state eviction

## Run
`pip install -r requirements.txt && python run_study.py` (about 3 minutes, needs Java)

## Restart and state eviction
`tests/test_recovery.py` runs real Spark Structured Streaming locally (needs Java), not a mock:
- Stop the query after 4 micro-batches, start it again with the same checkpoint and output folder: the result is identical to an uninterrupted run, with no window written twice.
- Dedup/window state must follow the watermark. This test found a real bug: the job deduplicated on `event_id` alone, and Spark can only drop dedup state when the event-time column is part of the key, so the state row count grew with every event (it ended at 29,887 rows for 30,000 events) and the "state bounded by watermark" comment in the code was wrong. Keying on `(event_id, event_time)` fixed it, and the test now checks that state stays below half the unique events and that a 30 minute watermark holds more state than a 1 minute one.
- Re-running the full sweep after the fix gave the same loss numbers as the table above (only runtimes changed).
- The restart test stops the query cleanly with `q.stop()`. It does not kill the process mid-batch.

## Limits
- Synthetic data: the lateness distribution is my assumption, not measured from a real system.
- Local files replayed as micro-batches (`availableNow`), not Kafka; no cluster, exactly-once sinks or scaling were tested.
- Append mode emits a window only after the watermark passes it, so the stream ends with a sentinel event to flush the final windows. Without it the final windows were wrongly counted as lost in my first run.
- "Windows exact" counts only windows whose event count matches truth exactly, which is strict (one missing event fails the window).
- I did not build alerting; freshness/volume checks are not included.
