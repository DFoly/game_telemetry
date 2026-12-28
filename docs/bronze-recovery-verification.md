# Bronze backfill and recovery verification

Step 4 verifies the file-dump backfill path end to end and proves that a hard
stream kill does not lose or duplicate Bronze rows.

```bash
# One-time/fresh stack. This removes local Kafka, MinIO and Postgres volumes.
make nuke
make up-core
make topics
make verify-bronze
```

The verification script deliberately refuses to run unless the Kafka topic
contract is satisfied, the six source topics and `dlq` are empty, and
`s3a://bronze` and `s3a://checkpoints/bronze` are empty. It validates the topics
with the shared `scripts/manage_topics.py` contract and never creates or
reconfigures them; if they are missing or wrong, run `make topics`. It never
deletes data on its own. Generated artifacts and Spark logs are kept under
`data/verify/step4/`.

## What runs

1. `simulate --sink file` writes a deterministic dump from
   `generators/scenarios/verify_step4.yaml`.
2. `validate-dump` validates it. The fixture enables duplicates, late flushes
   and clock skew, but disables malformed JSON and schema changes so every dump
   line is replayable. It contains more than the partial batch cap for every
   topic.
3. The verifier validates the declared Kafka topic contract: all six source
   topics and `dlq` must exist with the declared partition counts, replication
   factor and unlimited retention (`retention.ms=-1`, `retention.bytes=-1`).
   Unlimited retention is required because replay intentionally preserves each
   record's historical `ingest_time` as the Kafka record timestamp (ADR 0002);
   with the fixture dated in the past, finite broker retention would expire the
   replayed records before Bronze reads them. The verifier then confirms every
   topic is empty.
4. `replay-dump` publishes every record to Kafka with its original bytes, key
   and ingest timestamp. The script confirms Kafka end offsets match the dump.
5. Bronze ingestion starts in live mode with `MAX_OFFSETS_PER_TRIGGER=10` and a
   two-minute trigger interval. After every topic has committed a partial
   micro-batch (Delta log version 1), the Spark driver is killed with `SIGKILL`.
6. The same checkpoints are restarted with `ONCE=1` to drain the remaining
   Kafka backlog. No topic or checkpoint is reset.
7. A Spark batch job reads all Bronze and DLQ tables and emits per-topic counts,
   raw-record checksums, and per-partition offset statistics.

## Reconciliation contract

The dump is the expected ledger. For every replayable record, the verifier
fingerprints:

- topic;
- UTF-8 canonical event key bytes;
- original JSONL value bytes;
- `ingest_time` at Kafka millisecond precision.

The per-topic checksum is SHA-256 over the sorted list of record fingerprints,
so it is order-independent but preserves duplicate multiplicity. Partition and
offset are checked separately against Kafka's end offsets.

The run passes only if all of the following hold:

- Bronze per-topic count and checksum exactly equal the replayable dump.
- Every Kafka partition offset range is fully covered in Bronze with no gaps.
- No `(topic, partition, offset)` appears more than once.
- Generator duplicates remain as distinct rows at distinct offsets.
- DLQ Delta tables and the Kafka `dlq` topic are empty for this replayable dump.
- Source topic offsets do not change during stream processing.
- `_bronze_stream_id` is unchanged across the kill/restart.
- Bronze and DLQ table IDs and schemas are unchanged across the kill/restart.
- Bronze Delta logs contain no remove actions (append-only evidence).

## Files

- `scripts/verify_bronze_recovery.py`: fresh-state check, orchestration, kill,
  restart, reconciliation and report.
- `scripts/manage_topics.py`: declared Kafka topic contract, `make topics`, and
  the check used by the verifier before replay.
- `spark/reconciliation.py`: canonical fingerprint and comparison logic shared
  by host verification and Spark.
- `spark/verification/reconcile_tables.py`: Spark batch table reader.
- `generators/scenarios/verify_step4.yaml`: deterministic verification fixture.
- `make verify-bronze`: entry point.

The Spark image must be rebuilt after changes to the verifier or reconciliation
module (`make up-core` or the compose build command).

## Observed verification

A run on 2026-12-28 using
`make nuke && make up-core && make topics && make verify-bronze` created the
seven declared topics (3 partitions per source topic, 1 for `dlq`) and produced
a six-file, 4,656-record dump with 229 source duplicates and no unreplayable
lines. Before the hard kill, Bronze had committed a partial micro-batch for
every topic (8 to 10 rows, including 10 for `server_metrics`). After restarting
with `ONCE=1`, the restarted stream drained the backlog and retained those
partial rows.

| Topic | Rows | Source duplicates | SHA-256 multiset checksum |
| --- | ---: | ---: | --- |
| `session_events` | 2,269 | 118 | `0cdae84a9ba42e45eba50bda29a66af371ab8bd6f20c821e8894980827fcc04d` |
| `match_events` | 587 | 24 | `71e8e5f41405ef7719fd5034d7ed657521b1a328aa1a670774aac0b84913527f` |
| `gameplay_events` | 1,447 | 68 | `cf670de0cfa2e66e413502e9812166d834541568fbd3d178401269f4841a7124` |
| `purchases` | 81 | 7 | `4a51d909b5d16632421d7e259c3fc3c43bb56d910b1e77e254d334a05e6e4e23` |
| `reports` | 84 | 4 | `b5d572ff822a5ec7b0eefc4af8c3ebaf8e58016d1532e7ee913c37adbeabf316` |
| `server_metrics` | 188 | 8 | `81b95ac1c49882351501921c796697f621d9d4f8801b4bc231bc67e8a0287fe8` |

All six topics matched their dump records with contiguous offsets starting at
zero, no duplicate source coordinates, empty Delta and Kafka DLQs, unchanged
checkpoint stream IDs, unchanged Bronze/DLQ table IDs and schemas, and no Delta
remove actions.
