# Bronze ingestion

Step 3 adds a recoverable Kafka-to-Delta raw ingestion layer. One topic-parameterized
job family handles all six event topics. Parsing decides which table owns a record;
Bronze itself keeps only the original bytes and Kafka metadata.

## Kafka topics

The local broker has topic auto-creation disabled. Create (or reconcile) the six
source topics and the `dlq` topic before producing to Kafka or starting a stream:

```bash
make topics
```

The command is idempotent. It creates missing topics, reconciles mutable topic
configuration, and fails on immutable mismatches such as a wrong partition count
or replication factor. Validate the contract without changing anything with:

```bash
make topics CHECK=1
# or: uv run python scripts/manage_topics.py --check
```

Declared contract: each source topic has 3 partitions, replication factor 1,
`retention.ms=-1`, `retention.bytes=-1`, and `cleanup.policy=delete`; `dlq` has
1 partition with the same settings. Unlimited local retention is intentional
because replay preserves historical `ingest_time` timestamps as Kafka record
timestamps (ADR 0002).

## Run it

Rebuild the Spark image first; it now includes Python 3.12 with Pydantic and the
installed `spark` and `generators.contracts` packages.

```bash
make up-core
make topics
make stream-bronze                             # all six topics, live
make stream-bronze TOPIC=session_events        # one topic, live
make stream-bronze TOPIC=session_events ONCE=1 # catch up, then exit
```

The live target runs one Spark application containing one independent streaming
query per topic. A bounded run uses Spark's `availableNow` trigger and is the
basis for acceptance checks. A new checkpoint starts at Kafka's earliest offset.
Each micro-batch is limited to 10,000 records by default.

## Storage layout

| Data | Location |
|---|---|
| Bronze, per topic | `s3a://bronze/<topic>` |
| Delta DLQ, per source topic | `s3a://bronze/_dlq/<topic>` |
| Checkpoint, per topic | `s3a://checkpoints/bronze/<topic>` |
| Failure transport | Kafka topic `dlq` |

The DLQ is physically one table per source topic. This preserves Delta's
single-writer requirement; independent source topics never append to the same
table on MinIO. The two tables are both append-only.

Bronze columns:

- `value`, `key`: Kafka bytes, unchanged and nullable.
- `topic`, `partition`, `offset`: source identity.
- `kafka_timestamp`, `kafka_timestamp_type`: record timestamp and its Kafka type.
- `ingested_at`: when Bronze processed the record.

A valid record goes to Bronze. A record rejected by the strict Pydantic parser
goes to the corresponding DLQ table and Kafka DLQ. The populations are disjoint.
The DLQ row adds `error_reason`, `error_field`, `error_message`, and
`parser_version`; the raw bytes and Kafka metadata are unchanged. Bronze does not
store parsed event columns. Duplicates are preserved: the same `event_id` at two
Kafka offsets produces two rows.

Kafka DLQ messages retain the original key and value bytes. Headers carry
`source_topic`, `source_partition`, `source_offset`, `source_timestamp`,
`source_timestamp_type`, the parser error fields, `parser_version`, and
`failed_at`.

## Delivery guarantees

A single `foreachBatch` classifies a micro-batch, writes accepted rows to Bronze,
writes failures to the DLQ table, and only then publishes failures to Kafka. Spark
records the Kafka offset only after that callback returns.

Delta writes use idempotent transaction IDs:

- the batch ID is the transaction version;
- the transaction application ID combines a stream identity with the table role;
- the stream identity is stored in `_bronze_stream_id` inside the checkpoint.

Retries of the same batch therefore add no Delta rows. Delta is the accounting
ledger. Kafka has no transaction spanning Delta, so the DLQ topic is at least
once: a crash after publishing but before committing the offset can publish a
failed record again. The source coordinates in its headers identify that repeat.

One topic/table must have one active writer. The stream identity is scoped to a
checkpoint lineage. Deleting only the checkpoint and replaying from earliest
intentionally creates a new lineage and appends duplicate rows rather than
reusing old transaction IDs. To rebuild, reset the table and checkpoint together.
Checkpoints are not deleted automatically.

## Acceptance check

Run the generator to produce a known count, then stop it and run the stream with
`ONCE=1`. Count the union of Bronze and DLQ for each topic. For a record-level
check, select `(topic, partition, offset)` from both tables:

- every produced coordinate appears in exactly one table;
- no coordinate appears twice;
- duplicates emitted by the generator have distinct offsets and must both exist;
- malformed and schema-changed records are in DLQ, not Bronze;
- Delta refuses an update or delete on either table.

The Kafka DLQ is verified separately with headers intact. Delay making the Kafka
DLQ assertion until the `ONCE=1` run has exited.

## Backfill and recovery verification

See [bronze-recovery-verification.md](bronze-recovery-verification.md) for the
Step 4 file-dump reconciliation and kill/restart acceptance run. Use
`make verify-bronze`; the fixture deliberately enables source duplicates and
disables malformed/schema-changed wire values so every dump record is
replayable. Stream tuning arguments are available through
`MAX_OFFSETS_PER_TRIGGER` and `TRIGGER_INTERVAL` when invoking
`make stream-bronze`.
