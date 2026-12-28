# Silver ingestion

Step 5 adds the Bronze-to-Silver streaming layer. It reads each topic's Bronze
Delta table, parses and validates records with the shared Pydantic contracts,
collapses duplicate `event_id` values, writes typed partitioned Delta tables,
and routes failures to per-topic quarantine tables plus the Kafka `dlq` topic.

## Run it

Rebuild the Spark image after changing Spark code (`make up-core` pulls the
latest `spark/` directory into the image).

```bash
make up-core
make topics
make stream-silver                                    # all six topics, live
make stream-silver TOPIC=session_events               # one topic, live
make stream-silver TOPIC=session_events ONCE=1        # catch up, then exit
make stream-silver WATERMARK_DELAY="30 minutes"       # override lateness allowance
```

With no `TOPIC`, the job starts six independent Structured Streaming queries in
one Spark application. A new Silver checkpoint reads its Bronze Delta source
from version `0` (`--starting-version` changes this). Processed data lives
under `s3a://silver/<topic>`; checkpoints live under
`s3a://checkpoints/silver/<topic>`, with a stable `_silver_stream_id` identity
file inside each checkpoint. Tuning arguments are exposed through
`WATERMARK_DELAY`, `TRIGGER_INTERVAL`, and `STARTING_VERSION`.

## Storage layout

| Data | Location |
|---|---|
| Silver, per topic | `s3a://silver/<topic>` |
| Quarantine, per source topic | `s3a://silver/_dlq/<topic>` |
| Checkpoint, per topic | `s3a://checkpoints/silver/<topic>` |
| Failure transport | Kafka topic `dlq` |

Silver tables are Delta tables partitioned by `dt`, a `DATE` derived from the
UTC `event_time`. Each row contains the flattened envelope and payload columns
for its topic, Kafka lineage (`source_topic`, `source_partition`,
`source_offset`, `kafka_timestamp`), `processed_at`, and `dt`. Payload fields
are typed (for example `IntegerType`, `LongType`, `DoubleType`, `BooleanType`)
rather than kept as a nested JSON object.

Quarantine tables share one schema across all topics:

- original `value` and `key` bytes;
- source coordinates and timestamps (`source_topic`, `source_partition`,
  `source_offset`, `kafka_timestamp`, `kafka_timestamp_type`, `ingested_at`);
- nullable best-effort event metadata (`event_id`, `event_type`,
  `schema_version`, `event_time`, `ingest_time`);
- `failed_stage` (`parse`, `validation`, or `late`);
- `error_reason`, `error_field`, `error_message`;
- `validator_version` and `failed_at`.

Quarantine is physically one append-only Delta table per topic because Delta
requires a single writer per table; a logical shared dead-letter dataset can be
materialized over `s3a://silver/_dlq/*` later.

## Processing rules

Each micro-batch from a topic's Bronze table is processed in this order:

1. **Parse and validate against the shared contracts.** The Silver classifier
   is defensive and reuses `spark.schemas.parser.parse_record`; in normal
   operation Bronze has already rejected malformed and schema-changed records,
   but any parse failure that reaches Silver is quarantined with
   `failed_stage=parse`.
2. **Apply Silver-only validation.** In addition to the Pydantic contracts:
   - `ingest_time` must be on or after `event_time` (`ingest_before_event`);
   - for `server_metrics`, `player_count <= capacity`
     (`player_count_exceeds_capacity`), `player_count == 0` iff
     `active_matches == 0` (`occupancy_disagreement`), and
     `player_count >= 2 * active_matches`
     (`too_few_players_for_active_matches`).

   Validation failures are quarantined with `failed_stage=validation`.
3. **Deduplicate accepted candidates within the batch.** A deterministic
   `row_number()` ordering by `kafka_timestamp`, `partition`, then `offset`
   keeps the earliest row for each `event_id`. Only one row per identifier
   enters the next step.
4. **Ignore already-accepted IDs, then classify late data.** Candidates whose
   `event_id` already exists in Silver are removed before late classification,
   so redelivered history is not quarantined. The watermark is the maximum
   accepted `event_time` already persisted in Silver; the default allowance is
   `2 hours` (`--watermark-delay`). New identifiers with `event_time` below
   `watermark - delay` are quarantined with `failed_stage=late` and reason
   `late_event_time`. Initial load, when Silver is empty, accepts all valid
   unique candidates.
5. **Write Delta, then Kafka.** Failures are appended to the topic's quarantine
   table, accepted rows are inserted into Silver with a Delta SQL `MERGE`
   (`WHEN NOT MATCHED THEN INSERT` on `event_id`), and only after those Delta
   writes succeed are failures published to Kafka `dlq`.

Kafka DLQ messages retain the original `key` and `value` bytes. Headers carry
`source_layer=silver`, `source_topic`, `source_partition`, `source_offset`,
`source_timestamp`, `failed_stage`, `error_reason`, `error_field`,
`error_message`, `validator_version`, and `failed_at`.

## Delivery guarantees

- Silver and quarantine Delta writes are idempotent per batch. The transaction
  application ID is derived from the Silver checkpoint stream identity and the
  table role; the Spark batch ID is the transaction version. Retrying the same
  batch adds no rows to either table.
- Delta is the accounting ledger. Kafka publication happens after Delta success.
  As with Bronze, Kafka lacks a transaction spanning Delta, so a crash after
  publishing and before checkpoint commit can replay a quarantine message at
  least once; its headers retain the source coordinates.
- Deduplication is deterministic across batches and restarts because the
  `MERGE` protects existing `event_id` values and the persisted Silver maximum
  `event_time` defines the high watermark. Replaying an old Bronze batch adds no
  Silver rows and does not quarantine previously accepted identifiers.
- One topic/table has one active writer. Resetting a layer requires resetting
  its table and checkpoint together.

## Verification

`make verify-silver` runs a fresh-stack end-to-end check. It requires an empty
Bronze, Silver, and checkpoint state plus empty Kafka topics; reset with
`make nuke && make up-core && make topics` first. Artifacts and logs are kept
under `data/verify/step5/`.

The verifier:

1. Generates, validates, and summarizes the deterministic
   `generators/scenarios/verify_step5.yaml` fixture, which enables duplicates,
   late flushes, clock skew, malformed JSON, and schema-changed records.
2. Publishes the same scenario directly to Kafka and confirms Kafka source
   offsets match the dump.
3. Drains Kafka into Bronze and Bronze into Silver with `ONCE=1`.
4. Publishes two crafted `session_events` records: one that satisfies the
   contract but has `ingest_time < event_time` (Silver validation failure), and
   one valid record with an `event_time` older than the persisted watermark
   (Silver late failure).
5. Drains Bronze and Silver again, then reruns Silver with `ONCE=1` to prove
   idempotency.
6. Runs a Spark reconciliation job that reports per-topic Bronze counts, Bronze
   DLQ counts, Silver counts/duplicate-id counts/event-id checksums, `dt` and
   `ingest_time` invariant violations, partition columns, and Silver quarantine
   counts by `failed_stage:error_reason`. It also checks Kafka `dlq` message
   counts and that source offsets and Silver checkpoint identities did not
   change during verification.

The check passes when Bronze equals all parseable dump records plus the two
crafted records, Bronze DLQ equals malformed/schema-changed records, Silver has
exactly one row per unique valid normal `event_id` (zero duplicate IDs), Silver
quarantine contains exactly the validation and late crafted failures, and Kafka
`dlq` contains Bronze parse failures plus the two Silver quarantines.

## Observed verification

A run on 2026-12-28 using
`make nuke && make up-core && make topics && make verify-silver` produced a
six-file, 4,656-record dump: 4,467 normal records, 219 source duplicates, 90
malformed records, and 99 schema-changed records. The two crafted records were
published mid-run after the initial Silver load.

| Topic | Bronze rows | Silver unique rows | Source duplicates collapsed | Bronze DLQ rows |
| --- | ---: | ---: | ---: | ---: |
| `session_events` | 2,180 | 2,067 | 111 | 91 |
| `match_events` | 559 | 536 | 23 | 28 |
| `gameplay_events` | 1,394 | 1,327 | 67 | 53 |
| `purchases` | 74 | 67 | 7 | 7 |
| `reports` | 81 | 78 | 3 | 3 |
| `server_metrics` | 181 | 173 | 8 | 7 |

Summary: **PASS** — Silver matched 4,248 unique accepted records with zero
duplicate `event_id` values, every topic partitioned by `dt`, and no invalid
`dt` or `ingest_time` rows. Silver quarantine contained exactly one
`late:late_event_time` and one `validation:ingest_before_event`, both for
`session_events`. Kafka `dlq` contained 191 messages: 189 Bronze parse failures
plus the 2 Silver failures. The idempotent Silver rerun added no rows and kept
all six `_silver_stream_id` checkpoint identities unchanged; source topic
offsets were unchanged after the crafted publish, and all six Silver tables
have partition columns `["dt"]`.
