# Real-Time IoT Ingestion Pipeline with Schema Drift Handling

Consumes JSON telemetry from a message queue, resolves each message against a
versioned schema registry, normalises it into one canonical record, and loads
micro-batches into a warehouse, with alerts for schema changes and bad data.

```
Kafka topic ──► Source ──► json.loads ──► SchemaRegistry.resolve ──► Transformer ──► micro-batch ──► Warehouse
 (or in-memory)                │                  │                  (cast/validate/    │   │            │
                               ▼                  ▼                   enrich)           │   └─ commit offsets after write
                         dead_letter ◄── SchemaMismatch / DataQualityError ◄────────────┘
                               └──► Monitor ──► log + pipeline_alerts table
```

## Run
```bash
python main.py                      # self-contained demo (no broker needed)
python -m unittest -v               # 7 tests
pip install -r requirements.txt && python main.py --source kafka   # real Kafka (topic iot.telemetry)
```

## Schema drift strategy (`schema.py`)
| Drift type | Example | Behaviour |
|---|---|---|
| **New format version** | firmware 3.x nests readings, renames `device_id`→`deviceId`, epoch ms | Add a `SchemaVersion`; no code change, no downtime |
| **Additive** | new `signal_dbm` field | Accepted; stored as JSON in `extras`; one WARNING alert per new field set |
| **Breaking** | required field removed | Dead-lettered with reason; ERROR alert (deduplicated) |

*Compatibility mode:* backward-compatible additive. Registration rejects any version that does
not map the required canonical fields, so the warehouse schema never breaks.

## Transform (`transform.py`)
- **Normalisation:** all versions → `device_id, event_ts (UTC ISO), temperature_c, humidity_pct, battery_pct, firmware_version`
- **Type casting:** strings→float, epoch s / epoch ms / ISO → UTC, °F/K → °C
- **Validation:** ranges, null required fields, future timestamps, NaN
- **Enrichment:** `schema_version`, `device_region`, `heat_alert`, `ingested_at`, `extras`

## Fault tolerance
- Offsets are committed only **after** the batch is written (at-least-once).
- Sink upserts on `(device_id, event_ts)` → duplicates/replays are harmless (effectively exactly-once).
- Flush retries with exponential backoff; SIGINT/SIGTERM flush the in-flight batch before exit.
- Bad messages never stop the stream; they go to `dead_letter` with the raw payload for replay.

## Monitoring (`monitoring.py`)
Counters (per schema version, drifted, failed by kind) plus alerts: `schema_version_change` (INFO),
`schema_drift` (WARNING), `breaking_schema_change` (ERROR), `failure_rate` (CRITICAL when >20% of the last 50
records fail, with a recovery alert). Alerts go to the log and the `pipeline_alerts` table; pass any
callable to `Monitor(on_alert=...)` to route to Slack/PagerDuty.

## Production notes
Swap `SQLiteWarehouse` for Snowflake/BigQuery/Delta (same three methods); for Kinesis implement the
`Source` protocol (4 methods); load `SchemaVersion`s from a registry service instead of `default_registry()`.
