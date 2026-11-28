# Debug Pipeline

Master repo for the AI debugging pipeline: when a Spring Boot service logs an error, its logs flow to ClickHouse and the analyzer produces a root-cause analysis with Gemini.

## Flow

```
offer-engine (demo app) + log-velocity
   |-- logs below ERROR --> Kafka topic app-logs   --> Kafka Connect --> ClickHouse general_logs
   |-- ERROR logs -------> Kafka topic error-logs  --> Kafka Connect --> ClickHouse error_logs
                                                                            |
debug-analyzer: polls error_logs (debug_status = 'PENDING') --> fingerprint --> error_rca lookup --> LLM RCA
               success: insert error_rca, row ANALYSED; failure: retry_count + 1, at the limit DEBUG_FAILED
```

## Repos

| Repo | Purpose |
|---|---|
| `debug-pipeline` | This repo. Architecture, ClickHouse DDL and Kafka Connect setup |
| `log-velocity` | Spring Boot starter that sends Logback events to Kafka |
| `offer-engine` | Demo app. `GET /offers/available?customerId=<id>` picks a random campaign, segment and offer, and saves it to `offer_allocation` |
| `debug-analyzer` | Polls ClickHouse, fingerprints errors, runs the RCA agent |
| `cmd` | Generic setup guides for Kafka, ClickHouse and Redis |

## Files

| File | Content |
|---|---|
| `clickhouse-ddl.sql` | Database `debug_pipeline`, user, tables `general_logs`, `error_logs`, `error_rca` |
| `kafka-connect-setup.md` | ClickHouse sink plugin and the two connectors |

`offer_allocation` is created by `offer-engine/clickhouse-ddl.sql` in the same `debug_pipeline` database.

## Setup Order

1. Kafka (Confluent 7.7, KRaft): `cmd` → Setup → Kafka
2. ClickHouse: `cmd` → Setup → ClickHouse
3. Run `clickhouse-ddl.sql` as `default`
4. Run `offer-engine/clickhouse-ddl.sql` as `default`
5. Kafka Connect connectors: `kafka-connect-setup.md`
6. Redis: `cmd` → Setup → Redis
7. Start `offer-engine` and `debug-analyzer`
