# Debug Pipeline

Environment setup for the AI debugging agent: when a Spring Boot service logs an error, the logs flow to ClickHouse and the analyzer produces a root-cause analysis with Gemini.

## Flow

```
Spring Boot app + log-velocity
   |-- logs below ERROR --> Kafka topic app-logs   --> Kafka Connect --> ClickHouse general_logs
   |-- ERROR logs -------> Kafka topic error-logs  --> Kafka Connect --> ClickHouse error_logs
                                                                            |
debug-analyzer: polls error_logs (fingerprint = '') --> fingerprint --> error_rca lookup --> Gemini RCA
```

## Repos

| Repo | Purpose |
|---|---|
| `debug-pipeline` | This repo. ClickHouse DDL and Kafka Connect setup |
| `log-velocity` | Spring Boot starter that sends Logback events to Kafka |
| `debug-analyzer` | Polls ClickHouse, fingerprints errors, runs the RCA agent |
| `cmd` | Generic setup guides for Kafka, ClickHouse and Redis |

## Files

| File | Content |
|---|---|
| `clickhouse-ddl.sql` | Database `debug_pipeline`, user, tables `general_logs`, `error_logs`, `error_rca` |
| `kafka-connect-setup.md` | ClickHouse sink plugin and the two connectors |

## Setup Order

1. Kafka (Confluent 7.7, KRaft): `cmd` → Setup → Kafka
2. ClickHouse: `cmd` → Setup → ClickHouse
3. Run `clickhouse-ddl.sql` as `default`
4. Kafka Connect connectors: `kafka-connect-setup.md`
5. Redis: `cmd` → Setup → Redis
6. Add `log-velocity` to the application, then start `debug-analyzer`
