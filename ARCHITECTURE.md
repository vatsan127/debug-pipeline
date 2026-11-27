# AI Debug Pipeline - Architecture

2026-11-27

## Problem and goal

A failed QA request becomes a first-level root-cause analysis (RCA), with no manual log reading.

| | Today | With the pipeline |
| --- | --- | --- |
| Find the logs | Search by hand | All logs in ClickHouse, linked by transaction id |
| Repeated errors | Triaged each time | Grouped by fingerprint, one RCA |
| Root cause | Developer reads trace and code | Gemini, with logs and product docs as context |

- Adoption: one dependency (`log-velocity`), a few properties, and a request filter that puts a new `trace_id` in MDC per request (without it, pooled threads share one id).
- Scope: Spring Boot services, QA and release. Not production.

## Architecture overview

```mermaid
flowchart LR
    subgraph DATA["Data path"]
        APP["Application<br/>+ log-velocity"] --> KAFKA["Kafka<br/>app-logs, error-logs"]
        KAFKA --> CONNECT["Kafka Connect<br/>2 ClickHouse sinks"]
        CONNECT --> CH[("ClickHouse<br/>general_logs, error_logs<br/>error_rca")]
    end

    subgraph AI["AI path"]
        ANALYZER["debug-analyzer<br/>poll, fingerprint, RCA"]
        INGESTOR["knowledge-ingestor<br/>POST /refresh: docs + RCAs"]
        EMBED["Embedding model<br/>gemini-embedding-001"]
        REDIS[("Redis 8<br/>vector index per project")]
        LLM["LLM<br/>gemini-4-argon"]
    end

    CH -- "unprocessed errors" --> ANALYZER
    INGESTOR <-- "chunk text in, vector out" --> EMBED
    INGESTOR -- "store chunk + vector" --> REDIS
    ANALYZER <-- "error text in, vector out" --> EMBED
    ANALYZER <-- "vector search, top chunks" --> REDIS
    ANALYZER <-- "context in, RCA out" --> LLM
```

- Data path: no custom code after the starter.
- AI path: the apps call the embedding model, Redis and the LLM; the models never call Redis.

## Components

| Component | Type | Responsibility |
| --- | --- | --- |
| `log-velocity` | Spring Boot starter | Logback events to Kafka as JSON: ERROR to `error-logs`, rest to `app-logs`, keyed by trace id |
| Application | Spring Boot service | Business service whose errors are analysed; adds `log-velocity` and a per-request `trace_id` filter |
| Kafka + Kafka Connect | Confluent 7.7, standalone Connect | Log topics; two ClickHouse sinks |
| ClickHouse | Columnar database | Logs, RCA dictionary |
| `debug-analyzer` | Spring Boot service | Polls errors, fingerprints, gathers context, calls Gemini |
| `knowledge-ingestor` | Spring Boot service | `POST /refresh`: embeds docs and solved RCAs into Redis |
| Redis 8 | Vector store | Embedded knowledge, one index per project |
| Gemini | LLM + embeddings | RCA and `gemini-embedding-001` vectors |

## Data flow

```mermaid
flowchart TD
    FAIL["Request fails<br/>trnx id = trace_id in MDC"] --> ROW["ERROR row in error_logs<br/>fingerprint empty"]
    ROW --> POLL["Analyzer polls every 30 s<br/>computes fingerprint"]
    POLL --> KNOWN{"error_rca status<br/>ANALYSED?"}
    KNOWN -- "yes" --> REUSE["Reuse stored RCA<br/>no Gemini call"]
    KNOWN -- "no / missing / NEW / FAILED" --> GATHER["Upsert NEW in error_rca<br/>gather timeline + RAG"]
    GATHER --> GEMINI["Gemini debug agent"]
    GEMINI -- "RCA ok" --> STORE["Store RCA<br/>status ANALYSED"]
    GEMINI -- "call fails" --> FAILED["Status FAILED<br/>retry_count + 1"]
    REUSE --> MARK["Mark the row<br/>UPDATE fingerprint"]
    STORE --> MARK
    FAILED --> LIMIT{"retry_count<br/>reached limit?"}
    LIMIT -- "no" --> RETRY["Row left unmarked"]
    LIMIT -- "yes" --> GIVEUP["debug_status =<br/>DEBUG_FAILED"]
    RETRY -. "retried next poll" .-> POLL
```

- Transaction id: links all log lines of one request.
- Fingerprint: links all repeats of one error to one RCA.
- Only an `ANALYSED` RCA is reused. A crash or failed call leaves the row unmarked, so the next poll retries it.
- Retries are counted per row in `error_logs.retry_count`. At the configured limit (`debug-analyzer` property) the row is set to `DEBUG_FAILED` and no longer polled.
- Poll condition: `fingerprint = '' AND debug_status = ''`.

## Data model

Database `debug_pipeline`, plus one Redis index per project.

```mermaid
erDiagram
    general_logs {
        String thread_name
        LowCardinality application
        LowCardinality instance_name
        LowCardinality log_level
        DateTime timestamp "Asia/Kolkata"
        UInt64 sequence_number
        String trace_id
        String log_details "JSON"
    }
    error_logs {
        String thread_name
        LowCardinality application
        LowCardinality instance_name
        LowCardinality log_level
        DateTime timestamp "Asia/Kolkata"
        UInt64 sequence_number
        String trace_id
        String log_details "JSON"
        String fingerprint "empty until analysed"
        UInt8 retry_count "DEFAULT 0"
        LowCardinality debug_status "empty or DEBUG_FAILED"
    }
    error_rca {
        String fingerprint PK
        LowCardinality application
        String exception_class
        LowCardinality status
        String rca
        DateTime created_at
        DateTime updated_at "version"
    }
    general_logs }o--o{ error_logs : "same request (trace_id)"
    error_logs }o--o| error_rca : "fingerprint"
```

- Links are by value; ClickHouse has no foreign keys.
- `LowCardinality` = `LowCardinality(String)`.

| Store | Written by | Key columns | Engine / retention |
| --- | --- | --- | --- |
| `general_logs` | Connect (`app-logs`) | trace_id, timestamp, sequence_number, log_details | MergeTree, 3 days |
| `error_logs` | Connect (`error-logs`) | same + `fingerprint`, `retry_count`, `debug_status` | MergeTree, 14 days, lightweight UPDATE |
| `error_rca` | debug-analyzer | fingerprint, application, exception_class, status, rca | ReplacingMergeTree, one row per fingerprint |
| Redis `<project>-kb` | knowledge-ingestor | chunk, 768-dim vector, source_id, section, application | Vector index |

- `timestamp` is `DateTime('Asia/Kolkata')`: apps log IST without an offset.

## AI design

| Step | Model | Note |
| --- | --- | --- |
| Log summary (long timelines only) | `gemini-3.5-flash-lite` | Cheap |
| Code agent | `gemini-3.8-flash` | Many calls, mid cost |
| Debug agent (RCA) | `gemini-4-argon` | One call per new fingerprint |
| Fallback (low confidence) | `gemini-4-carbon` | Retries only |
| Embeddings | `gemini-embedding-001`, 768 dims | Same model for ingest and query |

- Fingerprint: application + root exception class + top app frames, no line numbers.
- Context: request timeline by trace id, trimmed stack trace, top Redis chunks.
- RAG ingest: `{type: FILE | DB, source, index, metadata}`. File: one chunk per section. Table: one chunk per row. A refresh replaces the source's chunks.
- Output: title, summary, root cause, evidence, fix, confidence, stored in `error_rca`.

## Tech stack

| Layer | Choice | Version |
| --- | --- | --- |
| Services | Java, Spring Boot | 21; 4.1.2 (starter), 4.2.0 (apps) |
| AI | Spring AI, Google GenAI client | 2.1.0, 1.73.0 |
| Messaging | Confluent Platform | 7.7.0 |
| Sink | ClickHouse Kafka connector | 1.7.0 |
| Database | ClickHouse, JDBC driver | 26.10.3.7, 0.11.2 |
| Vector store | Redis Open Source | 8.10.3 |

| VM (GCP, e2-medium) | Runs | Port |
| --- | --- | --- |
| kafka-vm | Kafka, Connect, Schema Registry | 9092 |
| clickhouse-vm | ClickHouse | 8123 |
| redis-stack | Redis | 6379 |

## Status

| Area | Status | Verified |
| --- | --- | --- |
| `log-velocity` | Done | Logs reach Kafka with trace id |
| Connect → ClickHouse | Done | Row counts match Kafka; IST timestamps correct |
| ClickHouse schema | Done | Lightweight UPDATE tested |
| `knowledge-ingestor` | Built | Index, chunking, delete work; embedding blocked on Gemini billing |
| `debug-analyzer` | Coded | Not run |

Next:

1. Gemini prepay; ingest the application's knowledge doc.
2. Analyzer: parse, fingerprint, write `error_rca`, mark the row.
3. Gather timeline + RAG; call the debug agent; store the RCA.
4. Evaluate on the application's errors; then code agent and Jira.

## Risks

| Risk | Mitigation |
| --- | --- |
| Fingerprint too coarse or too fine | Test on real errors |
| Logs only, no argument capture | Good log lines; confidence score |
| Stale RCA after a fix | `RESOLVED` status per fingerprint |
| Unmasked QA logs sent to Gemini | QA only; masking later |
| Single analyzer instance | Accepted for the demo |
| Demo passwords, open ports | Restrict firewall before wider use |
| No `commit_id` sent | Code agent cannot pin the deployed commit |
