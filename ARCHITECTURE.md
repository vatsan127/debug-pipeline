# AI Debug Pipeline - Architecture

2026-11-27

## Problem and goal

A failed QA request becomes a first-level root-cause analysis (RCA), with no manual log reading.

| | Today | With the pipeline |
| --- | --- | --- |
| Find the logs | Search by hand | All logs in ClickHouse, linked by `trace_id` |
| Repeated errors | Triaged each time | Grouped by fingerprint, one RCA |
| Root cause | Developer reads trace and code | LLM, with logs and product docs as context |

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
        EMBED["Embedding model"]
        REDIS[("Redis 8<br/>vector index per application")]
        LLM["LLM"]
    end

    CH -- "unprocessed errors" --> ANALYZER
    CH -- "solved RCAs" --> INGESTOR
    INGESTOR --> EMBED
    INGESTOR --> REDIS
    ANALYZER --> EMBED
    ANALYZER --> REDIS
    ANALYZER --> LLM
```

- Data path: no custom code after the starter.
- AI path: the apps call the embedding model, Redis and the LLM; the models never call Redis. Call order per app below.

### AI path: knowledge-ingestor

Runs on `POST /refresh`. File sources are read from disk; DB sources from ClickHouse.

```mermaid
sequenceDiagram
    participant KI as knowledge-ingestor
    participant CH as ClickHouse
    participant EM as Embedding model
    participant VS as Redis (vector store)

    opt DB source
        KI->>CH: solved RCAs (DB refresh)
        CH-->>KI: error_rca rows
    end
    KI->>VS: delete old chunks of this source
    KI->>EM: chunk text
    EM-->>KI: vector
    KI->>VS: store chunk + vector
```

### AI path: debug-analyzer

Runs every 30 s. Shows a new fingerprint; reuse, failure and retry are in Data flow.

```mermaid
sequenceDiagram
    participant DA as debug-analyzer
    participant CH as ClickHouse
    participant EM as Embedding model
    participant VS as Redis (vector store)
    participant LLM as LLM

    DA->>CH: poll unprocessed errors
    CH-->>DA: error rows
    DA->>CH: error_rca status for fingerprint
    CH-->>DA: missing / NEW / FAILED
    DA->>CH: upsert NEW in error_rca
    DA->>CH: request timeline by trace_id
    CH-->>DA: log lines
    DA->>EM: error text
    EM-->>DA: query vector
    DA->>VS: vector search in the application's index
    VS-->>DA: top chunks
    DA->>LLM: error + timeline + chunks
    LLM-->>DA: RCA
    DA->>CH: store RCA (ANALYSED), mark row
```

## Components

| Component | Type | Responsibility |
| --- | --- | --- |
| `log-velocity` | Spring Boot starter | Logback events to Kafka as JSON: ERROR to `error-logs`, rest to `app-logs`, keyed by `trace_id` |
| Application | Spring Boot service | Business service whose errors are analysed; adds `log-velocity` and a per-request `trace_id` filter |
| Kafka + Kafka Connect | Confluent 7.7, standalone Connect | Log topics; two ClickHouse sinks |
| ClickHouse | Columnar database | Logs, RCA dictionary |
| `debug-analyzer` | Spring Boot service | Polls errors, fingerprints, gathers context, calls the LLM |
| `knowledge-ingestor` | Spring Boot service | `POST /refresh`: embeds docs and solved RCAs into Redis |
| Redis 8 | Vector store | Embedded knowledge, one index per application |
| Embedding model | Model API | Text to vector, for ingest and query |
| LLM | Model API | RCA reasoning |

## Data flow

```mermaid
flowchart TD
    FAIL["Request fails<br/>new trace_id in MDC"] --> ROW["ERROR row in error_logs<br/>fingerprint empty"]
    ROW --> POLL["Analyzer polls every 30 s<br/>computes fingerprint"]
    POLL --> KNOWN{"error_rca status<br/>ANALYSED?"}
    KNOWN -- "yes" --> REUSE["Reuse stored RCA<br/>no LLM call"]
    KNOWN -- "missing / NEW / FAILED" --> GATHER["Upsert NEW in error_rca<br/>gather timeline + RAG"]
    GATHER --> AGENT["LLM debug agent"]
    AGENT -- "RCA ok" --> STORE["Store RCA<br/>status ANALYSED"]
    AGENT -. "low confidence (planned)" .-> FALLBACK["Fallback: largest LLM"]
    FALLBACK -.-> STORE
    AGENT -- "call fails" --> FAILED["Status FAILED<br/>retry_count + 1"]
    REUSE --> MARK["Mark the row<br/>UPDATE fingerprint"]
    STORE --> MARK
    FAILED --> LIMIT{"retry_count<br/>reached limit?"}
    LIMIT -- "no" --> RETRY["Row left unmarked"]
    LIMIT -- "yes" --> GIVEUP["debug_status =<br/>DEBUG_FAILED"]
    RETRY -. "retried next poll" .-> POLL
```

- `trace_id`: links all log lines of one request.
- Fingerprint: links all repeats of one error to one RCA.
- Only an `ANALYSED` RCA is reused. A crash or failed call leaves the row unmarked, so the next poll retries it.
- Retries are counted per row in `error_logs.retry_count`. At the configured limit (`debug-analyzer` property) the row is set to `DEBUG_FAILED` and no longer polled.
- Poll condition: `fingerprint = '' AND debug_status = ''`.
- Dotted path: planned, not built.

## Data model

Database `debug_pipeline`, plus one Redis index per application.

```mermaid
erDiagram
    direction LR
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

| Store | Written by | Main columns | Engine / retention |
| --- | --- | --- | --- |
| `general_logs` | Connect (`app-logs`) | trace_id, timestamp, sequence_number, log_details | MergeTree, 3 days |
| `error_logs` | Connect (`error-logs`) | same + `fingerprint`, `retry_count`, `debug_status` | MergeTree, 14 days, lightweight UPDATE |
| `error_rca` | debug-analyzer | fingerprint, application, exception_class, status, rca | ReplacingMergeTree, one row per fingerprint |
| Redis `<application>-kb` | knowledge-ingestor | chunk, 768-dim vector, source_id, section, application | Vector index |

- `timestamp` is `DateTime('Asia/Kolkata')`: apps log IST without an offset.

## AI design

| Step | Model | Note |
| --- | --- | --- |
| Debug agent (RCA) | Large reasoning LLM | One call per new fingerprint |
| Embeddings | Embedding model, 768 dims (to verify on first call) | Same model for ingest and query |
| Log summary, long timelines only (planned) | Small, fast LLM | Cheap |
| Code agent (planned) | Mid-size LLM | Many calls, mid cost |
| Fallback on low confidence (planned) | Largest LLM | Second opinion only |

- Model names are set per step in `application.yaml`.
- Fingerprint: application + root exception class + top app frames, no line numbers.
- Context: request timeline by `trace_id`, trimmed stack trace, top Redis chunks.
- RAG ingest: `{type: FILE | DB, source, index, metadata}`. File: one chunk per section. Table: one chunk per row. A refresh replaces the source's chunks.
- RAG index: one per application, named `<application>-kb`. The analyzer searches the index of the failing row's `application`.
- Output: title, summary, root cause, evidence, fix, confidence, stored as JSON in `error_rca.rca`.

## Tech stack

| Layer | Choice | Version |
| --- | --- | --- |
| Services | Java, Spring Boot | 21; 4.1.2 (starter), 4.2.0 (apps) |
| AI | Spring AI | |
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
| `log-velocity` | Done | Logs reach Kafka with `trace_id` |
| Connect → ClickHouse | Done | Row counts match Kafka; IST timestamps correct |
| ClickHouse schema | Done, except `retry_count` and `debug_status` (in DDL, not yet on the live table) | Lightweight UPDATE tested |
| `knowledge-ingestor` | Built | Index, chunking, delete work; embedding blocked on model API billing |
| `debug-analyzer` | Coded | Not run |

Next:

1. Model API billing; ingest the application's knowledge doc.
2. Analyzer: parse, fingerprint, write `error_rca`, mark the row; retry count and `DEBUG_FAILED`.
3. Gather timeline + RAG; call the debug agent; store the RCA.
4. Evaluate on the application's errors; then code agent and Jira.

## Risks

| Risk | Mitigation |
| --- | --- |
| Fingerprint too coarse or too fine | Test on real errors |
| Logs only, no argument capture | Good log lines; confidence score |
| Stale RCA after a fix | `RESOLVED` status per fingerprint |
| Unmasked QA logs sent to the model API | QA only; masking later |
| Single analyzer instance | Accepted for the demo |
| Demo passwords, open ports | Restrict firewall before wider use |
| No `commit_id` sent | Code agent cannot pin the deployed commit |
