# AI Debug Pipeline - Architecture

2026-11-27

## Problem and goal

A failed QA request becomes a first-level root-cause analysis (RCA), with no manual log reading.

| | Today | With the pipeline |
| --- | --- | --- |
| Find the logs | Search by hand | All logs in ClickHouse, linked by transaction id |
| Repeated errors | Triaged each time | Grouped by fingerprint, one RCA |
| Root cause | Developer reads trace and code | Gemini, with logs and product docs as context |

- Adoption: one dependency (`log-velocity`) and a few properties.
- Scope: Spring Boot services, QA and release. Not production.

## Architecture overview

```mermaid
flowchart LR
    subgraph DATA["Data path"]
        APP["Application<br/>+ log-velocity"] --> KAFKA["Kafka<br/>app-logs, error-logs"]
        KAFKA --> CONNECT["Kafka Connect<br/>2 ClickHouse sinks"]
        CONNECT --> CH[("ClickHouse<br/>general_logs, error_logs<br/>error_rca, offer_allocation")]
    end

    subgraph AI["AI path"]
        ANALYZER["debug-analyzer<br/>poll, fingerprint, RCA"]
        GEMINI["Gemini<br/>RCA + embeddings"]
        REDIS[("Redis 8<br/>vector index per project")]
        INGESTOR["knowledge-ingestor<br/>POST /refresh: docs + RCAs"]
    end

    CH -- "unprocessed errors" --> ANALYZER
    ANALYZER <-- "context in, RCA out" --> GEMINI
    ANALYZER -- "retrieve top chunks" --> REDIS
    INGESTOR -- "store chunks" --> REDIS
    INGESTOR -- "embed" --> GEMINI
```

- Data path: no custom code after the starter.
- AI path: reads only ClickHouse and Redis.

## Components

| Component | Type | Responsibility |
| --- | --- | --- |
| `log-velocity` | Spring Boot starter | Logback events to Kafka as JSON: ERROR to `error-logs`, rest to `app-logs`, keyed by trace id |
| Application | Spring Boot service | Business service whose errors are analysed; adds `log-velocity` |
| Kafka + Kafka Connect | Confluent 7.7, standalone Connect | Log topics; two ClickHouse sinks |
| ClickHouse | Columnar database | Logs, RCA dictionary, app data |
| `debug-analyzer` | Spring Boot service | Polls errors, fingerprints, gathers context, calls Gemini |
| `knowledge-ingestor` | Spring Boot service | `POST /refresh`: embeds docs and solved RCAs into Redis |
| Redis 8 | Vector store | Embedded knowledge, one index per project |
| Gemini | LLM + embeddings | RCA and `gemini-embedding-001` vectors |

## Data flow

```mermaid
flowchart TD
    FAIL["Request fails<br/>trnx id = trace_id in MDC"] --> ROW["ERROR row in error_logs<br/>fingerprint empty"]
    ROW --> POLL["Analyzer polls every 30 s<br/>computes fingerprint"]
    POLL --> KNOWN{"Fingerprint in<br/>error_rca?"}
    KNOWN -- "yes" --> REUSE["Reuse stored RCA<br/>no Gemini call"]
    KNOWN -- "no" --> GATHER["Insert NEW in error_rca<br/>gather timeline + RAG"]
    GATHER --> GEMINI["Gemini debug agent<br/>store RCA, ANALYSED"]
    REUSE --> MARK["Mark the row<br/>UPDATE fingerprint"]
    GEMINI --> MARK
```

- Transaction id: links all log lines of one request.
- Fingerprint: links all repeats of one error to one RCA.
- The row is marked last, so a crash never leaves an error marked but unanalysed.

## Data model

Database `debug_pipeline`, plus one Redis index per project.

| Store | Written by | Key columns | Engine / retention |
| --- | --- | --- | --- |
| `general_logs` | Connect (`app-logs`) | trace_id, timestamp, sequence_number, log_details | MergeTree, 3 days |
| `error_logs` | Connect (`error-logs`) | same + `fingerprint` | MergeTree, 14 days, lightweight UPDATE |
| `error_rca` | debug-analyzer | fingerprint, application, exception_class, status, rca | ReplacingMergeTree, one row per fingerprint |
| `offer_allocation` | Application | trnx_id, customer_id, campaign/segment/offer ids, response | MergeTree |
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
| Application | Done | Only 5xx reach `error_logs`, with customer id |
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
