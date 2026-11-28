# AI Debug Pipeline - Architecture

2026-11-28

## Problem and goal

A failed QA request becomes a first-level root-cause analysis (RCA), with no manual log reading.

| | Today | With the pipeline |
| --- | --- | --- |
| Find the logs | Search by hand | All logs in ClickHouse, linked by `trace_id` |
| Repeated errors | Triaged each time | Grouped by fingerprint, one RCA |
| Root cause | Developer reads trace and code | LLM, with logs and product docs as context |

- Adoption: one dependency (`log-velocity`), a few properties, and a request filter that puts a new `trace_id` in MDC per request (without it, pooled threads share one id).
- Scope: Spring Boot services, QA and release. Not production.
- Every ticket is reviewed by a developer, who gives the final verdict.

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
        JAGENT["jira-agent<br/>poll RCAs without jira_id"]
        MCP["Jira MCP server"]
        GITMCP["Git MCP server<br/>source at commit_id"]
    end

    CH -- "unprocessed errors" --> ANALYZER
    CH -- "solved RCAs" --> INGESTOR
    CH -- "RCAs with jira_id = ''" --> JAGENT
    INGESTOR --> EMBED
    INGESTOR --> REDIS
    ANALYZER --> EMBED
    ANALYZER --> REDIS
    ANALYZER --> LLM
    ANALYZER --> GITMCP
    JAGENT --> LLM
    JAGENT --> MCP
    MCP --> JIRA["Jira"]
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

Runs every 30 s. Shows the path for a new fingerprint; reuse, failure and retry are in Data flow.

```mermaid
sequenceDiagram
    participant DA as debug-analyzer
    participant CH as ClickHouse
    participant EM as Embedding model
    participant VS as Redis (vector store)
    participant LLM as LLM
    participant GM as Git MCP server

    DA->>CH: poll PENDING errors
    CH-->>DA: error rows (with commit_id, branch)
    DA->>CH: RCA for fingerprint?
    CH-->>DA: none
    DA->>CH: request timeline by trace_id
    CH-->>DA: log lines
    DA->>EM: error text
    EM-->>DA: query vector
    DA->>VS: vector search in the application's index
    VS-->>DA: top chunks
    DA->>LLM: code agent: stack trace + Git tools
    loop up to N steps
        LLM-->>DA: tool call (read or search file)
        DA->>GM: file at commit_id
        GM-->>DA: file content
        DA->>LLM: tool result
    end
    LLM-->>DA: code findings
    DA->>LLM: debug agent: error + timeline + chunks + code findings
    LLM-->>DA: RCA
    DA->>CH: insert RCA into error_rca
    DA->>CH: mark row ANALYSED
```

### AI path: jira-agent

Polls `error_rca` for RCAs with `jira_id = ''`; one Jira bug per fingerprint. The LLM picks the Jira MCP tool and fills the bug from the RCA.

```mermaid
sequenceDiagram
    participant JA as jira-agent
    participant CH as ClickHouse
    participant LLM as LLM
    participant MCP as Jira MCP server
    participant J as Jira

    JA->>CH: poll error_rca FINAL with jira_id = ''
    CH-->>JA: RCA rows
    JA->>LLM: RCA + create-issue tool
    LLM-->>JA: tool call create issue
    JA->>MCP: create issue
    MCP->>J: create bug
    J-->>MCP: issue key
    MCP-->>JA: issue key
    JA->>CH: re-insert error_rca row with jira_id
```

- A failed Jira call leaves `jira_id = ''`, so the next poll retries it; the RCA is not recomputed.
- `error_rca` is a ReplacingMergeTree: setting `jira_id` is a re-insert with a newer `updated_at`, and reads use `FINAL`.

## Components

| Component | Type | Responsibility |
| --- | --- | --- |
| `log-velocity` | Spring Boot starter | Logback events to Kafka as JSON: ERROR to `error-logs`, rest to `app-logs`, keyed by `trace_id`; adds `commit_id` and `branch` from build info |
| Application | Spring Boot service | Business service whose errors are analysed; adds `log-velocity` and a per-request `trace_id` filter |
| Kafka + Kafka Connect | Message broker, connector runtime | Log topics; two ClickHouse sink connectors (standalone Connect) |
| ClickHouse | Columnar database | Logs, RCA dictionary |
| `debug-analyzer` | Spring Boot service | Polls errors, fingerprints, gathers context, calls the LLM |
| `knowledge-ingestor` | Spring Boot service | `POST /refresh`: embeds docs and solved RCAs into Redis |
| `jira-agent` | Spring Boot service | Polls RCAs without `jira_id`; creates the Jira bug through MCP; stores the key |
| Jira MCP server | MCP server | Exposes Jira issue creation as a tool |
| Git MCP server | MCP server | Exposes read and search of repository files at a commit as tools |
| Redis 8 | Vector store | Embedded knowledge, one index per application |
| Embedding model | Model API | Text to vector, for ingest and query |
| LLM | Model API | RCA reasoning |

## Data flow

```mermaid
flowchart TD
    FAIL["Request fails<br/>new trace_id in MDC"] --> ROW["ERROR row in error_logs<br/>debug_status PENDING"]
    ROW --> POLL["Analyzer polls PENDING every 30 s<br/>computes fingerprint"]
    POLL --> KNOWN{"RCA for fingerprint<br/>in error_rca?"}
    KNOWN -- "yes" --> REUSE["Reuse stored RCA<br/>no LLM call"]
    KNOWN -- "no" --> GATHER["Gather timeline + RAG"]
    GATHER --> CODE["Code agent<br/>source at commit_id via Git MCP"]
    CODE --> AGENT["Debug agent (LLM)"]
    AGENT -- "RCA ok" --> STORE["Insert RCA<br/>into error_rca"]
    CODE -- "call fails" --> FAILED["retry_count + 1"]
    AGENT -- "call fails" --> FAILED
    REUSE --> MARK["Mark the row<br/>fingerprint, ANALYSED"]
    STORE --> MARK
    FAILED --> LIMIT{"retry_count<br/>reached limit?"}
    LIMIT -- "no" --> RETRY["Row stays PENDING"]
    LIMIT -- "yes" --> GIVEUP["debug_status =<br/>DEBUG_FAILED"]
    RETRY -- "next poll" --> POLL
```

- `trace_id`: links all log lines of one request.
- Fingerprint: links all repeats of one error to one RCA.
- `error_rca` holds only solved RCAs; a row there means the fingerprint is analysed.
- The RCA is inserted before the row is marked. A crash in between reuses the RCA on the next poll; a crash before the insert leaves the row `PENDING`.
- A failed LLM call in either agent counts as one failed attempt.
- Retries are counted per row in `error_logs.retry_count`. At the configured limit (`debug-analyzer` property) the row is set to `DEBUG_FAILED` and no longer polled.
- Within one poll, a fingerprint that failed is skipped for its other rows.
- Poll condition: `debug_status = 'PENDING'`.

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
        String commit_id "from build info"
        LowCardinality branch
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
        String commit_id "from build info"
        LowCardinality branch
        String log_details "JSON"
        String fingerprint "set when processed"
        UInt8 retry_count "DEFAULT 0"
        LowCardinality debug_status "PENDING, ANALYSED, DEBUG_FAILED"
    }
    error_rca {
        String fingerprint PK
        LowCardinality application
        String exception_class
        String rca "JSON"
        String jira_id "empty until the bug exists"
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
| `general_logs` | Connect (`app-logs`) | trace_id, timestamp, sequence_number, commit_id, branch, log_details | MergeTree, 3 days |
| `error_logs` | Connect (`error-logs`) | same + `fingerprint`, `retry_count`, `debug_status` | MergeTree, 14 days, lightweight UPDATE |
| `error_rca` | debug-analyzer (on success); jira-agent (`jira_id`) | fingerprint, application, exception_class, rca, jira_id | ReplacingMergeTree, one row per fingerprint |
| Redis `<application>-kb` | knowledge-ingestor | chunk, 768-dim vector, source_id, section, application | Vector index |

- `timestamp` is `DateTime('Asia/Kolkata')`: apps log IST without an offset.

## AI design

| Step | Model | Note |
| --- | --- | --- |
| Code agent | Mid-size LLM | Many tool calls, mid cost |
| Debug agent (RCA) | Large reasoning LLM | One call per new fingerprint |
| Embeddings | Embedding model, 768 dims (to verify on first call) | Same model for ingest and query |
| Log summary, long timelines only (planned) | Small, fast LLM | Cheap |

- Model names are set per step in `application.yaml`.
- Fingerprint: application + root exception class + top app frames, no line numbers.
- Context: request timeline by `trace_id`, trimmed stack trace, top Redis chunks, code findings.
- Code agent: reads and searches the source at the error row's `commit_id` (falls back to `branch`) through Git MCP tools, read-only, up to N steps. Repo per application: config map in `debug-analyzer`.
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
| `log-velocity` | Done, except `commit_id` and `branch` (designed, not built) | Logs reach Kafka with `trace_id` |
| Connect → ClickHouse | Done | Row counts match Kafka; IST timestamps correct |
| ClickHouse schema | Done, except `commit_id`, `branch`, `retry_count`, `debug_status`, `jira_id` (in DDL, not on the live tables) | Lightweight UPDATE tested |
| `knowledge-ingestor` | Built | Index, chunking, delete work; embedding blocked on model API billing |
| `debug-analyzer` | Poller coded | Not run |
| `jira-agent` | Designed | — |

Next:

1. Model API billing; ingest the application's knowledge doc.
2. `log-velocity`: send `commit_id` and `branch`.
3. Analyzer: parse, fingerprint, write `error_rca`, mark the row; retry count and `DEBUG_FAILED`.
4. Gather timeline + RAG; code agent; debug agent; store the RCA.
5. `jira-agent`; evaluate on the application's errors.

## Risks

| Risk | Mitigation |
| --- | --- |
| Fingerprint too coarse or too fine | Test on real errors |
| Logs only, no argument capture | Good log lines; confidence in the ticket; developer review |
| Stale RCA after a fix: a regression reuses the old RCA | Known limitation; later, a `resolved_at` set when the Jira bug closes |
| Unmasked QA logs sent to the model API | QA only; masking later |
| Single analyzer instance | Accepted for the demo |
| Demo passwords, open ports | Restrict firewall before wider use |
| Build without Git info: empty `commit_id` | Code agent falls back to `branch`, else skips the code step |
| Jira MCP server needs a non-interactive login | API token in the MCP server's config (to verify) |
