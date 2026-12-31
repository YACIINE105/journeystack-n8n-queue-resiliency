# JourneyStack n8n Queue Mode Architecture Diagram

This diagram illustrates the decoupled, zero-SPOF n8n production architecture defined in [docker-compose-queue-mode.yaml](../docker-compose-queue-mode.yaml), including persistent Redis Bull queueing, horizontally scaled `n8n-worker` execution, PostgreSQL durability, 24-hour Human-in-the-Loop (HITL) timeout escalation, and the 3-retry Dead Letter Queue (DLQ) fallback pipeline.

```mermaid
flowchart LR
    subgraph Ingress["External Triggers and Callbacks"]
        WH["Booking and Inventory Webhooks (Amadeus, Expedia, Booking.com, Zendesk)"]
        MGR["Manager Approval Callback Webhook"]
    end

    subgraph ControlPlane["Ingress and Control Plane"]
        MAIN["n8n Main Node (EXECUTIONS_MODE=queue, Webhooks + UI + Healthcheck)"]
    end

    subgraph Broker["Durable Message Broker"]
        REDIS["Redis 7 Bull Queue (AOF everysec, noeviction, Persistent Volume)"]
    end

    subgraph WorkerPool["Horizontally Scaled Execution Plane"]
        W1["n8n-worker Replica 1 (concurrency=10)"]
        W2["n8n-worker Replica 2 (concurrency=10)"]
        WN["n8n-worker Replica N (autoscaled)"]
    end

    subgraph Persistence["PostgreSQL 16 Persistence Layer"]
        PG_CORE["n8n Core Tables (Workflows, Credentials, Executions, Wait State)"]
        PG_DLQ["n8n_dead_letter_queue Table (Failed Payloads and Replay Status)"]
    end

    subgraph Resiliency["HITL Escalation and DLQ Recovery"]
        WAIT["Wait for Human Approval Node (24h Timeout Window)"]
        ESC["Escalation Webhook -> Slack and PagerDuty On-Call"]
        RETRY["Retry Policy (3 Attempts: 5s, 25s, 125s Backoff)"]
        ERR_WF["Global Error Trigger Workflow (DLQ Writer)"]
        REPLAY["Scheduled or Manual DLQ Replay Workflow"]
    end

    WH -->|"HTTPS POST"| MAIN
    MGR -->|"Resume Callback"| MAIN
    MAIN -->|"Enqueue Job ID"| REDIS
    MAIN -->|"Read and Write Metadata"| PG_CORE

    REDIS -->|"Pop Jobs"| W1
    REDIS -->|"Pop Jobs"| W2
    REDIS -->|"Pop Jobs"| WN

    W1 -->|"Persist Progress and State"| PG_CORE
    W2 -->|"Persist Progress and State"| PG_CORE
    WN -->|"Persist Progress and State"| PG_CORE

    W1 -->|"HITL Sleep State"| WAIT
    WAIT -->|"Manager Approves or Rejects <= 24h"| PG_CORE
    WAIT -->|"24h Timeout Edge Triggered"| ESC

    W1 -->|"Transient Error"| RETRY
    W2 -->|"Transient Error"| RETRY
    RETRY -->|"Retry <= 3 Times"| REDIS
    RETRY -->|"Exhausted After 3 Retries"| ERR_WF
    ERR_WF -->|"INSERT Failed Payload"| PG_DLQ
    PG_DLQ -->|"Batch Replay (SKIP LOCKED)"| REPLAY
    REPLAY -->|"Re-enqueue to Main/Redis"| REDIS
```

## Key Architectural Flows

1. **Decoupled Webhook Ingestion**: `n8n` main handles HTTP webhook termination and immediately pushes execution job references into Redis (`EXECUTIONS_MODE=queue`), preventing event loop blocking and heap exhaustion during traffic surges.
2. **Broker-Backed Worker Scaling**: `n8n-worker` replicas pull jobs from Redis Bull queues with `--concurrency=10`. If a worker crashes or restarts, unacknowledged jobs are reclaimed automatically by healthy workers after the Bull lock timeout rather than dropped from memory.
3. **Durable HITL State & 24h Escalation**: Wait node state is persisted in PostgreSQL (`EXECUTIONS_DATA_SAVE_ON_PROGRESS=true`). If a manager does not respond within 24 hours, the Wait node timeout edge dispatches an escalation webhook to Slack and PagerDuty.
4. **3-Retry Isolation & PostgreSQL DLQ**: Transient downstream failures (e.g., `Amadeus API Sync` or `OpenAI Chat`) undergo 3 exponential backoff retries. Exhausted executions trigger the Global Error Workflow, which persists the full payload and failure context into `n8n_dead_letter_queue` for controlled replay.
