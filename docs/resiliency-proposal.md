# Technical Proposal: Resilient n8n Queue Mode & Workflow Recovery Architecture

**To:** Chief Technology Officer; Mateo Silva, DevOps Lead  
**From:** Platform Engineering  
**Date:** November 2023  
**Subject:** Post-Incident Root Cause Analysis and Migration to Decoupled n8n Queue Mode

---

## 1. Executive Summary

During the recent weekend booking surge (`2023-11-18`), JourneyStack's production n8n instance suffered a heap out-of-memory (OOM) crash that dropped incoming partner webhooks, permanently erased 542 in-flight and queued jobs, and severed 7 Human-in-the-Loop (HITL) refund approval workflows.

The outage was caused by running n8n in single-container `EXECUTIONS_MODE=regular` (as defined in `docker-compose-starter.yaml`), where webhook ingestion, workflow execution, and in-memory queueing compete for a single Node.js V8 heap.

This proposal documents the exact failure modes observed in `logs/n8n-error-logs.json` and delivers a production-ready migration plan built on [docker-compose-queue-mode.yaml](../docker-compose-queue-mode.yaml):

1. **Decoupled Queue Mode (`EXECUTIONS_MODE=queue`)** separating HTTP webhook ingress (`n8n` main) from a persistent Redis Bull broker (`redis:7-alpine` with AOF persistence) and horizontally scaled `n8n-worker` replicas.
2. **24-Hour HITL Timeout & Escalation** backed by durable PostgreSQL execution state so refund approvals never stall indefinitely or disappear on restart.
3. **3-Retry Exponential Backoff & PostgreSQL Dead Letter Queue (`n8n_dead_letter_queue`)** to capture and replay payloads after persistent downstream failures.
4. **Quantitative Recovery Targets** reducing crash recovery from manual multi-hour data reconstruction to under 45 seconds automatically, and bounding DLQ replay to under 5 minutes.

---

## 2. Root Cause Analysis (`n8n-error-logs.json`)

Inspection of the 63 structured log entries (`42 INFO`, `4 WARNING`, `15 ERROR`, `2 FATAL`) captured between `2023-11-18T19:01:12.441Z` and `2023-11-18T20:01:46.105Z` exposes **three distinct workflow failure points** in the single-node `journeystack-n8n-main` deployment.

### Failure Point 1: Webhook Ingress Overflow & Dropped Partner Events

In `docker-compose-starter.yaml`, `n8n` runs with `EXECUTIONS_MODE=regular`, forcing incoming partner webhooks and active API syncs to share a single process and in-memory queue. During the bulk flight modification surge, memory pressure escalated rapidly:

- `2023-11-18T19:35:01.100Z` (`WARNING`, `system: "memory_monitor"`): `"Memory usage critical: 75% heap utilized. High volume of incoming webhook requests detected."`
- `2023-11-18T19:38:12.000Z` (`WARNING`, `system: "memory_monitor"`): `"Memory usage critical: 88% heap utilized"`
- `2023-11-18T19:40:01.300Z` (`WARNING`, `system: "queue_monitor"`): `"In-memory execution queue backing up: 540+ items pending processing."`
- `2023-11-18T19:41:00.111Z` (`WARNING`, `system: "memory_monitor"`): `"Memory usage critical: 96% heap utilized"`

Because webhook ingestion had no external queue buffer, the `Webhook` node began rejecting incoming HTTP requests outright:

| Timestamp | `workflowId` | `nodeName` | Logged Error Message |
| :--- | :--- | :--- | :--- |
| `2023-11-18T19:41:25.882Z` | `wf_flight_booking_mod` | `Webhook` | `"Dropped webhook event: Queue capacity overflow, execution rejected for incoming payload."` |
| `2023-11-18T19:41:26.104Z` | `wf_flight_booking_mod` | `Webhook` | `"Dropped webhook event: Queue capacity overflow, execution rejected for incoming payload."` |
| `2023-11-18T19:41:26.442Z` | `wf_hotel_sync` | `Webhook` | `"Dropped webhook event: Queue capacity overflow, execution rejected for incoming payload."` |

**Impact:** Partner flight modification and hotel inventory updates were rejected at the edge with zero persistence, leaving partner state out of sync with PostgreSQL.

### Failure Point 2: Node.js OOM Crash, Volatile Queue Wipe & Missing DLQ Isolation

At `2023-11-18T19:42:01.000Z`, the shared container exhausted its V8 heap and crashed:

- `2023-11-18T19:42:01.000Z` (`FATAL`, `system: "node_process"`): `"JavaScript heap out of memory"`
- `2023-11-18T19:42:01.102Z` (`FATAL`, `system: "node_process"`): `"Process exiting due to OOM exception. PID: 1422"`

When the container restarted (`2023-11-18T19:45:00.000Z`), the `recovery_manager` logged total loss of the volatile in-memory queue:

- `2023-11-18T19:45:10.111Z` (`ERROR`, `system: "recovery_manager"`): `"Startup recovery failed: In-memory queue cleared during restart. 542 pending jobs permanently lost."`

Four active bulk flight modification batch executions started immediately prior to the crash (`19:35:05.411Z`–`19:38:13.111Z`) were explicitly marked unrecoverable (while batch 5 `852942` and batch 6 `852943` were swept into the 542 lost queued jobs):

- `executionId: "852938"` (`wf_flight_booking_mod`, `2023-11-18T19:45:10.550Z`): `"Active execution lost during restart. In-memory state unrecoverable."`
- `executionId: "852939"` (`wf_flight_booking_mod`, `2023-11-18T19:45:10.552Z`): `"Active execution lost during restart. In-memory state unrecoverable."`
- `executionId: "852940"` (`wf_flight_booking_mod`, `2023-11-18T19:45:10.555Z`): `"Active execution lost during restart. In-memory state unrecoverable."`
- `executionId: "852941"` (`wf_flight_booking_mod`, `2023-11-18T19:45:10.559Z`): `"Active execution lost during restart. In-memory state unrecoverable."`

**Compounding Risk:** Neither `wf_flight_booking_mod` (`Amadeus API Sync`), `wf_hotel_sync`, nor `wf_customer_support_ai` (`OpenAI Chat`) has a Dead Letter Queue (DLQ) or structured retry/backoff isolation. Furthermore, `docker-compose-starter.yaml` sets `EXECUTIONS_DATA_SAVE_ON_SUCCESS=none`, limiting execution traceability, and provides no fallback storage if a downstream API times out or a worker/broker dependency experiences transient errors.

### Failure Point 3: Lost & Stalled Human-in-the-Loop (HITL) Wait Executions

Before the crash, `wf_refund_approval` placed customer refund requests into a suspended state at the `"Wait for Human Approval"` node—including `executionId: "852931"` (`TXN-99120 ($450.00)` at `2023-11-18T19:05:22.560Z`) and `executionId: "852935"` (`TXN-99188 ($1,200.00)` at `2023-11-18T19:20:01.442Z`), alongside older pending approvals (`830591`, `830605`, `840111`, `841002`, `841099`).

Because wait-node execution context was coupled to the crashed container's volatile state, all **7** manager approval/rejection webhook callbacks after restart failed at `"Wait for Human Approval"` with the identical error:

> `"Failed to resume execution: Wait node state not found in memory. Execution context was dropped during container restart."`

| Callback Timestamp | `executionId` | `workflowId` | `nodeName` | Manager Action | Failure Timestamp |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `2023-11-18T19:46:12.302Z` | `852931` | `wf_refund_approval` | `Wait for Human Approval` | `Approved` | `2023-11-18T19:46:12.440Z` |
| `2023-11-18T19:47:05.101Z` | `852935` | `wf_refund_approval` | `Wait for Human Approval` | `Rejected` | `2023-11-18T19:47:05.155Z` |
| `2023-11-18T19:50:33.100Z` | `841002` | `wf_refund_approval` | `Wait for Human Approval` | `Approved` | `2023-11-18T19:50:33.220Z` |
| `2023-11-18T19:52:05.550Z` | `841099` | `wf_refund_approval` | `Wait for Human Approval` | `Approved` | `2023-11-18T19:52:05.670Z` |
| `2023-11-18T19:55:01.000Z` | `830591` | `wf_refund_approval` | `Wait for Human Approval` | `Rejected` | `2023-11-18T19:55:01.120Z` |
| `2023-11-18T19:55:20.100Z` | `830605` | `wf_refund_approval` | `Wait for Human Approval` | `Approved` | `2023-11-18T19:55:20.210Z` |
| `2023-11-18T19:58:11.000Z` | `840111` | `wf_refund_approval` | `Wait for Human Approval` | `Approved` | `2023-11-18T19:58:11.115Z` |

In addition to crash-induced state loss, the presence of much older execution IDs (`830591`, `830605`, `840111`, `841002`, `841099`) confirms that `wf_refund_approval` currently has **no timeout or escalation path** when a manager fails to act on an approval request.

---

## 3. Target Zero-SPOF Queue Mode Architecture

The refactored Compose stack in [docker-compose-queue-mode.yaml](../docker-compose-queue-mode.yaml) eliminates the single-process bottleneck by separating concerns across four specialized tiers on an isolated bridge network (`journeystack_net`):

1. **Ingress & Control Plane (`n8n` main node)**
   - Runs with `EXECUTIONS_MODE=queue` and `OFFLOAD_MANUAL_EXECUTIONS_TO_WORKERS=true`.
   - Never executes workflow nodes locally; its sole runtime duties are serving the UI, authenticating HTTP webhooks, persisting initial execution records in PostgreSQL, and pushing job IDs onto Redis.
   - Because webhook termination returns `200 OK` immediately after enqueueing, ingress latency stays flat even when downstream APIs (`Amadeus API Sync`, `OpenAI Chat`) slow down.
   - **Growth Path:** If webhook traffic exceeds a single main node's network capacity, n8n webhook processor instances (`n8n webhook`) can be added behind a reverse proxy/load balancer without changing worker or broker topology.

2. **Durable Queue Broker (`redis:7-alpine`)**
   - Configured with Append-Only File persistence (`--appendonly yes --appendfsync everysec`) backed by the `redis_data` volume and `--maxmemory-policy noeviction` so queued Bull jobs are never silently evicted under memory pressure.
   - Protected via `QUEUE_BULL_REDIS_PASSWORD` and verified via Docker healthchecks (`redis-cli ping` using `REDISCLI_AUTH`).

3. **Horizontally Scaled Execution Plane (`n8n-worker`)**
   - Runs `command: ["worker", "--concurrency=${N8N_WORKER_CONCURRENCY:-10}"]` with `deploy.replicas: ${N8N_WORKER_REPLICAS:-2}` (20 concurrent slots by default, scalable via `docker compose up -d --scale n8n-worker=N`).
   - Omits `container_name` and host port bindings so replicas scale cleanly without naming or port conflicts.
   - Shares the identical `N8N_ENCRYPTION_KEY` with `n8n` main so workers can decrypt PostgreSQL-stored API credentials (`Amadeus`, `Expedia`, `Booking.com`, `OpenAI`).
   - Sets `NODE_OPTIONS=--max-old-space-size=2048` and `QUEUE_HEALTH_CHECK_ACTIVE=true` (`/healthz` probe). If a single worker OOMs on a malformed payload, `n8n` main and all sibling workers remain unaffected, and Bull automatically re-queues stalled unacknowledged jobs.

4. **PostgreSQL Persistence (`postgres:16-alpine`)**
   - Stores workflow definitions, credentials, execution progress (`EXECUTIONS_DATA_SAVE_ON_PROGRESS=true`), error/success records (`EXECUTIONS_DATA_SAVE_ON_ERROR=all`, `EXECUTIONS_DATA_SAVE_ON_SUCCESS=all`), and DLQ records, with automatic pruning (`EXECUTIONS_DATA_PRUNE=true`, `EXECUTIONS_DATA_MAX_AGE=336` hours / 14 days).
   - Zero hardcoded credentials or IP addresses: every secret, host, and tuning parameter is injected via environment variables (documented in [.env.example](../.env.example)).

---

## 4. "Wait and Resume" HITL 24-Hour Timeout & Escalation Strategy

To resolve both crash-lost Wait executions and indefinitely stalled approvals (`830591`, `830605`, `840111`, etc.):

1. **Durable Wait State in Queue Mode:**
   - With `EXECUTIONS_MODE=queue` and `EXECUTIONS_DATA_SAVE_ON_PROGRESS=true`, when an `n8n-worker` reaches `"Wait for Human Approval"`, n8n serializes the execution state and resume webhook metadata to PostgreSQL and releases the worker slot immediately.
   - When the manager clicks Approve/Reject, `n8n` main accepts the resume callback URL, loads the execution ID from PostgreSQL, and enqueues the remaining steps onto Redis for any healthy `n8n-worker` to finish—completely surviving main or worker restarts.

2. **24-Hour Timeout Edge & Escalation Routing:**
   - Configure the `"Wait for Human Approval"` node with **Resume: On Webhook Call** combined with a **Limit Wait Time: 24 Hours** boundary.
   - **Normal Path (`<= 24h`):** Manager callback triggers the resume webhook; workflow proceeds to refund issuance and marks the request `APPROVED` or `REJECTED`.
   - **Timeout Edge (`> 24h`):** When 24 hours elapse without a callback, n8n automatically resumes execution via the timeout branch and routes to an **Escalation Sub-Workflow** (or HTTP Request node):
     1. **Slack Alert (`#ops-refund-escalations`):** Posts `executionId`, `transactionId` (`TXN-*`), refund amount, original requester, and a fresh supervisor approval link.
     2. **PagerDuty Incident (High-Value Threshold):** For refunds `>= $500` (e.g., `TXN-99188` at `$1,200.00`), triggers a PagerDuty alert to the on-call Operations Manager.
     3. **Audit & Idempotency Guard:** Records `status = 'ESCALATED'` in PostgreSQL so duplicate or late manager clicks on expired links return an informative HTTP `409 Conflict` / `"Already escalated"` page rather than double-processing a refund.

---

## 5. Dead Letter Queue (DLQ) & Retry/Backoff Strategy

### 5.1 Three-Attempt Retry & Exponential Backoff Policy

Transient failures (partner API `429`/`503` from Amadeus or OpenAI, brief network blips, or transient Redis/DB reconnects) must be absorbed before escalating to the DLQ:

- **Retry Budget:** Configure node-level **Retry On Fail** (`Max Tries: 3` after initial failure, or standardized 3-attempt retry wrapper) with **exponential backoff + jitter**:
  - **Attempt 1 (Initial):** `T + 0s`
  - **Retry 1:** `T + 5s` (± 1s jitter)
  - **Retry 2:** `T + 25s` (± 3s jitter)
  - **Retry 3:** `T + 125s` (± 10s jitter)
- **Non-Retryable Fast-Fail:** HTTP `400`/`401`/`422` schema/auth errors bypass remaining retries and route immediately to the Error Workflow to avoid wasting worker concurrency slots.

### 5.2 Global Error Workflow & PostgreSQL DLQ Schema

Every production workflow (`wf_flight_booking_mod`, `wf_hotel_sync`, `wf_refund_approval`, `wf_customer_support_ai`) is linked to a single **Global Error Trigger Workflow**. Once all 3 retry attempts fail, the Error Workflow extracts the failing payload and execution context and executes a parameterized `INSERT` into `n8n_dead_letter_queue`:

```sql
CREATE TABLE IF NOT EXISTS n8n_dead_letter_queue (
    id                BIGSERIAL PRIMARY KEY,
    execution_id      VARCHAR(64) NOT NULL,
    workflow_id       VARCHAR(128) NOT NULL,
    workflow_name     VARCHAR(255),
    failed_node       VARCHAR(255) NOT NULL,
    error_message     TEXT NOT NULL,
    error_stack       TEXT,
    payload           JSONB NOT NULL,
    retry_count       INTEGER NOT NULL DEFAULT 3,
    max_retries       INTEGER NOT NULL DEFAULT 3,
    status            VARCHAR(32) NOT NULL DEFAULT 'pending'
                          CHECK (status IN ('pending', 'replaying', 'resolved', 'exhausted')),
    first_failed_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_attempted_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    resolved_at       TIMESTAMPTZ,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_dlq_execution UNIQUE (execution_id)
);

CREATE INDEX IF NOT EXISTS idx_dlq_status_created
    ON n8n_dead_letter_queue (status, created_at);

CREATE INDEX IF NOT EXISTS idx_dlq_workflow_status
    ON n8n_dead_letter_queue (workflow_id, status);
```

### 5.3 DLQ Replay Workflow

A dedicated **DLQ Replay Workflow** (triggered on a 15-minute schedule or manually by on-call engineers after a partner outage clears):
1. Claims a bounded batch (e.g., 50 rows) using `UPDATE n8n_dead_letter_queue SET status = 'replaying', last_attempted_at = NOW() WHERE id IN (SELECT id FROM n8n_dead_letter_queue WHERE status = 'pending' ORDER BY created_at ASC LIMIT 50 FOR UPDATE SKIP LOCKED) RETURNING *`.
2. Re-posts each `payload` to the target workflow's internal webhook endpoint with an `X-DLQ-Replay-Id` header for idempotency.
3. Marks rows `'resolved'` (`resolved_at = NOW()`) on `2xx` acceptance, or increments `retry_count` and transitions to `'exhausted'` (paging Engineering) if replay also fails.

---

## 6. Quantitative Recovery Plan & Time-to-Recovery (TTR)

| Failure Scenario | Legacy Single-Node Behavior | Queue Mode + DLQ / Escalation Behavior | Target Time-to-Recovery (TTR) |
| :--- | :--- | :--- | :--- |
| **Worker or Main Container OOM / Restart** | Total loss of in-memory queue (`542 pending jobs permanently lost`) and active runs (`852938`–`852941`); manual partner reconciliation required (hours). | Healthcheck triggers automatic container restart (`start_period: 30s`). Redis AOF preserves all queued jobs; Bull lock expiration re-queues unacknowledged worker jobs automatically. | **< 45 seconds** (automated, zero manual intervention) |
| **Stalled HITL Refund Approval (`wf_refund_approval`)** | Indefinite silent hang (`830591`, `841002`) or unrecoverable context loss on restart (`852931`, `852935`). | Wait state survives restarts in PostgreSQL. If unapproved after **24h**, timeout branch fires Slack + PagerDuty escalation; supervisor acts via override link. | **24h max stall SLA**; **< 15 minutes** supervisor resolution post-escalation |
| **Downstream API Outage / Burst Replay (542 Payloads)** | Incoming webhooks rejected at edge (`19:41:25.882Z`–`19:41:26.442Z`); payloads unrecoverable without partner re-transmission. | Failed jobs exhaust 3 retries (`~155s` total backoff) and land in `n8n_dead_letter_queue`. With 2 worker replicas (`20` concurrent slots) at ~500 ms/job (`~40 jobs/s`), draining 542 DLQ rows takes ~14 seconds. | **< 5 minutes** (operator verification + batch DLQ replay trigger + full drain) |
| **Pre-Migration Incident Backfill (`2023-11-18` Cohort)** | 7 failed resume callbacks logged in `logs/n8n-error-logs.json` (`852931`, `852935`, `841002`, `841099`, `830591`, `830605`, `840111`). | One-time SQL/API reconciliation script replays the 7 logged approval decisions from billing records (`TXN-99120`, `TXN-99188`, etc.) and requests partner webhook redelivery for the 3 dropped `19:41` events. | **< 30 minutes** (one-time post-incident audit & replay) |

---

## 7. Rollout & Verification Checklist

1. Provision production secrets into `.env` (based on `.env.example`), ensuring `N8N_ENCRYPTION_KEY` is identical across `n8n` and `n8n-worker`.
2. Apply `n8n_dead_letter_queue` DDL to `journeystack_n8n_prod` in PostgreSQL.
3. Deploy the stack (`docker compose -f docker-compose-queue-mode.yaml up -d`) and verify `postgres`, `redis`, `n8n`, and `n8n-worker` report `healthy`.
4. Enable the 24-hour Wait timeout branch on `wf_refund_approval` and bind the Global Error Trigger Workflow to all production workflows.
5. Run a chaos test: kill an active `n8n-worker` mid-execution and confirm Bull re-queues the job to the surviving worker and that a suspended `Wait for Human Approval` execution resumes cleanly after `docker compose restart n8n`.
