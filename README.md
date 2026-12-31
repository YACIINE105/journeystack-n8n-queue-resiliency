# JourneyStack n8n Resilient Queue Mode Architecture

Production-grade migration of JourneyStack's n8n automation platform from single-node `regular` execution mode to a decoupled, horizontally scalable **Queue Mode** architecture backed by Redis (Bull) and PostgreSQL.

## Repository Structure

```text
.
├── .env.example                      # Parameterized environment template (no real secrets)
├── docker-compose-queue-mode.yaml    # Queue Mode stack: postgres, redis, n8n, n8n-worker
├── docs/
│   ├── architecture-diagram.md       # Mermaid.js system & resiliency flow diagram
│   └── resiliency-proposal.md        # RCA, HITL 24h escalation, DLQ schema, and TTR plan
└── logs/
    └── n8n-error-logs.json           # Production incident logs analyzed in the proposal
```

## Architecture Highlights

- **Zero-SPOF Webhook Ingestion:** The `n8n` main container handles HTTP webhook intake and immediately enqueues job IDs to Redis (`EXECUTIONS_MODE=queue`, `OFFLOAD_MANUAL_EXECUTIONS_TO_WORKERS=true`), eliminating V8 heap crashes caused by concurrent ingestion and execution.
- **Persistent Broker & Scalable Workers:** `redis:7-alpine` runs with AOF persistence (`--appendonly yes --appendfsync everysec`) and `--maxmemory-policy noeviction`. `n8n-worker` replicas execute workflows independently (`--concurrency=10`, default 2 replicas) and share `N8N_ENCRYPTION_KEY` via environment variables.
- **Durable HITL & 24h Escalation:** Wait node state persists in PostgreSQL (`EXECUTIONS_DATA_SAVE_ON_PROGRESS=true`). Unanswered approvals escalate via a 24-hour timeout edge to Slack and PagerDuty.
- **3-Retry Backoff & PostgreSQL DLQ:** Transient downstream failures retry 3 times (`5s`, `25s`, `125s` backoff) before a Global Error Workflow writes the full payload to `n8n_dead_letter_queue` for controlled replay.

## Quick Start

1. Create a local `.env` from `.env.example` and populate strong secrets:
   ```bash
   cp .env.example .env
   ```
2. Validate the Compose configuration:
   ```bash
   docker compose -f docker-compose-queue-mode.yaml config --quiet
   ```
3. Start the stack (scaling workers as needed):
   ```bash
   docker compose -f docker-compose-queue-mode.yaml up -d --scale n8n-worker=2
   ```

## Validation Status

- **Compose & YAML Validation:** Verified with `docker compose -f docker-compose-queue-mode.yaml config --quiet` (exit code `0`, zero warnings or interpolation errors).
- **Secret & Network Hygiene:** Verified zero hardcoded passwords, encryption keys, or static IP addresses across `docker-compose-queue-mode.yaml` and `.env.example`.
- **Log Evidence Verification:** All cited `executionId`, `workflowId`, `nodeName`, timestamps, and error strings in [docs/resiliency-proposal.md](docs/resiliency-proposal.md) are verified directly against [logs/n8n-error-logs.json](logs/n8n-error-logs.json).
