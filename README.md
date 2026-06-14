# THREAD

### Traceable Header Relay, Execution Audit & Distributed-recovery

> Built for the Splunk Agentic Ops Hackathon 2026 — Observability Track

THREAD is a distributed transaction tracing framework and AI-powered recovery platform.
Services publish a 5-field contract to RabbitMQ and log to Splunk. When something fails,
an AI agent fires 6 queries through the **Splunk MCP Server**, scores the anomaly using
Splunk's `anomalydetect` command, and delivers one-click recovery to ops in Slack — in under 30 seconds.

![High Level Architecture](./high-level-architecture.svg)

## Demo Video

[▶ Watch the 3-minute demo on YouTube](YOUR_YOUTUBE_URL_HERE)

---

## The Problem

In any distributed system — whether it's a payment timing out, an inventory sync failing,
or an API gateway dropping requests — a single failure means 30–90 minutes of manual log
hunting across services. THREAD automates all three steps: investigate, decide, recover.

---

## Architecture

```mermaid
sequenceDiagram
    participant SVC as 💳 Demo Service
    participant RMQ as 🐇 RabbitMQ
    participant HEC as 🔥 Splunk HEC
    participant SE as 🔴 Splunk Enterprise
    participant TP as ⚙️ Thread Platform
    participant MCP as 🔮 Splunk MCP Server
    participant SLK as 💬 Slack
    participant OPS as 👩‍💻 Ops Team

    Note over SVC: REQUEST_ERROR — HTTP 503
    SVC->>RMQ: publish ThreadMessage (5-field contract)
    SVC->>HEC: log camelCase JSON event
    HEC->>SE: ingest → thread_logs index
    RMQ->>TP: consume thread_logs_queue

    rect rgb(46, 16, 101)
        Note over TP,MCP: 6 × splunk_run_query · Streamable HTTP + JSON-RPC 2.0
        TP->>MCP: splunk_run_query — transaction_chain
        TP->>MCP: splunk_run_query — failure_details
        TP->>MCP: splunk_run_query — service_health
        TP->>MCP: splunk_run_query — system_errors
        TP->>MCP: splunk_run_query — error_rate_timeseries
        TP->>MCP: splunk_run_query — anomalydetect error_rate
        MCP->>SE: SPL search (thread_logs index)
    end

    Note over TP: InvestigationResult built<br/>anomaly_score · replay_limit · failure_class

    TP->>SLK: Block Kit alert + [Transaction Chain][Replay]
    SLK->>OPS: notification in #thread-alerts
    OPS->>SLK: click ▶ Replay
    SLK-->>TP: action → slack_messages_queue (ack in <3s)
    Note over TP: Replay Engine<br/>SQLite lookup → re-execute original request
    TP->>SVC: HTTP re-execute (replayAttempt + 1)
```

### Key Components

| Component | Purpose |
|-----------|---------|
| `demo_services/` | 3 FastAPI microservices (order/payment/inventory) |
| `demo_services/thread_publisher.py` | THREAD contract: publish to RabbitMQ + Splunk HEC |
| `thread_platform/agent/investigator.py` | 6-query MCP investigation + `anomalydetect` anomaly scoring |
| `thread_platform/agent/dashboard_gen.py` | Groq-generated SPL search deep-link (Transaction Chain button) |
| `thread_platform/consumers/` | RabbitMQ consumers (logs + Slack messages) |
| `thread_platform/replay/` | Replay engine (reads original request body from SQLite) |
| `thread_platform/slack/commands.py` | Slash commands: `/thread-fail`, `/thread-recover`, `/thread-search`, `/thread-status`, `/thread-analyse` |
| `thread_platform/slack/` | Slack bot (Socket Mode, Block Kit alerts) |
| `thread_platform/splunk/mcp_client.py` | MCP client — `splunk_run_query` (6 queries) + `saia_generate_spl` |
| `thread_platform/store/` | SQLite schema and CRUD (24h TTL) |

---

## The THREAD Contract

Any service in any language participates by including these fields in every log line
and every RabbitMQ message:

```json
{
  "correlationId": "abc-123",
  "transactionId": "def-456",
  "sourceService": "order-service",
  "targetService": "payment-service",
  "traceEvent":    "REQUEST_START | REQUEST_END | REQUEST_ERROR",
  "timestamp":     "2026-06-10T10:00:00Z",
  "replayAttempt": 0,

  // REQUEST_START only — captured for one-click replay:
  "method":        "POST",
  "url":           "http://payment-service:8002/api/v1/payments",
  "body":          { },
  "statusCode":    null,
  "durationMs":    null,
  "errorMessage":  null
}
```

**All SPL field names are camelCase** — `correlationId`, `traceEvent`, `sourceService`, `durationMs`, etc.

---

## Prerequisites

- Python 3.11+
- Docker and Docker Compose
- Splunk Enterprise (free trial or developer licence from [dev.splunk.com](https://dev.splunk.com))
- Slack workspace with permission to add apps
- [Infisical](https://app.infisical.com) account (free tier)

---

## Quick Start

### 1. Clone the repo

```bash
git clone https://github.com/YOUR_USERNAME/thread.git
cd thread
```

### 2. Set up Infisical (7 secrets)

```bash
# macOS/Linux
brew install infisical/get-cli/infisical

# Windows (PowerShell)
winget install Infisical.Infisical

infisical login && infisical init
```

Add these secrets to your Infisical dev environment:

| Secret | Description |
|--------|-------------|
| `SPLUNK_HEC_TOKEN` | Splunk HTTP Event Collector token |
| `SPLUNK_MCP_TOKEN` | Splunk API token for MCP queries |
| `SPLUNK_PASSWORD` | Splunk admin password |
| `SLACK_BOT_TOKEN` | Slack bot OAuth token (`xoxb-...`) |
| `SLACK_SIGNING_SECRET` | Slack app signing secret |
| `SLACK_APP_TOKEN` | Slack app-level token for Socket Mode (`xapp-...`) |
| `RABBITMQ_PASSWORD` | RabbitMQ password for the `thread` user |

### 3. Configure environment

```bash
cp .env.example .env
# Edit .env — all values are non-sensitive config (ports, URLs, flags)
```

### 4. Run everything

```bash
infisical run -- docker-compose up --build
```

Services start on:

- Order service: `http://localhost:8001`
- Payment service: `http://localhost:8002`
- Inventory service: `http://localhost:8003`
- Thread Platform: `http://localhost:9000`
- Splunk Web: `http://localhost:8000`
- RabbitMQ Management: `http://localhost:15672`

### 5. Configure Splunk alert

In Splunk Web (`http://localhost:8000`), create a real-time alert:

- Search: `index=thread_logs traceEvent=REQUEST_ERROR | dedup correlationId`
- Action: Webhook → `http://thread-platform:9000/splunk/alert`

### 6. Test it

```powershell
# Happy path — order succeeds
curl.exe -X POST http://localhost:8001/api/v1/orders `
  -H "Content-Type: application/json" `
  -d '{"customer_id": "c1", "items": [{"sku": "A1", "quantity": 1}], "total": 29.99}'

# Inject failure — set payment service to fail, resend order, watch Slack
```

---

## Slack App Setup

1. Go to [api.slack.com/apps](https://api.slack.com/apps) → **Create New App → From Scratch**
2. App Name: `THREAD Bot`
3. Enable **Socket Mode** → generate App-Level Token → add to Infisical as `SLACK_APP_TOKEN`
4. **OAuth & Permissions → Bot Token Scopes:** `chat:write`, `chat:write.public`, `channels:read`
5. **Interactivity & Shortcuts → Enable**
6. Install to workspace → copy Bot Token → add to Infisical as `SLACK_BOT_TOKEN`
7. **Basic Information → Signing Secret** → add to Infisical as `SLACK_SIGNING_SECRET`
8. Create `#thread-alerts` channel, invite the bot: `/invite @THREAD Bot`

---

## AI Investigation Pipeline

When a `REQUEST_ERROR` hits Splunk and the webhook fires, THREAD opens a persistent MCP
session over **Streamable HTTP + JSON-RPC 2.0** and fires 6 `splunk_run_query` calls:

```
[THREAD:MCP] Available tools (14): splunk_run_query, saia_generate_spl, ...
[THREAD:MCP] get_transaction_chain(abc-123...)         →   6 results (234ms)
[THREAD:MCP] get_failure_details(abc-123...)           →   1 results (187ms)
[THREAD:MCP] get_service_health(payment-service)       →   1 results (203ms)
[THREAD:MCP] get_system_errors()                       →   2 results (198ms)
[THREAD:MCP] get_error_rate_timeseries(payment...)     →  12 results (241ms)
[THREAD:MCP] dtms_anomalydetect(payment-service)       →   8 results (289ms)
[THREAD:MCP]   Failed service:  payment-service
[THREAD:MCP]   Error rate:      4.2%
[THREAD:MCP]   Anomaly score:   1.00
[THREAD:MCP]   Forecast trend:  STABLE
[THREAD:MCP]   Replay limit L:  0
Anomaly score: 1.00 [cisco_dtms]
```

The 6th query uses Splunk's `anomalydetect` SPL command to detect outliers in the error
rate timeseries. Results are posted to Slack as a Block Kit message with **Transaction Chain**
and **Replay** buttons.

### MCP Tools Used

| Tool | When |
|------|------|
| `list_tools` | Platform startup — logs all 14 available MCP tools |
| `splunk_run_query` | Every investigation (×5 named queries + `anomalydetect`) |
| `splunk_run_query` | `/thread-search` natural language query execution |
| `saia_generate_spl` | `/thread-search` — converts plain English to SPL (Groq fallback if unavailable) |

### AI Backends

| Flag | Backend |
|------|---------|
| `SPLUNK_AI_ENABLED=false` | Heuristic anomaly detection (local dev, default) |
| `SPLUNK_AI_ENABLED=true` | Splunk `anomalydetect` via MCP (Splunk Cloud trial) |

---

## Slack Slash Commands

| Command | What it does |
|---------|-------------|
| `/thread-fail` | Injects a payment failure and triggers a full investigation |
| `/thread-recover` | Replays the last failed transaction |
| `/thread-status` | Shows current service health across all 3 services |
| `/thread-search <query>` | Plain-English Splunk search — `saia_generate_spl` → Groq fallback → `splunk_run_query` → results table |
| `/thread-analyse <correlation_id>` | Runs a fresh investigation on a specific correlation ID |

---

## Tech Stack

| Layer | Technology |
|-------|-----------|
| Demo services | Python 3.11, FastAPI |
| Message bus | RabbitMQ (task queue) |
| Request storage | SQLite (replay capture, 24h TTL) |
| Log ingestion | Splunk HEC (port 8088) |
| Data store | Splunk Enterprise / Splunk Cloud |
| MCP transport | Streamable HTTP + JSON-RPC 2.0 |
| AI queries | Splunk MCP Server (`splunk_run_query`, `saia_generate_spl`) |
| Anomaly detection | Splunk `anomalydetect` SPL command via MCP |
| NL search | Groq LLM → SPL → `splunk_run_query` |
| Ops interface | Slack (Socket Mode, Block Kit) |
| Secret management | Infisical CLI |
| Containers | Docker, Docker Compose |
| Package manager | uv |

> **Scale path:** Replace RabbitMQ with Apache Kafka for >10k req/s.
> The producer/consumer interface is identical — only the client library changes.

---

## REST API

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/health` | GET | Health check |
| `/splunk/alert` | POST | Splunk failure webhook (triggers investigation) |
| `/replay/{correlation_id}` | POST | Manually trigger replay |
| `/investigation/{correlation_id}` | GET | Run investigation on demand |

---

## Hackathon

- **Track:** Observability
- **Event:** Splunk Agentic Ops Hackathon 2026
- **Splunk capabilities used:** MCP Server (`splunk_run_query`, `saia_generate_spl`), `anomalydetect` SPL, HEC, Alerts, REST API

---

## Licence

MIT — see [LICENSE](LICENSE)
