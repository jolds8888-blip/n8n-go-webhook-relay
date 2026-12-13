<div align="center">

<p align="center">
  <img src="assets/hero-banner.png" alt="n8n-go-webhook-relay Hero Banner" width="100%" />
</p>

<h1>🔄 n8n-go-webhook-relay</h1>

<p>
  <strong>Zero-Dependency Go Ingress Shield, HMAC-SHA256 Verifier, Idempotency Cache, Exponential Backoff Relay &amp; Replayable Dead-Letter Queue for n8n</strong>
</p>

<p>
  <a href="#-architecture"><img src="https://img.shields.io/badge/Architecture-Go_+_n8n_Relay-0f172a?style=for-the-badge" alt="Architecture"></a>
  <a href="#-60-second-quickstart"><img src="https://img.shields.io/badge/Quickstart-Docker_%7C_Go_Binary-06b6d4?style=for-the-badge" alt="Quickstart"></a>
  <a href="https://github.com/jolds8888-blip/n8n-go-webhook-relay/actions"><img src="https://img.shields.io/badge/CI-Go_Test_&_Workflows-10b981?style=for-the-badge&logo=githubactions&logoColor=white" alt="CI Status"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-f59e0b?style=for-the-badge" alt="MIT License"></a>
</p>

<p>
  <a href="https://t.me/dmitry_vac"><img src="https://img.shields.io/badge/Telegram-@dmitry__vac-10b981?style=flat-square&logo=telegram&logoColor=white" alt="Telegram @dmitry_vac"></a>
  <img src="https://img.shields.io/badge/Backend-Pure_Go_1.21_Stdlib-0284c7?style=flat-square" alt="Pure Go">
  <img src="https://img.shields.io/badge/Workflows-n8n_JSON_Included-0d9488?style=flat-square" alt="n8n Workflows">
</p>

</div>

---

## 🎯 Why Put a Go Relay in Front of n8n?

Exposing `n8n`'s Node.js webhook endpoint directly to high-burst traffic (GitHub, Stripe, Telegram, webhooks from trading/monitoring tools) introduces real production risks:

1. **Upstream Timeouts &amp; Dropped Events:** Slow downstream API steps inside an `n8n` execution can exceed sender timeouts (`3-5s`), triggering aggressive upstream duplicate retries or silent event loss during `n8n` container restarts.
2. **Missing Cryptographic Guardrails at the Edge:** **`n8n-go-webhook-relay`** checks **`X-Relay-Signature` / `X-Hub-Signature-256` (HMAC-SHA256 constant-time)**, token-bucket rate limits, and **`X-Idempotency-Key` TTL deduplication** *before* a single byte reaches `n8n` - returning **`202 Accepted`** in microseconds.
3. **Atomic Dead-Letter Queue (DLQ) + Instant Telegram Alert:** When `n8n` is unreachable or returns `5xx`/`429`, background Go workers retry with exponential backoff, persist permanently failed envelopes atomically to disk (`./dlq_data/*.json`), ping your **Telegram**, and let you replay all failed jobs with 1 click (`POST /dlq/replay` or the embedded Web UI).

---

## 🖥️ Live Control Plane &amp; Code Highlights

<table>
  <tr>
    <td width="50%" align="center">
      <strong>Embedded Single-File Live Dashboard (<code>GET /</code>)</strong><br/><br/>
      <img src="assets/relay-dashboard.png" alt="n8n Relay Embedded Web UI" width="100%"/><br/><br/>
      <sub>Zero-JS-framework control plane compiled directly via <code>//go:embed ui.html</code> for metrics &amp; 1-click DLQ replay.</sub>
    </td>
    <td width="50%" align="center">
      <strong>Constant-Time Auth + Async Queue Ingress</strong><br/><br/>
      <img src="assets/code-card-preview.png" alt="Go Ingress Code Preview" width="100%"/><br/><br/>
      <sub>Zero third-party Go dependencies - compiles to a ~7 MB static binary or slim Alpine Docker image.</sub>
    </td>
  </tr>
</table>

---

## 🏗️ Architecture

```mermaid
flowchart LR
    A["🌐 Webhook Senders\nStripe / GitHub / Ops"] -->|"POST /webhook/{flow}\nHMAC-SHA256 + Idempotency"| B["⚡ Go Relay Ingress\nRate Limit + 202 Accepted"]
    B -->|"Bounded Go Channel"| C["🔁 Worker Pool\nExponential Backoff Retries"]
    C -->|"Healthy"| D["🔄 n8n Instance\nworkflows/*.json"]
    C -->|"Exhausted Retries"| E["💾 Atomic Disk DLQ\n./dlq_data/*.json"]
    E -->|"Instant Push"| F["📱 Telegram Alert\nOperator Bot"]
    E -->|"POST /dlq/replay"| B
```

---

## ⚡ 60-Second Quickstart

### Option A: Docker Compose (`n8n` + `n8n-go-webhook-relay` together)
```bash
git clone git@github.com:jolds8888-blip/n8n-go-webhook-relay.git
cd n8n-go-webhook-relay
cp .env.example .env
# Edit RELAY_HMAC_SECRET (and optional TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID) in .env

docker compose up -d --build
```
Open:
- **Relay Control Plane UI:** `http://localhost:8088/`
- **n8n Editor:** `http://localhost:5678/` -> import ready templates from [`workflows/`](workflows/)

### Option B: Run Native Single Go Binary (Zero Dependencies)
```bash
go test -v -race ./...
go build -o bin/n8n-relay ./cmd/n8n-relay

./bin/n8n-relay \
  --listen :8088 \
  --n8n-url http://localhost:5678 \
  --hmac-secret my-secret-key
```

### API Endpoints &amp; Included n8n Workflows
| Endpoint / File | Purpose |
| :--- | :--- |
| `POST /webhook/{flow}` | Verifies HMAC-SHA256 &amp; `X-Idempotency-Key`, returns `202 Accepted`, forwards asynchronously to `{N8N_BASE_URL}/webhook/{flow}` |
| `GET /`, `GET /metrics`, `GET /healthz` | Embedded live dashboard + JSON counters (`accepted`, `forwarded`, `deduplicated`, `retries`, `dlq_pending`) |
| `GET /dlq` &amp; `POST /dlq/replay` | Inspect failed JSON envelopes on disk and re-enqueue all DLQ events back to `n8n` |
| [`workflows/01-verified-ops-router.json`](workflows/01-verified-ops-router.json) | Severity-routing ops workflow (`critical` vs standard digest) -> Telegram |
| [`workflows/02-github-release-notifier.json`](workflows/02-github-release-notifier.json) | Relayed HMAC-verified GitHub push/release formatter -> Telegram |

---

## 🤝 Custom n8n &amp; Go Automation Engineering

> Need custom **n8n production workflows, high-throughput Go webhook gateways, Telegram operational bots, or AI agent pipelines**?
> Message directly on Telegram: **[`t.me/dmitry_vac`](https://t.me/dmitry_vac)** (`@dmitry_vac`) or browse the full ecosystem on [@jolds8888-blip](https://github.com/jolds8888-blip).
