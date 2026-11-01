   > Scope source of truth: DESIGN.md. If this file disagrees with it, DESIGN.md wins.
# AI-Assisted API Gateway
 
A Go reverse-proxy API gateway that protects backend services with rate limiting and circuit breaking, and uses a separate analysis pipeline (statistical detection plus an LLM explainer) to spot abnormal traffic and feed bounded protective actions back into the gateway.
 
> **Status:** in active development. See the [Roadmap](#roadmap) for what is built and what is planned. Sections describing planned components say so explicitly.
 
---
 
## 1. Problem
 
Services sitting behind a gateway face traffic problems that are hard to handle with static configuration alone:
 
- **Sudden error or latency spikes** on one route (a bad deploy, a failing dependency) that cascade into other routes.
- **Abusive or unusual traffic** (a client hammering one endpoint, scanning unknown paths) that fixed rate limits do not catch until damage is done.
- **Slow diagnosis.** Once an alert fires, an engineer still has to read metrics and logs to work out what is going on.
Typical gateways handle the first two with static rules, and the third is left to humans. Calling an LLM on every request to judge it is too slow and too expensive to put on the request path.
 
## 2. Solution
 
Split the system into a **fast path** and a **slow path**.
 
- **Fast path (the gateway):** a Go reverse proxy that routes requests, enforces rate limits and circuit breakers, and exposes metrics. It never waits on Kafka, Redis analysis results, or an LLM to serve a request.
- **Slow path (the analyzer):** a separate service that consumes sampled request events from Kafka, aggregates them into time windows, and compares each window against a rolling baseline using a cheap, deterministic statistical check. Only windows flagged as suspicious are sent to an LLM, which **explains and triages** them (likely cause, suggested action). It does not make the detection decision.
- **Feedback loop:** the analyzer writes a short-lived risk verdict per route into Redis. The gateway periodically refreshes a local copy and may apply a *bounded, auto-expiring* protective action (for example, tightening a route's rate limit).
**Why the LLM is not the detector:** statistical detection is cheap, deterministic and testable without any model. The LLM adds value where humans lose time (explaining a flagged window), and costs are bounded because it only sees flagged windows, in batches.
 
## 3. Architecture
 
```
                      FAST PATH (per request)
 Client ──► Gateway ─────────────────────────────► Upstream services
            │  middleware chain:
            │  request-id → logging/metrics → rate limit → circuit breaker → proxy
            │
            │ sampled request events (non-blocking, dropped if buffer full)
            ▼
          Kafka  topic: gateway.requests
            │
            ▼                      SLOW PATH (batch)
         Analyzer ── window aggregation (e.g. 30s)
            │        ── baseline check (error rate / latency vs rolling baseline)
            │        ── flagged windows only ──► LLM (explain + triage)
            ▼
          Redis  (per-route verdicts, short TTL)
            ▲
            └──── Gateway refreshes a local copy periodically (not per request)
 
 Prometheus scrapes the gateway and analyzer ──► Grafana dashboards
```
 
### Components
 
| Component | Responsibility | Status |
|---|---|---|
| Config loader | Load and validate routes and settings from a JSON file | Planned: M1 |
| Router | Longest-prefix route matching | Planned: M1 |
| Reverse proxy | Forward requests with timeouts and correct 502/504 mapping | Planned: M1 |
| Middleware chain | Request ID, logging, Prometheus metrics | Planned: M2 |
| Rate limiter | Token bucket per client key (in-memory, then Redis-backed) | Planned: M3 |
| Circuit breaker | Per-upstream closed/open/half-open state machine | Planned: M4 |
| Event publisher | Non-blocking, sampled publishing to Kafka | Planned: M5 |
| Analyzer | Windowing, baseline check, LLM client | Planned: M6 |
| Feedback loop | Verdicts in Redis, bounded actions in the gateway | Planned: M7 |
| Hot config reload | Atomic swap of an immutable config snapshot | Stretch: M8 |
 
## 4. Technology choices: what, how, why
 
| Technology | How it is used | Why this choice | Trade-off / alternative |
|---|---|---|---|
| **Go** | Gateway and analyzer | Strong concurrency model (goroutines, channels, context), small static binaries, standard library has a production-grade HTTP stack | Less expressive than Java/C++ for classic OO patterns; GC pauses matter less here than in a latency-critical C++ proxy |
| **`net/http` + `httputil.ReverseProxy`** | Core proxy | Handles header rules, streaming and connection reuse correctly; writing a proxy by hand would re-implement these badly | Less control over low-level behaviour than a custom proxy; enough for this scope |
| **Kafka (or a compatible broker such as Redpanda for local dev)** | Carries sampled request events from gateway to analyzer | Decouples the request path from analysis, buffers bursts, allows replay and multiple consumers | Operationally heavier than a simple queue; alternatives are NATS or Redis Streams. Delivery is at-least-once, and the analyzer must tolerate duplicates |
| **Redis** | Shared rate-limit counters (M3) and per-route verdicts with TTL (M7) | Fast, atomic operations (Lua scripts), native TTL | Extra network hop and a new failure mode; the gateway must decide fail-open vs fail-closed |
| **LLM API** | Explains and triages flagged windows only | Good at turning aggregated stats into a readable diagnosis | Cost, latency, non-determinism and prompt-injection risk; hence batching, flagging first, validated structured output, and advisory use only |
| **Prometheus** | Metrics from gateway and analyzer | Standard pull-based metrics, strong Go client library | Label cardinality must be controlled (label by route name, never raw path or IP) |
| **Grafana** | Dashboards for latency, errors, flagged windows | Standard pairing with Prometheus | None significant for this scope |
| **Docker / docker-compose** | Local environment (Kafka, Redis, Prometheus, Grafana, services) | One-command reproducible setup | Compose is for development, not a production deployment story |
| **`testing`, `httptest`, testify, `-race`** | Unit and concurrency tests | Idiomatic Go; the race detector is essential for goroutine-heavy code | testify is optional sugar; the standard library alone is enough |
 
## 5. Key design decisions and trade-offs
 
1. **Fast path never blocks on the slow path.** Publishing events uses a bounded buffered channel and a worker goroutine. If the buffer is full, events are **dropped** (and counted in a metric) rather than slowing requests. Trade-off: analysis may miss some traffic under load; request latency is protected.
2. **Sampling.** Publishing every request to Kafka is expensive and rarely needed for aggregate statistics. Trade-off: lower accuracy for rare events versus lower cost.
3. **Deterministic detection, LLM explanation.** See [Solution](#2-solution).
4. **Rate limiter: in-memory first, Redis later.** In-memory is fast but per-instance, so limits are inaccurate across replicas. Redis is shared but adds latency and a failure mode. The plan is to build both behind one interface and measure the difference.
5. **Bounded, auto-expiring protective actions.** The gateway may only tighten a limit by a capped amount, and every action expires with the verdict TTL. A wrong verdict cannot cause a permanent outage.
6. **Local cache of verdicts.** The gateway refreshes verdicts on an interval instead of calling Redis per request. Trade-off: slightly stale decisions versus no extra latency or Redis dependency on the hot path.
7. **Circuit breaker written from scratch.** Chosen for learning. Counts upstream failures (5xx, timeouts, connection errors), not client errors (4xx). Half-open state admits a limited number of probe requests to avoid a thundering herd.
8. **Injected clock and interfaces for external systems.** Time, Redis, Kafka and the LLM client sit behind small interfaces so tests are fast, deterministic and need no network.
## 6. Failure modes and how they are handled
 
| Failure | Expected behaviour |
|---|---|
| Upstream hangs | Transport and response-header timeouts fire; client gets **504** |
| Upstream refuses connection | Client gets **502**; failure counts toward the circuit breaker |
| Circuit open | Fail fast (503) without calling the upstream |
| Kafka unavailable or slow | Events dropped, drop metric increments, requests unaffected |
| Redis unavailable | Gateway ignores verdicts and runs with normal limits (fail-safe); rate limiter policy (fail-open vs fail-closed) is an explicit, documented choice |
| LLM slow, failing or returns malformed output | Timeout, retry with backoff and jitter, validate structured output; analyzer still records the statistical verdict without an explanation |
| Malicious content in logs reaching the LLM | Treated as untrusted input; LLM output is advisory only and never directly triggers unbounded actions |
| Shutdown during in-flight requests | Graceful shutdown drains requests; publisher flushes its buffer within a deadline |
 
## 7. Project layout
 
```
ai-assisted-api-gateway/
  cmd/
    gateway/        # gateway binary
    analyzer/       # analyzer binary (M6)
  internal/
    config/         # config types, loading, validation
    router/         # longest-prefix route matching
    proxy/          # reverse proxy and error handling
    middleware/     # request id, logging, metrics
    ratelimit/      # token bucket (memory and Redis)
    breaker/        # circuit breaker
    events/         # non-blocking Kafka publisher
    analyzer/       # windowing, baseline check, LLM client
  Makefile
  README.md
```
 
## 8. Configuration (example)
 
Exact field names depend on the struct tags in `internal/config`.
 
```json
{
  "listen_addr": ":8080",
  "routes": [
    { "name": "orders", "path_prefix": "/orders", "upstream": "http://localhost:9001" },
    { "name": "users",  "path_prefix": "/users",  "upstream": "http://localhost:9002" }
  ]
}
```
 
Validation rules: non-empty listen address; at least one route; unique route names and prefixes; prefixes start with `/`; upstreams parse as `http` or `https` URLs with a host.
 
## 9. Testing strategy
 
- **Table-driven unit tests** for config validation, route matching, rate limiter and circuit breaker transitions.
- **`httptest` fake upstreams** for proxy behaviour: correct forwarding, 502 on refused connection, 504 on timeout.
- **Fake clock** for anything time-dependent (token refill, breaker timeouts, windowing).
- **Fakes for Redis, Kafka and the LLM client** behind interfaces.
- **Race detector everywhere:** `make test` runs `go test -race ./...`.
- **Benchmarks** for the rate limiter (mutex vs sharded vs atomic approaches).
- **Load test** (for example `vegeta` or `k6`) before declaring the gateway done, with results recorded honestly in this README.
## 10. Roadmap
 
- [x] **M0:** repo, layout, Makefile
- [ ] **M1:** config, router, reverse proxy, timeouts, graceful shutdown
- [ ] **M2:** middleware chain, Prometheus metrics
- [ ] **M3:** rate limiter (in-memory, then Redis)
- [ ] **M4:** circuit breaker
- [ ] **M5:** non-blocking Kafka publisher
- [ ] **M6:** analyzer with windowing, baseline check and LLM explainer
- [ ] **M7:** verdict feedback loop with bounded actions
- [ ] **M8 (stretch):** hot config reload
## 11. Non-goals and known limitations
 
- No TLS termination, authentication or service discovery in v1.
- Static route configuration only until M8.
- Statistical detection is deliberately simple (rolling baseline); it is not a production anomaly-detection system.
- Not benchmarked against production gateways. Performance claims will be added only with measurements.
## 12. Running locally
 
```bash
make test                       # go test -race ./...
go run ./cmd/gateway -config config.json
```
 
A `docker-compose.yml` for Kafka, Redis, Prometheus and Grafana will be added at M5.
 
## 13. Learning goals
 
This project is also a deliberate practice ground for Go concurrency (worker goroutines, bounded channels, backpressure, context cancellation, shutdown), unit testing (table-driven tests, fakes, the race detector) and designing systems whose failure behaviour is explicit.
 