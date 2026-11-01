   > Scope source of truth: DESIGN.md. If this file disagrees with it, DESIGN.md wins.
# DECISIONS
 
A log of design decisions for the gateway. Each entry records what was decided, why, and what was given up, so I can explain it in an interview and so future chats do not relitigate it.
 
**Status values:** `Proposed` (suggested, not yet confirmed by me), `Decided` (I confirmed it), `Superseded` (replaced by a later entry).
 
Rule: when a decision is confirmed, change `Proposed` to `Decided` and fill in "My reasoning" in my own words.
 
---
 
## Entry template
 
```
### D-XXX: <short title>
- Status: Proposed | Decided | Superseded by D-YYY
- Date:
- Context: what problem forced a choice
- Options considered: A, B, C
- Decision: what we chose
- My reasoning: (my own words)
- Trade-offs accepted: what this costs us
- Revisit when: the condition that would make us change it
```
 
---
 
### D-001: Fast path and slow path are separate
- Status: Proposed
- Date: <fill in>
- Context: Per-request analysis, especially with an LLM, is too slow and costly for the request path.
- Options considered: analyze inline in the gateway; separate analyzer service fed by Kafka.
- Decision: the gateway only proxies, limits and emits events. A separate analyzer does detection and explanation.
- My reasoning: <fill in>
- Trade-offs accepted: more moving parts (Kafka, a second service); detection is delayed by the window size.
- Revisit when: traffic is so low that Kafka is pure overhead, or detection latency becomes unacceptable.
### D-002: Deterministic detection, LLM only explains flagged windows
- Status: Proposed
- Date: <fill in>
- Context: Asking an LLM "is this anomalous?" on every window is costly, non-deterministic and hard to test.
- Options considered: LLM as detector; statistical detector plus LLM explainer.
- Decision: a rolling-baseline statistical check decides what is anomalous; the LLM only explains and triages flagged windows.
- My reasoning: <fill in>
- Trade-offs accepted: the statistical check is simple and can miss subtle anomalies the LLM might catch.
- Revisit when: the baseline check shows unacceptable miss or false-positive rates in testing.
### D-003: Use `httputil.ReverseProxy`
- Status: Proposed
- Date: <fill in>
- Context: Need a correct HTTP proxy quickly, with the learning focus elsewhere.
- Options considered: hand-written proxy; `ReverseProxy`; third-party gateway library.
- Decision: `ReverseProxy` with `Rewrite`, custom `Transport` and `ErrorHandler`.
- My reasoning: <fill in>
- Trade-offs accepted: less low-level control.
- Revisit when: a requirement needs behaviour `ReverseProxy` cannot provide.
### D-004: JSON config file for v1
- Status: Proposed
- Date: <fill in>
- Context: Need routes and settings from a file.
- Options considered: JSON; YAML; environment variables only.
- Decision: JSON, standard library only.
- My reasoning: <fill in>
- Trade-offs accepted: less pleasant to hand-edit than YAML, no comments.
- Revisit when: config grows large or needs comments.
### D-005: Longest-prefix matching on a `/` boundary, linear scan
- Status: Proposed
- Date: <fill in>
- Context: Need to pick a route per request.
- Options considered: linear scan sorted by prefix length; trie; regex.
- Decision: linear scan over routes sorted longest first; `/orders` does not match `/orders-archive`.
- My reasoning: <fill in>
- Trade-offs accepted: O(n) per request.
- Revisit when: route count reaches hundreds, or benchmarks show matching in the profile.
### D-006: Event publishing drops when the buffer is full
- Status: Proposed
- Date: <fill in>
- Context: Kafka may be slow or down; requests must never wait for it.
- Options considered: block; drop and count; spill to disk.
- Decision: bounded channel, non-blocking send, drop and increment a metric.
- My reasoning: <fill in>
- Trade-offs accepted: analysis can miss events under load or during outages.
- Revisit when: dropped-event rate is high in normal operation.
### D-007: Rate limiter fail-open or fail-closed when Redis is down
- Status: Proposed (needs my decision at M3)
- Date: <fill in>
- Context: The shared limiter depends on Redis, which can fail.
- Options considered: fail-open (allow); fail-closed (reject); fall back to the in-memory limiter.
- Decision: <to be decided at M3>
- My reasoning: <fill in>
- Trade-offs accepted: open risks overload; closed risks an outage caused by the limiter itself.
- Revisit when: Redis reliability or the cost of abuse changes.
### D-008: Protective actions are bounded and expire
- Status: Proposed
- Date: <fill in>
- Context: A wrong verdict must not cause a lasting outage.
- Options considered: unbounded actions; bounded with a floor and TTL; advisory only.
- Decision: the gateway may only reduce a route's limit down to a configured floor; actions expire with the verdict TTL; a config kill switch disables them.
- My reasoning: <fill in>
- Trade-offs accepted: slower or weaker response to real attacks.
- Revisit when: real traffic shows the bounds are too tight or too loose.
### D-009: Gateway caches verdicts locally instead of reading Redis per request
- Status: Proposed
- Date: <fill in>
- Context: Per-request Redis reads add latency and a hard dependency.
- Options considered: read Redis each request; background refresh into a local snapshot.
- Decision: background refresher with a maximum staleness, after which verdicts are ignored.
- My reasoning: <fill in>
- Trade-offs accepted: decisions can lag by the refresh interval.
- Revisit when: reaction time matters more than the extra dependency.
### D-010: Circuit breaker written from scratch
- Status: Proposed
- Date: <fill in>
- Context: Learning goal is concurrency and state-machine testing.
- Options considered: use a library; write it myself.
- Decision: write it myself with an injected clock.
- My reasoning: <fill in>
- Trade-offs accepted: more time; possible subtle bugs a mature library avoids.
- Revisit when: this stops being a learning project.
### D-011: LLM receives aggregated numbers only, output is advisory
- Status: Proposed
- Date: <fill in>
- Context: Logs and request data are untrusted; prompt injection is a risk.
- Options considered: send raw log lines; send aggregates only.
- Decision: aggregates only; validate structured output; the statistical verdict never depends on the LLM.
- My reasoning: <fill in>
- Trade-offs accepted: the LLM has less context, so explanations are less specific.
- Revisit when: explanations are too vague to be useful.
### D-012: Kafka client library
- Status: Proposed (needs my decision at M5)
- Date: <fill in>
- Context: Need a Go Kafka client.
- Options considered: `kafka-go`, `franz-go`, a cgo-based client.
- Decision: <to be decided at M5>
- My reasoning: <fill in>
- Trade-offs accepted: <fill in>
- Revisit when: <fill in>
### D-013: Repo name and module path
- Status: Decided
- Date: 2026-10-18
- Context: The repo name becomes the Go module path, which appears in every internal import, so it is cheapest to settle before any code exists. The first repo name, `AI-Assisted-Api-Gateway-Project`, was mixed case and carried a redundant `-Project` suffix.
- Options considered: keep `AI-Assisted-Api-Gateway-Project`; rename to lowercase `ai-assisted-api-gateway`.
- Decision: repo and module are both named `ai-assisted-api-gateway`, and the module path is `github.com/harshsharma2112/ai-assisted-api-gateway`.
- My reasoning: The module path must match the repo URL because `go get` uses the path to find the code on GitHub, and every import in the project starts with it. I used lowercase because Go treats uppercase and lowercase as different, and mixed case is awkward for the module proxy and harder to type. I renamed early because the repo was empty, so it cost only a settings change and not a rewrite of imports.
- Trade-offs accepted: a longer module path in every import; a one-off rename of the original repo.
- Revisit when: the project is moved to another account or organisation or is renamed. Changing the module path later means rewriting every internal import (and any external consumers' imports).