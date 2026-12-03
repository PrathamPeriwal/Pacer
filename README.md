# orbit

[![ci](https://github.com/PrathamPeriwal/Orbit/actions/workflows/ci.yml/badge.svg)](https://github.com/PrathamPeriwal/Orbit/actions/workflows/ci.yml)

A distributed job scheduler — the same class of problem Kubernetes' CronJob controller, Temporal, and Airflow solve — built from scratch in Go to demonstrate the mechanics most portfolio projects wave their hands at: leader election, exactly-the-right-amount-of-execution under crashes, safe concurrent claiming with zero external coordination, and message-queue migration done correctly.

No AI, no CRUD, no web frontend. A systems project, built to be defended in an interview.

## What it actually does

Define a job with a schedule (`@every 30s`) and a payload. `orbit` fires it on time, retries it on failure, never fires it twice for the same instant, survives a crashed scheduler or worker without losing or duplicating work, spreads execution across however many workers you run, and keeps one tenant's traffic from starving another's — through Postgres, etcd, Kafka, and Redis, with no manual intervention.

## Architecture

```mermaid
%%{init: {'theme':'base', 'themeVariables': {
  'background': '#0d1117',
  'primaryColor': '#21262d',
  'primaryTextColor': '#e6edf3',
  'primaryBorderColor': '#58a6ff',
  'lineColor': '#8b949e',
  'textColor': '#e6edf3',
  'fontSize': '16px'
}}}%%
flowchart TB
    subgraph COORD["COORDINATION"]
        direction LR
        ETCD[("etcd<br/>Raft consensus")]
    end

    subgraph COMPUTE["COMPUTE — N replicas each"]
        direction LR
        SL["Scheduler<br/><b>LEADER</b>"]:::leader
        SF1["Scheduler<br/>follower"]:::follower
        SF2["Scheduler<br/>follower"]:::follower
        W1["Worker 1"]:::worker
        W2["Worker 2"]:::worker
        W3["Worker 3"]:::worker
    end

    subgraph TRUTH["SOURCE OF TRUTH"]
        direction LR
        PG[("Postgres<br/>jobs · job_runs · outbox")]
    end

    subgraph STREAM["MESSAGE LAYER"]
        direction LR
        K{{"Kafka<br/>3 partitions"}}
    end

    SL -. campaign / lease .-> ETCD
    SF1 -. watching .-> ETCD
    SF2 -. watching .-> ETCD

    SL ==>|"materialize due runs, reap dead leases"| PG
    PG ==>|"outbox rows"| SL
    SL ==>|"dispatch, hash-partitioned by JobID"| K

    K -. consumer group .-> W1
    K -. consumer group .-> W2
    K -. consumer group .-> W3

    W1 ==>|"claim · fence · complete"| PG
    W2 ==>|"claim · fence · complete"| PG
    W3 ==>|"claim · fence · complete"| PG

    classDef leader fill:#ff6b6b,stroke:#c92a2a,stroke-width:3px,color:#fff,font-weight:bold
    classDef follower fill:#495057,stroke:#212529,color:#adb5bd
    classDef worker fill:#4dabf7,stroke:#1864ab,color:#fff,font-weight:bold

    style COORD fill:#3d3300,stroke:#ffd43b,stroke-width:2px,color:#ffd43b
    style COMPUTE fill:#0c2d48,stroke:#4dabf7,stroke-width:2px,color:#4dabf7
    style TRUTH fill:#0b3d0b,stroke:#51cf66,stroke-width:2px,color:#51cf66
    style STREAM fill:#4a1e00,stroke:#ff922b,stroke-width:2px,color:#ff922b
```

Only the scheduler drawn in red is doing anything at any given moment — the others are idle followers, watching etcd, ready to take over.

## How a job runs, end to end

```mermaid
%%{init: {'theme':'base', 'themeVariables': {
  'background': '#0d1117',
  'primaryColor': '#21262d',
  'primaryTextColor': '#e6edf3',
  'primaryBorderColor': '#58a6ff',
  'lineColor': '#8b949e',
  'textColor': '#e6edf3',
  'actorBkg': '#21262d',
  'actorBorder': '#58a6ff',
  'actorTextColor': '#e6edf3',
  'actorLineColor': '#8b949e',
  'signalColor': '#8b949e',
  'signalTextColor': '#e6edf3',
  'labelBoxBkgColor': '#21262d',
  'labelBoxBorderColor': '#58a6ff',
  'labelTextColor': '#e6edf3',
  'loopTextColor': '#e6edf3',
  'noteBkgColor': '#3d3300',
  'noteTextColor': '#ffd60a',
  'noteBorderColor': '#ffd60a',
  'activationBkgColor': '#30363d',
  'activationBorderColor': '#58a6ff',
  'sequenceNumberColor': '#0d1117'
}}}%%
sequenceDiagram
    autonumber
    participant J as jobs
    participant S as Scheduler
    participant O as outbox
    participant K as Kafka
    participant W as Worker
    participant R as job_runs

    rect rgb(13, 45, 74)
    Note over S,J: every poll_interval — only on the LEADER
    S->>J: SELECT due jobs FOR UPDATE SKIP LOCKED
    S->>R: INSERT (job_id, scheduled_for) ON CONFLICT DO NOTHING
    S->>O: INSERT outbox row
    S->>J: UPDATE next_run_at
    Note right of O: all four writes are ONE Postgres transaction
    end

    rect rgb(74, 58, 10)
    S->>O: SELECT undispatched FOR UPDATE OF o SKIP LOCKED
    S->>K: publish(run_id) — key = job_id, so it's always the same partition
    S->>O: UPDATE dispatched_at = now()
    end

    rect rgb(15, 64, 35)
    K-->>W: deliver (this worker owns the partition)
    W->>R: UPDATE status='running' WHERE status='pending'
    alt claimed successfully
        W->>W: execute(payload)
        alt succeeded
            W->>R: UPDATE status='succeeded'
        else failed, attempts remain
            W->>R: UPDATE status='pending', attempt += 1
            W->>O: INSERT outbox row — retry needs dispatching too
        else failed, attempts exhausted
            W->>R: UPDATE status='failed'
        end
    else already claimed — duplicate delivery
        Note over W: harmless no-op, thanks to fencing
    end
    W->>K: commit offset
    end
```

Blue = materialize, yellow = dispatch, green = claim-execute-report. Each zone is its own atomic step. No distributed transaction spans Postgres and Kafka; the outbox row makes the handoff between them safe.

## Run lifecycle

```mermaid
%%{init: {'theme':'base', 'themeVariables': {
  'background': '#0d1117',
  'primaryColor': '#21262d',
  'primaryTextColor': '#e6edf3',
  'primaryBorderColor': '#58a6ff',
  'lineColor': '#8b949e',
  'textColor': '#e6edf3',
  'noteBkgColor': '#3d3300',
  'noteTextColor': '#ffd60a',
  'noteBorderColor': '#ffd60a'
}}}%%
stateDiagram-v2
    [*] --> pending: MaterializeDueRuns

    pending --> running: ClaimRun / ClaimRuns<br/>(fenced by worker ID)

    running --> succeeded: CompleteRun
    running --> pending: FailRun<br/>attempt < MaxAttempts
    running --> failed: FailRun<br/>attempt = MaxAttempts
    running --> pending: lease expired, retriable
    running --> failed: lease expired, exhausted

    succeeded --> [*]
    failed --> [*]

    note right of running
        claim_expires_at is the lease.
        ReapExpiredLeases reclaims a run
        whose worker died without ever
        calling Complete/FailRun.
    end note

    classDef terminal fill:#495057,color:#fff
    classDef active fill:#0c2d48,stroke:#58a6ff,color:#e6edf3
    class succeeded,failed terminal
    class pending,running active
```

## System design concepts, and where they actually live

Every one of these is implemented and covered by a test that proves the property.

| Concept | Where | What it actually proves |
|---|---|---|
| **Idempotent, exactly-once-enough execution** | `migrations/0001_init.up.sql` (`UNIQUE (job_id, scheduled_for)`) | The database refuses a duplicate firing |
| **Safe concurrent claiming, zero coordination** | `internal/store/runs.go` (`ClaimRuns`, `SELECT ... FOR UPDATE SKIP LOCKED`) | 5 goroutines race for 1 row; exactly 1 wins, proven under `-race` |
| **Fencing** | `internal/store/runs.go` (`CompleteRun`, `FailRun`) | A worker whose lease expired can't overwrite a result that isn't its to write — proven in `TestCompleteRunFencing` |
| **Misfire collapsing** | `internal/job/schedule.go` (`Schedule.FastForward`) | A scheduler down for an hour fires once on restart, not 120 times |
| **Overlap policy** | `jobs.concurrency_policy`, `MaterializeDueRuns` | `allow` (the default) starts a new run while an earlier one is still in flight. `forbid` skips that occurrence and still advances `next_run_at` — proven in `TestMaterializeDueRunsForbidSkipsOverlap` and `TestMaterializeDueRunsAllowOverlaps` |
| **Idempotent side effect** | `migrations/0003_concurrency_webhook.up.sql` (`webhook_deliveries`), `cmd/worker/execute.go` | A `webhook_url` payload POSTs once per run id. A second `execute` of the same run does not POST again after success is recorded — proven in `TestWebhookPostsOnce`. The `Idempotency-Key` header is the run id, for the crash window before that record is written |
| **Leader election** | `internal/election` (etcd session/campaign/resign) | Only one scheduler replica does work; graceful failover is sub-second, crash failover is bounded by the election TTL — both measured live |
| **Transactional outbox** | `migrations/0002_outbox.up.sql`, `store.DispatchOutbox` | Solves the dual-write problem: a Postgres commit and a Kafka publish aren't atomic, so the outbox row is |
| **Consistent hashing** | `internal/hashring` | Adding a 6th node to a 5-node ring remaps ~16% of keys (measured), not the ~83% a naive `hash % N` would |
| **Partition-aware message routing** | `internal/queue/balancer.go` (`HashBalancer`) | A job's runs land on the same Kafka partition, and in steady state the same worker. Verified live: 27/27 job-A firings via Kafka to one worker, 28/28 job-B firings to a different one, zero mixing. The one exception, a job-A run on job-B's worker, came from the reconciliation sweep, which bypasses Kafka and its partition affinity entirely. Expected |
| **Reconciliation as a safety net, not a religion** | `cmd/worker` (`sweepLoop`) | If the outbox/Kafka path is ever down, the original batch-poll claim path still finds the work |
| **Per-tenant rate limiting without spending retries** | `internal/ratelimit` (Lua-scripted token bucket in Redis), `cmd/worker` (`handleRunID`) | An `EVAL`-atomic token bucket, checked before `ClaimRun` — proven not to over-admit under concurrency in `TestAllowNoOverAdmitConcurrent`, the same "race for one slot" shape as `TestClaimRunsNoDoubleClaim`. A throttled run is deferred to `sweepLoop` rather than `FailRun`, so backpressure never spends one of the run's real `MaxAttempts` |
| **Metrics as a cross-cutting exception to strict containment** | `internal/metrics` | Verified live: real Prometheus scrape of both binaries via `host.docker.internal`, real Grafana query through its own provisioned datasource proxy — `orbit_runs_claimed_total{path="sweep"}` and `orbit_runs_completed_total{status="succeeded"}` both landed on the exact count of runs observed executing |
| **Distributed tracing across an async boundary** | `internal/tracing`, `internal/queue/tracing.go` (`kafkaHeaderCarrier`) | HTTP carries trace context in a standard header with middleware to inject and extract it; Kafka has neither. `kafkaHeaderCarrier` bridges OpenTelemetry's `propagation.TextMapCarrier` to `kafka.Header` slices, so a span started in `cmd/scheduler` survives a topic and resumes as the parent of a span in a different `cmd/worker` process. Verified live via Jaeger's API: producer (`orbit.runs publish`) and consumer (`orbit.runs consume`) share one trace ID with correct parent-child linkage, and `claim_run`/`execute` nest underneath |
| **Two independent self-healing mechanisms composing correctly** | `deploy/k8s/scheduler.yaml` (2 replicas, `PodDisruptionBudget`) | etcd's election and Kubernetes' reconciliation loop solve *different* failure modes and don't know about each other. Verified live on a real `kind` cluster: deleting the leader pod triggered a graceful `Resign`, the etcd-elected standby took over in ~2s, and the Deployment controller independently replaced the deleted pod |
| **Real load testing surfaces real bugs** | `cmd/loadtest`, `internal/queue.NewPublisher` (`BatchTimeout`) | Seeding 1000 jobs found kafka-go's default 1-second producer linger silently serializing every dispatch. A one-line fix produced a ~9x throughput improvement, with before/after P50/P95/P99 numbers |
| **"Kill -9 everything" as a literal test plan, not a slogan** | `deploy/compose` (Kafka outage), any running scheduler/worker (SIGKILL) | Three real kills: a worker mid-execution, the leader mid-burst, the broker mid-workload. Each checked against seeded-vs-terminal-count, scoped to the test's own tenant: zero loss, every time. The worker kill greps a distinct per-job token from every worker's log to confirm `execute()` itself, not only the database row, ran exactly once |
| **A real write path, not a widened test surface** | `cmd/api` | Create/get/list over plain `net/http`, ending in the same `internal/store` calls every other binary uses. Verified live end to end: a job created over HTTP, materialized by a real scheduler, dispatched over Kafka, executed by a real worker — 7 consecutive successful firings, zero failures |

## Proven under real failure, not just designed for it

Every diagram above is the intended design. These two are what happened when it was pushed against real infrastructure.

**Leader failover — graceful vs. crash, side by side:**

```mermaid
%%{init: {'theme':'base', 'themeVariables': {
  'background': '#0d1117',
  'primaryColor': '#21262d',
  'primaryTextColor': '#e6edf3',
  'primaryBorderColor': '#58a6ff',
  'lineColor': '#8b949e',
  'textColor': '#e6edf3',
  'actorBkg': '#21262d',
  'actorBorder': '#58a6ff',
  'actorTextColor': '#e6edf3',
  'actorLineColor': '#8b949e',
  'signalColor': '#8b949e',
  'signalTextColor': '#e6edf3',
  'labelBoxBkgColor': '#21262d',
  'labelBoxBorderColor': '#58a6ff',
  'labelTextColor': '#e6edf3',
  'loopTextColor': '#e6edf3',
  'noteBkgColor': '#3d3300',
  'noteTextColor': '#ffd60a',
  'noteBorderColor': '#ffd60a',
  'activationBkgColor': '#30363d',
  'activationBorderColor': '#58a6ff',
  'sequenceNumberColor': '#0d1117'
}}}%%
sequenceDiagram
    participant A as Scheduler A
    participant E as etcd
    participant B as Scheduler B

    A->>E: Campaign()
    E-->>A: elected leader
    B->>E: Campaign() — blocks, waiting

    rect rgb(15, 64, 35)
    Note over A,B: Graceful shutdown — SIGTERM
    A->>E: Resign()
    E-->>B: elected leader
    Note over A,B: same second in the logs
    end

    rect rgb(74, 20, 20)
    Note over A,B: Crash — SIGKILL, no Resign()
    A--xE: keepalives stop
    Note over E: lease expires after ORBIT_ELECTION_TTL (3s in the demo)
    E-->>B: elected leader
    Note over A,B: ~3.7s later — measured
    end
```

A clean shutdown hands off in under a second because `Resign()` actively releases the election key. A hard crash costs the full TTL, because that's the only way etcd can tell "dead" from "just slow" — a dial you choose, not a bug. The same tradeoff, with the measured numbers, is in [Watch it fail over](#watch-it-fail-over).

**Consistent hashing, holding up under a live 2-job, 3-worker run:**

```mermaid
%%{init: {'theme':'base', 'themeVariables': {
  'background': '#0d1117',
  'primaryColor': '#21262d',
  'primaryTextColor': '#e6edf3',
  'primaryBorderColor': '#58a6ff',
  'lineColor': '#8b949e',
  'textColor': '#e6edf3',
  'fontSize': '16px'
}}}%%
flowchart LR
    JA["Job A<br/><i>@every 1s</i>"]:::jobA
    JB["Job B<br/><i>@every 1s</i>"]:::jobB

    JA -->|"hash(JobID)"| P1(("Partition 1")):::hot
    JB -->|"hash(JobID)"| P2(("Partition 2")):::hot
    P0(("Partition 0")):::cold

    P1 --> W3["Worker 3<br/><b>27 / 27 job-A runs</b>"]:::jobA
    P2 --> W1["Worker 1<br/><b>28 / 28 job-B runs</b>"]:::jobB
    P0 -.->|"no traffic this run"| W2["Worker 2<br/>idle"]:::idle

    classDef jobA fill:#ff922b,stroke:#d9480f,color:#fff,font-weight:bold
    classDef jobB fill:#7950f2,stroke:#5f3dc4,color:#fff,font-weight:bold
    classDef hot fill:#ffd43b,stroke:#f08c00,color:#000
    classDef cold fill:#e9ecef,stroke:#adb5bd,color:#868e96
    classDef idle fill:#f1f3f5,stroke:#ced4da,color:#adb5bd
```

Zero mixing across dozens of firings — every job-A run went to worker 3, every job-B run to worker 1. Worker 2 sitting idle is what 2 distinct job keys spread across 3 partitions produces; with real job/tenant cardinality this evens out on its own.

## Load and chaos testing

**Why not k6.** k6 measures request/response latency, and nothing in orbit's due-to-completed path is an HTTP request — it's a Postgres poll, an outbox dispatch, and a Kafka hop. Pointing k6 at it would mean building `cmd/api` just to give a load tool something to call, or aiming it at `/metrics`, which says nothing about the workload. `cmd/loadtest` is a plain Go client that seeds jobs through the same `Store` every other binary uses, waits for a terminal run, and reads the results back.

```bash
go run ./cmd/loadtest   # ORBIT_LOADTEST_JOBS (default 1000), ORBIT_LOADTEST_TENANTS (default 20)
```

Latency is reported as three segments, using columns every run already has:

| Segment | Formula | What dominates it |
|---|---|---|
| Scheduler lag | `created_at - scheduled_for` | `ORBIT_POLL_INTERVAL` and `ORBIT_BATCH_SIZE`. The materialize ceiling is `batch_size / poll_interval` runs/sec, by construction |
| Dispatch + delivery | `started_at - created_at` | Outbox tick + Kafka publish/consume |
| Execution | `finished_at - started_at` | `execute()` itself |

Jobs are spread across many tenants (`ORBIT_LOADTEST_TENANTS`). A single-tenant burst would measure `internal/ratelimit`'s per-tenant cap, 10/s by default, instead of the pipeline's throughput. That burst is its own measurement, and its one real surprise is in [Known limitations](#known-limitations).

**A real bug, found by running it.** The first run (1000 jobs, poll_interval=5s, batch_size=50 → a documented ceiling of 10 runs/sec) materialized only 200 jobs in 3 minutes, nowhere near the ~1800 the ceiling predicts. `internal/queue.Publisher`'s `kafka.Writer` never set `BatchTimeout`, so it used kafka-go's default of a full second. `store.DispatchOutbox` calls `Publish` once per row in a sequential loop, and each call blocked on that second of linger with nothing else to batch with — every dispatched run paid ~1s of avoidable, serialized delay. Fixed with one line (`BatchTimeout: 10 * time.Millisecond`):

| Segment | Before fix (p50 / p99) | After fix (p50 / p99) |
|---|---|---|
| Scheduler lag | 1m40.8s / 2m31.0s | 51.5s / 1m36.5s |
| Dispatch + delivery | 16.1s / 40.4s | 341ms / 636ms |
| Execution | 11ms / 28ms | 1ms / 4ms |
| End-to-end | 1m41.8s / 2m51.2s | 51.6s / 1m37.0s |
| Jobs completed in 3 min | 200 / 1000 | 1000 / 1000 |

After the fix, the "before" 3-minute timeout (200/1000) became a 97-second full completion (1000/1000). The scheduler-lag numbers now track the stated `batch_size`/`poll_interval` ceiling almost exactly: a P99 reproducible from the config.

### Chaos: kill -9 everything, prove no loss

Three scenarios, each with the invariant decided before running anything: seeded count vs. terminal `job_runs` count, scoped to the test's own tenant so shared-infra noise can't contaminate it.

**1. SIGKILL a worker mid-execution.** An 8-second payload was too short: the worker had already called `CompleteRun` before the hand-timed kill landed. A 15-second payload, safely under the 30s lease, closed that race. `kill -9` the worker holding the lease, `ReapExpiredLeases` reclaims it (`pending`, `attempt=2`) once the lease genuinely expires, and a *different*, surviving worker claims and completes it.

A terminal `status` row is bookkeeping: a worker killed partway through and a second worker that finished the job look identical in the database. To check the execution itself, each payload carried a distinct message (`execute()` logs `executed: <message>`), and every worker's log was grepped for the killed run's token. **Result: exactly one `executed: verify-token-1` line across all logs, from the surviving worker on attempt 2 — zero from the killed one, whose process died mid-`sleep()`, before reaching the log line.**

**2. SIGKILL the leader scheduler mid-burst.** Seeded 200 jobs, killed the leader (`kill -9`, no `Resign()` — the crash path) after only 100 of 200 had materialized. The standby was elected in ~6-7s, bounded by `ORBIT_ELECTION_TTL` (10s) with no graceful handoff to speed it up, and resumed materializing the other 100 without being told to. **Result: 200/200 succeeded, 0 failed, zero jobs lost across the gap** — the scenario the outbox pattern and the fenced `pending` state exist for.

**3. Stop Kafka entirely, mid-workload.** Seeded 30 jobs, then `docker stop`'d Kafka. The scheduler logged repeated `dial tcp ...: connection refused` on every dispatch attempt and kept ticking; the worker logged the same on every consume attempt and kept running. Neither crashed. `sweepLoop`'s periodic Postgres-only `SKIP LOCKED` scan never touches Kafka, and it claimed and executed all 30 anyway. **Result: 30/30 succeeded with the broker down for the whole run**, checked via `job_runs` state — the "sweep claimed" log line only prints when a pass finds something, so its absence proves nothing.

## Getting started

### Run the whole system — Docker only, no Go toolchain

```bash
# Infrastructure, schema migrations, 2 schedulers, 3 workers, and the API, in one command
docker compose -f deploy/compose/docker-compose.yml --profile app up -d --build \
  --scale scheduler=2 --scale worker=3

# Seed a job over real HTTP -- see "API" below for the full contract
curl -s -X POST http://localhost:8080/jobs -H "Content-Type: application/json" -d \
  '{"tenant_id":"demo","name":"hello","schedule":"@every 10s","payload":{"message":"hello from orbit"}}'

# Watch it work
docker compose -f deploy/compose/docker-compose.yml logs -f scheduler worker
```

`scheduler=2` is the interesting part: both containers start, exactly one wins the etcd election, and the other waits as a hot standby. `docker kill` the leader and the standby takes over — see [Watch it fail over](#watch-it-fail-over).

Schema creation is not a step here. A `migrate` service (golang-migrate) applies `migrations/*.up.sql` before the app starts and records the applied version, so it re-runs safely on every boot, including a plain `up -d`. The host workflow and the test suite need those tables too.

> Upgrading a database created before that service existed? It has tables but no `schema_migrations` row, so baseline it once — the exact command is commented in `deploy/compose/docker-compose.yml` above the `migrate` service. It writes only the version marker and touches no data.

### Develop on it — Go 1.26+

The app services sit behind a `--profile app` gate, so a bare `up -d` starts infrastructure and migrations only, leaving the binaries to you:

```bash
docker compose -f deploy/compose/docker-compose.yml up -d

go run ./cmd/scheduler
go run ./cmd/worker
go run ./cmd/api
```

Run a second `go run ./cmd/worker` in another terminal and watch work split across both. Run a second `go run ./cmd/scheduler` and only one logs "elected leader." Kill it and the other takes over.

Don't mix the two: an `app`-profile scheduler and a `go run` scheduler both join the same election, which is legal but makes it hard to tell which process you're watching.

## API

`cmd/api` is the only write path into `jobs` that isn't raw SQL. Every earlier phase ran against jobs inserted by hand via `psql` — fine for development, not something a real system hands its users. It owns no scheduling or execution logic: every request ends in the same `internal/store.CreateJob`/`GetJob`/`ListJobs` calls the rest of the system already had, over plain `net/http` with Go 1.22's pattern-matching `ServeMux`. No router library.

| Method & path | What it does |
|---|---|
| `POST /jobs` | Create a job. Body: `tenant_id`, `name`, `schedule` (required), plus optional `payload`, `enabled`, `max_attempts`, and `concurrency_policy` (`allow` or `forbid`, default `allow`). Returns `201` with the created job, or `400` on a bad schedule, a bad concurrency policy, a missing required field, or malformed JSON. |
| `GET /jobs/{id}` | Fetch one job by ID. `404` if it doesn't exist. |
| `GET /jobs` | List jobs, most recent `limit` (default 50, max 500). |

```bash
curl -s -X POST http://localhost:8080/jobs -H "Content-Type: application/json" -d \
  '{"tenant_id":"acme","name":"nightly-report","schedule":"@every 1h","payload":{"message":"hi"}}'
```

`concurrency_policy=allow` (the default, and the behavior of every job created before the column existed) starts a new run even if an earlier one for that job is still pending or running. `forbid` skips that occurrence and still advances `next_run_at`, so a slow run does not queue a backlog of the same job behind it. It does not cancel the run already in flight, and it does not change the lease: one run that outlives `ORBIT_LEASE` can still be reaped and executed again. That lease interaction is in [Known limitations](#known-limitations).

A payload with `webhook_url` is the one real side effect. The worker POSTs the payload JSON with `Idempotency-Key` set to the run id, and records success in `webhook_deliveries`. A retry after that record exists does not POST again. The crash window between the POST and that record, and why `409` counts as delivered, is in [Known limitations](#known-limitations). Payloads without `webhook_url` still log, sleep, or fail exactly as before.

Two deliberate design choices:

- **`NextRunAt` is computed server-side, never accepted from the caller.** A job's first run is one schedule interval after creation (`Schedule.NextRun`: "the job's creation time, if it has never run"). Accepting it from the client would let two callers with the same schedule string get inconsistent first-fire semantics.
- **The list endpoint has its own response type (`jobSummaryResponse`).** `store.JobSummary` carries no JSON tags, since its only other caller, `cmd/tui`, never serializes it. Marshaling it directly would silently emit Go field names (`"TenantID"`) instead of the snake_case every other endpoint uses (`"tenant_id"`). The project's own tests caught it; `go vet` and the compiler never would.

**Verified live**: scheduler, worker, and api running together, a job created over HTTP on a 5-second schedule, `job_runs` watched directly in Postgres. 7 consecutive `succeeded` executions, zero failures, claimed by a real worker — the same materialize → dispatch → claim → execute pipeline as every other entry point.

The missing update, delete, pause, and auth are in [Known limitations](#known-limitations).

## Watch it fail over

![leader failover: crash vs. graceful](docs/failover.gif)

Both halves of that recording are real, unedited, and reproducible — `demo/failover-demo.sh` is the script it runs. The load-bearing claim here is that killing the active scheduler doesn't stop jobs from firing, and that **the two ways of killing it behave differently**. About a minute, on your own machine:

Start two schedulers and find the leader:

```bash
docker compose -f deploy/compose/docker-compose.yml --profile app up -d --build \
  --scale scheduler=2 --scale worker=3

docker compose -f deploy/compose/docker-compose.yml logs scheduler | grep -E "campaigning|elected leader"
```

Exactly one container logs `elected leader`. The other stays on `campaigning for leadership` — a hot standby, already connected to etcd, Postgres, and Kafka, blocked inside `Campaign` waiting for the key to free up.

**Graceful — `docker stop` (SIGTERM):**

```bash
docker stop compose-scheduler-1   # whichever one logged "elected leader"
```

The process catches SIGTERM, stops its tick loop, and calls `Resign()` before exiting, which deletes the election key immediately. The standby's blocked `Campaign` returns **in milliseconds**.

**Crash — `docker kill` (SIGKILL):**

```bash
docker kill compose-scheduler-1
```

SIGKILL cannot be caught, so nothing resigns. The election key survives, held by a process that no longer exists, until its etcd lease expires — up to `ORBIT_ELECTION_TTL` (10s by default). Only then is the standby promoted.

That gap is the price of detecting a death nobody announced, and every lease-based system pays it. A shorter TTL fails over faster but lets a brief etcd hiccup evict a healthy leader; a longer one survives network blips at the cost of a longer silent window.

| | signal | resign? | time to next leader | measured |
|---|---|---|---|---|
| `docker stop` | SIGTERM | yes, explicit `Resign()` | bounded by an etcd round-trip | **290 µs** |
| `docker kill` | SIGKILL | no — process is simply gone | up to `ORBIT_ELECTION_TTL` (10s) | **8.6 s** |

Those are from one sitting on a laptop. The ~30,000× gap between them is the point, and it comes from the design. The log lines behind the recording above:

```
# CRASH — no resign, so the standby waits out a lease nobody released
$ docker kill compose-scheduler-1                        # killed at 23:38:42
scheduler-2  2026-09-17T23:38:50.582107465Z  elected leader
                                  └─ 8.6s after the kill

# GRACEFUL — Resign() deletes the key, and the standby is already blocked on it
$ docker stop compose-scheduler-2
scheduler-2  2026-09-17T23:39:01.959640429Z  resigned leadership
scheduler-1  2026-09-17T23:39:01.959930220Z  elected leader
                                  └─ 290µs after the resign
```

Through both events, the workers logged 22 executions of a 5-second job without a gap.

Neither container comes back on its own. Both declare `restart: unless-stopped`, but Docker suppresses that policy for any container an operator stopped or killed by hand: `docker inspect` after a `docker kill` reports `RestartPolicy=unless-stopped`, `Status=exited`, `RestartCount=0`. The policy fires when the process dies on its own, not when you kill it from outside. Bring the old leader back yourself and it rejoins as the standby:

```bash
docker start compose-scheduler-1
```

Worth knowing before designing a chaos test around it: "I killed the container and it healed" is not something `restart: unless-stopped` will give you, and a distroless image has no shell to `docker exec ... kill 1` with either.

Jobs keep firing either way, and the crash loses nothing: `next_run_at` lives in Postgres, not in the dead scheduler's memory, so the incoming leader materialises whatever came due during the gap on its first tick.

## Terminal dashboard

```bash
go run ./cmd/tui
```

A single-screen, read-only view of live scheduler state, the `k9s`/`lazydocker`-style alternative to querying Postgres by hand during a demo. It polls `internal/store` every 2s (`tea.Tick`, no manual refresh) and shows:

- **Jobs** — id, tenant, name, schedule, enabled, and next run time (rendered relative to now, e.g. `in 5s` / `12s ago` — an overdue job is a sign the scheduler is falling behind).
- **Run status counts** — pending, running, succeeded, failed, scoped to the most recent 500 runs by ID (`RunStatusCounts` in `internal/store/dashboard.go`), not a time window. An `ORDER BY id DESC LIMIT n` scan costs the same at a thousand rows or a hundred million; a `created_at` window would scan every older row to rule it out.

`q` or `ctrl+c` quits. Like the other binaries it's configured entirely by `ORBIT_*` environment variables (`ORBIT_DATABASE_URL`, defaulting to `store.DefaultDevDSN`): no flags, no config file, and it never writes. No job creation or run cancellation from here, the same restraint behind deferring a pluggable executor.

## Observability

`cmd/scheduler` and `cmd/worker` each expose a Prometheus `/metrics` endpoint. `internal/metrics` is the only package that imports `prometheus/client_golang`, the same containment principle as store, election, queue, and ratelimit for their own infra dependencies. `deploy/compose` runs Prometheus and Grafana, with Prometheus auto-provisioned as Grafana's datasource.

Prometheus scrapes both binaries wherever they're running: host processes via `host.docker.internal`, and `--profile app` containers via Docker's DNS, which returns one A record per replica. That second path uses `dns_sd_configs` rather than a static target, so `--scale worker=3` is picked up without naming replicas in the scrape config. Both sets of jobs are configured permanently; whichever isn't running simply reports no targets.

```bash
open http://localhost:9090   # Prometheus — raw queries, scrape target health
open http://localhost:3001   # Grafana — Prometheus pre-wired as the default datasource
```

| Metric | Type | What it proves |
|---|---|---|
| `orbit_runs_materialized_total` | counter | Runs actually created by `MaterializeDueRuns` |
| `orbit_schedule_misfires_total` | counter | Missed occurrences `FastForward` collapsed away — how far behind the scheduler has fallen |
| `orbit_runs_dispatched_total` | counter | Successful Kafka publishes via the outbox |
| `orbit_runs_claimed_total{path}` | counter | Claims by path (`kafka` vs `sweep`) — a live number for "reconciliation as a safety net" |
| `orbit_runs_completed_total{status}` | counter | Outcomes by result (`succeeded` / `retried` / `failed`) |
| `orbit_runs_rate_limited_total` | counter | Runs deferred because their tenant was over budget |
| `orbit_runs_skipped_total{reason}` | counter | Occurrences `MaterializeDueRuns` deliberately did not create: `concurrency` (a `forbid` overlap) or `invalid_schedule` (the job was disabled so one bad spec cannot stall the tick) |
| `orbit_leader_status` | gauge | 1 on the scheduler replica holding leadership, 0 elsewhere. Scrape replicas on distinct ports and a failover shows up as one line dropping while another rises |
| `orbit_run_execution_duration_seconds` | histogram | Time spent in `execute()` — the raw material for the P50/P95/P99 numbers |

**Verified live**, against real Prometheus and Grafana, and internally consistent. `orbit_runs_materialized_total` and `orbit_runs_dispatched_total` matched exactly. `orbit_runs_claimed_total{path="sweep"}` and `orbit_runs_completed_total{status="succeeded"}` both landed on the same count as the runs observed executing in the logs. `orbit_run_execution_duration_seconds_count` was nonzero on the worker and correctly zero on the scheduler, since execution only happens in one of them. That run was claimed entirely by the reconciliation sweep, because a Kafka consumer-group join outlasted the sweep's next tick — exactly the scenario the sweep exists for, and now a real number. Querying Prometheus directly and through Grafana's datasource proxy returned identical data.

### Tracing

`internal/tracing` installs an OpenTelemetry `TracerProvider` in both binaries at startup, exporting to Jaeger over OTLP/gRPC (`deploy/compose` runs `jaegertracing/all-in-one`, which accepts OTLP natively). `cmd/scheduler` starts a **producer** span in `internal/queue.Publisher.Publish` and injects it into the Kafka message's headers; `cmd/worker` extracts it in `Consumer.Next`, starting a **consumer** span as its child, with `claim_run` and `execute` nested one level deeper. Kafka has no standard header slot or middleware for trace context, so `internal/queue/tracing.go`'s `kafkaHeaderCarrier` is what lets a span survive sitting in a topic and resume in a different process.

```bash
open http://localhost:16686   # Jaeger UI — search by service (orbit-scheduler / orbit-worker) or trace ID
```

**Verified live**: scheduler and worker running, a job seeded, Jaeger's HTTP API queried directly. `orbit.runs publish` (service `orbit-scheduler`, root span) and `orbit.runs consume` (service `orbit-worker`) shared one trace ID with a correct `CHILD_OF` reference, and `orbit.worker claim_run` / `orbit.worker execute` nested correctly under the consumer span. A real cross-process, cross-Kafka-boundary trace. One gap surfaced along the way: the shared dev topic carries months of backlog, and a couple of old messages reused a run ID from the fresh test after a Postgres reset, so they appear in Jaeger as standalone root spans. That's correct W3C Trace Context behavior for a message with no `traceparent` header; the durable-topic tradeoff behind it is in [Known limitations](#known-limitations).

### Configuration

Every binary is configured entirely by environment variables. No config file, no flags.

The defaults below are the **host-process** values, which is what `go run` gets. Anything running inside a container needs different ones, because the defaults name host-mapped ports that only exist on the host:

| where it runs | Postgres | Kafka | Redis |
|---|---|---|---|
| host (`go run`, tests, TUI) | `localhost:5433` | `localhost:19092` | `localhost:6380` |
| compose (`--profile app`) | `postgres:5432` | `kafka:9095` | `redis:6379` |
| kind pods (`deploy/k8s`) | `host.docker.internal:5433` | `host.docker.internal:19094` | `host.docker.internal:6380` |

The Kafka column is the one that bites. `kafka:9092` looks like the obvious compose value and it's wrong: the connection succeeds, then topic creation fails, because the broker answers the controller lookup with the `PLAINTEXT` listener's advertised address (`localhost:19092`), which inside a container means that container. Each row uses a listener advertising an address resolvable from where the client runs; see the `kafka` service comments in `deploy/compose/docker-compose.yml`.

**`cmd/scheduler`**

| Variable | Default | Meaning |
|---|---|---|
| `ORBIT_NODE_ID` | `<hostname>-<pid>` | Identity used in leader election |
| `ORBIT_DATABASE_URL` | local dev Postgres | Postgres connection string |
| `ORBIT_POLL_INTERVAL` | `5s` | How often the leader ticks (materialize, reap, dispatch) |
| `ORBIT_BATCH_SIZE` | `50` | Max rows processed per tick |
| `ORBIT_ETCD_ENDPOINTS` | `localhost:2379` | Comma-separated etcd endpoints |
| `ORBIT_ELECTION_KEY` | `/orbit/scheduler-leader/` | etcd key the leader election runs on |
| `ORBIT_ELECTION_TTL` | `10s` | Leader session TTL — the failover-speed/flapping-sensitivity tradeoff |
| `ORBIT_KAFKA_BROKERS` | `localhost:19092` | Comma-separated Kafka brokers |
| `ORBIT_KAFKA_PARTITIONS` | `3` | Partition count for topic creation |
| `ORBIT_METRICS_ADDR` | `:9101` | Address the Prometheus `/metrics` endpoint binds to |
| `ORBIT_OTLP_ENDPOINT` | `localhost:4317` | Jaeger's OTLP/gRPC receiver address |

**`cmd/worker`**

| Variable | Default | Meaning |
|---|---|---|
| `ORBIT_WORKER_ID` | `<hostname>-<pid>` | Identity used for lease claims |
| `ORBIT_DATABASE_URL` | local dev Postgres | Postgres connection string |
| `ORBIT_LEASE` | `30s` | How long a claimed run is held before it's considered abandoned |
| `ORBIT_SWEEP_INTERVAL` | `30s` | How often the reconciliation sweep runs |
| `ORBIT_BATCH_SIZE` | `10` | Max rows the sweep claims per pass |
| `ORBIT_KAFKA_BROKERS` | `localhost:19092` | Comma-separated Kafka brokers |
| `ORBIT_KAFKA_GROUP` | `orbit-workers` | Consumer group — all workers should share this |
| `ORBIT_REDIS_ADDR` | `localhost:6380` | Redis address backing the per-tenant rate limiter |
| `ORBIT_RATE_LIMIT_PER_TENANT` | `10` | Token bucket capacity and refill rate, requests/sec, one ceiling for every tenant. See [Known limitations](#known-limitations) |
| `ORBIT_METRICS_ADDR` | `:9102` | Address the Prometheus `/metrics` endpoint binds to — different default from `cmd/scheduler` so running one of each locally doesn't collide |
| `ORBIT_OTLP_ENDPOINT` | `localhost:4317` | Jaeger's OTLP/gRPC receiver address |

**`cmd/api`**

| Variable | Default | Meaning |
|---|---|---|
| `ORBIT_DATABASE_URL` | local dev Postgres | Postgres connection string |
| `ORBIT_API_ADDR` | `:8080` | Address the HTTP API binds to |
| `ORBIT_METRICS_ADDR` | `:9103` | Address the Prometheus `/metrics` endpoint (and `/healthz`/`/readyz`) binds to |
| `ORBIT_OTLP_ENDPOINT` | `localhost:4317` | Jaeger's OTLP/gRPC receiver address |

**`cmd/tui`**

| Variable | Default | Meaning |
|---|---|---|
| `ORBIT_DATABASE_URL` | local dev Postgres | Postgres connection string |
| `ORBIT_TUI_REFRESH_INTERVAL` | `2s` | How often the dashboard polls the store |
| `ORBIT_TUI_JOB_LIMIT` | `50` | Max jobs shown in the table |
| `ORBIT_TUI_RUN_WINDOW` | `500` | How many of the most recent runs the status counts are scoped to |

## Kubernetes

`deploy/k8s` has real Deployment, Service, ConfigMap, Secret, PodDisruptionBudget, and HorizontalPodAutoscaler manifests for `cmd/scheduler`, `cmd/worker`, and `cmd/api`. It isn't `deploy/compose`'s infra re-packaged as YAML. Postgres, etcd, Kafka, Redis, and Jaeger stay where `deploy/compose` already runs them; in a real deployment they'd be managed services (RDS, MSK, ElastiCache) or their maintainers' Helm charts, not hand-rolled StatefulSets. `deploy/docker/{scheduler,worker,api}.Dockerfile` are multi-stage builds onto `gcr.io/distroless/static-debian12`: no shell, no package manager, nothing for a CVE scanner to flag but the binary's own dependencies.

```bash
kind create cluster --name orbit
docker build -f deploy/docker/scheduler.Dockerfile -t orbit-scheduler:dev .
docker build -f deploy/docker/worker.Dockerfile -t orbit-worker:dev .
kind load docker-image orbit-scheduler:dev orbit-worker:dev --name orbit
kubectl apply -k deploy/k8s
```

The scheduler runs 2 replicas on purpose. That's the point of putting it under a ReplicaSet. `internal/election`'s etcd campaign decides which one does any work; the other sits as a warm standby, already past its own startup and campaign, ready to take over the instant the leader's session lapses. A `PodDisruptionBudget` (`minAvailable: 1`) keeps a voluntary disruption, a node drain or a cluster upgrade, from evicting both at once. The worker runs behind a CPU-based `HorizontalPodAutoscaler`, an honest signal that's actually available. The queue-depth signal that would really justify scaling needs a `custom.metrics.k8s.io` adapter reading Kafka consumer lag from Prometheus, such as KEDA's Kafka scaler. Real infrastructure this project doesn't run yet, named here instead of faked.

**Verified live**: both Deployments on a real local `kind` cluster, a job seeded, then materialize → dispatch → consume → execute watched end to end from inside the cluster. A real bug turned up along the way. Kafka's `KAFKA_ADVERTISED_LISTENERS` was hardcoded to `localhost:19092`, which only worked because the scheduler used to run as a host process. Inside a pod, "localhost" is the pod itself. Fixed with a second listener (`K8S`, advertised as `host.docker.internal:19094`) for in-cluster clients, the standard multi-listener pattern for internal-vs-external traffic. See the `kafka` service comment in `deploy/compose/docker-compose.yml`. Failover holds up the same way under Kubernetes: `kubectl delete pod` sends a graceful `SIGTERM` first, the standby was elected within ~2 seconds via `Resign`, and the Deployment controller independently replaced the deleted pod to restore the replica count. etcd's election and Kubernetes' reconciliation loop, composing correctly.

**Liveness and readiness are separate endpoints, and the split is the interesting part.** `/healthz` deliberately checks nothing but itself, because a failed liveness probe *kills* the container. Wiring a dependency check to it would turn a brief Postgres outage into a fleet-wide restart, every pod dying at once and reconnecting together at the worst moment. `/readyz` pings Postgres, since a failed readiness probe only withdraws the pod from Service endpoints.

Readiness checks Postgres and nothing else, on purpose: it's the only dependency whose loss leaves either binary unable to do anything. A worker that loses Kafka still claims through the reconciliation sweep; one that loses Redis still executes, because the rate limiter fails open; a scheduler that loses etcd simply stays a follower, which is a correct state. Marking any of those "unready" would withdraw a pod that's still getting work done.

Verified by breaking it: with Postgres frozen (`docker pause`), `/readyz` returns `503 not ready: context deadline exceeded` while `/healthz` stays `200`, so Kubernetes pulls the pod from endpoints without killing it, and readiness returns to `200` on unpause with no restart.

## Project structure

```
cmd/
  scheduler/     leader-elected loop: materialize due runs, reap dead leases, dispatch to Kafka
  worker/        claims + executes runs, via Kafka (primary) and a periodic sweep (safety net); webhook payloads POST once per run id
  api/           HTTP create/get/list for jobs -- the only write path into `jobs` that isn't raw SQL
  tui/           bubbletea dashboard: read-only, live job/run-status view (internal/store/dashboard.go)
  loadtest/      seeds a burst of jobs, waits for completion, reports P50/P95/P99 latency by segment
internal/
  job/           pure domain logic (Schedule, Job, Run) -- no database, no infra, fully unit-tested
  store/         the only package that knows Postgres exists
  election/      the only package that knows etcd exists
  queue/         the only package that knows Kafka exists
  hashring/      consistent hashing, standalone and fully tested on its own
  ratelimit/     the only package that knows Redis exists
  metrics/       the only package that knows Prometheus's client library exists
  tracing/       the only package that knows the OpenTelemetry SDK exists
migrations/      versioned SQL, golang-migrate-compatible naming
deploy/compose/  local dev infrastructure (Postgres, etcd, Kafka, Redis, Prometheus, Grafana, Jaeger)
deploy/docker/   multi-stage Dockerfiles for cmd/scheduler, cmd/worker, and cmd/api
deploy/k8s/      Deployment/Service/ConfigMap/Secret/PDB/HPA manifests for cmd/scheduler, cmd/worker, and cmd/api
```

Every `internal/` package is a hard boundary: the Go compiler itself blocks anything outside this module from importing it. Each infra dependency (Postgres, etcd, Kafka, Redis, Prometheus) lives in exactly one package, and nothing else imports a driver directly. `internal/metrics` is the deliberate exception to "call another package through a narrow interface, never a direct import." Its doc comment explains why a metrics client is a different kind of dependency than a stateful connection pool.

## Design decisions worth knowing before an interview asks about them

- **`SKIP LOCKED` isn't what prevents duplicate runs.** The `UNIQUE (job_id, scheduled_for)` constraint does that on its own, with zero other locking. `SKIP LOCKED` prevents something subtler: two schedulers racing to advance the same job's `next_run_at`, and one silently undoing the other's progress.
- **Leader election is about efficiency, not safety.** The system is already correct with several scheduler replicas running unelected, since `SKIP LOCKED` alone prevents duplicate work. Election exists so N replicas don't all hammer Postgres with the same query every tick, and so there's one unambiguous owner.
- **"Exactly once" is never claimed anywhere in this codebase.** The guarantee is at-least-once delivery with idempotent, fenced execution, which composes to "effectively once" in practice. Claiming true exactly-once is the overstatement a good interviewer probes first.
- **The outbox pattern exists because a DB commit and a Kafka publish aren't atomic.** Publishing inside the transaction risks a phantom message for a row that rolls back; publishing after commit risks a crash silently losing the dispatch. The outbox row, written atomically with the state change, closes that gap, at the cost of being only ever "at least once." That's why the fencing above has to exist whether or not Kafka is involved.
- **Consistent hashing and Kafka consumer groups solve different problems.** Kafka's group coordinator already rebalances partitions across live workers. The hash ring's job is narrower: a *stable* partition for a job's runs over time, and minimal disruption if the topic is ever repartitioned. It doesn't replace the worker-level balancing Kafka already does.
- **`concurrency_policy` and `webhook_url` are covered above.** Both are in [API](#api): `allow` vs `forbid`, and idempotency on the run id with `409` counting as delivered. The failure modes worth defending — the reaper vs `forbid`, and the crash window between POST and record — are in [Known limitations](#known-limitations).

## Known limitations

- **`cmd/api` has no update, delete, pause, or auth.** Create/get/list closes the real gap, which was having no way to submit a job without raw SQL. Job management and access control are the next steps, deliberately not built ahead of a need: a job, once created, can only be watched, and anyone who can reach the port can create one.
- **`cmd/worker` has a per-run N+1 query.** `GetJob` runs after every claim to fetch the payload. Fine at current batch sizes; fold it into the claim query if it ever becomes a hot path.
- **No pluggable executor.** `cmd/worker/execute.go` is one function, not an `Executor` interface with a registry. A `webhook_url` payload is a second shape inside that function, an idempotent POST, not a plugin system. The interface appears when a third kind forces a real split.
- **Webhook delivery is at-least-once across the POST itself.** `webhook_deliveries` stops a retry from POSTing again once success is recorded. Die after the server accepts the POST and before that row is marked, and the next attempt POSTs again with the same `Idempotency-Key`. Closing the window for real requires the receiver to store the key, which is why `409` counts as success. Payloads without `webhook_url` still only log, sleep, or fail.
- **Rate limiting is one shape for every tenant.** `ORBIT_RATE_LIMIT_PER_TENANT` sets a single requests/sec ceiling applied uniformly to every tenant's bucket. A database-backed, per-tenant limit is the natural next step once real tenant traffic makes it a genuine need.
- **A rate-limited run waits for the sweep, not instant redelivery.** A throttled run never goes through `FailRun`, since that would spend a real retry attempt on pure backpressure. It stays `pending` and is retried on `sweepLoop`'s interval (default 30s), so a throttled tenant drains slower than a healthy one, on purpose.
- **`sweepLoop` doesn't enforce the rate limit.** `ClaimRuns` claims up to `ORBIT_BATCH_SIZE` pending runs regardless of tenant, with no call into `internal/ratelimit`. Intentional: the sweep is what *drains* a throttled tenant's backlog, and gating it too would stall that tenant forever. A tenant sitting in the sweep's batch does briefly run unmetered.
- **The rate limiter fails open if Redis is unreachable.** `cmd/worker` logs it loudly and lets the run proceed, favoring availability of the Kafka fast path over strict enforcement (see `handleRunID`). A Redis outage means tenants are temporarily unlimited.
- **`cmd/tui` shows jobs and run counts, not the leader or which worker ran what.** `internal/election` has no read-only "who's leader" query yet, and `job_runs.claimed_by` isn't surfaced. Both are natural additions to `internal/store/dashboard.go` and `internal/election`, deferred because the jobs and run-status view already proves live visibility.
- **The dev Kafka topic (`orbit.runs`) is durable and never purged.** Months of local testing leave backlog behind, and a Postgres reset leaves it referencing run IDs that no longer exist. Harmless: `GetRunTenant` returns `not found` and the message is skipped, while messages predating tracing show up in Jaeger as root spans with no parent. `internal/queue`'s tests sidestep this with a disposable per-test topic (`queue_test.go`); the production topic is meant to be long-lived, so the accepted tradeoff is periodic manual cleanup with `docker compose down -v` or by recreating the topic.
- **`ORBIT_LEASE` must exceed your slowest job, or the reaper fights healthy work.** Found during load testing: putting every job under one tenant makes execution exceed the 30s default lease and triggers repeated reap-and-retry cycles with zero worker crashes. `ReapExpiredLeases` can't tell "abandoned" from "still running, just slow." `concurrency_policy=forbid` stops the *next* occurrence; it doesn't protect the run already in flight. The lease has to expire on some timeout, so this is configuration, not a bug.

## Roadmap

- [x] Redis-backed per-tenant rate limiting
- [x] Prometheus metrics + Grafana (see "Observability" below)
- [x] OpenTelemetry distributed tracing across the scheduler → Kafka → worker boundary (see "Observability")
- [x] Kubernetes deployment manifests (see "Kubernetes")
- [x] Load testing with published P50/P95/P99 numbers, plus chaos testing (kill -9 everything, prove no loss) — see "Load and chaos testing"
- [x] A terminal dashboard (`bubbletea`) for live job/run/leader/worker visibility

## Testing

```bash
go test ./... -race
```

Every package with infrastructure dependencies (`internal/store`, `internal/queue`, `internal/ratelimit`, `internal/election`) skips cleanly with a clear message when Postgres, Kafka, Redis, or etcd isn't running, rather than failing opaquely. `internal/job` and `internal/hashring` are pure logic and need nothing running at all.

Skipping is convenient locally and dangerous in CI: a pipeline without those services would report green while testing almost nothing. So [`.github/workflows/ci.yml`](.github/workflows/ci.yml) runs Postgres, Redis, Kafka, and etcd as real service containers, on the same host ports `deploy/compose` uses. `store.DefaultDevDSN`, `ratelimit.DefaultDevAddr`, and `queue.DefaultDevBrokers` then resolve unmodified, and a drifting default breaks the build instead of quietly skipping. A preflight step dials all four ports before `go test`, so "the services never came up" fails the job instead of vanishing into a skip. Tests run under `-race`, and the scheduler, worker, and API images build in a parallel job.

Nothing is mocked. The fencing, election, and partition-assignment paths behind the claims above run against real Postgres, etcd, Kafka, and Redis on every push, and the claims that depend on real concurrency or real infrastructure — fencing, leader failover, partition stickiness, zero duplication under retries, rate limiting without spending retries — were verified there.
