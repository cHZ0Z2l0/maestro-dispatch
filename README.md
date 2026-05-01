# Maestro Dispatch List Caching System

A production Python orchestration service that reduced backend server API call volume by ~99% and cut client response times from up to 40 seconds down to milliseconds — serving 300+ concurrent clients across a manufacturing facility.

---

## The Problem

300+ manufacturing clients were hitting 3 load-balanced dispatch servers directly, each generating dispatch lists on demand. Response times ran up to 40 seconds per request, with thousands of API calls per minute during peak usage. The shared VM farm was suffering under unpredictable load spikes.

## The Solution

A dedicated Python orchestration layer — Maestro — that sits between the clients and the dispatch servers, acting as the sole proactive consumer of the backend API. Clients query a pre-populated Oracle cache instead of hitting the servers directly.

---

## Architecture

```
Before:  300+ clients  →  3 dispatch servers  (unpredictable, high concurrency)
After:   1 Maestro     →  3 dispatch servers  (controlled, 10 workers max)
                                ↓
                        Oracle cache (que_displist)
                                ↓
                        300+ clients query cache directly (milliseconds)
```

### Components

- **`dispatch_maestro.py`** — Main orchestrator. Runs continuously, manages the tiered priority queue, spawns worker processes, monitors system health, and sends heartbeat alerts.
- **`fetch_tool_dispatch.py`** — Worker process. Called by Maestro per tool. Executes the dispatch command, captures stdout, writes result to Oracle via stored procedure, and logs performance metrics.
- **`tiered_queue.py`** — 3-tier priority queue implementation (Tier 1: real-time, Tier 2: high-usage, Tier 3: baseline).
- **`load_balancer.py`** — Round-robin load balancer distributing workers across dispatch servers.
- **`queue_monitor.py`** — Monitors queue depth and wait times, fires alerts when thresholds are exceeded.
- **`cleanup_worker.py`** — Scheduled maintenance: log rotation, archive cleanup, performance report generation.
- **`log_manager.py`** — Centralized log management with rotation, archiving, and health reporting.
- **`db_obj.py`** — Oracle database connection utility.
- **`email_alert.py`** — SMTP email alerting for heartbeat failures, queue anomalies, and system errors.
- **`python_utility.py`** — Shared utilities: config loading, logging helpers.

### Database Schema

**`que_displist`** — Cached dispatch lists (one row per tool, CLOB storage, indexed lookup)

**`que_stats_usage`** — Per-operation performance metrics: three independent timers (total, command, DB write), retry count, failure status, worker ID, dispatch server

### SQL

See `/sql/dm/` for:
- Table creation scripts
- Stored procedure (`sp_upsert_dispatch_list`) using Oracle MERGE for atomic upserts
- Performance analytics queries
- Tier 1/2 tool prioritization queries

---

## Key Architecture Decisions

**3-tier priority queue** — Tier 1 refreshes tools with recent activity (real-time event driven), Tier 2 targets high-call-volume tools, Tier 3 ensures all remaining tools eventually refresh. Keeps server capacity focused on what matters most.

**Atomic MERGE over INSERT/UPDATE** — With 10 concurrent workers, a two-step INSERT/UPDATE creates race conditions. MERGE inside a stored procedure handles this as a single atomic Oracle operation with row-level locking.

**Reserved server slots for force-fresh** — Maestro caps itself at 10 of 12 available server slots, reserving 2 for users who need a live bypass. Background caching never starves live user requests.

**Singleton lock file** — Prevents multiple Maestro instances from running simultaneously, with PID tracking and email alert on collision.

**Three independent timers per worker** — Isolates `command_duration_seconds` (dispatch server call) from `db_write_duration_seconds` (Oracle MERGE) from total duration. Enables precise bottleneck identification at each pipeline stage.

**Heartbeat monitoring** — Maestro emits periodic heartbeat signals. If the interval exceeds threshold, an email alert fires. Detects hangs and degradation without manual monitoring.

---

## Results

| Metric | Before | After |
|---|---|---|
| Server API calls | Thousands/minute at peak | ~200 total (spread over time) |
| Client response time | Up to 40 seconds | Milliseconds |
| Server load | Unpredictable spikes | Controlled, predictable |

---

## Configuration

Copy `config/maestro_config.json` and fill in your environment values:

- Database connection strings (Oracle DSN format)
- Dispatch server hostnames and ports
- SMTP settings for email alerts
- Worker concurrency limits
- Tier refresh intervals

**Never commit real credentials.** Use environment variables or a secrets manager for production passwords.

---

## Requirements

- Python 3.x
- `cx_Oracle` — Oracle database driver
- Oracle Database (tested on 19c)
- Windows (uses Windows Task Scheduler for startup; bat file for manual launch)

---

## About

Built by **Patrich Tan** — backend engineer with 15+ years of experience in production systems, data pipelines, and systems integration.

- GitHub: [github.com/cHZ0Z2l0](https://github.com/cHZ0Z2l0)
