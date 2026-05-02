# Snowflake Session Monitor

A comprehensive Snowflake toolset for monitoring session activity, warehouse idle costs, and automated email alerting — delivered as both an interactive **Snowflake Notebook** and a **cost-optimized local Python script**.

---

## Contents

| File | Purpose |
|------|---------|
| `Idle_session.ipynb` | Snowflake Notebook — interactive dashboard, session policies, alerting task |
| `monitor.py` | Local polling script — cost-optimized, runs outside Snowflake |
| `requirements.txt` | Python dependencies for `monitor.py` |
| `tests/smoke_test.py` | Unit tests (no Snowflake connection needed) |

---

## Local Script (`monitor.py`)

### Why a local script?

Running the notebook requires an active warehouse the whole time.  
`monitor.py` connects **only when polling**, closes the connection immediately after, and backs off exponentially during quiet periods — so you pay for compute only when checks actually run.

### Cost-reduction features

| Feature | Benefit |
|---------|---------|
| **Adaptive exponential backoff** | Sleep doubles (up to `--max-backoff`) when no alerts; resets when an alert fires. Eliminates continuous polling during genuinely idle periods. |
| **Connection closed between polls** | No idle-session credits accumulate between checks. |
| `keep_alive_secs=0` | Snowflake driver never sends keep-alive pings. |
| **Only needed columns fetched** | No `SELECT *`; queries project only the fields used by alert logic. |
| **Incremental `--query-window`** | Default 24-hour lookback instead of always scanning 7 days; reduces partition scans. |
| **`HAVING` clause on warehouse query** | Snowflake filters idle warehouses server-side; only offending rows are transferred. |
| **`STATEMENT_TIMEOUT_IN_SECONDS`** | Runaway queries are cancelled automatically. |
| **Single connection per poll cycle** | No parallel sessions; exactly one connection at a time. |
| **Retries with jitter** | Transient errors back off automatically; no thundering-herd from repeated reconnects. |

### Prerequisites

```bash
pip install -r requirements.txt
```

### Quickstart

```bash
export SNOWFLAKE_ACCOUNT=myorg-myaccount   # e.g. xy12345.us-east-1
export SNOWFLAKE_USER=monitor_user
export SNOWFLAKE_PASSWORD=secret

# Run continuously (adaptive backoff, closes connection when idle)
python monitor.py

# Run once and exit (useful in cron jobs)
python monitor.py --once
```

### All configuration options

Every option can be set via environment variable **or** CLI flag.

| CLI flag | Env var | Default | Description |
|----------|---------|---------|-------------|
| `--account` | `SNOWFLAKE_ACCOUNT` | *(required)* | Snowflake account identifier |
| `--user` | `SNOWFLAKE_USER` | *(required)* | Snowflake username |
| `--password` | `SNOWFLAKE_PASSWORD` | *(required)* | Snowflake password |
| `--warehouse` | `SNOWFLAKE_WAREHOUSE` | `COMPUTE_WH` | Warehouse for the monitor session |
| `--role` | `SNOWFLAKE_ROLE` | `ACCOUNTADMIN` | Role (needs access to `SNOWFLAKE.ACCOUNT_USAGE`) |
| `--poll-interval` | `POLL_INTERVAL_SECS` | `60` | Base polling interval (seconds) |
| `--max-backoff` | `MAX_BACKOFF_SECS` | `1800` | Maximum sleep cap during idle periods (seconds) |
| `--query-window` | `QUERY_WINDOW_HOURS` | `24` | Lookback window for all queries (hours) |
| `--session-threshold` | `SESSION_IDLE_THRESHOLD_HOURS` | `4` | Alert when a session is open longer than this (hours) |
| `--warehouse-idle-pct` | `WAREHOUSE_IDLE_PCT` | `80` | Alert when warehouse idle % exceeds this |
| `--statement-timeout` | `STATEMENT_TIMEOUT_SECS` | `30` | Per-query statement timeout (seconds) |
| `--credit-price` | `CREDIT_PRICE_USD` | `4.0` | Credit price for cost estimation (USD) |
| `--once` | — | `false` | Run a single check and exit |
| `--log-level` | `LOG_LEVEL` | `INFO` | `DEBUG` / `INFO` / `WARNING` / `ERROR` |

### Safe defaults (cost-conscious)

The defaults are deliberately conservative:

- **`POLL_INTERVAL_SECS=60`** — poll at most once per minute.
- **`MAX_BACKOFF_SECS=1800`** — during quiet nights/weekends the script sleeps up to 30 minutes between checks, cutting query count (vs. polling every 60 s all day = 1440 checks/day) to ~50/day in fully idle periods (60 s → 120 s → 240 s … → 1800 s cap, ~48 checks per 24 h once cap is reached).
- **`QUERY_WINDOW_HOURS=24`** — scans only the last 24 hours instead of 7 days, reducing micro-partition I/O by ~6×.
- **`STATEMENT_TIMEOUT_SECS=30`** — prevents any single runaway query from burning credits.

### Example: tighten for production monitoring

```bash
python monitor.py \
  --poll-interval 30 \
  --max-backoff 300 \
  --session-threshold 2 \
  --warehouse-idle-pct 60 \
  --log-level WARNING
```

### Example: minimal-cost overnight cron

```cron
# Run once per hour via cron (no persistent process, no idle session)
0 * * * * SNOWFLAKE_ACCOUNT=... SNOWFLAKE_USER=... SNOWFLAKE_PASSWORD=... \
          python /opt/monitor/monitor.py --once --log-level WARNING
```

### Metrics output

Every iteration logs a `METRICS` line:

```
2025-01-15T09:00:01Z INFO     METRICS | queries=2 rows=3 query_time=0.84s sleep=60s alerts=1 runtime=61s cost_proxy=$0.000000
```

| Field | Meaning |
|-------|---------|
| `queries` | Number of SQL statements executed this run |
| `rows` | Total rows fetched across all queries |
| `query_time` | Wall-clock time spent in Snowflake queries |
| `sleep` | Total time spent sleeping (not consuming compute) |
| `alerts` | Number of alert conditions triggered |
| `cost_proxy` | Rough USD estimate based on query time |

### Running the tests

No Snowflake account needed:

```bash
python -m pytest tests/smoke_test.py -v
```

---

## Snowflake Notebook (`Idle_session.ipynb`)

### What It Does

#### Session Policy Management
- Creates and applies **strict session policies** (idle timeout + max lifespan)
- Separate tighter policy for admin users
- Policy modification and reference tracking

#### Session Monitoring Dashboard (Last 7 Days)
- **KPI Cards**: Total sessions, open/closed counts, distinct users
- **Daily Trend**: Sessions per day with unique user overlay
- **Auth Method Breakdown**: Pie chart of authentication methods
- **Client Applications**: Top 10 clients generating sessions
- **Close Reasons**: Color-coded session termination analysis
- **Hourly Distribution**: Session creation by hour of day (UTC)
- **Top Users**: Session count per user (total vs. open)

#### Extended Analysis
- **Long-lived open sessions** ranked by age with risk levels (CRITICAL >8h, WARNING >4h, ELEVATED >1h)
- **Warehouse idle cost**: Query credits vs. idle credits per warehouse with estimated USD waste
- **Daily idle cost trend**: Stacked bar chart with idle % overlay

#### Automated Email Alerts
- **Notification integration** sends alerts to configured email
- **Stored procedure** checks for:
  - Sessions open longer than 4 hours
  - Warehouses with >80% idle credits in last 24 hours
- **Includes wasted cost ($)** in subject line and body
- **Actionable suggestions** for both sessions and warehouses
- **Hourly scheduled task** via Snowflake CRON
- **Optimized stored procedure**: combines count + detail into a single query per check (2 queries total instead of 4), halving compute usage per alert run

### Snowflake Objects Created

| Object | Type | Location |
|--------|------|----------|
| `SESSION_MONITOR_DB` | Database | Account level |
| `POLICIES` | Schema | `SESSION_MONITOR_DB` |
| `STRICT_SESSION_POLICY` | Session Policy | `SESSION_MONITOR_DB.POLICIES` |
| `ADMIN_SESSION_POLICY` | Session Policy | `SESSION_MONITOR_DB.POLICIES` |
| `CHECK_IDLE_ALERTS` | Stored Procedure | `SESSION_MONITOR_DB.POLICIES` |
| `IDLE_ALERT_TASK` | Task (hourly) | `SESSION_MONITOR_DB.POLICIES` |
| `session_alert_email` | Notification Integration | Account level |

### Prerequisites

- **Role**: `ACCOUNTADMIN` (required for session policies and account usage views)
- **Warehouse**: Any active warehouse (e.g., `COMPUTE_WH`)
- **Email**: The alert recipient must have a verified email in the Snowflake account

### Setup

1. Open `Idle_session.ipynb` in a Snowflake Workspace
2. Connect to a compute service
3. Run all cells in order
4. Update the email address in the notification integration and stored procedure if needed

### Alert Email Sample

```
Subject: [Snowflake Alert] Idle Sessions & Warehouses | Wasted: $123.08

LONG-LIVED SESSIONS (249 sessions open > 4 hours)
- SFANALYST | PythonSnowpark 1.47.0 | Age: 24.5h | Idle: 250 min

SUGGESTIONS:
  - Review session policies
  - Terminate stale sessions: SELECT SYSTEM$ABORT_SESSION(<session_id>)

IDLE WAREHOUSES (1 warehouses > 80% idle | Total wasted: $123.08 in 24h)
- COMPUTE_WH | Compute: 30.77 cr | Idle: 97.8% | Wasted: $123.08

SUGGESTIONS:
  - Reduce auto-suspend: ALTER WAREHOUSE <name> SET AUTO_SUSPEND = 60;
  - Downsize: ALTER WAREHOUSE <name> SET WAREHOUSE_SIZE = XSMALL;
```

---

## License

MIT
