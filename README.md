# Snowflake Session Monitor Dashboard

A comprehensive Snowflake notebook for monitoring session activity, warehouse idle costs, and automated email alerting.

## What It Does

### Session Policy Management
- Creates and applies **strict session policies** (idle timeout + max lifespan)
- Separate tighter policy for admin users
- Policy modification and reference tracking

### Session Monitoring Dashboard (Last 7 Days)
- **KPI Cards**: Total sessions, open/closed counts, distinct users
- **Daily Trend**: Sessions per day with unique user overlay
- **Auth Method Breakdown**: Pie chart of authentication methods
- **Client Applications**: Top 10 clients generating sessions
- **Close Reasons**: Color-coded session termination analysis
- **Hourly Distribution**: Session creation by hour of day (UTC)
- **Top Users**: Session count per user (total vs. open)

### Extended Analysis
- **Long-lived open sessions** ranked by age with risk levels (CRITICAL >8h, WARNING >4h, ELEVATED >1h)
- **Warehouse idle cost**: Query credits vs. idle credits per warehouse with estimated USD waste
- **Daily idle cost trend**: Stacked bar chart with idle % overlay

### Automated Email Alerts
- **Notification integration** sends alerts to configured email
- **Stored procedure** checks for:
  - Sessions open longer than 4 hours
  - Warehouses with >80% idle credits in last 24 hours
- **Includes wasted cost ($)** in subject line and body
- **Actionable suggestions** for both sessions and warehouses
- **Hourly scheduled task** via Snowflake CRON

## Snowflake Objects Created

| Object | Type | Location |
|--------|------|----------|
| `SESSION_MONITOR_DB` | Database | Account level |
| `POLICIES` | Schema | `SESSION_MONITOR_DB` |
| `STRICT_SESSION_POLICY` | Session Policy | `SESSION_MONITOR_DB.POLICIES` |
| `ADMIN_SESSION_POLICY` | Session Policy | `SESSION_MONITOR_DB.POLICIES` |
| `CHECK_IDLE_ALERTS` | Stored Procedure | `SESSION_MONITOR_DB.POLICIES` |
| `IDLE_ALERT_TASK` | Task (hourly) | `SESSION_MONITOR_DB.POLICIES` |
| `session_alert_email` | Notification Integration | Account level |

## Prerequisites

- **Role**: `ACCOUNTADMIN` (required for session policies and account usage views)
- **Warehouse**: Any active warehouse (e.g., `COMPUTE_WH`)
- **Email**: The alert recipient must have a verified email in the Snowflake account

## Setup

1. Open `session_monitor_dashboard.ipynb` in a Snowflake Workspace
2. Connect to a compute service
3. Run all cells in order
4. Update the email address in the notification integration and stored procedure if needed

## Alert Email Sample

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

## License

MIT
