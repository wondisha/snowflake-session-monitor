#!/usr/bin/env python3
"""
Snowflake Session Monitor — cost-optimized local polling script.

Cost-reduction features
-----------------------
* Adaptive exponential backoff: polling slows down (up to --max-backoff) when
  no alerts are found, then resets to --poll-interval as soon as an alert fires.
* Connection closed between polls to eliminate idle-session credits.
* keep_alive_secs=0 so the Snowflake driver never keeps a session alive.
* Only the columns actually needed are fetched (no SELECT *).
* Incremental lookback window (--query-window) instead of always scanning 7 days.
* STATEMENT_TIMEOUT_IN_SECONDS caps runaway queries.
* Single connection per poll cycle — no parallel sessions.

Usage
-----
  export SNOWFLAKE_ACCOUNT=myorg-myaccount
  export SNOWFLAKE_USER=monitor_user
  export SNOWFLAKE_PASSWORD=secret
  python monitor.py

  # Run once and exit (useful in cron / CI)
  python monitor.py --once

  # Quiet idle periods — back off up to 30 minutes
  python monitor.py --poll-interval 60 --max-backoff 1800

  # Tighter thresholds
  python monitor.py --session-threshold 2 --warehouse-idle-pct 60
"""

import argparse
import logging
import os
import random
import signal
import sys
import time
from dataclasses import dataclass, field
from typing import List, Optional

try:
    import snowflake.connector
    from snowflake.connector import DictCursor
    from snowflake.connector.errors import DatabaseError, OperationalError, ProgrammingError
except ImportError:
    sys.exit(
        "snowflake-connector-python is required.  "
        "Install it with:  pip install snowflake-connector-python"
    )

# ── Configuration ──────────────────────────────────────────────────────────────


@dataclass
class Config:
    account: str
    user: str
    password: str = field(repr=False)
    warehouse: str = "COMPUTE_WH"
    role: str = "ACCOUNTADMIN"
    database: str = "SNOWFLAKE"
    # Polling behaviour
    poll_interval_secs: int = 60
    max_backoff_secs: int = 1800   # 30 min
    backoff_multiplier: float = 2.0
    jitter_pct: float = 0.10
    # Query settings
    query_window_hours: int = 24
    session_idle_threshold_hours: float = 4.0
    warehouse_idle_threshold_pct: float = 80.0
    statement_timeout_secs: int = 30
    # Cost estimation
    credit_price_usd: float = 4.0


# ── Metrics ────────────────────────────────────────────────────────────────────


@dataclass
class Metrics:
    query_count: int = 0
    total_rows: int = 0
    total_query_time_ms: float = 0.0
    total_sleep_secs: float = 0.0
    alert_count: int = 0
    _run_start: float = field(default_factory=time.time, repr=False)

    def log_summary(self, log: logging.Logger) -> None:
        elapsed = time.time() - self._run_start
        estimated_cost = (self.total_query_time_ms / 1000 / 3600) * 0.0017  # ~$0.0017/credit-second at XS warehouse
        log.info(
            "METRICS | queries=%d rows=%d query_time=%.2fs "
            "sleep=%.0fs alerts=%d runtime=%.0fs cost_proxy=$%.6f",
            self.query_count,
            self.total_rows,
            self.total_query_time_ms / 1000,
            self.total_sleep_secs,
            self.alert_count,
            elapsed,
            estimated_cost,
        )


# ── SQL templates ──────────────────────────────────────────────────────────────

# Fetch only the columns the script actually uses.  The WHERE clause uses an
# incremental window so Snowflake can prune micro-partitions efficiently.
_SQL_LONG_SESSIONS = """\
SELECT
    SESSION_ID,
    USER_NAME,
    CLIENT_APPLICATION_ID,
    ROUND(TIMEDIFF('minute', CREATED_ON, CURRENT_TIMESTAMP()) / 60.0, 1) AS age_hours,
    ROUND(TIMEDIFF('minute', COALESCE(ACCESS_TIME, CREATED_ON),
                   CURRENT_TIMESTAMP()))                                  AS idle_mins
FROM SNOWFLAKE.ACCOUNT_USAGE.SESSIONS
WHERE IS_OPEN = TRUE
  AND CREATED_ON >= DATEADD('hour', -{window_hours}, CURRENT_TIMESTAMP())
  AND TIMEDIFF('hour', CREATED_ON, CURRENT_TIMESTAMP()) > {threshold_hours}
ORDER BY age_hours DESC
LIMIT 50"""

# Aggregate-only: no row scan on the sessions table beyond the time filter.
_SQL_SESSION_KPI = """\
SELECT
    COUNT(*)                           AS total_sessions,
    SUM(IFF(IS_OPEN, 1, 0))            AS open_sessions,
    COUNT(DISTINCT USER_NAME)          AS distinct_users,
    ROUND(SUM(IFF(IS_OPEN,1,0)) * 100.0 / NULLIF(COUNT(*),0), 1) AS pct_open
FROM SNOWFLAKE.ACCOUNT_USAGE.SESSIONS
WHERE CREATED_ON >= DATEADD('hour', -{window_hours}, CURRENT_TIMESTAMP())"""

# Only pulls warehouses that exceed the idle threshold (HAVING clause) to keep
# result-set small and avoid transferring unnecessary data.
_SQL_IDLE_WAREHOUSES = """\
SELECT
    WAREHOUSE_NAME,
    ROUND(SUM(CREDITS_USED_COMPUTE), 3)                                          AS compute_credits,
    ROUND(SUM(COALESCE(CREDITS_ATTRIBUTED_COMPUTE_QUERIES, 0)), 3)               AS query_credits,
    ROUND(
        (SUM(CREDITS_USED_COMPUTE)
         - SUM(COALESCE(CREDITS_ATTRIBUTED_COMPUTE_QUERIES, 0)))
        * 100.0 / NULLIF(SUM(CREDITS_USED_COMPUTE), 0),
        1
    )                                                                            AS idle_pct,
    ROUND(
        (SUM(CREDITS_USED_COMPUTE)
         - SUM(COALESCE(CREDITS_ATTRIBUTED_COMPUTE_QUERIES, 0)))
        * {credit_price},
        2
    )                                                                            AS idle_cost_usd
FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
WHERE START_TIME >= DATEADD('hour', -{window_hours}, CURRENT_TIMESTAMP())
GROUP BY WAREHOUSE_NAME
HAVING SUM(CREDITS_USED_COMPUTE) > 0
   AND (SUM(CREDITS_USED_COMPUTE)
        - SUM(COALESCE(CREDITS_ATTRIBUTED_COMPUTE_QUERIES, 0)))
       / SUM(CREDITS_USED_COMPUTE) * 100 > {threshold_pct}
ORDER BY idle_cost_usd DESC"""


def _render(template: str, **kwargs: object) -> str:
    """Format a SQL template with the given keyword arguments."""
    return template.format(**kwargs)


# ── Connection helpers ─────────────────────────────────────────────────────────


def connect(cfg: Config) -> "snowflake.connector.SnowflakeConnection":
    """Open a single Snowflake session with cost-minimising parameters."""
    return snowflake.connector.connect(
        account=cfg.account,
        user=cfg.user,
        password=cfg.password,
        warehouse=cfg.warehouse,
        role=cfg.role,
        database=cfg.database,
        # Disable keep-alive so idle connections don't hold a session open.
        keep_alive_secs=0,
        network_timeout=30,
        login_timeout=30,
        session_parameters={
            "STATEMENT_TIMEOUT_IN_SECONDS": str(cfg.statement_timeout_secs),
            "QUERY_TAG": "snowflake-session-monitor",
        },
    )


def safe_close(conn: Optional["snowflake.connector.SnowflakeConnection"]) -> None:
    """Close *conn* if it is open, silently ignoring all errors."""
    if conn is not None:
        try:
            conn.close()
        except Exception:
            pass


def _is_closed(conn: Optional["snowflake.connector.SnowflakeConnection"]) -> bool:
    if conn is None:
        return True
    try:
        return conn.is_closed()
    except Exception:
        return True


# ── Query execution ────────────────────────────────────────────────────────────


def run_query(
    conn: "snowflake.connector.SnowflakeConnection",
    sql: str,
    metrics: Metrics,
) -> List[dict]:
    """Execute *sql* and return rows as a list of dicts, tracking metrics."""
    t0 = time.monotonic()
    cur = conn.cursor(DictCursor)
    try:
        cur.execute(sql)
        rows = cur.fetchall()
    finally:
        cur.close()

    elapsed_ms = (time.monotonic() - t0) * 1000
    metrics.query_count += 1
    metrics.total_rows += len(rows)
    metrics.total_query_time_ms += elapsed_ms
    return rows


# ── Alert checks ───────────────────────────────────────────────────────────────


def check_alerts(
    conn: "snowflake.connector.SnowflakeConnection",
    cfg: Config,
    metrics: Metrics,
    log: logging.Logger,
) -> bool:
    """
    Run session and warehouse checks.

    Returns *True* if at least one alert condition was found (caller should
    reset the backoff timer), *False* otherwise (caller may increase sleep).
    """
    found_alert = False

    # ── 1. Long-lived open sessions ───────────────────────────────────────────
    sql = _render(
        _SQL_LONG_SESSIONS,
        window_hours=cfg.query_window_hours,
        threshold_hours=cfg.session_idle_threshold_hours,
    )
    rows = run_query(conn, sql, metrics)
    if rows:
        found_alert = True
        metrics.alert_count += len(rows)
        log.warning(
            "ALERT | long_sessions=%d oldest=%.1fh",
            len(rows),
            rows[0]["AGE_HOURS"],
        )
        for r in rows[:5]:
            log.info(
                "  session_id=%s user=%s age=%.1fh idle_mins=%s app=%s",
                r["SESSION_ID"],
                r["USER_NAME"],
                r["AGE_HOURS"],
                r["IDLE_MINS"],
                r["CLIENT_APPLICATION_ID"],
            )
    else:
        log.info(
            "OK | no sessions open longer than %.1fh in the last %dh",
            cfg.session_idle_threshold_hours,
            cfg.query_window_hours,
        )

    # ── 2. Idle warehouses ────────────────────────────────────────────────────
    sql = _render(
        _SQL_IDLE_WAREHOUSES,
        window_hours=cfg.query_window_hours,
        threshold_pct=cfg.warehouse_idle_threshold_pct,
        credit_price=cfg.credit_price_usd,
    )
    rows = run_query(conn, sql, metrics)
    if rows:
        found_alert = True
        total_wasted = sum(float(r["IDLE_COST_USD"] or 0) for r in rows)
        metrics.alert_count += len(rows)
        log.warning(
            "ALERT | idle_warehouses=%d total_wasted_usd=%.2f",
            len(rows),
            total_wasted,
        )
        for r in rows:
            log.info(
                "  warehouse=%s compute_cr=%.3f idle_pct=%.1f%% idle_cost_usd=$%.2f",
                r["WAREHOUSE_NAME"],
                float(r["COMPUTE_CREDITS"] or 0),
                float(r["IDLE_PCT"] or 0),
                float(r["IDLE_COST_USD"] or 0),
            )
    else:
        log.info(
            "OK | no warehouses above %.0f%% idle threshold in the last %dh",
            cfg.warehouse_idle_threshold_pct,
            cfg.query_window_hours,
        )

    return found_alert


# ── Adaptive backoff ───────────────────────────────────────────────────────────


def next_sleep(
    current_sleep: float,
    found_alert: bool,
    cfg: Config,
) -> float:
    """
    Return the next sleep interval.

    * Alert found  → reset to ``poll_interval_secs`` (check again soon).
    * No alert     → double the interval (capped at ``max_backoff_secs``) with
                     ±jitter to avoid thundering-herd if multiple instances run.
    """
    if found_alert:
        return float(cfg.poll_interval_secs)

    doubled = min(current_sleep * cfg.backoff_multiplier, float(cfg.max_backoff_secs))
    jitter = doubled * cfg.jitter_pct * (2.0 * random.random() - 1.0)
    return max(float(cfg.poll_interval_secs), doubled + jitter)


# ── Signal handling ────────────────────────────────────────────────────────────

_active_conn: Optional["snowflake.connector.SnowflakeConnection"] = None
_metrics_ref: Optional[Metrics] = None
_log_ref: Optional[logging.Logger] = None


def _handle_signal(signum: int, _frame: object) -> None:
    global _active_conn
    if _log_ref:
        _log_ref.info("Received signal %d — shutting down cleanly…", signum)
    safe_close(_active_conn)
    _active_conn = None
    if _metrics_ref and _log_ref:
        _metrics_ref.log_summary(_log_ref)
    sys.exit(0)


# ── CLI / env-var configuration ────────────────────────────────────────────────


def _build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="monitor.py",
        description="Cost-optimized Snowflake session & warehouse idle monitor",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )

    conn = p.add_argument_group("Snowflake connection")
    conn.add_argument(
        "--account",
        default=os.getenv("SNOWFLAKE_ACCOUNT"),
        metavar="ACCOUNT",
        help="Snowflake account identifier  [env: SNOWFLAKE_ACCOUNT]",
    )
    conn.add_argument(
        "--user",
        default=os.getenv("SNOWFLAKE_USER"),
        metavar="USER",
        help="Snowflake username  [env: SNOWFLAKE_USER]",
    )
    conn.add_argument(
        "--password",
        default=os.getenv("SNOWFLAKE_PASSWORD"),
        metavar="PASSWORD",
        help="Snowflake password  [env: SNOWFLAKE_PASSWORD]",
    )
    conn.add_argument(
        "--warehouse",
        default=os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
        help="Virtual warehouse to use  [env: SNOWFLAKE_WAREHOUSE]",
    )
    conn.add_argument(
        "--role",
        default=os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
        help="Snowflake role  [env: SNOWFLAKE_ROLE]",
    )

    poll = p.add_argument_group("Polling & backoff")
    poll.add_argument(
        "--poll-interval",
        type=int,
        default=int(os.getenv("POLL_INTERVAL_SECS", "60")),
        metavar="SECS",
        help="Base poll interval in seconds  [env: POLL_INTERVAL_SECS]",
    )
    poll.add_argument(
        "--max-backoff",
        type=int,
        default=int(os.getenv("MAX_BACKOFF_SECS", "1800")),
        metavar="SECS",
        help="Maximum backoff cap in seconds  [env: MAX_BACKOFF_SECS]",
    )
    poll.add_argument(
        "--once",
        action="store_true",
        help="Run a single check and exit (useful for cron / CI)",
    )

    qry = p.add_argument_group("Query settings")
    qry.add_argument(
        "--query-window",
        type=int,
        default=int(os.getenv("QUERY_WINDOW_HOURS", "24")),
        metavar="HOURS",
        help="Lookback window for all queries  [env: QUERY_WINDOW_HOURS]",
    )
    qry.add_argument(
        "--session-threshold",
        type=float,
        default=float(os.getenv("SESSION_IDLE_THRESHOLD_HOURS", "4")),
        metavar="HOURS",
        help="Alert when a session is open longer than this  [env: SESSION_IDLE_THRESHOLD_HOURS]",
    )
    qry.add_argument(
        "--warehouse-idle-pct",
        type=float,
        default=float(os.getenv("WAREHOUSE_IDLE_PCT", "80")),
        metavar="PCT",
        help="Alert when a warehouse idle %% exceeds this  [env: WAREHOUSE_IDLE_PCT]",
    )
    qry.add_argument(
        "--statement-timeout",
        type=int,
        default=int(os.getenv("STATEMENT_TIMEOUT_SECS", "30")),
        metavar="SECS",
        help="Per-query timeout  [env: STATEMENT_TIMEOUT_SECS]",
    )
    qry.add_argument(
        "--credit-price",
        type=float,
        default=float(os.getenv("CREDIT_PRICE_USD", "4.0")),
        metavar="USD",
        help="Credit price for cost estimation  [env: CREDIT_PRICE_USD]",
    )

    p.add_argument(
        "--log-level",
        default=os.getenv("LOG_LEVEL", "INFO"),
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        help="Logging verbosity  [env: LOG_LEVEL]",
    )
    return p


# ── Entry point ────────────────────────────────────────────────────────────────


def main(argv: Optional[List[str]] = None) -> int:
    global _active_conn, _metrics_ref, _log_ref

    parser = _build_arg_parser()
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s %(levelname)-8s %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%SZ",
        stream=sys.stdout,
    )
    log = logging.getLogger("snowflake_monitor")
    _log_ref = log

    missing = []
    if not args.account:
        missing.append("SNOWFLAKE_ACCOUNT (--account)")
    if not args.user:
        missing.append("SNOWFLAKE_USER (--user)")
    if not args.password:
        missing.append("SNOWFLAKE_PASSWORD (--password)")
    if missing:
        log.error("Missing required credentials: %s", ", ".join(missing))
        return 1

    cfg = Config(
        account=args.account,
        user=args.user,
        password=args.password,
        warehouse=args.warehouse,
        role=args.role,
        poll_interval_secs=args.poll_interval,
        max_backoff_secs=args.max_backoff,
        query_window_hours=args.query_window,
        session_idle_threshold_hours=args.session_threshold,
        warehouse_idle_threshold_pct=args.warehouse_idle_pct,
        statement_timeout_secs=args.statement_timeout,
        credit_price_usd=args.credit_price,
    )

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    metrics = Metrics()
    _metrics_ref = metrics

    log.info(
        "Starting | account=%s warehouse=%s role=%s "
        "poll=%ds max_backoff=%ds window=%dh",
        cfg.account,
        cfg.warehouse,
        cfg.role,
        cfg.poll_interval_secs,
        cfg.max_backoff_secs,
        cfg.query_window_hours,
    )

    sleep_secs = float(cfg.poll_interval_secs)
    conn: Optional["snowflake.connector.SnowflakeConnection"] = None

    try:
        while True:
            # ── open connection ────────────────────────────────────────────────
            try:
                if _is_closed(conn):
                    log.debug("Opening Snowflake connection…")
                    conn = connect(cfg)
                    _active_conn = conn
            except OperationalError as exc:
                log.error("Connection failed: %s — will retry in %ds", exc, 15)
                time.sleep(15)
                continue

            # ── run checks ────────────────────────────────────────────────────
            try:
                found = check_alerts(conn, cfg, metrics, log)
            except ProgrammingError as exc:
                log.error("Query error: %s — skipping cycle", exc)
                found = False
            except DatabaseError as exc:
                log.error("Database error: %s — reconnecting", exc)
                safe_close(conn)
                conn = None
                _active_conn = None
                time.sleep(5)
                continue

            metrics.log_summary(log)

            if args.once:
                break

            # ── compute next sleep interval ────────────────────────────────────
            sleep_secs = next_sleep(sleep_secs, found, cfg)
            log.info(
                "Sleeping %.0fs (%s) | next_check=%s",
                sleep_secs,
                "backoff_reset" if found else "backoff_increased",
                _fmt_next(sleep_secs),
            )

            # Close the connection while we sleep — this is the primary lever
            # for eliminating idle-session credits between poll cycles.
            safe_close(conn)
            conn = None
            _active_conn = None

            t0 = time.time()
            time.sleep(sleep_secs)
            metrics.total_sleep_secs += time.time() - t0

    finally:
        safe_close(conn)
        _active_conn = None
        metrics.log_summary(log)

    return 0


def _fmt_next(sleep_secs: float) -> str:
    import datetime

    return (
        datetime.datetime.now(datetime.timezone.utc)
        + datetime.timedelta(seconds=sleep_secs)
    ).strftime("%H:%M:%SZ")


if __name__ == "__main__":
    sys.exit(main())
