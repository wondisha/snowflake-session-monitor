"""
Smoke tests for monitor.py — no Snowflake connection required.

Run with:
    python -m pytest tests/smoke_test.py -v
or:
    python -m unittest tests/smoke_test.py
"""

import unittest
import sys
import os

# Make sure monitor.py is importable from the repo root.
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import monitor  # noqa: E402  (import after sys.path mutation)


class TestConfig(unittest.TestCase):
    """Config dataclass holds values and uses safe defaults."""

    def _make_cfg(self, **kwargs):
        defaults = dict(account="acct", user="u", password="p")
        defaults.update(kwargs)
        return monitor.Config(**defaults)

    def test_defaults(self):
        cfg = self._make_cfg()
        self.assertEqual(cfg.warehouse, "COMPUTE_WH")
        self.assertEqual(cfg.role, "ACCOUNTADMIN")
        self.assertEqual(cfg.poll_interval_secs, 60)
        self.assertEqual(cfg.max_backoff_secs, 1800)
        self.assertEqual(cfg.query_window_hours, 24)
        self.assertEqual(cfg.session_idle_threshold_hours, 4.0)
        self.assertEqual(cfg.warehouse_idle_threshold_pct, 80.0)
        self.assertEqual(cfg.statement_timeout_secs, 30)
        self.assertEqual(cfg.credit_price_usd, 4.0)

    def test_custom_values(self):
        cfg = self._make_cfg(poll_interval_secs=120, max_backoff_secs=3600)
        self.assertEqual(cfg.poll_interval_secs, 120)
        self.assertEqual(cfg.max_backoff_secs, 3600)

    def test_password_not_in_repr(self):
        cfg = self._make_cfg(password="s3cr3t")
        self.assertNotIn("s3cr3t", repr(cfg))


class TestAdaptiveBackoff(unittest.TestCase):
    """next_sleep() must implement correct adaptive-backoff behaviour."""

    def _cfg(self, poll=60, max_backoff=1800, multiplier=2.0, jitter=0.0):
        return monitor.Config(
            account="a",
            user="u",
            password="p",
            poll_interval_secs=poll,
            max_backoff_secs=max_backoff,
            backoff_multiplier=multiplier,
            jitter_pct=jitter,
        )

    def test_reset_on_alert(self):
        """When an alert is found the interval resets to poll_interval_secs."""
        cfg = self._cfg(poll=60, max_backoff=1800)
        sleep = monitor.next_sleep(600.0, found_alert=True, cfg=cfg)
        self.assertEqual(sleep, 60.0)

    def test_doubles_when_idle(self):
        """When no alert is found the interval doubles."""
        cfg = self._cfg(poll=60, max_backoff=1800, multiplier=2.0, jitter=0.0)
        sleep = monitor.next_sleep(60.0, found_alert=False, cfg=cfg)
        self.assertAlmostEqual(sleep, 120.0, places=1)

    def test_capped_at_max_backoff(self):
        """Backoff never exceeds max_backoff_secs."""
        cfg = self._cfg(poll=60, max_backoff=300, multiplier=2.0, jitter=0.0)
        sleep = monitor.next_sleep(200.0, found_alert=False, cfg=cfg)
        self.assertLessEqual(sleep, 300.0)

    def test_never_below_poll_interval(self):
        """Even after jitter the sleep never drops below poll_interval_secs."""
        cfg = self._cfg(poll=60, max_backoff=1800, jitter=0.5)
        for _ in range(50):
            sleep = monitor.next_sleep(70.0, found_alert=False, cfg=cfg)
            self.assertGreaterEqual(sleep, 60.0)

    def test_multiple_idle_cycles_reach_cap(self):
        """After enough idle cycles the backoff reaches max_backoff_secs."""
        cfg = self._cfg(poll=60, max_backoff=960, multiplier=2.0, jitter=0.0)
        sleep = 60.0
        for _ in range(20):
            sleep = monitor.next_sleep(sleep, found_alert=False, cfg=cfg)
        self.assertEqual(sleep, 960.0)


class TestMetrics(unittest.TestCase):
    """Metrics accumulates values correctly."""

    def test_initial_zeros(self):
        m = monitor.Metrics()
        self.assertEqual(m.query_count, 0)
        self.assertEqual(m.total_rows, 0)
        self.assertEqual(m.total_query_time_ms, 0.0)
        self.assertEqual(m.total_sleep_secs, 0.0)
        self.assertEqual(m.alert_count, 0)

    def test_accumulation(self):
        m = monitor.Metrics()
        m.query_count += 3
        m.total_rows += 100
        m.total_query_time_ms += 250.0
        self.assertEqual(m.query_count, 3)
        self.assertEqual(m.total_rows, 100)
        self.assertAlmostEqual(m.total_query_time_ms, 250.0)

    def test_log_summary_runs(self):
        """log_summary() must not raise even with all-zero metrics."""
        import logging
        m = monitor.Metrics()
        log = logging.getLogger("test")
        m.log_summary(log)  # should not raise


class TestSQLRender(unittest.TestCase):
    """SQL templates format correctly and contain expected predicates."""

    def test_long_sessions_contains_window(self):
        sql = monitor._render(
            monitor._SQL_LONG_SESSIONS,
            window_hours=48,
            threshold_hours=4,
        )
        self.assertIn("DATEADD('hour', -48,", sql)
        self.assertIn("> 4", sql)
        self.assertIn("IS_OPEN = TRUE", sql)
        self.assertIn("LIMIT 50", sql)

    def test_long_sessions_no_star(self):
        """The session query must not use SELECT * (avoid full column scan)."""
        sql = monitor._render(
            monitor._SQL_LONG_SESSIONS,
            window_hours=24,
            threshold_hours=4,
        )
        self.assertNotIn("SELECT *", sql)

    def test_idle_warehouses_having_clause(self):
        sql = monitor._render(
            monitor._SQL_IDLE_WAREHOUSES,
            window_hours=24,
            threshold_pct=80,
            credit_price=4.0,
        )
        self.assertIn("HAVING", sql)
        self.assertIn("DATEADD('hour', -24,", sql)
        self.assertIn("idle_cost_usd desc", sql.lower())

    def test_session_kpi_aggregate_only(self):
        sql = monitor._render(
            monitor._SQL_SESSION_KPI,
            window_hours=24,
        )
        self.assertIn("COUNT(*)", sql)
        self.assertIn("DATEADD('hour', -24,", sql)


class TestArgParser(unittest.TestCase):
    """Argument parser wires env vars and CLI flags correctly."""

    def _parse(self, argv, env=None):
        old_env = {}
        if env:
            for k, v in env.items():
                old_env[k] = os.environ.get(k)
                os.environ[k] = v
        try:
            parser = monitor._build_arg_parser()
            return parser.parse_args(argv)
        finally:
            if env:
                for k, v in old_env.items():
                    if v is None:
                        os.environ.pop(k, None)
                    else:
                        os.environ[k] = v

    def test_defaults_from_env(self):
        args = self._parse(
            [],
            env={
                "SNOWFLAKE_ACCOUNT": "myacct",
                "SNOWFLAKE_USER": "myuser",
                "SNOWFLAKE_PASSWORD": "mypass",
            },
        )
        self.assertEqual(args.account, "myacct")
        self.assertEqual(args.user, "myuser")
        self.assertEqual(args.password, "mypass")
        self.assertEqual(args.poll_interval, 60)
        self.assertEqual(args.max_backoff, 1800)

    def test_cli_overrides(self):
        args = self._parse(
            [
                "--account", "cli-acct",
                "--user", "cli-user",
                "--password", "cli-pass",
                "--poll-interval", "120",
                "--max-backoff", "600",
                "--query-window", "12",
                "--session-threshold", "2",
                "--warehouse-idle-pct", "60",
                "--statement-timeout", "15",
                "--once",
            ]
        )
        self.assertEqual(args.account, "cli-acct")
        self.assertEqual(args.poll_interval, 120)
        self.assertEqual(args.max_backoff, 600)
        self.assertEqual(args.query_window, 12)
        self.assertAlmostEqual(args.session_threshold, 2.0)
        self.assertAlmostEqual(args.warehouse_idle_pct, 60.0)
        self.assertEqual(args.statement_timeout, 15)
        self.assertTrue(args.once)


class TestSafeClose(unittest.TestCase):
    """safe_close() must not raise on None or already-closed objects."""

    def test_none_is_safe(self):
        monitor.safe_close(None)  # must not raise

    def test_already_closed(self):
        class FakeConn:
            def close(self):
                raise RuntimeError("already closed")

        monitor.safe_close(FakeConn())  # must not raise


class TestMissingCredentials(unittest.TestCase):
    """main() returns exit code 1 when credentials are missing."""

    def test_missing_account(self):
        # Ensure no env vars interfere
        for k in ("SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PASSWORD"):
            os.environ.pop(k, None)
        rc = monitor.main(["--user", "u", "--password", "p"])
        self.assertEqual(rc, 1)

    def test_missing_user(self):
        for k in ("SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PASSWORD"):
            os.environ.pop(k, None)
        rc = monitor.main(["--account", "a", "--password", "p"])
        self.assertEqual(rc, 1)

    def test_missing_password(self):
        for k in ("SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PASSWORD"):
            os.environ.pop(k, None)
        rc = monitor.main(["--account", "a", "--user", "u"])
        self.assertEqual(rc, 1)


if __name__ == "__main__":
    unittest.main()
