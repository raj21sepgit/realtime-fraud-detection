"""
Sinks for the fraud pipeline.

We use plain DoFns (rather than psycopg's batch insert IO) to keep the
demo dependencies light and to make idempotency explicit.
"""
from __future__ import annotations

import json
import logging
from typing import Tuple

import apache_beam as beam


LOG = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Postgres — alerts
# ---------------------------------------------------------------------------

class WriteAlertsToPostgres(beam.DoFn):
    """Idempotent insert of alerts. The unique key (rule_id, customer_id,
    transaction_id) means an at-least-once delivery cannot create duplicates.
    """

    def __init__(self, host: str, port: int, db: str, user: str, password: str):
        self.host = host
        self.port = port
        self.db   = db
        self.user = user
        self.pwd  = password

    def setup(self):
        import psycopg2
        self._conn = psycopg2.connect(
            host=self.host, port=self.port, dbname=self.db,
            user=self.user, password=self.pwd,
        )
        self._conn.autocommit = True

    def teardown(self):
        try:
            self._conn.close()
        except Exception:
            pass

    def process(self, alert):
        a = alert.to_json() if hasattr(alert, "to_json") else alert
        with self._conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO alerts(
                    alert_id, rule_id, customer_id, transaction_id,
                    severity, score, detected_at, details
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s::jsonb)
                ON CONFLICT (rule_id, customer_id, COALESCE(transaction_id, ''))
                DO NOTHING
                """,
                (
                    a["alert_id"], a["rule_id"], a["customer_id"],
                    a.get("transaction_id"), a["severity"], a["score"],
                    a["detected_at"], json.dumps(a["details"]),
                ),
            )
        yield a


# ---------------------------------------------------------------------------
# Redis — pub/sub of alerts
# ---------------------------------------------------------------------------

class PublishAlertsToRedis(beam.DoFn):
    def __init__(self, host: str, port: int, channel: str = "alerts"):
        self.host = host
        self.port = port
        self.channel = channel

    def setup(self):
        import redis
        self._r = redis.Redis(host=self.host, port=self.port, decode_responses=True)

    def process(self, alert):
        a = alert.to_json() if hasattr(alert, "to_json") else alert
        try:
            self._r.publish(self.channel, json.dumps(a))
        except Exception as e:
            LOG.warning("redis publish failed: %s", e)
        yield a


# ---------------------------------------------------------------------------
# Postgres — 1-minute aggregates
# ---------------------------------------------------------------------------

class WriteAggregatesToPostgres(beam.DoFn):
    """Writes per-channel transaction counts in 1-minute windows."""

    def __init__(self, host: str, port: int, db: str, user: str, password: str):
        self.host = host
        self.port = port
        self.db   = db
        self.user = user
        self.pwd  = password

    def setup(self):
        import psycopg2
        self._conn = psycopg2.connect(
            host=self.host, port=self.port, dbname=self.db,
            user=self.user, password=self.pwd,
        )
        self._conn.autocommit = True

    def teardown(self):
        try:
            self._conn.close()
        except Exception:
            pass

    def process(self, element: Tuple[str, int],
                window=beam.DoFn.WindowParam):
        channel, count = element
        # window.end is a beam Timestamp
        window_end = window.end.to_utc_datetime()
        with self._conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO txn_aggregates(window_end, channel, txn_count)
                VALUES (%s, %s, %s)
                ON CONFLICT (window_end, channel)
                DO UPDATE SET txn_count = EXCLUDED.txn_count
                """,
                (window_end, channel, count),
            )
        yield element
