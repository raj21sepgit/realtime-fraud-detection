"""
Dev-mode runner for the fraud pipeline.

Beam Python's KafkaIO requires the Java expansion service, which adds a lot
of moving parts to a local demo. This dev runner uses kafka-python directly
plus the same rule logic from `rules.py`, giving a fully working end-to-end
demo with no JVM dependencies at submit time.

The Beam pipeline in `fraud_pipeline.py` is what runs in production — this
runner shares the rule code so behaviour is identical.

Run:
    python -m fraud_pipeline --dev-mode
"""
from __future__ import annotations

import argparse
import collections
import json
import logging
import math
import statistics
import time
from datetime import datetime, timezone, timedelta
from typing import Deque

import psycopg2
import redis
from kafka import KafkaConsumer

from rules import (
    _alert,
    _haversine_km,
    AuthMismatchRule,
)


LOG = logging.getLogger("dev_runner")


# ---------------------------------------------------------------------------
# Lightweight stateful rule trackers (single-process equivalent of Beam state)
# ---------------------------------------------------------------------------

class VelocityTracker:
    """Per-customer 60-second sliding window count."""
    WINDOW_SECONDS = 60
    THRESHOLD = 5

    def __init__(self):
        self._buf: dict[str, Deque[tuple[float, dict]]] = collections.defaultdict(collections.deque)

    def observe(self, event: dict, ts: float) -> dict | None:
        buf = self._buf[event["customer_id"]]
        buf.append((ts, event))
        cutoff = ts - self.WINDOW_SECONDS
        while buf and buf[0][0] < cutoff:
            buf.popleft()
        if len(buf) > self.THRESHOLD:
            amounts = [e[1]["amount"] for e in buf]
            return _alert(
                rule_id="VELOCITY",
                customer_id=event["customer_id"],
                severity="high" if len(buf) > 7 else "medium",
                score=min(1.0, (len(buf) - self.THRESHOLD) / 10.0),
                details={
                    "count":          len(buf),
                    "threshold":      self.THRESHOLD,
                    "total_amount":   round(sum(amounts), 2),
                    "channels":       list({e[1]["channel"] for e in buf}),
                    "window_seconds": self.WINDOW_SECONDS,
                },
            ).to_json()
        return None


class GeoTracker:
    """Tracks last seen (location, timestamp) per customer for impossibility check."""

    MIN_KM = 500.0
    MAX_MIN = 10.0
    IMPLIED_KMH = 900.0

    def __init__(self):
        self._last: dict[str, dict] = {}

    def observe(self, event: dict) -> dict | None:
        prev = self._last.get(event["customer_id"])
        self._last[event["customer_id"]] = event
        if not prev:
            return None
        dist_km = _haversine_km(prev["lat"], prev["lon"], event["lat"], event["lon"])
        t_prev = datetime.fromisoformat(prev["event_time"].replace("Z", "+00:00"))
        t_curr = datetime.fromisoformat(event["event_time"].replace("Z", "+00:00"))
        minutes = (t_curr - t_prev).total_seconds() / 60.0
        if dist_km < self.MIN_KM or minutes > self.MAX_MIN or minutes <= 0:
            return None
        implied = dist_km / max(minutes / 60.0, 0.001)
        if implied < self.IMPLIED_KMH:
            return None
        return _alert(
            rule_id="GEO_IMPOSSIBLE",
            customer_id=event["customer_id"],
            transaction_id=event["transaction_id"],
            severity="high",
            score=min(1.0, implied / 5000),
            details={
                "distance_km":     round(dist_km, 1),
                "elapsed_minutes": round(minutes, 1),
                "implied_kmh":     round(implied, 0),
                "from":            f"{prev['city']},{prev['country']}",
                "to":              f"{event['city']},{event['country']}",
            },
        ).to_json()


class AnomalyTracker:
    """Per-customer rolling baseline of the last 100 amounts."""

    BASELINE_MIN = 20
    BASELINE_MAX = 100
    Z_THRESHOLD = 4.0

    def __init__(self):
        self._hist: dict[str, Deque[float]] = collections.defaultdict(
            lambda: collections.deque(maxlen=self.BASELINE_MAX)
        )

    def observe(self, event: dict) -> dict | None:
        h = self._hist[event["customer_id"]]
        amount = float(event["amount"])
        out = None
        if len(h) >= self.BASELINE_MIN:
            mean   = statistics.fmean(h)
            stddev = statistics.pstdev(h) or 1.0
            z = (amount - mean) / stddev
            if z > self.Z_THRESHOLD:
                out = _alert(
                    rule_id="AMOUNT_ANOMALY",
                    customer_id=event["customer_id"],
                    transaction_id=event["transaction_id"],
                    severity="high" if z > 6 else "medium",
                    score=min(1.0, z / 10.0),
                    details={
                        "amount":           amount,
                        "baseline_mean":    round(mean, 2),
                        "baseline_stddev":  round(stddev, 2),
                        "z_score":          round(z, 2),
                        "history_size":     len(h),
                    },
                ).to_json()
        h.append(amount)
        return out


def evaluate_auth(event: dict) -> dict | None:
    if (event["amount"] >= 5000.0
        and event.get("device_trust") == "low"
        and not event.get("smartpass_verified", False)):
        return _alert(
            rule_id="AUTH_MISMATCH",
            customer_id=event["customer_id"],
            transaction_id=event["transaction_id"],
            severity="high",
            score=0.9,
            details={
                "amount":             event["amount"],
                "device_trust":       event["device_trust"],
                "smartpass_verified": event.get("smartpass_verified"),
                "channel":            event["channel"],
            },
        ).to_json()
    return None


# ---------------------------------------------------------------------------
# 1-minute aggregator
# ---------------------------------------------------------------------------

class MinuteAggregator:
    def __init__(self):
        self._counts: dict[tuple[datetime, str], int] = collections.defaultdict(int)
        self._last_flush = time.time()

    def observe(self, event: dict, ts: float) -> None:
        bucket = datetime.fromtimestamp(ts, tz=timezone.utc).replace(second=0, microsecond=0)
        bucket_end = bucket + timedelta(minutes=1)
        self._counts[(bucket_end, event["channel"])] += 1

    def maybe_flush(self, conn) -> None:
        if time.time() - self._last_flush < 30:
            return
        if not self._counts:
            self._last_flush = time.time()
            return
        rows = list(self._counts.items())
        self._counts.clear()
        self._last_flush = time.time()
        with conn.cursor() as cur:
            for (window_end, channel), count in rows:
                cur.execute(
                    """
                    INSERT INTO txn_aggregates(window_end, channel, txn_count)
                    VALUES (%s, %s, %s)
                    ON CONFLICT (window_end, channel)
                    DO UPDATE SET txn_count = txn_aggregates.txn_count + EXCLUDED.txn_count
                    """,
                    (window_end, channel, count),
                )


# ---------------------------------------------------------------------------
# Sinks
# ---------------------------------------------------------------------------

def write_alert(conn, redis_client, alert: dict) -> None:
    with conn.cursor() as cur:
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
                alert["alert_id"], alert["rule_id"], alert["customer_id"],
                alert.get("transaction_id"), alert["severity"], alert["score"],
                alert["detected_at"], json.dumps(alert["details"]),
            ),
        )
    try:
        redis_client.publish("alerts", json.dumps(alert))
    except Exception as e:
        LOG.warning("redis publish failed: %s", e)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def run(opts: argparse.Namespace) -> None:
    LOG.info("connecting to Postgres %s:%s …", opts.pg_host, opts.pg_port)
    pg = psycopg2.connect(
        host=opts.pg_host, port=opts.pg_port, dbname=opts.pg_db,
        user=opts.pg_user, password=opts.pg_password,
    )
    pg.autocommit = True

    LOG.info("connecting to Redis %s:%s …", opts.redis_host, opts.redis_port)
    rds = redis.Redis(host=opts.redis_host, port=opts.redis_port, decode_responses=True)

    LOG.info("connecting to Kafka %s topic=%s …", opts.kafka_bootstrap, opts.topic)
    consumer = KafkaConsumer(
        opts.topic,
        bootstrap_servers=opts.kafka_bootstrap,
        auto_offset_reset="latest",
        enable_auto_commit=True,
        group_id="fraud-pipeline-dev",
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )

    velocity = VelocityTracker()
    geo      = GeoTracker()
    anomaly  = AnomalyTracker()
    agg      = MinuteAggregator()

    LOG.info("pipeline running. Press Ctrl-C to stop.")
    seen = 0
    fired = 0
    for msg in consumer:
        event = msg.value
        ts    = time.time()  # processing-time for the dev runner
        seen += 1

        for alert in (
            velocity.observe(event, ts),
            geo.observe(event),
            anomaly.observe(event),
            evaluate_auth(event),
        ):
            if alert:
                write_alert(pg, rds, alert)
                fired += 1

        agg.observe(event, ts)
        agg.maybe_flush(pg)

        if seen % 500 == 0:
            LOG.info("processed %s events, fired %s alerts", seen, fired)
