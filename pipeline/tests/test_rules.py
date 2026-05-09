"""
Unit tests for fraud-detection rules.

Runs without Kafka/Flink/Postgres — pure Python.
Tests the rule logic directly by calling DoFn.process() as a regular generator.
"""
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import time
import uuid
from datetime import datetime, timezone, timedelta

import pytest
from rules import (
    VelocityRule,
    GeoImpossibleRule,
    AmountAnomalyRule,
    AuthMismatchRule,
)
from dev_runner import VelocityTracker, GeoTracker, AnomalyTracker, evaluate_auth


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------

def _event(customer_id="CUST00001", amount=100.0, city="Dubai", country="AE",
           lat=25.2048, lon=55.2708, channel="ECOM", device_trust="high",
           smartpass_verified=True, seconds_offset=0):
    ts = datetime.now(tz=timezone.utc) + timedelta(seconds=seconds_offset)
    return {
        "transaction_id":    str(uuid.uuid4()),
        "customer_id":       customer_id,
        "amount":            amount,
        "channel":           channel,
        "city":              city,
        "country":           country,
        "lat":               lat,
        "lon":               lon,
        "device_trust":      device_trust,
        "smartpass_verified": smartpass_verified,
        "event_time":        ts.isoformat(),
    }


# ---------------------------------------------------------------------------
# Velocity rule
# ---------------------------------------------------------------------------

class TestVelocityTracker:
    def test_no_alert_below_threshold(self):
        t = VelocityTracker()
        now = time.time()
        for i in range(5):
            result = t.observe(_event(), now + i)
        assert result is None

    def test_alert_fires_above_threshold(self):
        t = VelocityTracker()
        now = time.time()
        last = None
        for i in range(8):
            last = t.observe(_event(), now + i)
        assert last is not None
        assert last["rule_id"] == "VELOCITY"
        assert last["severity"] in ("medium", "high")

    def test_old_events_evicted(self):
        t = VelocityTracker()
        base = time.time()
        # 6 events more than 60s ago — should not count
        for i in range(6):
            t.observe(_event(), base - 120 + i)
        # 1 fresh event
        result = t.observe(_event(), base)
        assert result is None

    def test_different_customers_independent(self):
        t = VelocityTracker()
        now = time.time()
        for i in range(8):
            t.observe(_event(customer_id="A"), now + i)
        # Customer B should not be flagged by Customer A's events
        result = t.observe(_event(customer_id="B"), now)
        assert result is None


# ---------------------------------------------------------------------------
# Geo-impossibility rule
# ---------------------------------------------------------------------------

class TestGeoTracker:
    def test_same_city_no_alert(self):
        g = GeoTracker()
        g.observe(_event())
        result = g.observe(_event(seconds_offset=60))
        assert result is None

    def test_impossible_travel_fires(self):
        g = GeoTracker()
        # Dubai
        g.observe(_event(lat=25.2048, lon=55.2708, seconds_offset=0))
        # New York, 2 minutes later — 11,000+ km
        result = g.observe(_event(
            lat=40.7128, lon=-74.0060,
            city="New York", country="US",
            seconds_offset=120,
        ))
        assert result is not None
        assert result["rule_id"] == "GEO_IMPOSSIBLE"
        assert result["details"]["implied_kmh"] > 900

    def test_long_gap_no_alert(self):
        g = GeoTracker()
        g.observe(_event(lat=25.2048, lon=55.2708, seconds_offset=0))
        # 3 hours later — even Dubai→NYC is fine if you had time to fly
        result = g.observe(_event(
            lat=40.7128, lon=-74.0060,
            city="New York", country="US",
            seconds_offset=3 * 3600,
        ))
        assert result is None

    def test_first_event_no_alert(self):
        g = GeoTracker()
        result = g.observe(_event())
        assert result is None


# ---------------------------------------------------------------------------
# Amount anomaly rule
# ---------------------------------------------------------------------------

class TestAnomalyTracker:
    def test_no_alert_before_baseline_built(self):
        a = AnomalyTracker()
        for _ in range(15):
            result = a.observe(_event(amount=100.0))
        # Only 15 events, baseline needs 20
        assert result is None

    def test_normal_amounts_no_alert(self):
        a = AnomalyTracker()
        for _ in range(25):
            a.observe(_event(amount=100.0))
        result = a.observe(_event(amount=120.0))
        assert result is None

    def test_extreme_amount_fires(self):
        a = AnomalyTracker()
        for _ in range(25):
            a.observe(_event(amount=100.0))
        result = a.observe(_event(amount=5000.0))   # 50× baseline
        assert result is not None
        assert result["rule_id"] == "AMOUNT_ANOMALY"
        assert result["details"]["z_score"] > 4.0

    def test_customers_independent(self):
        a = AnomalyTracker()
        for _ in range(30):
            a.observe(_event(customer_id="A", amount=100.0))
        # Customer B hasn't built a baseline yet
        result = a.observe(_event(customer_id="B", amount=99999.0))
        assert result is None


# ---------------------------------------------------------------------------
# Auth mismatch rule
# ---------------------------------------------------------------------------

class TestAuthMismatch:
    def test_low_trust_no_smartpass_high_amount_fires(self):
        e = _event(device_trust="low", smartpass_verified=False, amount=6000.0)
        result = evaluate_auth(e)
        assert result is not None
        assert result["rule_id"] == "AUTH_MISMATCH"
        assert result["severity"] == "high"

    def test_low_trust_but_smartpass_no_alert(self):
        e = _event(device_trust="low", smartpass_verified=True, amount=6000.0)
        assert evaluate_auth(e) is None

    def test_high_trust_no_smartpass_no_alert(self):
        e = _event(device_trust="high", smartpass_verified=False, amount=6000.0)
        assert evaluate_auth(e) is None

    def test_below_threshold_no_alert(self):
        e = _event(device_trust="low", smartpass_verified=False, amount=100.0)
        assert evaluate_auth(e) is None

    def test_exactly_at_threshold_fires(self):
        e = _event(device_trust="low", smartpass_verified=False, amount=5000.0)
        assert evaluate_auth(e) is not None

    def test_just_below_threshold_no_alert(self):
        e = _event(device_trust="low", smartpass_verified=False, amount=4999.99)
        assert evaluate_auth(e) is None
