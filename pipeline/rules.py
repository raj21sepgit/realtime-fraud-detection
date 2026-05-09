"""
Rule DoFns for the fraud-detection pipeline.

Each rule is a self-contained Beam DoFn so it can be unit-tested and
swapped in/out without touching the pipeline graph.
"""
from __future__ import annotations

import math
import statistics
import uuid
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from typing import Iterable, Tuple

import apache_beam as beam
from apache_beam.transforms.userstate import (
    BagStateSpec,
    ReadModifyWriteStateSpec,
    CombiningValueStateSpec,
)
from apache_beam.coders import PickleCoder, FloatCoder, VarIntCoder


# ---------------------------------------------------------------------------
# Alert envelope
# ---------------------------------------------------------------------------

@dataclass
class Alert:
    alert_id: str
    rule_id: str
    customer_id: str
    transaction_id: str | None
    severity: str           # 'low' | 'medium' | 'high'
    score: float            # 0.0 - 1.0
    detected_at: str        # ISO-8601
    details: dict

    def to_json(self) -> dict:
        return asdict(self)


def _alert(rule_id: str, customer_id: str, severity: str, score: float,
           details: dict, transaction_id: str | None = None) -> Alert:
    return Alert(
        alert_id=str(uuid.uuid4()),
        rule_id=rule_id,
        customer_id=customer_id,
        transaction_id=transaction_id,
        severity=severity,
        score=score,
        detected_at=datetime.now(tz=timezone.utc).isoformat(),
        details=details,
    )


# ---------------------------------------------------------------------------
# Rule 1 — Velocity
# ---------------------------------------------------------------------------

class VelocityRule(beam.DoFn):
    """Fires when a customer has > N transactions in a sliding window.

    Input  : (customer_id, Iterable[event])  — already grouped by sliding window
    Output : Alert
    """

    def __init__(self, threshold: int = 5):
        self.threshold = threshold

    def process(self, element: Tuple[str, Iterable[dict]]):
        customer_id, events = element
        events = list(events)
        if len(events) <= self.threshold:
            return

        amounts = [e["amount"] for e in events]
        score   = min(1.0, (len(events) - self.threshold) / 10.0)

        yield _alert(
            rule_id="VELOCITY",
            customer_id=customer_id,
            severity="high" if score > 0.6 else "medium",
            score=score,
            details={
                "count":          len(events),
                "threshold":      self.threshold,
                "total_amount":   round(sum(amounts), 2),
                "channels":       list({e["channel"] for e in events}),
                "window_seconds": 60,
            },
        )


# ---------------------------------------------------------------------------
# Rule 2 — Geo-impossibility
# ---------------------------------------------------------------------------

def _haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    R = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dphi   = math.radians(lat2 - lat1)
    dlam   = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dlam / 2) ** 2
    return 2 * R * math.asin(math.sqrt(a))


class GeoImpossibleRule(beam.DoFn):
    """Within a session, flags consecutive transactions that are too far apart
    in too short a time. Sessions naturally end during inactivity, so this
    only flags real bursts of activity in different locations."""

    def __init__(self, min_distance_km: float = 500.0, max_minutes: float = 10.0):
        self.min_distance_km = min_distance_km
        self.max_minutes     = max_minutes

    def process(self, element: Tuple[str, Iterable[dict]]):
        customer_id, events = element
        events = sorted(events, key=lambda e: e["event_time"])

        for prev, curr in zip(events, events[1:]):
            dist_km = _haversine_km(prev["lat"], prev["lon"], curr["lat"], curr["lon"])
            t_prev  = datetime.fromisoformat(prev["event_time"].replace("Z", "+00:00"))
            t_curr  = datetime.fromisoformat(curr["event_time"].replace("Z", "+00:00"))
            minutes = (t_curr - t_prev).total_seconds() / 60.0

            if dist_km < self.min_distance_km or minutes > self.max_minutes:
                continue

            # impossible if you'd need >900 km/h to make the trip
            implied_kmh = dist_km / max(minutes / 60.0, 0.001)
            if implied_kmh < 900:
                continue

            yield _alert(
                rule_id="GEO_IMPOSSIBLE",
                customer_id=customer_id,
                transaction_id=curr["transaction_id"],
                severity="high",
                score=min(1.0, implied_kmh / 5000),
                details={
                    "distance_km":     round(dist_km, 1),
                    "elapsed_minutes": round(minutes, 1),
                    "implied_kmh":     round(implied_kmh, 0),
                    "from":            f"{prev['city']},{prev['country']}",
                    "to":              f"{curr['city']},{curr['country']}",
                },
            )


# ---------------------------------------------------------------------------
# Rule 3 — Amount anomaly (per-customer rolling baseline)
# ---------------------------------------------------------------------------

class AmountAnomalyRule(beam.DoFn):
    """Maintains a rolling per-customer amount distribution using Beam state.

    Alert if the new amount is more than `z_threshold` stddev above the mean
    of the previous N events. Until baseline is bootstrapped (N >= 20), the
    rule does not fire to avoid early false positives.
    """

    HISTORY = BagStateSpec("history", FloatCoder())
    COUNT   = CombiningValueStateSpec("count", VarIntCoder(), sum)

    BASELINE_MIN = 20
    BASELINE_MAX = 100  # cap state growth

    def __init__(self, z_threshold: float = 4.0):
        self.z_threshold = z_threshold

    def process(
        self,
        element: Tuple[str, dict],
        history=beam.DoFn.StateParam(HISTORY),
        count=beam.DoFn.StateParam(COUNT),
    ):
        customer_id, event = element
        amount = float(event["amount"])

        # NB: BagState in Beam Python doesn't easily evict — for production we'd
        # use OrderedListState / a circular buffer. For this demo we rebuild
        # from the bag and re-add capped history.
        prev = list(history.read())
        if len(prev) >= self.BASELINE_MIN:
            mean   = statistics.fmean(prev)
            stddev = statistics.pstdev(prev) or 1.0  # avoid divide-by-zero
            z      = (amount - mean) / stddev
            if z > self.z_threshold:
                yield _alert(
                    rule_id="AMOUNT_ANOMALY",
                    customer_id=customer_id,
                    transaction_id=event["transaction_id"],
                    severity="high" if z > 6 else "medium",
                    score=min(1.0, z / 10.0),
                    details={
                        "amount":           amount,
                        "baseline_mean":    round(mean, 2),
                        "baseline_stddev":  round(stddev, 2),
                        "z_score":          round(z, 2),
                        "history_size":     len(prev),
                    },
                )

        # Update history (with cap)
        if len(prev) >= self.BASELINE_MAX:
            history.clear()
            for v in prev[-(self.BASELINE_MAX - 1):]:
                history.add(v)
        history.add(amount)
        count.add(1)


# ---------------------------------------------------------------------------
# Rule 4 — Auth-factor mismatch (stateless)
# ---------------------------------------------------------------------------

class AuthMismatchRule(beam.DoFn):
    """High-value transaction from low-trust device with no SmartPass."""

    def __init__(self, amount_threshold: float = 5000.0):
        self.amount_threshold = amount_threshold

    def process(self, event: dict):
        if (event["amount"] >= self.amount_threshold
            and event.get("device_trust") == "low"
            and not event.get("smartpass_verified", False)):
            yield _alert(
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
            )
