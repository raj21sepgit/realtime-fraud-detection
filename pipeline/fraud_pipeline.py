"""
Apache Beam — Real-Time Banking Fraud Detection Pipeline
=========================================================

Topology
--------
  KafkaIO(transactions)
      └─ ParseJson
          └─ KeyByCustomer
              ├─ VelocityRule    (sliding window 60s, slide 10s)
              ├─ GeoImpossibleRule (session window, gap 10m)
              ├─ AmountAnomalyRule (per-customer running stats)
              └─ AuthMismatchRule  (stateless filter)
                      └─ FlattenAlerts
                          ├─ WriteToPostgres  (alerts + 1m aggregates)
                          └─ PublishToRedis   (channel: alerts)

The pipeline is portable Beam — switch runners via --runner.

  DirectRunner (default, in-process, easy local dev):
      python -m fraud_pipeline

  Flink (portable / Beam Flink Job Server):
      python -m fraud_pipeline \\
          --runner=PortableRunner \\
          --job_endpoint=beam-job-server:8099 \\
          --environment_type=LOOPBACK \\
          --streaming
"""
from __future__ import annotations

import argparse
import json
import logging
import math
import os
import sys
from datetime import datetime
from typing import Any, Iterable

import apache_beam as beam
from apache_beam.options.pipeline_options import (
    PipelineOptions,
    StandardOptions,
)
from apache_beam.transforms.window import (
    SlidingWindows,
    Sessions,
    FixedWindows,
)
from apache_beam.transforms.trigger import (
    AfterWatermark,
    AfterProcessingTime,
    AccumulationMode,
)
from apache_beam.utils.timestamp import Duration

from rules import (
    VelocityRule,
    GeoImpossibleRule,
    AmountAnomalyRule,
    AuthMismatchRule,
    Alert,
)
from sinks import WriteAlertsToPostgres, PublishAlertsToRedis, WriteAggregatesToPostgres


LOG = logging.getLogger("fraud_pipeline")


# ---------------------------------------------------------------------------
# Parsing
# ---------------------------------------------------------------------------

class ParseTransaction(beam.DoFn):
    """Parse JSON bytes from Kafka into a dict, attach event-time timestamp.

    Drops malformed events to a side output so the main pipeline keeps moving.
    """

    DEAD_LETTER = "dead_letter"

    def process(self, element: bytes):
        try:
            txn = json.loads(element.decode("utf-8"))
            ts  = datetime.fromisoformat(txn["event_time"].replace("Z", "+00:00"))
            yield beam.window.TimestampedValue(txn, ts.timestamp())
        except Exception as e:
            LOG.warning("dropping malformed event: %s", e)
            yield beam.pvalue.TaggedOutput(self.DEAD_LETTER, element)


# ---------------------------------------------------------------------------
# Pipeline
# ---------------------------------------------------------------------------

def build_pipeline(p: beam.Pipeline, opts: argparse.Namespace) -> None:
    """Wire the full DAG."""
    if opts.use_kafka:
        # Real KafkaIO using the Java external transform.
        from apache_beam.io.kafka import ReadFromKafka

        raw = (
            p
            | "ReadFromKafka" >> ReadFromKafka(
                consumer_config={
                    "bootstrap.servers":  opts.kafka_bootstrap,
                    "auto.offset.reset":  "latest",
                    "group.id":           "fraud-pipeline",
                    "enable.auto.commit": "false",
                },
                topics=[opts.topic],
            )
            # ReadFromKafka yields (key, value) tuples
            | "DropKey" >> beam.Map(lambda kv: kv[1])
        )
    else:
        # Direct-from-kafka via kafka-python — simpler for DirectRunner demos.
        raw = p | "PollKafka" >> beam.io.ReadFromText("/dev/stdin")  # placeholder
        # In practice DirectRunner users will use the kafka-python bridge below.
        raw = p | "PollKafkaPy" >> beam.Create([])  # overridden in dev mode

    # ---- parse + key by customer ----
    parsed = (
        raw
        | "Parse" >> beam.ParDo(ParseTransaction())
            .with_outputs(ParseTransaction.DEAD_LETTER, main="ok")
    )

    events  = parsed.ok
    keyed   = events | "KeyByCustomer" >> beam.Map(lambda e: (e["customer_id"], e))

    # ---- four rule branches ----
    velocity_alerts = (
        keyed
        | "VelocityWindow"  >> beam.WindowInto(
            SlidingWindows(60, 10),
            trigger=AfterWatermark(early=AfterProcessingTime(5)),
            accumulation_mode=AccumulationMode.DISCARDING,
            allowed_lateness=Duration(seconds=120),
        )
        | "GroupVelocity"   >> beam.GroupByKey()
        | "VelocityRule"    >> beam.ParDo(VelocityRule(threshold=5))
    )

    geo_alerts = (
        keyed
        | "GeoSession"      >> beam.WindowInto(Sessions(gap_size=10 * 60))
        | "GroupGeo"        >> beam.GroupByKey()
        | "GeoRule"         >> beam.ParDo(
            GeoImpossibleRule(min_distance_km=500, max_minutes=10)
        )
    )

    anomaly_alerts = (
        keyed
        | "AnomalyGlobal"   >> beam.WindowInto(beam.window.GlobalWindows())
        | "AnomalyRule"     >> beam.ParDo(AmountAnomalyRule(z_threshold=4.0))
    )

    auth_alerts = (
        events
        | "AuthRule"        >> beam.ParDo(
            AuthMismatchRule(amount_threshold=5000.0)
        )
    )

    # ---- merge alerts ----
    all_alerts = (
        (velocity_alerts, geo_alerts, anomaly_alerts, auth_alerts)
        | "FlattenAlerts" >> beam.Flatten()
    )

    # ---- sinks ----
    _ = (
        all_alerts
        | "AlertsToPostgres" >> beam.ParDo(
            WriteAlertsToPostgres(
                host=opts.pg_host, port=opts.pg_port,
                db=opts.pg_db, user=opts.pg_user, password=opts.pg_password,
            )
        )
    )

    _ = (
        all_alerts
        | "AlertsToRedis"    >> beam.ParDo(
            PublishAlertsToRedis(host=opts.redis_host, port=opts.redis_port)
        )
    )

    # ---- 1-minute aggregates for the dashboard ----
    _ = (
        events
        | "AggWindow"       >> beam.WindowInto(FixedWindows(60))
        | "AggKey"          >> beam.Map(lambda e: (e["channel"], 1))
        | "AggSum"          >> beam.CombinePerKey(sum)
        | "AggToPostgres"   >> beam.ParDo(
            WriteAggregatesToPostgres(
                host=opts.pg_host, port=opts.pg_port,
                db=opts.pg_db, user=opts.pg_user, password=opts.pg_password,
            )
        )
    )


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def parse_args(argv: list[str] | None = None) -> tuple[argparse.Namespace, list[str]]:
    parser = argparse.ArgumentParser()
    parser.add_argument("--kafka-bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "kafka:29092"))
    parser.add_argument("--topic",           default=os.environ.get("TOPIC", "transactions"))
    parser.add_argument("--pg-host",         default=os.environ.get("PG_HOST", "postgres"))
    parser.add_argument("--pg-port",         default=int(os.environ.get("PG_PORT", "5432")), type=int)
    parser.add_argument("--pg-db",           default=os.environ.get("PG_DB", "fraud"))
    parser.add_argument("--pg-user",         default=os.environ.get("PG_USER", "fraud"))
    parser.add_argument("--pg-password",     default=os.environ.get("PG_PASSWORD", "fraud"))
    parser.add_argument("--redis-host",      default=os.environ.get("REDIS_HOST", "redis"))
    parser.add_argument("--redis-port",      default=int(os.environ.get("REDIS_PORT", "6379")), type=int)
    parser.add_argument("--use-kafka",       action="store_true", default=True,
                        help="Use Beam KafkaIO (default). Set --no-use-kafka to use the python bridge.")
    parser.add_argument("--no-use-kafka",    dest="use_kafka", action="store_false")
    parser.add_argument("--dev-mode",        action="store_true",
                        help="Run the pipeline using a kafka-python bridge (no Java needed).")
    return parser.parse_known_args(argv)


def run_dev_mode(opts: argparse.Namespace) -> None:
    """Lightweight runner that uses kafka-python directly + the same rule
    DoFns. Lets you iterate on rules without spinning up the Beam Java
    expansion service. Not used in production."""
    from dev_runner import run as dev_run
    dev_run(opts)


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    opts, beam_argv = parse_args(argv)

    if opts.dev_mode:
        LOG.info("Running in dev mode (kafka-python bridge, in-process)")
        run_dev_mode(opts)
        return 0

    options = PipelineOptions(beam_argv)
    options.view_as(StandardOptions).streaming = True

    with beam.Pipeline(options=options) as p:
        build_pipeline(p, opts)

    return 0


if __name__ == "__main__":
    sys.exit(main())
