"""SewerWatch RDII detector: Kafka `sewer-flow` (group `rdii`) -> Postgres `rdii_alerts`.

    python consumer_rdii.py                  # run forever (Ctrl+C to stop)
    python consumer_rdii.py --duration 300   # stop after 300 s

For each meter it keeps a dry-weather baseline: an exponential moving average of
flow_gpm, updated only on `weather == "dry"` readings.

  * Warm-up: no alerts until the meter has WARMUP_DRY dry readings.
  * Trigger: flow_gpm > TRIGGER_RATIO x baseline on TRIGGER_COUNT consecutive readings
    -> insert one row into rdii_alerts and log it.
  * Re-arm: no further alert for that meter until flow_gpm < CLEAR_RATIO x baseline.

Per-meter order matters, and holds because the producer keys messages by meter_id.
Baselines live in memory, so a restart begins a fresh warm-up. alert_id is derived from
the triggering event_id (uuid5), so a replayed alert is dropped by ON CONFLICT.
"""

import argparse
import json
import os
import sys
import time
import uuid
from dataclasses import dataclass

import psycopg
from confluent_kafka import Consumer, KafkaError, KafkaException
from dotenv import load_dotenv

load_dotenv()

TOPIC = "sewer-flow"
GROUP_ID = "rdii"
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
DATABASE_URL = os.getenv("DATABASE_URL")
if not DATABASE_URL:
    raise RuntimeError("DATABASE_URL is not set; copy .env.example to .env and configure it.")

EMA_ALPHA = 0.1          # weight of each new dry reading in the baseline
WARMUP_DRY = 20          # dry readings before a meter may alert
TRIGGER_RATIO = 1.5      # flow above this x baseline counts toward an alert
TRIGGER_COUNT = 3        # consecutive readings needed
CLEAR_RATIO = 1.2        # flow below this x baseline re-arms the meter
POLL_SECONDS = 0.2
COMMIT_SECONDS = 1.0

ALERT_NS = uuid.UUID("5e3a1c1e-7d0b-4b8e-9a51-2f6f0c2d9a11")   # namespace for alert ids
INSERT_SQL = """
    INSERT INTO rdii_alerts (alert_id, ts, meter_id, sewershed, flow_gpm, baseline_gpm, ratio, rain_in_hr)
    VALUES (%s, %s::timestamptz, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (alert_id) DO NOTHING
"""


@dataclass
class MeterState:
    baseline: float | None = None
    dry_count: int = 0
    streak: int = 0          # consecutive readings above TRIGGER_RATIO x baseline
    alerting: bool = False   # alert raised and not yet cleared

    def update(self, flow: float, weather: str) -> float | None:
        """Feed one reading. Returns the ratio if this reading raises an alert, else None."""
        fire = None
        if self.baseline is not None and self.dry_count >= WARMUP_DRY:
            # Compare against the baseline *before* this reading touches it.
            ratio = flow / self.baseline
            if self.alerting:
                if ratio < CLEAR_RATIO:
                    self.alerting = False
                    self.streak = 0
            elif ratio > TRIGGER_RATIO:
                self.streak += 1
                if self.streak >= TRIGGER_COUNT:
                    self.alerting = True
                    fire = ratio
            else:
                self.streak = 0

        if weather == "dry":
            self.baseline = flow if self.baseline is None else (
                EMA_ALPHA * flow + (1 - EMA_ALPHA) * self.baseline)
            self.dry_count += 1
        return fire


def connect() -> psycopg.Connection:
    while True:
        try:
            # Neon-safe: allow for cold start; no server-side prepared statements (pooler URL).
            return psycopg.connect(DATABASE_URL, autocommit=True, connect_timeout=10, prepare_threshold=None)
        except psycopg.OperationalError as e:
            print(f"postgres unavailable ({e}); retrying in 2 s", file=sys.stderr)
            time.sleep(2)


def run(duration: float | None) -> None:
    conn = connect()
    meters: dict[str, MeterState] = {}
    stats = {"consumed": 0, "alerts": 0, "bad": 0}
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": GROUP_ID,
        "client.id": "sewerwatch-rdii",
        "enable.auto.commit": False,
        # Start at the live end: the baseline is built from fresh readings, and an old
        # backlog would only replay storms that are already over.
        "auto.offset.reset": "latest",
    })
    consumer.subscribe([TOPIC])
    print(f"consuming {TOPIC} at {KAFKA_BOOTSTRAP} as group '{GROUP_ID}' -> rdii_alerts; "
          f"EMA alpha {EMA_ALPHA}, warm-up {WARMUP_DRY} dry readings, alert at >{TRIGGER_RATIO}x "
          f"for {TRIGGER_COUNT} readings, re-arm below {CLEAR_RATIO}x. Ctrl+C to stop.", flush=True)

    def insert_alert(event: dict, state: MeterState, ratio: float) -> None:
        row = (uuid.uuid5(ALERT_NS, event["event_id"]), event["ts"], event["meter_id"], event["sewershed"],
               event["flow_gpm"], round(state.baseline, 1), round(ratio, 3), event["rain_in_hr"])
        nonlocal conn
        while True:
            try:
                conn.execute(INSERT_SQL, row)
                return
            except psycopg.OperationalError as e:
                print(f"postgres error ({e}); reconnecting", file=sys.stderr)
                conn.close()
                conn = connect()

    start = time.monotonic()
    next_commit = start + COMMIT_SECONDS
    next_log = start + 10.0
    pending = False          # processed messages whose offsets are not committed yet
    try:
        while duration is None or time.monotonic() - start < duration:
            msg = consumer.poll(POLL_SECONDS)
            if msg is not None:
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        print(f"kafka error: {msg.error()}", file=sys.stderr)
                        if msg.error().fatal():
                            raise KafkaException(msg.error())
                else:
                    stats["consumed"] += 1
                    pending = True
                    try:
                        event = json.loads(msg.value())
                        flow, weather, meter_id = float(event["flow_gpm"]), event["weather"], event["meter_id"]
                    except (TypeError, ValueError, KeyError) as e:
                        stats["bad"] += 1
                        print(f"skipping bad message at {msg.partition()}:{msg.offset()}: {e!r}", file=sys.stderr)
                    else:
                        state = meters.setdefault(meter_id, MeterState())
                        ratio = state.update(flow, weather)
                        if ratio is not None:
                            # Alert is written before this offset can be committed.
                            insert_alert(event, state, ratio)
                            stats["alerts"] += 1
                            print(f"ALERT {event['ts']} {meter_id} ({event['sewershed']}): "
                                  f"flow {flow:.1f} gpm = {ratio:.2f}x baseline {state.baseline:.1f} gpm, "
                                  f"rain {event['rain_in_hr']} in/hr, weather {weather}", flush=True)

            now = time.monotonic()
            if pending and now >= next_commit:
                consumer.commit(asynchronous=False)
                pending = False
                next_commit = now + COMMIT_SECONDS
            if now >= next_log:
                next_log += 10.0
                warm = sum(m.dry_count >= WARMUP_DRY for m in meters.values())
                print(f"[{now - start:6.0f}s] consumed {stats['consumed']} alerts {stats['alerts']} "
                      f"meters warmed up {warm}/{len(meters)} active alerts "
                      f"{sum(m.alerting for m in meters.values())}", flush=True)
    except KeyboardInterrupt:
        print("\nstopping...")
    finally:
        try:
            if pending:
                consumer.commit(asynchronous=False)
        finally:
            consumer.close()
            conn.close()
        print(f"done: consumed {stats['consumed']}, alerts {stats['alerts']}, bad {stats['bad']}", flush=True)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--duration", type=float, help="stop after this many seconds")
    run(p.parse_args().duration)


if __name__ == "__main__":
    main()
