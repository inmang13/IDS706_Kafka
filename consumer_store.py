"""SewerWatch storage consumer: Kafka `sewer-flow` (group `storage`) -> Postgres `flow_readings`.

    python consumer_store.py                 # run forever (Ctrl+C to stop)
    python consumer_store.py --duration 60   # stop after 60 s

Delivery is at-least-once with idempotent writes:
  * events are buffered and inserted in batches (BATCH_SIZE events or BATCH_SECONDS, whichever first);
  * the DB transaction commits first, and only then are the Kafka offsets for that batch committed;
  * a crash between the two replays the batch, and ON CONFLICT (event_id) DO NOTHING drops the duplicates.
"""

import argparse
import json
import os
import sys
import time

import psycopg
from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition
from dotenv import load_dotenv

load_dotenv()

TOPIC = "sewer-flow"
GROUP_ID = "storage"
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
DATABASE_URL = os.getenv("DATABASE_URL")
if not DATABASE_URL:
    raise RuntimeError("DATABASE_URL is not set; copy .env.example to .env and configure it.")
BATCH_SIZE = 50
BATCH_SECONDS = 1.0
POLL_SECONDS = 0.2           # short, so the 1 s flush and Ctrl+C stay responsive

FIELDS = ("event_id", "ts", "meter_id", "sewershed", "flow_gpm", "depth_in", "rain_in_hr", "weather")
INSERT_SQL = """
    INSERT INTO flow_readings (event_id, ts, meter_id, sewershed, flow_gpm, depth_in, rain_in_hr, weather)
    VALUES (%s::uuid, %s::timestamptz, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (event_id) DO NOTHING
"""


def parse(msg) -> tuple | None:
    """Kafka message -> row tuple, or None if it is not a valid event."""
    try:
        event = json.loads(msg.value())
        return tuple(event[f] for f in FIELDS)
    except (TypeError, ValueError, KeyError) as e:
        print(f"skipping bad message at {msg.partition()}:{msg.offset()}: {e!r}", file=sys.stderr)
        return None


class Store:
    def __init__(self) -> None:
        self.conn = self._connect()
        self.rows: list[tuple] = []
        self.offsets: dict[int, int] = {}     # partition -> highest offset in the batch
        self.batch_started = 0.0
        self.stats = {"consumed": 0, "inserted": 0, "duplicates": 0, "rejected": 0, "batches": 0}

    @staticmethod
    def _connect() -> psycopg.Connection:
        while True:
            try:
                # Neon-safe: allow for cold start; no server-side prepared statements (pooler URL).
                return psycopg.connect(DATABASE_URL, connect_timeout=10, prepare_threshold=None)
            except psycopg.OperationalError as e:
                print(f"postgres unavailable ({e}); retrying in 2 s", file=sys.stderr)
                time.sleep(2)

    def add(self, msg) -> None:
        if not self.offsets:
            self.batch_started = time.monotonic()
        self.offsets[msg.partition()] = msg.offset()   # counted even if the message is bad
        self.stats["consumed"] += 1
        row = parse(msg)
        if row is None:
            self.stats["rejected"] += 1
        else:
            self.rows.append(row)

    def due(self) -> bool:
        return bool(self.offsets) and (
            len(self.rows) >= BATCH_SIZE or time.monotonic() - self.batch_started >= BATCH_SECONDS)

    def _insert(self) -> int:
        """Insert the batch in one transaction. Returns how many rows were new."""
        try:
            with self.conn.transaction(), self.conn.cursor() as cur:
                cur.executemany(INSERT_SQL, self.rows)
                return cur.rowcount
        except (psycopg.DataError, psycopg.IntegrityError) as e:
            # One bad row (e.g. a CHECK violation) aborts the whole batch. Redo it
            # row by row so the good rows land and the bad ones are skipped.
            print(f"batch rejected ({e.diag.message_primary}); retrying row by row", file=sys.stderr)
            new = 0
            with self.conn.transaction():
                for row in self.rows:
                    try:
                        with self.conn.transaction():      # savepoint per row
                            new += self.conn.execute(INSERT_SQL, row).rowcount
                    except (psycopg.DataError, psycopg.IntegrityError) as e:
                        self.stats["rejected"] += 1
                        print(f"skipping row {row[0]}: {e.diag.message_primary}", file=sys.stderr)
            return new

    def flush(self, consumer: Consumer) -> None:
        if not self.offsets:
            return
        while True:
            try:
                new = self._insert() if self.rows else 0
                break
            except psycopg.OperationalError as e:
                # Lost the connection: nothing committed, so reconnect and redo the batch.
                print(f"postgres error ({e}); reconnecting", file=sys.stderr)
                self.conn.close()
                self.conn = self._connect()

        # The rows are durable in Postgres. Only now tell Kafka we are past them.
        consumer.commit(offsets=[TopicPartition(TOPIC, p, off + 1) for p, off in self.offsets.items()],
                        asynchronous=False)

        self.stats["inserted"] += new
        self.stats["duplicates"] += len(self.rows) - new
        self.stats["batches"] += 1
        self.rows.clear()
        self.offsets.clear()

    def close(self) -> None:
        self.conn.close()


def run(duration: float | None) -> None:
    store = Store()
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": GROUP_ID,
        "client.id": "sewerwatch-store",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })

    def on_revoke(c, partitions) -> None:
        # Write and commit what we hold before another consumer takes these partitions.
        store.flush(c)

    consumer.subscribe([TOPIC], on_revoke=on_revoke)
    print(f"consuming {TOPIC} at {KAFKA_BOOTSTRAP} as group '{GROUP_ID}' -> flow_readings; "
          f"batch {BATCH_SIZE} events or {BATCH_SECONDS:g}s. Ctrl+C to stop.", flush=True)

    start = time.monotonic()
    next_log = start + 5.0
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
                    store.add(msg)
            if store.due():
                store.flush(consumer)

            now = time.monotonic()
            if now >= next_log:
                next_log += 5.0
                s = store.stats
                print(f"[{now - start:6.0f}s] consumed {s['consumed']} inserted {s['inserted']} "
                      f"duplicates {s['duplicates']} rejected {s['rejected']} batches {s['batches']}", flush=True)
    except KeyboardInterrupt:
        print("\nstopping...")
    finally:
        try:
            store.flush(consumer)
        finally:
            consumer.close()
            store.close()
        s = store.stats
        print(f"done: consumed {s['consumed']}, inserted {s['inserted']}, duplicates {s['duplicates']}, "
              f"rejected {s['rejected']}, batches {s['batches']}", flush=True)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--duration", type=float, help="stop after this many seconds")
    run(p.parse_args().duration)


if __name__ == "__main__":
    main()
