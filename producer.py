"""SewerWatch producer: synthetic Durham sewer flow meters -> Kafka topic `sewer-flow`.

    python producer.py                 # run forever (Ctrl+C to stop)
    python producer.py --duration 30   # stop after 30 s
    python producer.py --storm-now     # first storm starts within a few seconds
    python producer.py --sample 10     # print 10 events to stdout, no Kafka

Timestamps (`ts`) are real wall-clock UTC, so they stay in order across restarts.
The diurnal curve runs on a compressed clock instead: one simulated day passes in
DAY_SECONDS real seconds (default 600), so the daily pattern shows on a short chart.
"""

import argparse
import json
import math
import os
import random
import sys
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone

from dotenv import load_dotenv

load_dotenv()

TOPIC = "sewer-flow"
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
EVENTS_PER_SEC = float(os.getenv("EVENTS_PER_SEC", "5"))
DAY_SECONDS = 600.0          # real seconds per simulated day
SIM_START_HOUR = 0.0         # simulated local hour when the producer starts

# Storm schedule, in real seconds.
STORM_GAP = (180.0, 240.0)       # time between storm starts
STORM_LENGTH = (60.0, 120.0)
STORM_PEAK_RAIN = (0.3, 1.5)     # in/hr

# Inflow response, in real seconds. Two-reservoir cascade gives the lag;
# a slower store gives the infiltration tail after the rain stops.
TAU_FAST = 10.0
TAU_SLOW = 60.0
FAST_SHARE = 0.75

SHEDS = {
    "Ellerbe": "ELL",
    "Third Fork": "TFK",
    "Northeast Creek": "NEC",
    "Little Lick": "LLK",
    "New Hope": "NHP",
}
# 12 meters: (sewershed, meter number)
METER_LAYOUT = [
    ("Ellerbe", 1), ("Ellerbe", 2), ("Ellerbe", 3),
    ("Third Fork", 1), ("Third Fork", 2), ("Third Fork", 3),
    ("Northeast Creek", 1), ("Northeast Creek", 2),
    ("Little Lick", 1), ("Little Lick", 2),
    ("New Hope", 1), ("New Hope", 2),
]

# Dry-weather diurnal factor by local hour (mean about 1.0):
# low near 4 am, morning peak near 8 am, evening peak near 7 pm.
DIURNAL = [
    (0, 0.85), (2, 0.66), (4, 0.55), (6, 0.78), (8, 1.35), (10, 1.20),
    (12, 1.05), (14, 0.96), (16, 0.97), (18, 1.15), (19, 1.25), (21, 1.10),
    (23, 0.93), (24, 0.85),
]


def diurnal_factor(hour: float) -> float:
    hour %= 24.0
    for (h0, f0), (h1, f1) in zip(DIURNAL, DIURNAL[1:]):
        if h0 <= hour <= h1:
            return f0 + (f1 - f0) * (hour - h0) / (h1 - h0)
    return 1.0


@dataclass
class Meter:
    meter_id: str
    sewershed: str
    base_gpm: float       # average dry-weather flow
    pipe_in: float        # pipe diameter, inches
    rdii_gain: float      # extra gpm per in/hr of smoothed rain
    fast1: float = 0.0    # reservoir states (in/hr * s)
    fast2: float = 0.0
    slow: float = 0.0

    def step(self, rain: float, dt: float) -> None:
        q1 = self.fast1 / TAU_FAST
        self.fast1 += (rain - q1) * dt
        self.fast2 += (q1 - self.fast2 / TAU_FAST) * dt
        self.slow += (rain - self.slow / TAU_SLOW) * dt

    def inflow_gpm(self) -> float:
        fast_q = self.fast2 / TAU_FAST
        slow_q = self.slow / TAU_SLOW
        return self.rdii_gain * (FAST_SHARE * fast_q + (1 - FAST_SHARE) * slow_q)


@dataclass
class Storm:
    sheds: list[str]
    start: float          # real time.monotonic()
    length: float
    peak: float           # in/hr

    def rain_at(self, now: float) -> float:
        frac = (now - self.start) / self.length
        if not 0.0 <= frac <= 1.0:
            return 0.0
        # Rises then falls (half sine), with some gustiness.
        shape = math.sin(math.pi * frac)
        return max(0.0, self.peak * shape * random.uniform(0.85, 1.15))

    def active(self, now: float) -> bool:
        return self.start <= now <= self.start + self.length


@dataclass
class Simulator:
    rng: random.Random
    storm_now: bool = False
    meters: list[Meter] = field(default_factory=list)
    storms: list[Storm] = field(default_factory=list)
    t0: float = 0.0
    last_step: float = 0.0
    next_storm: float = 0.0
    rain: dict[str, float] = field(default_factory=dict)

    def __post_init__(self) -> None:
        for shed, n in METER_LAYOUT:
            # Seeded by meter, so a meter keeps the same size across producer restarts.
            mrng = random.Random(f"{shed}-{n}")
            base = mrng.uniform(200, 1500)
            self.meters.append(Meter(
                meter_id=f"M-{SHEDS[shed]}-{n:02d}",
                sewershed=shed,
                base_gpm=base,
                # Size the pipe so average flow sits around a third full.
                pipe_in=round(max(12.0, 1.4 * base ** 0.5), 0),
                rdii_gain=base * mrng.uniform(1.5, 3.0),
            ))
        self.t0 = self.last_step = time.monotonic()
        first = self.rng.uniform(3, 8) if self.storm_now else self.rng.uniform(*STORM_GAP)
        self.next_storm = self.t0 + first
        self.rain = {s: 0.0 for s in SHEDS}

    def sim_hour(self, now: float) -> float:
        return (SIM_START_HOUR + 24.0 * (now - self.t0) / DAY_SECONDS) % 24.0

    def advance(self, now: float) -> None:
        if now >= self.next_storm:
            sheds = self.rng.sample(list(SHEDS), self.rng.choice([1, 2]))
            self.storms.append(Storm(
                sheds=sheds,
                start=now,
                length=self.rng.uniform(*STORM_LENGTH),
                peak=self.rng.uniform(*STORM_PEAK_RAIN),
            ))
            self.next_storm = now + self.rng.uniform(*STORM_GAP)
        self.storms = [s for s in self.storms if now <= s.start + s.length]

        self.rain = {shed: 0.0 for shed in SHEDS}
        for storm in self.storms:
            r = storm.rain_at(now)
            for shed in storm.sheds:
                self.rain[shed] += r

        dt = now - self.last_step
        self.last_step = now
        for m in self.meters:
            m.step(self.rain[m.sewershed], dt)

    def wet(self, shed: str, now: float) -> bool:
        return any(shed in s.sheds and s.active(now) for s in self.storms)

    def reading(self, m: Meter, now: float) -> dict:
        dry = m.base_gpm * diurnal_factor(self.sim_hour(now))
        flow = max(0.0, dry * self.rng.gauss(1.0, 0.03) + m.inflow_gpm())
        # Depth rises less than proportionally with flow (roughly Manning-like).
        depth = m.pipe_in * 0.33 * (flow / m.base_gpm) ** 0.6
        depth = min(m.pipe_in, max(0.1, depth + self.rng.gauss(0.0, 0.15)))
        wet = self.wet(m.sewershed, now)
        return {
            "event_id": str(uuid.uuid4()),
            "ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "meter_id": m.meter_id,
            "sewershed": m.sewershed,
            "flow_gpm": round(flow, 1),
            "depth_in": round(depth, 2),
            "rain_in_hr": round(self.rain[m.sewershed], 2) if wet else 0.0,
            "weather": "wet" if wet else "dry",
        }

    def storm_summary(self, now: float) -> str:
        if not self.storms:
            return f"none (next in {self.next_storm - now:.0f}s)"
        parts = []
        for s in self.storms:
            left = s.start + s.length - now
            rain = self.rain[s.sheds[0]]
            parts.append(f"{'+'.join(s.sheds)} {rain:.2f} in/hr, {left:.0f}s left")
        return "; ".join(parts)


def fmt_hour(h: float) -> str:
    return f"{int(h):02d}:{int((h % 1) * 60):02d}"


def run_sample(n: int, storm_now: bool) -> None:
    sim = Simulator(random.Random(), storm_now=storm_now)
    for i in range(n):
        now = time.monotonic()
        sim.advance(now)
        print(json.dumps(sim.reading(sim.meters[i % len(sim.meters)], now)))


def run(duration: float | None, storm_now: bool) -> None:
    from confluent_kafka import Producer

    producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "client.id": "sewerwatch-producer",
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 20,
    })
    stats = {"delivered": 0, "errors": 0}

    def on_delivery(err, msg) -> None:
        if err is not None:
            stats["errors"] += 1
            print(f"delivery failed for {msg.key()}: {err}", file=sys.stderr)
        else:
            stats["delivered"] += 1

    sim = Simulator(random.Random(), storm_now=storm_now)
    interval = 1.0 / EVENTS_PER_SEC
    sent = 0
    sent_at_last_log = 0
    i = 0
    start = time.monotonic()
    next_send = start
    next_log = start + 1.0
    print(f"producing to {TOPIC} at {KAFKA_BOOTSTRAP}, {EVENTS_PER_SEC:g} events/s, "
          f"{len(sim.meters)} meters, 1 sim day = {DAY_SECONDS:.0f}s. Ctrl+C to stop.")

    try:
        while duration is None or time.monotonic() - start < duration:
            now = time.monotonic()
            if now < next_send:
                producer.poll(min(next_send - now, 0.1))
                continue
            next_send += interval

            sim.advance(now)
            meter = sim.meters[i % len(sim.meters)]
            i += 1
            event = sim.reading(meter, now)
            while True:
                try:
                    producer.produce(TOPIC, key=meter.meter_id.encode(),
                                     value=json.dumps(event).encode(),
                                     on_delivery=on_delivery)
                    break
                except BufferError:
                    producer.poll(0.5)    # local queue full; wait for deliveries
            sent += 1
            producer.poll(0)

            if now >= next_log:
                next_log += 1.0
                print(f"[{now - start:6.0f}s] sim {fmt_hour(sim.sim_hour(now))} | "
                      f"sent {sent} (+{sent - sent_at_last_log}) delivered {stats['delivered']} "
                      f"errors {stats['errors']} queued {len(producer)} | storms: {sim.storm_summary(now)}", flush=True)
                sent_at_last_log = sent
    except KeyboardInterrupt:
        print("\nstopping...")
    finally:
        remaining = producer.flush(10)
        print(f"done: sent {sent}, delivered {stats['delivered']}, errors {stats['errors']}, "
              f"undelivered after flush {remaining}")
        if remaining:
            print(f"WARNING: {remaining} events never reached Kafka. Is the broker at "
                  f"{KAFKA_BOOTSTRAP} up? (make up)", file=sys.stderr)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--duration", type=float, help="stop after this many seconds")
    p.add_argument("--storm-now", action="store_true", help="start the first storm within a few seconds")
    p.add_argument("--sample", type=int, metavar="N", help="print N events and exit (no Kafka)")
    args = p.parse_args()
    if args.sample:
        run_sample(args.sample, args.storm_now)
    else:
        run(args.duration, args.storm_now)


if __name__ == "__main__":
    main()
