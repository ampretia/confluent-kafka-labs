"""Heat race feeder: terminal window 1. Sends temperature readings for many sensors as fast as asked.

One sensor is always the hottest. The hot role moves to another sensor every HOT_SECONDS. Every reading
carries a millisecond wall-clock timestamp, so the watcher can show how far behind the Lightning Table is.

Configuration comes from .env (loaded by the justfile): CONFLUENT_BOOTSTRAP, CONFLUENT_KAFKA_KEY/SECRET,
CONFLUENT_SR_URL, CONFLUENT_SR_KEY/SECRET, and optionally HEAT_TOPIC (default heat_sensors).

Usage: just feed-py [--rate 200] [--sensors 40] [--hot-seconds 10] [--hot-every 2]
"""

import argparse
import os
import random
import statistics
import sys
import time
from collections import deque
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext, StringSerializer

SCHEMA = Path(__file__).resolve().parent.parent / "heat_sensors-value.avsc"
RESET, RED, BOLD = "\033[0m", "\033[1;31m", "\033[1m"
NORMAL_MIN, NORMAL_MAX = 15.0, 85.0  # ordinary sensors stay in this band
HOT_BASE = 95.0  # the hot sensor sits above NORMAL_MAX, so it is always the hottest


def env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        sys.exit(f"missing environment variable {name}: set it in .env (see .env.example)")
    return value


def hhmmss_ms(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%H:%M:%S.%f")[:-3]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rate", type=int, default=200, help="readings per second, all sensors together")
    ap.add_argument("--sensors", type=int, default=40)
    ap.add_argument("--hot-seconds", type=float, default=10.0, help="how long one sensor stays the hottest")
    ap.add_argument(
        "--hot-every",
        type=int,
        default=2,
        help="the hot sensor sends every Nth reading, so its newest reading is always fresh (1 = only the hot sensor)",
    )
    args = ap.parse_args()
    if args.rate < 1:
        ap.error("--rate must be at least 1")
    if args.sensors < 1:
        ap.error("--sensors must be at least 1")
    if args.hot_seconds <= 0:
        ap.error("--hot-seconds must be positive")
    if args.hot_every < 1:
        ap.error("--hot-every must be at least 1")

    topic = os.environ.get("HEAT_TOPIC", "heat_sensors")
    producer = Producer(
        {
            "bootstrap.servers": env("CONFLUENT_BOOTSTRAP"),
            "security.protocol": "SASL_SSL",
            "sasl.mechanisms": "PLAIN",
            "sasl.username": env("CONFLUENT_KAFKA_KEY"),
            "sasl.password": env("CONFLUENT_KAFKA_SECRET"),
            "linger.ms": 5,
            "enable.idempotence": True,
            "client.id": "heatrace-feed",
        }
    )
    sr = SchemaRegistryClient(
        {"url": env("CONFLUENT_SR_URL"), "basic.auth.user.info": f"{env('CONFLUENT_SR_KEY')}:{env('CONFLUENT_SR_SECRET')}"}
    )
    serialize = AvroSerializer(
        sr, SCHEMA.read_text(), conf={"auto.register.schemas": False, "use.latest.version": True}
    )
    key_ser = StringSerializer("utf_8")

    ids = [f"S-{i:02d}" for i in range(1, args.sensors + 1)]
    temps = {sid: random.uniform(30, 70) for sid in ids}
    hot = random.choice(ids)
    hot_since = time.monotonic()

    sent = acked = failed = 0
    ack_ms: deque[float] = deque(maxlen=2000)
    recent: deque[tuple[int, str, float, int]] = deque(maxlen=12)
    t0 = time.monotonic()
    last_draw = 0.0
    window: deque[tuple[float, int]] = deque([(t0, 0)], maxlen=40)

    def on_delivery(err, _msg, started: float) -> None:
        nonlocal acked, failed
        if err:
            failed += 1
        else:
            acked += 1
            ack_ms.append((time.monotonic() - started) * 1000)

    interval = 1.0 / args.rate
    next_send = time.monotonic()
    out = sys.stdout
    out.write("\033[2J")
    try:
        while True:
            now_mono = time.monotonic()
            if now_mono - hot_since >= args.hot_seconds:
                hot = random.choice([i for i in ids if i != hot])
                hot_since = now_mono

            # Send everything that is due. If we fall behind, this catches up in one burst.
            while next_send <= now_mono:
                # The hot sensor reports every Nth slot. Round robin alone would make its newest reading up to
                # sensors/rate seconds old, and that sampling gap would be counted as Lightning delay.
                sid = hot if sent % args.hot_every == 0 else ids[sent % len(ids)]
                if sid == hot:
                    temp = HOT_BASE + random.uniform(0, 4)
                else:
                    temps[sid] = min(NORMAL_MAX, max(NORMAL_MIN, temps[sid] + random.uniform(-1.5, 1.5)))
                    temp = temps[sid]
                temp = round(temp, 2)
                event_ms = time.time_ns() // 1_000_000
                sent += 1
                value = serialize(
                    {"sensor_id": sid, "seq": sent, "event_ts": event_ms, "temp_c": temp},
                    SerializationContext(topic, MessageField.VALUE),
                )
                started = time.monotonic()
                while True:
                    try:
                        producer.produce(
                            topic,
                            key=key_ser(sid, SerializationContext(topic, MessageField.KEY)),
                            value=value,
                            on_delivery=lambda e, m, st=started: on_delivery(e, m, st),
                            timestamp=event_ms,
                        )
                        break
                    except BufferError:
                        producer.poll(0.2)
                recent.append((sent, sid, temp, event_ms))
                next_send += interval
                if next_send < now_mono - 1.0:  # more than 1 s behind: stop trying to catch up
                    next_send = now_mono
            producer.poll(0)

            if now_mono - last_draw >= 0.2:
                last_draw = now_mono
                window.append((now_mono, sent))
                w0 = window[0]
                rate = (sent - w0[1]) / max(now_mono - w0[0], 1e-6)
                p50 = statistics.median(ack_ms) if ack_ms else 0.0
                p95 = sorted(ack_ms)[int(len(ack_ms) * 0.95)] if ack_ms else 0.0
                lines = [
                    f"{BOLD}== HEAT RACE FEEDER  ->  {topic}{RESET}",
                    f"   {args.sensors} sensors, target {args.rate}/s, hot role moves every {args.hot_seconds:g} s, "
                    f"hot sensor sends every {args.hot_every} readings. Ctrl-C to stop.",
                    "",
                    f"   sent {sent:>9,}   acked {acked:>9,}   failed {failed}   rate {rate:6.0f}/s",
                    f"   broker ack latency  p50 {p50:6.0f} ms   p95 {p95:6.0f} ms   in flight {sent - acked - failed}",
                    "",
                    f"   HOTTEST NOW: {RED}{hot}{RESET}   (~{HOT_BASE:.0f}-{HOT_BASE + 4:.0f} C, others <= {NORMAL_MAX:.0f} C)",
                    "",
                    f"   {'SEQ':>9}  {'SENSOR':<8}{'TEMP_C':>8}  EVENT_TS (UTC)",
                ]
                for seq, sid, temp, ms in reversed(recent):
                    row = f"   {seq:>9}  {sid:<8}{temp:>8.2f}  {hhmmss_ms(ms)}"
                    lines.append(f"{RED}{row}{RESET}" if sid == hot else row)
                out.write("\033[H" + "\n".join(line + "\033[K" for line in lines) + "\n\033[J")
                out.flush()

            time.sleep(max(0.0, min(next_send - time.monotonic(), 0.02)))
    except KeyboardInterrupt:
        pass
    finally:
        left = producer.flush(10)
        out.write(f"\nstopped. sent {sent:,}, acked {acked:,}, failed {failed}, unflushed {left}\n")


if __name__ == "__main__":
    main()
