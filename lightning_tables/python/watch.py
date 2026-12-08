"""Heat race watcher: terminal window 2. Polls the Lightning Table for the 5 hottest sensors and shows how old their data is.

Three clocks are compared for the newest reading of each sensor:
  event_ts    stamped by the feeder when it made the reading
  committed   the broker's LogAppendTime on that record, read by a Kafka tail consumer in this process
  received    local clock when the Lightning answer arrived
KAFKA>LT is received minus committed: how long after Kafka had the record the Lightning Table showed it.
It ignores the trip from the feeder to Kafka. It is an upper bound: it includes the time the query itself ran.
Run both windows on one machine, otherwise clock skew leaks into the numbers.

Configuration comes from .env (loaded by the justfile): QUERY_URL, CONFLUENT_ENV_ID,
CONFLUENT_CLUSTER_ID, CONFLUENT_CLOUD_API_KEY/SECRET, CONFLUENT_BOOTSTRAP,
CONFLUENT_KAFKA_KEY/SECRET, and optionally HEAT_TOPIC (default heat_sensors).

Usage: just watch-py [--window 3] [--interval 0]
"""

import argparse
import os
import statistics
import sys
import threading
import time
import uuid
from collections import deque
from datetime import datetime, timedelta, timezone

import httpx
from confluent_kafka import TIMESTAMP_LOG_APPEND_TIME, Consumer

RESET, DIM, RED, YELLOW, BOLD = "\033[0m", "\033[2m", "\033[1;31m", "\033[33m", "\033[1m"
RETRY_CODES = {202, 429, 500, 502, 503, 504}
KEEP = 100_000  # commit stamps kept: 200 s at 500 readings/s
HOT_C = 90.0  # feeder: the hot sensor reads 95-99 C, all others stay at or below 85 C


def env(name: str, fallback: str | None = None) -> str:
    value = os.environ.get(name) or (os.environ.get(fallback) if fallback else None)
    if not value:
        err = f"{name} (or {fallback})" if fallback else name
        sys.exit(f"missing environment variable {err}: set it in .env (see .env.example)")
    return value


def hms(ts: datetime) -> str:
    return ts.strftime("%H:%M:%S.%f")[:-3]


def parse_ts(text: str) -> datetime:
    """'2026-12-04 13:07:15.019000+00' -> aware datetime in UTC.

    Accepts the offset-hours-only form the query API returns for event_ts, the
    offset-less form it returns for CURRENT_TIMESTAMP (assumed UTC), and full
    offsets; anything else raises ValueError.
    """
    if text.endswith("+00"):
        text += ":00"
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _varint(buf: bytes, pos: int) -> tuple[int, int]:
    """Zigzag varint as used by Avro long. Returns (value, next position)."""
    shift = acc = 0
    while True:
        b = buf[pos]
        pos += 1
        acc |= (b & 0x7F) << shift
        if not b & 0x80:
            return (acc >> 1) ^ -(acc & 1), pos
        shift += 7


def decode_reading(payload: bytes) -> tuple[str, int]:
    """Confluent Avro wire format: magic 0, 4-byte schema id, then sensor_id, seq, event_ts (ms), temp_c (double).

    The key is (sensor_id, event_ts), not seq: seq restarts when the feeder restarts and clashes if two feeders run.
    """
    length, pos = _varint(payload, 5)
    if pos + length > len(payload):
        raise ValueError("truncated payload")
    sensor = payload[pos : pos + length].decode()
    _seq, pos = _varint(payload, pos + length)
    event_ms, _ = _varint(payload, pos)
    return sensor, event_ms


class CommitTail(threading.Thread):
    """Tails the topic and remembers when the broker committed each (sensor, event_ts ms)."""

    def __init__(self, topic: str) -> None:
        super().__init__(daemon=True)
        self.topic = topic
        self.committed_ms: dict[tuple[str, int], int] = {}
        self._order: deque[tuple[str, int]] = deque()
        self.seen = 0
        self.newest_commit_ms = 0
        self.wrong_stamp_type = False
        self._consumer = Consumer(
            {
                "bootstrap.servers": env("CONFLUENT_BOOTSTRAP"),
                "security.protocol": "SASL_SSL",
                "sasl.mechanisms": "PLAIN",
                "sasl.username": env("CONFLUENT_KAFKA_KEY"),
                "sasl.password": env("CONFLUENT_KAFKA_SECRET"),
                "group.id": f"heatrace-watch-{uuid.uuid4().hex[:8]}",
                "auto.offset.reset": "latest",
                "enable.auto.commit": False,
                "fetch.wait.max.ms": 5,
                "socket.nagle.disable": True,
                "client.id": "heatrace-watch",
            }
        )

    def run(self) -> None:
        self._consumer.subscribe([self.topic])
        while True:
            for msg in self._consumer.consume(500, 0.02):
                if msg.error():
                    continue
                kind, ms = msg.timestamp()
                if kind != TIMESTAMP_LOG_APPEND_TIME:
                    self.wrong_stamp_type = True
                    continue
                try:
                    key = decode_reading(msg.value())
                except (IndexError, UnicodeDecodeError, ValueError):
                    continue
                self.committed_ms[key] = ms
                self._order.append(key)
                self.seen += 1
                self.newest_commit_ms = max(self.newest_commit_ms, ms)
                if len(self._order) > KEEP:
                    self.committed_ms.pop(self._order.popleft(), None)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--window", type=float, default=3.0, help="only look at readings from the last N seconds")
    ap.add_argument("--interval", type=float, default=0.0, help="pause between polls, seconds (0 = back to back)")
    args = ap.parse_args()
    if args.window <= 0:
        ap.error("--window must be positive")
    if args.interval < 0:
        ap.error("--interval cannot be negative")

    query_url = env("QUERY_URL", "CONFLUENT_LT_QUERY_URL")
    api_key, api_secret = env("CONFLUENT_CLOUD_API_KEY"), env("CONFLUENT_CLOUD_API_SECRET")
    catalog, database = env("CONFLUENT_ENV_ID", "CATALOG"), env("CONFLUENT_CLUSTER_ID", "DATABASE")
    table = os.environ.get("HEAT_TOPIC", "heat_sensors")
    client = httpx.Client(auth=(api_key, api_secret), timeout=5.0, http2=True)
    tail = CommitTail(table)
    tail.start()

    # Per poll, for the hot sensor's newest reading: (age when the table was read, age when the
    # answer arrived, server read time minus our send time, server read time minus our receive
    # time). The last two bound the server clock offset.
    ages: deque[tuple[float, float, float, float]] = deque(maxlen=200)
    query_times: deque[float] = deque(maxlen=200)
    polls = failures = 0
    out = sys.stdout
    out.write("\033[2J")

    def query() -> tuple[dict, float, int, float, float] | None:
        """Returns (result, ms the successful attempt took, attempts used, ms failed attempts cost, wall ms the successful
        attempt was sent), or None after 6 attempts."""
        t_first = time.monotonic()
        cutoff = (datetime.now(timezone.utc) - timedelta(seconds=args.window)).strftime("%Y-%m-%d %H:%M:%S")
        # table comes from HEAT_TOPIC in .env and is interpolated unquoted: keep it a plain identifier.
        sql = (
            "SELECT sensor_id, max(temp_c) AS peak_c, max(event_ts) AS last_ts, max(seq) AS last_seq, count(*) AS n, "
            "CURRENT_TIMESTAMP(3) AS read_ts "  # the server's own clock when it evaluated the query, UTC
            f"FROM {table} WHERE event_ts > TIMESTAMP '{cutoff}' "
            "GROUP BY sensor_id ORDER BY peak_c DESC LIMIT 5"
        )
        body = {"catalog_name": catalog, "database_name": database, "query": sql}
        for attempt in range(1, 7):
            started = time.monotonic()
            sent_wall_ms = time.time() * 1000
            try:
                res = client.post(query_url, json=body)
            except httpx.HTTPError:
                time.sleep(0.2)
                continue
            if res.status_code == 200:
                done = time.monotonic()
                return res.json()["result"], (done - started) * 1000, attempt, (started - t_first) * 1000, sent_wall_ms
            if res.status_code not in RETRY_CODES:
                sys.exit(f"fatal: HTTP {res.status_code}: {res.text[:300]}")
            time.sleep(0.2)
        return None

    try:
        while True:
            polls += 1
            answer = query()
            received = datetime.now(timezone.utc)
            received_ms = received.timestamp() * 1000
            lines = [
                f"{BOLD}== HEAT RACE WATCHER  <-  Lightning Table {table}{RESET}",
                f"   5 hottest sensors over the last {args.window:g} s of event time. Ctrl-C to stop.",
                f"   poll {polls}   failed polls {failures}   now {hms(received)} UTC",
                f"   kafka tail: {tail.seen:,} records, newest commit stamp {received_ms - tail.newest_commit_ms:.0f} ms ago",
                "",
            ]
            if tail.wrong_stamp_type:
                lines.append(f"   {YELLOW}topic is not LogAppendTime: set message.timestamp.type=LogAppendTime{RESET}")
            if answer is None:
                failures += 1
                lines.append(f"   {YELLOW}query failed, trying again{RESET}")
            else:
                result, query_ms, attempts, retry_ms, sent_ms = answer
                query_times.append(query_ms)
                rows = result["data"]
                lines.append(
                    f"   {'#':<3}{'SENSOR':<8}{'PEAK_C':>7}  {'EVENT_TS':<13}{'COMMITTED':<13}"
                    f"{'FEED>KAFKA':>11}{'KAFKA>LT':>10}{'TOTAL':>8}   (ms)"
                )
                if not rows:
                    ages.clear()
                    lines.append(f"   {DIM}(no readings in the window: is the feeder running?){RESET}")
                for rank, (sid, peak, last_ts, last_seq, _n, _read_ts) in enumerate(rows, 1):
                    try:
                        event = parse_ts(last_ts)
                    except ValueError:  # malformed row: skip it rather than kill the dashboard
                        continue
                    event_ms = event.timestamp() * 1000
                    key = (sid, round(event_ms))
                    committed = tail.committed_ms.get(key)
                    if committed is None:  # Lightning showed it before the Kafka tail consumer delivered it
                        commit_cols = f"{'(tail late)':<13}{'-':>11}{'-':>10}"
                    else:
                        commit_cols = (
                            f"{hms(datetime.fromtimestamp(committed / 1000, tz=timezone.utc)):<13}"
                            f"{committed - event_ms:>11.0f}{received_ms - committed:>10.0f}"
                        )
                    row = f"   {rank:<3}{sid:<8}{float(peak):>7.2f}  {hms(event):<13}{commit_cols}{received_ms - event_ms:>8.0f}"
                    lines.append(f"{RED}{row}{RESET}" if rank == 1 else row)
                # Data age: the newest reading among sensors that are hot. The previous hot sensor stays in the list
                # for up to one window with a stale reading, so rank 1 alone would overstate the age.
                hot_event_ms: list[float] = []
                for r in rows:
                    if float(r[1]) < HOT_C:
                        continue
                    try:
                        hot_event_ms.append(parse_ts(r[2]).timestamp() * 1000)
                    except ValueError:
                        continue
                if hot_event_ms:
                    newest_ms = max(hot_event_ms)
                    # Skip the poll if the server's read_ts is missing or unparseable:
                    # a nonsense age would poison every summary statistic.
                    try:
                        read_ms = parse_ts(rows[0][5]).timestamp() * 1000
                    except (ValueError, TypeError):
                        read_ms = None
                    if read_ms is not None:
                        # (age when the table was read, age when the answer arrived, server read
                        # time minus our send time, server read time minus our receive time).
                        # The last two bound the server clock offset.
                        ages.append((read_ms - newest_ms, received_ms - newest_ms, read_ms - sent_ms, read_ms - received_ms))
                if ages:
                    at_read = [a[0] for a in ages]
                    at_answer = [a[1] for a in ages]
                    # The server read the table after we sent the request and before the answer arrived, in our time.
                    # So (server clock - ours) is at least read - received and at most read - sent, for every poll.
                    # The tightest bounds over all polls are the best we can say without a shared reference clock.
                    offset_low = max(a[3] for a in ages)
                    offset_high = min(a[2] for a in ages)
                    offset_mid, offset_pm = (offset_low + offset_high) / 2, (offset_high - offset_low) / 2
                    lines += [
                        "",
                        f"   {BOLD}SUMMARY, current hot sensor, last {len(ages)} polls{RESET}",
                        f"     a) data the query works on is      avg {statistics.fmean(at_read):5.0f} ms old"
                        f"      {DIM}min {min(at_read):.0f}, max {max(at_read):.0f}: reading's timestamp to the server's clock when it read the table{RESET}",
                        f"     b) the query call takes            avg {statistics.fmean(query_times):5.0f} ms"
                        f"      {DIM}max {max(query_times):.0f}: we send the request until the answer arrives{RESET}",
                        f"     c) the answer is behind reality by avg {statistics.fmean(at_answer):5.0f} ms"
                        f"      {DIM}min {min(at_answer):.0f}, max {max(at_answer):.0f}: reading's timestamp to the answer arriving here{RESET}",
                        "",
                        f"     server clock minus ours is between {offset_low:.0f} and {offset_high:.0f} ms"
                        f"  (best guess {offset_mid:+.0f} ± {offset_pm:.0f})",
                        f"     a) corrected for that guess:       avg {statistics.fmean(at_read) - offset_mid:5.0f} ± {offset_pm:.0f} ms"
                        f"      {DIM}c needs no correction: it only uses our own clock{RESET}",
                    ]
                if tail.seen == 0:
                    lines += ["", f"   {DIM}kafka tail connecting, waiting for new records...{RESET}"]
                lines += [
                    "",
                    f"   QUERY call:  last {query_ms:5.0f} ms   avg {statistics.fmean(query_times) if query_times else query_ms:5.0f}   "
                    f"max {max(query_times) if query_times else query_ms:.0f} ms   attempts this poll {attempts}"
                    + (f" ({retry_ms:.0f} ms lost to retries)" if attempts > 1 else "")
                    + f"   pause between polls {args.interval * 1000:.0f} ms",
                ]
            out.write("\033[H" + "\n".join(line + "\033[K" for line in lines) + "\n\033[J")
            out.flush()
            if args.interval:
                time.sleep(args.interval)
    except KeyboardInterrupt:
        out.write("\nstopped\n")


if __name__ == "__main__":
    main()
