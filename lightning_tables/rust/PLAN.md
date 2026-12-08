# Rust port plan: `feed` and `watch`

Plan and mapping for converting the two Python tools in this directory (`feed.py`, `watch.py`)
into Rust binaries under `rust/`. The justfile keeps creating cloud resources exactly as before:
`just up` / `just down` / `query` / `mcp-*` are unchanged `confluent` CLI recipes. Only the two
run-time tools switch to Rust:

- `just feed`  → `cargo run --release --manifest-path rust/Cargo.toml --bin feed`
- `just watch` → `cargo run --release --manifest-path rust/Cargo.toml --bin watch`

The Python versions live in the sibling `python/` directory and remain available as
`just feed-py` / `just watch-py` during the migration; delete those recipes (and the `python/`
directory) once the Rust tools have proven themselves.

## Layout

```
lightning_tables/
  justfile             # feed/watch -> Rust; up/down/query/mcp-* unchanged; feed-py/watch-py -> python/
  heat_sensors-value.avsc  # topic schema, registered by just up
  rust/
    Cargo.toml         # single crate "heatrace", two binaries
    PLAN.md            # this file
    src/
      lib.rs           # shared: env(), ANSI, mono()/now_ms(), time formatting, Avro varint decode, stats helpers + tests
      bin/feed.rs      # port of feed.py
      bin/watch.rs     # port of watch.py
  python/
    feed.py, watch.py, pyproject.toml, uv.lock   # the original Python tools (legacy)
```

## Dependency mapping

| Python | Rust | Notes |
| --- | --- | --- |
| `confluent_kafka` (librdkafka) | `rdkafka` 0.40 (librdkafka via `cmake-build`, `ssl`) | Same C library underneath, so producer/consumer config keys transfer verbatim |
| `confluent_kafka.schema_registry.avro.AvroSerializer` | `reqwest` GET `/subjects/{topic}-value/versions/latest` + `apache-avro` `to_avro_datum` | See "Schema handling" below |
| `httpx` (http2, basic auth, 5 s timeout) | `reqwest` (blocking, `http2`, `json`), `basic_auth()`, 5 s timeout | h2 via ALPN, like httpx |
| `argparse` | `clap` derive | Same flags/defaults/help text |
| `datetime` / `time` | `chrono` + `std::time::{Instant, SystemTime}` | `mono()` = monotonic seconds since start, `now_ms()` = wall-clock ms |
| `statistics.fmean` / `median` | hand-written `mean()` / `median()` in lib.rs | median averages the two middle values, like Python |
| `random` | `rand` 0.8 | `gen_range`, `SliceRandom::choose` |
| `threading.Thread` (CommitTail) | `std::thread` + `Arc<Mutex<TailState>>` | daemon-thread semantics: main exits without joining |
| `KeyboardInterrupt` | `ctrlc` handler + `AtomicBool` | checked at loop top; loops sleep ≤ 20 ms so exit is responsive |

## feed.rs (port of feed.py)

- **Producer config**: identical librdkafka keys — `SASL_SSL`/`PLAIN`, `linger.ms=5`,
  `enable.idempotence=true`, `client.id=heatrace-feed`.
- **Schema handling**: replicates `AvroSerializer(conf={auto.register.schemas: False,
  use.latest.version: True})`. At startup, fetch the latest schema and its id for subject
  `{topic}-value` from Schema Registry, then for every record encode with
  `apache_avro::to_avro_datum` and prepend the 5-byte Confluent wire header
  (`0x00` + big-endian schema id). The local `heat_sensors-value.avsc` file is only used by
  `just up`; the runtime schema always comes from SR, exactly like `use.latest.version`.
- **Delivery acks**: rdkafka `ProducerContext::delivery` with `DeliveryOpaque = Box<Instant>`
  (send time). The callback updates `Arc<Mutex<Stats>>`: acked/failed counters plus a ring of
  the last 2000 ack latencies for p50/p95. This replaces the Python closure that captured
  `started` per message.
- **Queue-full retry**: Python catches `BufferError` and re-`produce`s after `poll(0.2)`. Rust:
  `BaseProducer::send` returns `(KafkaError, BaseRecord)` on failure; on
  `RDKafkaErrorCode::QueueFull` we `poll(200ms)` and resend the returned record (it still carries
  the original send-time opaque, so ack latency includes the retry, same as Python).
- **Pacing**: same `next_send += interval` loop with the 1 s catch-up cap, hot role rotation every
  `--hot-seconds`, hot sensor sampled every `--hot-every`-th reading, random-walk temperatures
  clamped to 15–85 °C, hot sensor at 95–99 °C, `round(temp, 2)`.
- **Rendering**: same ANSI frame (`\x1b[H`, per-line `\x1b[K`, trailing `\x1b[J`), same columns.
  Python's `{n:,}` thousands separators are reproduced by the `thousands()` helper.
- **Shutdown**: Ctrl-C flag → `flush(10s)` → print the final sent/acked/failed/unflushed line
  (`unflushed` from `in_flight_count()` after flush).

## watch.rs (port of watch.py)

- **CommitTail thread**: `BaseConsumer` with the same config (`group.id
  heatrace-watch-{uuid8}`, `auto.offset.reset=latest`, `enable.auto.commit=false`,
  `fetch.wait.max.ms=5`, `socket.nagle.disable=true`), `poll(20ms)` in a loop. Records with a
  non-`LogAppendTime` stamp set `wrong_stamp_type` (yellow warning line). The Confluent Avro
  wire format is decoded by the same hand-rolled zigzag varint routine (now `decode_reading` in
  lib.rs, unit-tested), keyed on `(sensor_id, event_ts)` — not `seq`, which restarts with the
  feeder. Commit stamps are kept in `HashMap<(String, i64), i64>` with a 100 000-entry FIFO
  eviction, matching the Python deque behavior (including popping the newest value when a key
  repeats).
- **Query loop**: same SQL (including `CURRENT_TIMESTAMP(3) AS read_ts`), same second-resolution
  cutoff, same JSON body, 5 s timeout, up to 6 attempts, 0.2 s backoff on `202/429/500/502/
  503/504` and network errors, hard exit on any other status (first 300 chars of the body).
- **Clock math**: identical `ages` deque of the last 200 polls with the 4-tuple
  (age at read, age at answer, server read − our send, server read − our receive), identical
  offset bounds (`max(read−received)`, `min(read−sent)`) and the a/b/c summary lines.
- **Rendering**: identical layout, colors, and column widths.

## Intentional deviations

- The Rust tools are more robust where Python would crash: a malformed query-API row or an
  unparseable timestamp is skipped instead of aborting the dashboard, and a 200 response with a
  bad JSON body is retried instead of raising.
- `received_ms` is integer milliseconds where Python used a float (sub-millisecond loss only).
- `HEAT_TOPIC` set to an empty string falls back to `heat_sensors`.
- `f-strings`' `{x:g}` formatting prints via Rust's `{}` (e.g. `10` for `10.0`); visually equal.

## Verification

- [x] `cargo build --release` (rustc 1.99, librdkafka 2.16 built from source via cmake, system OpenSSL)
- [x] `cargo test` — unit tests for the Avro varint decode, query-API timestamp parsing,
      thousands formatting, and median parity
- [x] `--help` output matches the Python flags and defaults
- [x] Live check: `just feed --rate 100 --sensors 10 --hot-seconds 5` next to
      `just watch --window 5` — all 1,936+ readings acked, tail consumer decoded them, commit
      stamps matched, summary showed ~170 ms table age / ~590 ms query time; Ctrl-C in both
      printed the stopped lines

One behavior note found during the live check: the query API returns `event_ts` with a `+00`
offset but `read_ts` (`CURRENT_TIMESTAMP`) without one, so `parse_ts` accepts both (Python used
`fromisoformat().replace(tzinfo=utc)` for the latter). Also, `just` only forwards a single
argument to `recipe args=""` and treats the rest as more recipes, so the run recipes now use a
variadic `*args` parameter and `just feed --rate 500 --sensors 60` works as documented.

## Possible follow-ups

- Pin dependency versions with a committed `Cargo.lock` (it is already generated; commit it).
- Move the `python/` directory out once the Rust port is trusted, and drop the `feed-py` /
  `watch-py` recipes.
- If `cargo run` startup ever matters, `just rust-build` once and run
  `rust/target/release/feed` directly.
