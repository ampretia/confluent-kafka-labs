# clickbench_load

Rust CLI that loads the [ClickBench](https://github.com/ClickHouse/ClickBench) `hits` dataset (JSON Lines, optionally gzipped) into a Confluent Cloud Kafka topic.

- Streams the file line by line, one Kafka message per row.
- Reads `.json` or `.json.gz` input (the dataset has invalid UTF-8, so rows are handled as raw bytes).
- Optionally creates the topic first.
- Idempotent producer with `acks=all`, zstd compression by default.
- Reports progress and delivery counts. Exits non-zero if any message fails.

## Prerequisites

- [`just`](https://github.com/casey/just)
- [`pixi`](https://pixi.sh): supplies the C++ compiler, OpenSSL and make needed to build `rdkafka-sys` without root (see [`pixi.toml`](pixi.toml))
- Rust toolchain (`cargo`), 1.89 or later
- A Confluent Cloud cluster and API key

## Configuration

Copy [`example.client.properties`](example.client.properties) to `client.properties` in this directory and fill in your values. It is gitignored, so don't commit it. Every `key=value` line is passed straight to librdkafka (`#` starts a comment):

```properties
bootstrap.servers=<host>:9092
security.protocol=SASL_SSL
sasl.mechanisms=PLAIN
sasl.username=<API_KEY>
sasl.password=<API_SECRET>
```

## Usage

Run `just` with no arguments to list tasks.

| Task | Description |
| --- | --- |
| `just build` | Release build (via `pixi run cargo build --release`) |
| `just lint` | `cargo clippy` with warnings as errors |
| `just sample` | Download the first 1,000,000 rows to `data/sample.json.gz` (set with `rows`) |
| `just load-sample` | Load the sample into the topic, creating it with 6 partitions if missing |
| `just download` | Download the full dataset to `data/hits.json.gz` (resumable) |
| `just load-full` | Load the full dataset (about 100M rows) |

The topic defaults to `clickbench_hits`. Override variables on the command line:

```bash
just topic=my_topic rows=100000 sample
just topic=my_topic load-sample
```

### Quick start

```bash
just sample
just load-sample
```

### Running the binary directly

```bash
./target/release/clickbench_load --file data/sample.json.gz --topic clickbench_hits --partitions 6
```

| Flag | Default | Description |
| --- | --- | --- |
| `-f, --file` | required | Input `hits.json` or `hits.json.gz` |
| `-t, --topic` | required | Destination topic |
| `-c, --config` | `client.properties` | librdkafka properties file |
| `--partitions` | unset | Create the topic with this many partitions first (ignored if it exists) |
| `--replication` | `3` | Replication factor used with `--partitions` |
| `--skip` | `0` | Skip the first N lines (for resuming) |
| `--limit` | unset | Stop after sending N lines |
| `--key-by-user-id` | off | Use each record's `UserID` as the message key |
| `--compression` | `zstd` | `compression.type` (`none`, `gzip`, `snappy`, `lz4`, `zstd`) |
| `--linger-ms` | `50` | `linger.ms` |
| `--batch-size` | `1048576` | `batch.size` in bytes |

### Resuming a load

Progress lines show the last line index read. To resume after an interruption, re-run with `--skip <N>`. Without `--key-by-user-id`, rows are not keyed, so a resumed run may duplicate rows already delivered near the interruption point.

## Data

- Source: <https://datasets.clickhouse.com/hits_compatible/hits.json.gz>
- 99,997,497 rows, 105 columns
- Data files are gitignored (`data/`)

## Layout

- [`src/main.rs`](src/main.rs): producer (`ThreadedProducer` with delivery counters)
- [`justfile`](justfile): task definitions
- [`Cargo.toml`](Cargo.toml), [`pixi.toml`](pixi.toml): Rust and build-environment config
- `data/`: downloaded datasets (gitignored)
