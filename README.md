# Confluent, Kafka and related examples

A collection of small applications that show how to operate various aspects of Kafka, using best-practice engineering. They target Confluent Cloud but stay generic wherever possible.

## Examples

| Example | Language | Description |
| --- | --- | --- |
| [`clickbench_load`](clickbench_load/README.md) | Rust | Loads the ClickBench `hits` dataset (about 100M JSON rows) into a Kafka topic |
| [`lightning_tables`](lightning_tables/README.md) | Rust / Python | Heat race demo: feed sensors into Kafka and measure Lightning Table freshness via the query API |
| [`lightning_tables_clients`](lightning_tables_clients/README.md) | — | Reference links for the Lightning Tables SQL specification and REST API |

## Best practice demonstrated

Each example is self-contained in its own directory, with its own README. The practices below are shown in [`clickbench_load`](clickbench_load/README.md) and are the baseline for new examples.

### Kafka

- **Reliable producing:** idempotent producer with `acks=all`.
- **Throughput:** batching (`linger.ms`, `batch.size`) and compression (`zstd`), all configurable from the command line.
- **Back-pressure:** when the local queue is full, wait and retry instead of dropping messages.
- **Verified delivery:** count delivered and failed messages with delivery callbacks, flush before exit, and fail the run if anything is missing.
- **Resumable loads:** `--skip` and `--limit` let an interrupted run restart.
- **Explicit topic creation:** create the topic only when asked, with a stated partition count and replication factor, and tolerate it already existing.

### Configuration and secrets

- Connection settings live in a `client.properties` file (standard librdkafka properties), not in code or CLI arguments.
- The file is gitignored. Never commit or print API keys and secrets.

### Engineering

- **Task runner:** every workflow is a [`just`](https://github.com/casey/just) task, so `just` lists what is available.
- **Reproducible toolchain:** [`pixi`](https://pixi.sh) supplies native build dependencies (C++ compiler, OpenSSL) without root.
- **Lint clean:** `cargo clippy` runs with warnings as errors.
- **No large data in git:** datasets are downloaded by a task into a gitignored `data/` directory.
- **Documented CLI:** each flag has a help text and a default, and is listed in the example's README.

## Getting started

1. Pick an example from the table above.
2. Follow the prerequisites and configuration steps in its README.
3. Run `just` inside the example directory to list its tasks.

## Licence

See [`LICENSE`](LICENSE).
