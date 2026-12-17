

https://github.com/user-attachments/assets/1efea791-c578-4dd5-80c3-52239546ea54

# Lightning Tables: heat race

A two-terminal demo measuring [Lightning Tables](https://docs.confluent.io/cloud/current/lightning-tables/overview.html) freshness in Confluent Cloud.

A feeder streams temperature readings for multiple sensors into a Kafka topic. One sensor is designated as the hottest, and this role shifts to another sensor every few seconds. A watcher concurrently polls the Lightning Table for the top 5 hottest sensors, measuring the time elapsed between Kafka committing each record and Lightning Tables serving it in query results.

▶️ [Watch the demo](2026-12-07%2008-59-27.mp4)



https://github.com/user-attachments/assets/0061829f-1a00-4530-9fa7-5a4f6bad0b90





## What it demonstrates

- **Lightning Table lifecycle:** Enable and teardown on append-only Kafka topics using Confluent CLI (`just up` / `just down`).
- **Avro stream production:** Idempotent producing with Confluent Schema Registry wire-format framing.
- **REST Query API:** Querying `POST /query/v1` with retry handling for `202`, `429`, and `5xx` responses.
- **End-to-end latency measurement:** Comparing event time, broker commit time (`LogAppendTime`), and query arrival time.

## Prerequisites

- [just](https://github.com/casey/just), [jq](https://jqlang.github.io/jq/), and [Confluent CLI](https://docs.confluent.io/cloud/current/ccloud-cli/index.html) (`confluent login`).
- **Rust toolchain:** [rustup](https://rustup.rs/) with `cmake` and OpenSSL headers (default for `just feed` / `just watch`).
- **Python (optional):** [uv](https://docs.astral.sh/uv/) to run the Python implementation (`just feed-py` / `just watch-py`).
- A Confluent Cloud environment with a Kafka cluster and Schema Registry.

## Configuration

Copy the example environment file and fill in your cluster details:

```bash
cp .env.example .env
```

Required `.env` variables:

| Variable | Description |
| --- | --- |
| `CONFLUENT_CLOUD_API_KEY` / `_SECRET` | Global API key used for the Query API and MCP tools |
| `QUERY_URL` | Regional Lightning Tables SQL query endpoint, matching your cluster's cloud and region |
| `CONFLUENT_ENV_ID` | Confluent Cloud Environment ID (e.g. `env-xxxxxx`) |
| `CONFLUENT_CLUSTER_ID` | Kafka Cluster ID (e.g. `lkc-xxxxxx`) |
| `CONFLUENT_ORG_ID` | Organization ID; only needed by the `mcp-*` tasks |
| `CONFLUENT_BOOTSTRAP` | Kafka bootstrap server endpoint |
| `CONFLUENT_KAFKA_KEY` / `_SECRET` | Cluster API key for producing and consuming |
| `CONFLUENT_SR_URL` | Schema Registry URL |
| `CONFLUENT_SR_KEY` / `_SECRET` | Schema Registry API credentials |
| `REGION` / `CLOUD` | Cluster cloud provider and region (defaults to `aws` / `us-west-2`) |

## Quickstart

Run setup once to create the topic, register the schema, and enable the Lightning Table:

```bash
just up
```

### Running the race

Run both terminals on the same machine to prevent clock skew from distorting measurements.

**Terminal 1 (Feeder):**
```bash
just feed
# Custom rate and sensors:
just feed --rate 500 --sensors 60 --hot-seconds 5
```

**Terminal 2 (Watcher):**
```bash
just watch
# Custom query window and poll interval:
just watch --window 5 --interval 0.5
```

> **Note:** Rust is the default implementation and compiles on first run (`just rust-build` pre-builds). The Python implementation is available via `just feed-py` and `just watch-py`. You can mix and match implementations across terminals (e.g. `just feed` in Rust with `just watch-py` in Python).

## Run in Docker (optional)

A dev container ships the Rust toolchain with prebuilt `feed` / `watch` binaries, `just`, and an SSH server, so no local toolchain is needed:

```bash
docker build -t heatrace .
docker run -d --name heatrace -p 2222:22 heatrace
ssh -p 2222 racer@localhost    # password: heat-race
```

Inside the container, `/app/.env` starts as a copy of `.env.example`: fill it in there, or bind-mount your real one with `-v "$PWD/.env:/app/.env"`. Override the password with `-e SSH_PASSWORD=...`, or inject an SSH key with `-e SSH_PUBLIC_KEY='ssh-ed25519 AAAA... me@host'`.

The image is an interactive dev container on your local machine — do not expose its SSH port publicly. The `confluent` CLI (needed by `just up` / `just down`) and `npx` (needed by the `mcp-*` tasks) are not installed; add them inside the container if you need those recipes. See the [Dockerfile](Dockerfile) header for cross-building for arm64.

## Event schema

Readings are published to Kafka as Avro records registered under the `${HEAT_TOPIC}-value` subject ([`heat_sensors-value.avsc`](heat_sensors-value.avsc)):

| Field | Type | Description |
| --- | --- | --- |
| `sensor_id` | `string` | Sensor identifier (`S-01` upward); also used as the Kafka message key |
| `seq` | `long` | Global send counter, strictly increasing per run |
| `event_ts` | `long` (`timestamp-millis`) | UTC wall-clock time when reading was taken (epoch milliseconds) |
| `temp_c` | `double` | Temperature in Celsius (normal: 15–85 °C, hot: 95–99 °C) |

## What the watcher displays

The watcher tails Kafka commits while polling the SQL API. For the hottest reading of each sensor, it reports:

| Column | Description |
| --- | --- |
| `EVENT_TS` | Time the sensor took the reading (feeder clock) |
| `COMMITTED` | Broker commit timestamp (`LogAppendTime`, via Kafka tail consumer) |
| `FEED>KAFKA` | Producer to broker transit time (`COMMITTED - EVENT_TS`) |
| `KAFKA>LT` | Broker commit until query response received: **Lightning Table lag** |
| `TOTAL` | Total time from sensor reading to query response |

`KAFKA>LT` includes HTTP query round-trip time, representing an upper bound. The rolling summary calculates average lag over the last 200 polls and estimates server clock offset.

### How summary averages are computed

The watcher keeps a rolling buffer of the last 200 polls for the active hot sensor. For each poll it records four timestamps:

| Timestamp | Clock | Meaning |
| --- | --- | --- |
| `T_event` | feeder | when the reading was taken (`event_ts`) |
| `T_send` | watcher | just before the query request is dispatched |
| `T_read` | server | when the server evaluated the query (`CURRENT_TIMESTAMP(3)`) |
| `T_recv` | watcher | when the query response arrives |

From these it reports three metrics:

- **`a) Server data age`:** `T_read` − `T_event` — how old the data was when the server read the table, by the server's clock.
- **`b) Query call duration`:** `T_recv` − `T_send` — HTTP round-trip latency.
- **`c) Lag behind reality`:** `T_recv` − `T_event` — total delay from sensor reading to the answer arriving, using only the watcher's clock.

`a` compares two different clocks, so the watcher also estimates the server clock offset: the server evaluated the query sometime between the request being sent and the response arriving, so for every poll the offset (server clock minus watcher clock) lies between `T_read` − `T_recv` and `T_read` − `T_send`. The tightest bounds across all polls give a best guess (shown as `server clock minus ours`), and the **corrected `a`** line subtracts it. `c` needs no correction — it only uses the watcher's own clock.

## Additional tasks

```bash
just query "SHOW TABLES"                  # Run arbitrary SQL against the Query API
just mcp-list-topics                      # Inspect topics via Real-Time Context Engine MCP
just mcp-query-data heat_sensors "SELECT * FROM heat_sensors LIMIT 10"
```

## Teardown

Disable the Lightning Table and clean up Kafka topic and Schema Registry artifacts:

```bash
just down
```
