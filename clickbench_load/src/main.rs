use std::{
    fs::{self, File},
    io::{BufRead, BufReader, Read},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    thread,
    time::{Duration, Instant},
};

use anyhow::{bail, Context, Result};
use clap::Parser;
use flate2::read::MultiGzDecoder;
use rdkafka::{
    admin::{AdminClient, AdminOptions, NewTopic, TopicReplication},
    client::DefaultClientContext,
    config::ClientConfig,
    error::{KafkaError, RDKafkaErrorCode},
    producer::{
        BaseRecord, DeliveryResult, Producer, ProducerContext, ThreadedProducer,
    },
    ClientContext,
};

/// Load ClickBench `hits` JSONL data into a Confluent Kafka topic.
#[derive(Parser)]
#[command(version, about)]
struct Args {
    /// Input file: hits.json or hits.json.gz (JSON Lines)
    #[arg(short, long)]
    file: String,

    /// Destination topic
    #[arg(short, long)]
    topic: String,

    /// librdkafka properties file
    #[arg(short, long, default_value = "client.properties")]
    config: String,

    /// Create the topic first with this many partitions (ignored if it exists)
    #[arg(long)]
    partitions: Option<i32>,

    /// Replication factor used with --partitions
    #[arg(long, default_value_t = 3)]
    replication: i32,

    /// Skip the first N lines (resume support)
    #[arg(long, default_value_t = 0)]
    skip: u64,

    /// Stop after sending N lines
    #[arg(long)]
    limit: Option<u64>,

    /// Use UserID from each record as the message key
    #[arg(long)]
    key_by_user_id: bool,

    /// compression.type (none, gzip, snappy, lz4, zstd)
    #[arg(long, default_value = "zstd")]
    compression: String,

    /// linger.ms
    #[arg(long, default_value = "50")]
    linger_ms: String,

    /// batch.size in bytes
    #[arg(long, default_value = "1048576")]
    batch_size: String,
}

#[derive(Default)]
struct Counters {
    delivered: AtomicU64,
    failed: AtomicU64,
}

#[derive(Clone)]
struct CountingContext(Arc<Counters>);

impl ClientContext for CountingContext {}

impl ProducerContext for CountingContext {
    type DeliveryOpaque = ();

    fn delivery(&self, result: &DeliveryResult<'_>, _opaque: Self::DeliveryOpaque) {
        match result {
            Ok(_) => {
                self.0.delivered.fetch_add(1, Ordering::Relaxed);
            }
            Err((err, _msg)) => {
                // Log only the first few failures to avoid flooding stderr.
                if self.0.failed.fetch_add(1, Ordering::Relaxed) < 10 {
                    eprintln!("delivery failed: {err}");
                }
            }
        }
    }
}

fn load_props(path: &str) -> Result<ClientConfig> {
    let mut cfg = ClientConfig::new();
    let text = fs::read_to_string(path).with_context(|| format!("reading {path}"))?;
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some((k, v)) = line.split_once('=') {
            cfg.set(k.trim(), v.trim());
        }
    }
    Ok(cfg)
}

fn open_input(path: &str) -> Result<Box<dyn Read>> {
    let f = File::open(path).with_context(|| format!("opening {path}"))?;
    if path.ends_with(".gz") {
        Ok(Box::new(MultiGzDecoder::new(f)))
    } else {
        Ok(Box::new(f))
    }
}

fn create_topic(cfg: &ClientConfig, topic: &str, partitions: i32, replication: i32) -> Result<()> {
    let admin: AdminClient<DefaultClientContext> = cfg.create()?;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let new_topic = NewTopic::new(topic, partitions, TopicReplication::Fixed(replication));
    let results = rt.block_on(admin.create_topics(&[new_topic], &AdminOptions::new()))?;
    for r in results {
        match r {
            Ok(name) => eprintln!("created topic {name}"),
            Err((name, RDKafkaErrorCode::TopicAlreadyExists)) => {
                eprintln!("topic {name} already exists")
            }
            Err((name, code)) => bail!("creating topic {name} failed: {code}"),
        }
    }
    Ok(())
}

/// Extract the value of `"UserID"` (a quoted integer in ClickBench JSON) without full parsing.
/// Input is raw bytes because some fields contain invalid UTF-8.
fn user_id(line: &[u8]) -> Option<&[u8]> {
    const NEEDLE: &[u8] = b"\"UserID\":\"";
    let start = line.windows(NEEDLE.len()).position(|w| w == NEEDLE)? + NEEDLE.len();
    let len = line[start..]
        .iter()
        .position(|c| !(c.is_ascii_digit() || *c == b'-'))?;
    Some(&line[start..start + len])
}

fn main() -> Result<()> {
    let args = Args::parse();
    let base = load_props(&args.config)?;

    if let Some(p) = args.partitions {
        create_topic(&base, &args.topic, p, args.replication)?;
    }

    let counters = Arc::new(Counters::default());
    let producer: ThreadedProducer<CountingContext> = base
        .clone()
        .set("compression.type", &args.compression)
        .set("linger.ms", &args.linger_ms)
        .set("batch.size", &args.batch_size)
        .set("queue.buffering.max.messages", "1000000")
        .set("queue.buffering.max.kbytes", "1048576")
        .set("enable.idempotence", "true")
        .set("acks", "all")
        .create_with_context(CountingContext(counters.clone()))?;

    let mut reader = BufReader::with_capacity(1 << 20, open_input(&args.file)?);
    let start = Instant::now();
    let mut queued: u64 = 0;
    let mut n: u64 = 0;
    // Raw bytes: ClickBench rows contain invalid UTF-8, so String/lines() would fail.
    let mut line: Vec<u8> = Vec::with_capacity(64 * 1024);

    loop {
        line.clear();
        if reader.read_until(b'\n', &mut line)? == 0 {
            break;
        }
        n += 1;
        if n <= args.skip {
            continue;
        }
        if args.limit.is_some_and(|l| queued >= l) {
            break;
        }
        while matches!(line.last(), Some(b'\n' | b'\r')) {
            line.pop();
        }
        if line.is_empty() {
            continue;
        }

        let key = if args.key_by_user_id { user_id(&line) } else { None };

        loop {
            let mut rec: BaseRecord<'_, [u8], [u8]> =
                BaseRecord::to(&args.topic).payload(line.as_slice());
            if let Some(k) = key {
                rec = rec.key(k);
            }
            match producer.send(rec) {
                Ok(()) => break,
                Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), _)) => {
                    thread::sleep(Duration::from_millis(1));
                }
                Err((e, _)) => bail!("send failed at line {n}: {e}"),
            }
        }

        queued += 1;
        if queued.is_multiple_of(1_000_000) {
            let secs = start.elapsed().as_secs_f64();
            eprintln!(
                "queued {queued} (last line index {n}) delivered {} failed {} — {:.0} msg/s",
                counters.delivered.load(Ordering::Relaxed),
                counters.failed.load(Ordering::Relaxed),
                queued as f64 / secs
            );
        }
    }

    producer.flush(Duration::from_secs(300))?;

    let delivered = counters.delivered.load(Ordering::Relaxed);
    let failed = counters.failed.load(Ordering::Relaxed);
    eprintln!(
        "done: queued {queued}, delivered {delivered}, failed {failed}, {:.1}s",
        start.elapsed().as_secs_f64()
    );
    if failed > 0 || delivered != queued {
        bail!("not all messages delivered");
    }
    Ok(())
}
