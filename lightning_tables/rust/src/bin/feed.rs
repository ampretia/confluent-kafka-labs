//! Heat race feeder: terminal window 1. Sends temperature readings for many sensors as fast
//! as asked. Rust port of feed.py; see rust/PLAN.md for the mapping.
//!
//! One sensor is always the hottest. The hot role moves to another sensor every HOT_SECONDS.
//! Every reading carries a millisecond wall-clock timestamp, so the watcher can show how far
//! behind the Lightning Table is.
//!
//! Configuration comes from .env (loaded by the justfile): CONFLUENT_BOOTSTRAP,
//! CONFLUENT_KAFKA_KEY/SECRET, CONFLUENT_SR_URL, CONFLUENT_SR_KEY/SECRET, and optionally
//! HEAT_TOPIC (default heat_sensors).
//!
//! Usage: just feed [--rate 200] [--sensors 40] [--hot-seconds 10] [--hot-every 2]

use std::collections::{HashMap, VecDeque};
use std::io::Write;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use apache_avro::types::Value as AvroValue;
use apache_avro::Schema as AvroSchema;
use clap::Parser;
use rand::seq::SliceRandom;
use rand::Rng;
use rdkafka::client::ClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::error::RDKafkaErrorCode;
use rdkafka::producer::{BaseProducer, BaseRecord, DeliveryResult, Producer, ProducerContext};

use heatrace::{env, hhmmss_ms, median, mono, now_ms, thousands, BOLD, RED, RESET};

const NORMAL_MIN: f64 = 15.0; // ordinary sensors stay in this band
const NORMAL_MAX: f64 = 85.0;
const HOT_BASE: f64 = 95.0; // the hot sensor sits above NORMAL_MAX, so it is always the hottest
const ACK_KEEP: usize = 2000;
const RECENT_KEEP: usize = 12;
const WINDOW_KEEP: usize = 40;

#[derive(Parser, Debug)]
#[command(about = "Heat race feeder: sends temperature readings for many sensors as fast as asked")]
struct Args {
    /// readings per second, all sensors together
    #[arg(long, default_value_t = 200)]
    rate: u64,
    #[arg(long, default_value_t = 40)]
    sensors: usize,
    /// how long one sensor stays the hottest
    #[arg(long, default_value_t = 10.0)]
    hot_seconds: f64,
    /// the hot sensor sends every Nth reading, so its newest reading is always fresh (1 = only the hot sensor)
    #[arg(long, default_value_t = 2)]
    hot_every: u64,
}

#[derive(Default)]
struct Stats {
    acked: u64,
    failed: u64,
    ack_ms: VecDeque<f64>, // last ACK_KEEP delivery latencies
}

struct Ctx {
    stats: Arc<Mutex<Stats>>,
}

impl ClientContext for Ctx {}

impl ProducerContext for Ctx {
    type DeliveryOpaque = Box<Instant>; // send time, for broker ack latency

    fn delivery(&self, result: &DeliveryResult<'_>, started: Box<Instant>) {
        let mut stats = self.stats.lock().unwrap();
        match result {
            Ok(_) => {
                stats.acked += 1;
                stats.ack_ms.push_back(started.elapsed().as_secs_f64() * 1000.0);
                if stats.ack_ms.len() > ACK_KEEP {
                    stats.ack_ms.pop_front();
                }
            }
            Err(_) => stats.failed += 1,
        }
    }
}

/// Replicates confluent-kafka's AvroSerializer with auto.register.schemas=False and
/// use.latest.version=True: fetch the latest schema (and its id) for the subject once,
/// then hand-stamp the 5-byte Confluent wire header on every record.
fn latest_sr_schema(subject: &str) -> Result<(Vec<u8>, AvroSchema), String> {
    let url = format!(
        "{}/subjects/{subject}/versions/latest",
        env("CONFLUENT_SR_URL").trim_end_matches('/')
    );
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .map_err(|e| e.to_string())?;
    let resp = client
        .get(&url)
        .basic_auth(env("CONFLUENT_SR_KEY"), Some(env("CONFLUENT_SR_SECRET")))
        .send()
        .map_err(|e| format!("{url}: {e}"))?;
    let status = resp.status();
    if !status.is_success() {
        return Err(format!("{url}: HTTP {status}"));
    }
    let body: serde_json::Value = resp.json().map_err(|e| format!("{url}: {e}"))?;
    let id = body["id"].as_u64().ok_or("response has no schema id")? as u32;
    let schema = AvroSchema::parse_str(body["schema"].as_str().ok_or("response has no schema")?)
        .map_err(|e| e.to_string())?;
    let header: Vec<u8> = std::iter::once(0u8).chain(id.to_be_bytes()).collect();
    Ok((header, schema))
}

fn encode(schema: &AvroSchema, header: &[u8], sid: &str, seq: u64, event_ms: i64, temp: f64) -> Result<Vec<u8>, String> {
    let value = AvroValue::Record(vec![
        ("sensor_id".to_string(), AvroValue::String(sid.to_string())),
        ("seq".to_string(), AvroValue::Long(seq as i64)),
        ("event_ts".to_string(), AvroValue::Long(event_ms)),
        ("temp_c".to_string(), AvroValue::Double(temp)),
    ]);
    let mut out = header.to_vec();
    out.extend(apache_avro::to_avro_datum(schema, value).map_err(|e| e.to_string())?);
    Ok(out)
}

fn main() {
    let args = Args::parse();
    if args.rate == 0 {
        eprintln!("--rate must be at least 1");
        std::process::exit(2);
    }
    if args.sensors == 0 {
        eprintln!("--sensors must be at least 1");
        std::process::exit(2);
    }
    if args.hot_seconds <= 0.0 {
        eprintln!("--hot-seconds must be positive");
        std::process::exit(2);
    }
    if args.hot_every == 0 {
        eprintln!("--hot-every must be at least 1");
        std::process::exit(2);
    }
    let topic = std::env::var("HEAT_TOPIC")
        .ok()
        .filter(|t| !t.is_empty())
        .unwrap_or_else(|| "heat_sensors".to_string());

    let (header, schema) = match latest_sr_schema(&format!("{topic}-value")) {
        Ok(v) => v,
        Err(e) => {
            eprintln!("fatal: cannot fetch latest Avro schema for {topic}-value: {e}");
            std::process::exit(1);
        }
    };

    let stats = Arc::new(Mutex::new(Stats::default()));
    let producer: BaseProducer<Ctx> = ClientConfig::new()
        .set("bootstrap.servers", env("CONFLUENT_BOOTSTRAP"))
        .set("security.protocol", "SASL_SSL")
        .set("sasl.mechanisms", "PLAIN")
        .set("sasl.username", env("CONFLUENT_KAFKA_KEY"))
        .set("sasl.password", env("CONFLUENT_KAFKA_SECRET"))
        .set("linger.ms", "5")
        .set("enable.idempotence", "true")
        .set("client.id", "heatrace-feed")
        .create_with_context(Ctx { stats: stats.clone() })
        .expect("producer create");

    let mut rng = rand::thread_rng();
    let ids: Vec<String> = (1..=args.sensors).map(|i| format!("S-{i:02}")).collect();
    let mut temps: HashMap<String, f64> = ids
        .iter()
        .cloned()
        .map(|sid| (sid, rng.gen_range(30.0..70.0)))
        .collect();
    let mut hot = ids.choose(&mut rng).expect("at least one sensor").clone();
    let mut hot_since = mono();

    let mut sent: u64 = 0;
    let mut recent: VecDeque<(u64, String, f64, i64)> = VecDeque::new();
    let mut last_draw = 0.0f64;
    let mut window: VecDeque<(f64, u64)> = VecDeque::from([(mono(), 0)]);

    let interval = 1.0 / args.rate as f64;
    let mut next_send = mono();
    let mut out = std::io::stdout();
    let _ = write!(out, "\x1b[2J");
    let _ = out.flush();

    let running = Arc::new(AtomicBool::new(true));
    {
        let running = running.clone();
        let _ = ctrlc::set_handler(move || running.store(false, Ordering::SeqCst));
    }

    'run: loop {
        if !running.load(Ordering::SeqCst) {
            break 'run;
        }
        let now_mono = mono();
        if now_mono - hot_since >= args.hot_seconds {
            let others: Vec<String> = ids.iter().filter(|i| **i != hot).cloned().collect();
            hot = others.choose(&mut rng).expect("at least two sensors").clone();
            hot_since = now_mono;
        }

        // Send everything that is due. If we fall behind, this catches up in one burst.
        while next_send <= now_mono {
            // The hot sensor reports every Nth slot. Round robin alone would make its newest reading up to
            // sensors/rate seconds old, and that sampling gap would be counted as Lightning delay.
            let sid = if sent.is_multiple_of(args.hot_every) {
                hot.clone()
            } else {
                ids[sent as usize % ids.len()].clone()
            };
            let temp = if sid == hot {
                HOT_BASE + rng.gen_range(0.0..=4.0)
            } else {
                let t = temps.get_mut(&sid).expect("known sensor");
                *t = (*t + rng.gen_range(-1.5..=1.5)).clamp(NORMAL_MIN, NORMAL_MAX);
                *t
            };
            let temp = (temp * 100.0).round() / 100.0;
            let event_ms = now_ms();
            sent += 1;
            let value = match encode(&schema, &header, &sid, sent, event_ms, temp) {
                Ok(v) => v,
                Err(e) => {
                    // Encoding cannot succeed for a valid schema and these inputs, so retrying
                    // would just spin: treat it as fatal.
                    eprintln!("fatal: avro encode failed: {e}");
                    std::process::exit(1);
                }
            };
            // The send time is captured once per record; QueueFull retries below reuse it, so
            // measured ack latency includes queue wait (same as feed.py).
            let mut record = BaseRecord::with_opaque_to(topic.as_str(), Box::new(Instant::now()))
                .key(sid.as_bytes())
                .payload(&value)
                .timestamp(event_ms);
            loop {
                match producer.send(record) {
                    Ok(()) => break,
                    Err((e, unsent)) => {
                        if e.rdkafka_error_code() == Some(RDKafkaErrorCode::QueueFull) {
                            producer.poll(Duration::from_millis(200));
                            record = unsent;
                        } else {
                            eprintln!("produce failed: {e}");
                            stats.lock().unwrap().failed += 1;
                            break;
                        }
                    }
                }
            }
            recent.push_back((sent, sid.clone(), temp, event_ms));
            if recent.len() > RECENT_KEEP {
                recent.pop_front();
            }
            next_send += interval;
            if next_send < now_mono - 1.0 {
                // more than 1 s behind: stop trying to catch up
                next_send = now_mono;
            }
        }
        producer.poll(Duration::ZERO);

        if now_mono - last_draw >= 0.2 {
            last_draw = now_mono;
            window.push_back((now_mono, sent));
            if window.len() > WINDOW_KEEP {
                window.pop_front();
            }
            let (w0_t, w0_sent) = window.front().copied().unwrap_or((now_mono, sent));
            let rate = (sent - w0_sent) as f64 / (now_mono - w0_t).max(1e-6);
            let (acked, failed, p50, p95, in_flight) = {
                let s = stats.lock().unwrap();
                let acks: Vec<f64> = s.ack_ms.iter().copied().collect();
                let p50 = median(&acks);
                let mut sorted = acks.clone();
                sorted.sort_by(|a, b| a.partial_cmp(b).unwrap());
                let p95 = sorted
                    .get((sorted.len() as f64 * 0.95) as usize)
                    .copied()
                    .unwrap_or(0.0);
                (s.acked, s.failed, p50, p95, sent - s.acked - s.failed)
            };
            let mut lines = vec![
                format!("{BOLD}== HEAT RACE FEEDER  ->  {topic}{RESET}"),
                format!(
                    "   {} sensors, target {}/s, hot role moves every {} s, hot sensor sends every {} readings. Ctrl-C to stop.",
                    args.sensors, args.rate, args.hot_seconds, args.hot_every
                ),
                String::new(),
                format!(
                    "   sent {:>9}   acked {:>9}   failed {failed}   rate {rate:6.0}/s",
                    thousands(sent),
                    thousands(acked)
                ),
                format!(
                    "   broker ack latency  p50 {p50:6.0} ms   p95 {p95:6.0} ms   in flight {in_flight}"
                ),
                String::new(),
                format!(
                    "   HOTTEST NOW: {RED}{hot}{RESET}   (~{:.0}-{:.0} C, others <= {:.0} C)",
                    HOT_BASE,
                    HOT_BASE + 4.0,
                    NORMAL_MAX
                ),
                String::new(),
                format!("   {:>9}  {:<8}{:>8}  EVENT_TS (UTC)", "SEQ", "SENSOR", "TEMP_C"),
            ];
            for (seq, sid, temp, ms) in recent.iter().rev() {
                let row = format!("   {seq:>9}  {sid:<8}{temp:>8.2}  {}", hhmmss_ms(*ms));
                if *sid == hot {
                    lines.push(format!("{RED}{row}{RESET}"));
                } else {
                    lines.push(row);
                }
            }
            let _ = write!(
                out,
                "\x1b[H{}\n\x1b[J",
                lines.iter().map(|l| format!("{l}\x1b[K")).collect::<Vec<_>>().join("\n")
            );
            let _ = out.flush();
        }

        let nap = (next_send - mono()).clamp(0.0, 0.02);
        thread::sleep(Duration::from_secs_f64(nap));
    }

    let left = match producer.flush(Duration::from_secs(10)) {
        Ok(()) => 0,
        Err(_) => producer.in_flight_count().max(0) as u64,
    };
    let s = stats.lock().unwrap();
    println!(
        "\nstopped. sent {}, acked {}, failed {}, unflushed {}",
        thousands(sent),
        thousands(s.acked),
        s.failed,
        left
    );
}
