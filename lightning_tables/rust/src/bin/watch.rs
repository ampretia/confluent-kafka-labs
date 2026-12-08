//! Heat race watcher: terminal window 2. Polls the Lightning Table for the 5 hottest sensors
//! and shows how old their data is. Rust port of watch.py; see rust/PLAN.md for the mapping.
//!
//! Three clocks are compared for the newest reading of each sensor:
//!   event_ts    stamped by the feeder when it made the reading
//!   committed   the broker's LogAppendTime on that record, read by a Kafka tail consumer in this process
//!   received    local clock when the Lightning answer arrived
//! KAFKA>LT is received minus committed: how long after Kafka had the record the Lightning Table
//! showed it. It ignores the trip from the feeder to Kafka. It is an upper bound: it includes
//! the time the query itself ran. Run both windows on one machine, otherwise clock skew leaks
//! into the numbers.
//!
//! Configuration comes from .env (loaded by the justfile): QUERY_URL, CONFLUENT_ENV_ID,
//! CONFLUENT_CLUSTER_ID, CONFLUENT_CLOUD_API_KEY/SECRET, CONFLUENT_BOOTSTRAP,
//! CONFLUENT_KAFKA_KEY/SECRET, and optionally HEAT_TOPIC (default heat_sensors).
//!
//! Usage: just watch [--window 3] [--interval 0]

use std::collections::{HashMap, VecDeque};
use std::io::Write;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use chrono::{DateTime, Utc};
use clap::Parser;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::message::{Message, Timestamp};
use reqwest::blocking::Client;
use serde_json::{json, Value};

use heatrace::{
    decode_reading, env, env_or, hhmmss_ms, hms, json_f64, mean, mono, now_ms, parse_ts, thousands,
    BOLD, DIM, RED, RESET, YELLOW,
};

const KEEP: usize = 100_000; // commit stamps kept: 200 s at 500 readings/s
const HOT_C: f64 = 90.0; // feeder: the hot sensor reads 95-99 C, all others stay at or below 85 C
const AGES_KEEP: usize = 200;
const RETRY_CODES: [u16; 6] = [202, 429, 500, 502, 503, 504];

#[derive(Parser, Debug)]
#[command(about = "Heat race watcher: polls the Lightning Table for the 5 hottest sensors")]
struct Args {
    /// only look at readings from the last N seconds
    #[arg(long, default_value_t = 3.0)]
    window: f64,
    /// pause between polls, seconds (0 = back to back)
    #[arg(long, default_value_t = 0.0)]
    interval: f64,
}

#[derive(Default)]
struct TailState {
    committed_ms: HashMap<(String, i64), i64>,
    order: VecDeque<(String, i64)>,
    seen: u64,
    newest_commit_ms: i64,
    wrong_stamp_type: bool,
}

struct Tail {
    state: Arc<Mutex<TailState>>,
}

impl Tail {
    /// Tails the topic and remembers when the broker committed each (sensor, event_ts ms).
    fn spawn(topic: &str, bootstrap: String, kafka_key: String, kafka_secret: String) -> Tail {
        let state = Arc::new(Mutex::new(TailState::default()));
        let state_for_thread = state.clone();
        let topic = topic.to_string();
        thread::spawn(move || run_tail(&topic, &bootstrap, &kafka_key, &kafka_secret, &state_for_thread));
        Tail { state }
    }
}

fn run_tail(topic: &str, bootstrap: &str, kafka_key: &str, kafka_secret: &str, state: &Arc<Mutex<TailState>>) {
    let group = format!("heatrace-watch-{}", &uuid::Uuid::new_v4().simple().to_string()[..8]);
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap)
        .set("security.protocol", "SASL_SSL")
        .set("sasl.mechanisms", "PLAIN")
        .set("sasl.username", kafka_key)
        .set("sasl.password", kafka_secret)
        .set("group.id", group)
        .set("auto.offset.reset", "latest")
        .set("enable.auto.commit", "false")
        .set("fetch.wait.max.ms", "5")
        .set("socket.nagle.disable", "true")
        .set("client.id", "heatrace-watch")
        .create()
        .expect("consumer create");
    consumer.subscribe(&[topic]).expect("subscribe");
    loop {
        let msg = match consumer.poll(Duration::from_millis(20)) {
            Some(Ok(m)) => m,
            _ => continue,
        };
        let ts_ms = match msg.timestamp() {
            Timestamp::LogAppendTime(ms) => ms,
            _ => {
                state.lock().unwrap().wrong_stamp_type = true;
                continue;
            }
        };
        let payload = match msg.payload() {
            Some(p) => p,
            None => continue,
        };
        let key = match decode_reading(payload) {
            Some(k) => k,
            None => continue,
        };
        let mut st = state.lock().unwrap();
        st.committed_ms.insert(key.clone(), ts_ms);
        st.order.push_back(key);
        st.seen += 1;
        st.newest_commit_ms = st.newest_commit_ms.max(ts_ms);
        if st.order.len() > KEEP {
            if let Some(old) = st.order.pop_front() {
                st.committed_ms.remove(&old);
            }
        }
    }
}

struct QueryAnswer {
    result: Value,
    query_ms: f64,
    attempts: u32,
    retry_ms: f64,
    sent_ms: f64,
}

/// Everything `query()` needs: the HTTP client, Query API credentials and target,
/// and the event-time window. `table` comes from HEAT_TOPIC in .env and is
/// interpolated unquoted into the SQL: keep it a plain identifier.
struct QueryTarget<'a> {
    client: &'a Client,
    url: &'a str,
    api_key: &'a str,
    api_secret: &'a str,
    catalog: &'a str,
    database: &'a str,
    table: &'a str,
    window: f64,
}

/// Returns (result, ms the successful attempt took, attempts used, ms failed attempts cost,
/// wall ms the successful attempt was sent), or None after 6 attempts.
fn query(t: &QueryTarget<'_>) -> Option<QueryAnswer> {
    let t_first = mono();
    let cutoff = (Utc::now() - chrono::TimeDelta::milliseconds((t.window * 1000.0) as i64))
        .format("%Y-%m-%d %H:%M:%S");
    // read_ts is the server's own clock when it evaluated the query, UTC
    let sql = format!(
        "SELECT sensor_id, max(temp_c) AS peak_c, max(event_ts) AS last_ts, max(seq) AS last_seq, \
         count(*) AS n, CURRENT_TIMESTAMP(3) AS read_ts \
         FROM {} WHERE event_ts > TIMESTAMP '{cutoff}' \
         GROUP BY sensor_id ORDER BY peak_c DESC LIMIT 5",
        t.table
    );
    let body = json!({"catalog_name": t.catalog, "database_name": t.database, "query": sql});
    for attempt in 1..=6u32 {
        let started = mono();
        let sent_ms = now_ms() as f64;
        let res = t
            .client
            .post(t.url)
            .basic_auth(t.api_key, Some(t.api_secret))
            .json(&body)
            .send();
        let res = match res {
            Err(_) => {
                thread::sleep(Duration::from_secs_f64(0.2));
                continue;
            }
            Ok(r) => r,
        };
        let status = res.status().as_u16();
        if status == 200 {
            match res.json::<Value>() {
                Ok(v) => {
                    let done = mono();
                    return Some(QueryAnswer {
                        result: v["result"].clone(),
                        query_ms: (done - started) * 1000.0,
                        attempts: attempt,
                        retry_ms: (started - t_first) * 1000.0,
                        sent_ms,
                    });
                }
                Err(_) => thread::sleep(Duration::from_secs_f64(0.2)),
            }
        } else if RETRY_CODES.contains(&status) {
            thread::sleep(Duration::from_secs_f64(0.2));
        } else {
            let text = res.text().unwrap_or_default();
            eprintln!(
                "fatal: HTTP {status}: {}",
                text.chars().take(300).collect::<String>()
            );
            std::process::exit(1);
        }
    }
    None
}

fn row_get(row: &Value, i: usize) -> &Value {
    row.get(i).unwrap_or(&Value::Null)
}

fn main() {
    let args = Args::parse();
    if args.window <= 0.0 {
        eprintln!("--window must be positive");
        std::process::exit(2);
    }
    if args.interval < 0.0 {
        eprintln!("--interval cannot be negative");
        std::process::exit(2);
    }

    let query_url = env_or("QUERY_URL", "CONFLUENT_LT_QUERY_URL");
    let api_key = env("CONFLUENT_CLOUD_API_KEY");
    let api_secret = env("CONFLUENT_CLOUD_API_SECRET");
    let catalog = env_or("CONFLUENT_ENV_ID", "CATALOG");
    let database = env_or("CONFLUENT_CLUSTER_ID", "DATABASE");
    let table = std::env::var("HEAT_TOPIC")
        .ok()
        .filter(|t| !t.is_empty())
        .unwrap_or_else(|| "heat_sensors".to_string());

    let client = Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("http client");
    let target = QueryTarget {
        client: &client,
        url: &query_url,
        api_key: &api_key,
        api_secret: &api_secret,
        catalog: &catalog,
        database: &database,
        table: &table,
        window: args.window,
    };
    let tail = Tail::spawn(
        &table,
        env("CONFLUENT_BOOTSTRAP"),
        env("CONFLUENT_KAFKA_KEY"),
        env("CONFLUENT_KAFKA_SECRET"),
    );

    // Current hot sensor, per poll: (age when the table was read, age when the answer arrived,
    // server read time minus our send time, server read time minus our receive time)
    let mut ages: VecDeque<(f64, f64, f64, f64)> = VecDeque::new();
    let mut query_times: VecDeque<f64> = VecDeque::new();
    let mut polls: u64 = 0;
    let mut failures: u64 = 0;
    let mut out = std::io::stdout();
    let _ = write!(out, "\x1b[2J");
    let _ = out.flush();

    let running = Arc::new(AtomicBool::new(true));
    {
        let running = running.clone();
        let _ = ctrlc::set_handler(move || running.store(false, Ordering::SeqCst));
    }

    loop {
        if !running.load(Ordering::SeqCst) {
            let _ = writeln!(out, "\nstopped");
            let _ = out.flush();
            return;
        }
        polls += 1;
        let answer = query(&target);
        let received = Utc::now();
        let received_ms = received.timestamp_millis();
        let (seen, newest_commit_ms, wrong_stamp_type) = {
            let st = tail.state.lock().unwrap();
            (st.seen, st.newest_commit_ms, st.wrong_stamp_type)
        };
        let mut lines = vec![
            format!("{BOLD}== HEAT RACE WATCHER  <-  Lightning Table {table}{RESET}"),
            format!(
                "   5 hottest sensors over the last {} s of event time. Ctrl-C to stop.",
                args.window
            ),
            format!("   poll {polls}   failed polls {failures}   now {} UTC", hms(received)),
            format!(
                "   kafka tail: {} records, newest commit stamp {} ms ago",
                thousands(seen),
                received_ms - newest_commit_ms
            ),
            String::new(),
        ];
        if wrong_stamp_type {
            lines.push(format!(
                "   {YELLOW}topic is not LogAppendTime: set message.timestamp.type=LogAppendTime{RESET}"
            ));
        }
        match answer {
            None => {
                failures += 1;
                lines.push(format!("   {YELLOW}query failed, trying again{RESET}"));
            }
            Some(a) => {
                query_times.push_back(a.query_ms);
                if query_times.len() > AGES_KEEP {
                    query_times.pop_front();
                }
                let rows = a.result["data"].as_array().cloned().unwrap_or_default();
                let query_times_v: Vec<f64> = query_times.iter().copied().collect();
                lines.push(format!(
                    "   {:<3}{:<8}{:>7}  {:<13}{:<13}{:>11}{:>10}{:>8}   (ms)",
                    "#", "SENSOR", "PEAK_C", "EVENT_TS", "COMMITTED", "FEED>KAFKA", "KAFKA>LT", "TOTAL"
                ));
                if rows.is_empty() {
                    ages.clear();
                    lines.push(format!(
                        "   {DIM}(no readings in the window: is the feeder running?){RESET}"
                    ));
                }
                for (rank, row) in rows.iter().enumerate() {
                    let rank = (rank + 1) as u64;
                    let sid = row_get(row, 0).as_str().unwrap_or("");
                    let peak = json_f64(row_get(row, 1)).unwrap_or(0.0);
                    let event: DateTime<Utc> = match row_get(row, 2).as_str().and_then(parse_ts) {
                        Some(t) => t,
                        None => continue, // Python would crash on an unparseable row
                    };
                    let event_ms = event.timestamp_millis();
                    let committed = tail
                        .state
                        .lock()
                        .unwrap()
                        .committed_ms
                        .get(&(sid.to_string(), event_ms))
                        .copied();
                    let commit_cols = match committed {
                        // Lightning showed it before the Kafka tail consumer delivered it
                        None => format!("{:<13}{:>11}{:>10}", "(tail late)", "-", "-"),
                        Some(c) => format!(
                            "{:<13}{:>11}{:>10}",
                            hhmmss_ms(c),
                            c - event_ms,
                            received_ms - c
                        ),
                    };
                    let row_line = format!(
                        "   {rank:<3}{sid:<8}{peak:>7.2}  {:<13}{commit_cols}{:>8}",
                        hms(event),
                        received_ms - event_ms
                    );
                    if rank == 1 {
                        lines.push(format!("{RED}{row_line}{RESET}"));
                    } else {
                        lines.push(row_line);
                    }
                }
                // Data age: the newest reading among sensors that are hot. The previous hot sensor
                // stays in the list for up to one window with a stale reading, so rank 1 alone
                // would overstate the age.
                let hot_event_ms: Vec<i64> = rows
                    .iter()
                    .filter(|r| json_f64(row_get(r, 1)).unwrap_or(0.0) >= HOT_C)
                    .filter_map(|r| {
                        row_get(r, 2)
                            .as_str()
                            .and_then(parse_ts)
                            .map(|t| t.timestamp_millis())
                    })
                    .collect();
                if !hot_event_ms.is_empty() {
                    let newest_ms = *hot_event_ms.iter().max().unwrap();
                    // Skip the poll if the server's read_ts is missing or unparseable: a
                    // nonsense age would poison every summary statistic.
                    if let Some(read_t) = row_get(&rows[0], 5).as_str().and_then(parse_ts) {
                        let read_ms = read_t.timestamp_millis() as f64;
                        // (age when the table was read, age when the answer arrived, server read
                        // time minus our send time, server read time minus our receive time). The
                        // last two bound the server clock offset.
                        ages.push_back((
                            read_ms - newest_ms as f64,
                            received_ms as f64 - newest_ms as f64,
                            read_ms - a.sent_ms,
                            read_ms - received_ms as f64,
                        ));
                        if ages.len() > AGES_KEEP {
                            ages.pop_front();
                        }
                    }
                }
                if !ages.is_empty() {
                    let at_read: Vec<f64> = ages.iter().map(|a| a.0).collect();
                    let at_answer: Vec<f64> = ages.iter().map(|a| a.1).collect();
                    // The server read the table after we sent the request and before the answer
                    // arrived, in our time. So (server clock - ours) is at least read - received
                    // and at most read - sent, for every poll. The tightest bounds over all polls
                    // are the best we can say without a shared reference clock.
                    let offset_low = ages.iter().map(|a| a.3).fold(f64::NEG_INFINITY, f64::max);
                    let offset_high = ages.iter().map(|a| a.2).fold(f64::INFINITY, f64::min);
                    let offset_mid = (offset_low + offset_high) / 2.0;
                    let offset_pm = (offset_high - offset_low) / 2.0;
                    lines.push(String::new());
                    lines.push(format!(
                        "   {BOLD}SUMMARY, current hot sensor, last {} polls{RESET}",
                        ages.len()
                    ));
                    lines.push(format!(
                        "     a) data the query works on is      avg {:>5.0} ms      {DIM}min {:.0}, max {:.0}: reading's timestamp to the server's clock when it read the table{RESET}",
                        mean(&at_read),
                        at_read.iter().cloned().fold(f64::INFINITY, f64::min),
                        at_read.iter().cloned().fold(f64::NEG_INFINITY, f64::max)
                    ));
                    lines.push(format!(
                        "     b) the query call takes            avg {:>5.0} ms      {DIM}max {:.0}: we send the request until the answer arrives{RESET}",
                        mean(&query_times_v),
                        query_times.iter().cloned().fold(f64::NEG_INFINITY, f64::max)
                    ));
                    lines.push(format!(
                        "     c) the answer is behind reality by avg {:>5.0} ms      {DIM}min {:.0}, max {:.0}: reading's timestamp to the answer arriving here{RESET}",
                        mean(&at_answer),
                        at_answer.iter().cloned().fold(f64::INFINITY, f64::min),
                        at_answer.iter().cloned().fold(f64::NEG_INFINITY, f64::max)
                    ));
                    lines.push(String::new());
                    lines.push(format!(
                        "     server clock minus ours is between {offset_low:.0} and {offset_high:.0} ms  (best guess {offset_mid:+.0} ± {offset_pm:.0})"
                    ));
                    lines.push(format!(
                        "     a) corrected for that guess:       avg {:>5.0} ± {offset_pm:.0} ms      {DIM}c needs no correction: it only uses our own clock{RESET}",
                        mean(&at_read) - offset_mid
                    ));
                }
                if seen == 0 {
                    lines.push(String::new());
                    lines.push(format!(
                        "   {DIM}kafka tail connecting, waiting for new records...{RESET}"
                    ));
                }
                let avg_q = mean(&query_times_v);
                let max_q = query_times.iter().cloned().fold(f64::NEG_INFINITY, f64::max);
                let retries = if a.attempts > 1 {
                    format!(" ({:.0} ms lost to retries)", a.retry_ms)
                } else {
                    String::new()
                };
                lines.push(String::new());
                lines.push(format!(
                    "   QUERY call:  last {:>5.0} ms   avg {:>5.0}   max {max_q:.0} ms   attempts this poll {}{retries}   pause between polls {:.0} ms",
                    a.query_ms,
                    avg_q,
                    a.attempts,
                    args.interval * 1000.0
                ));
            }
        }
        let _ = write!(
            out,
            "\x1b[H{}\n\x1b[J",
            lines.iter().map(|l| format!("{l}\x1b[K")).collect::<Vec<_>>().join("\n")
        );
        let _ = out.flush();
        if args.interval > 0.0 {
            thread::sleep(Duration::from_secs_f64(args.interval));
        }
    }
}
