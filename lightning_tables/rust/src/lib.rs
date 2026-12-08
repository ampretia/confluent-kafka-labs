//! Shared helpers for the heat race feeder (`feed`) and watcher (`watch`), Rust ports of
//! feed.py / watch.py. Configuration comes from .env (loaded by the justfile).

use std::sync::OnceLock;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use chrono::{DateTime, Utc};

pub const RESET: &str = "\x1b[0m";
pub const DIM: &str = "\x1b[2m";
pub const RED: &str = "\x1b[1;31m";
pub const YELLOW: &str = "\x1b[33m";
pub const BOLD: &str = "\x1b[1m";

/// Required environment variable, mirroring Python's `env()` helper.
pub fn env(name: &str) -> String {
    match std::env::var(name) {
        Ok(v) if !v.is_empty() => v,
        _ => {
            eprintln!("missing environment variable {name}: set it in .env (see .env.example)");
            std::process::exit(1);
        }
    }
}

/// Required environment variable with a fallback name, mirroring Python's `env(name, fallback)`.
pub fn env_or(name: &str, fallback: &str) -> String {
    match std::env::var(name) {
        Ok(v) if !v.is_empty() => v,
        _ => match std::env::var(fallback) {
            Ok(v) if !v.is_empty() => v,
            _ => {
                eprintln!(
                    "missing environment variable {name} (or {fallback}): set it in .env (see .env.example)"
                );
                std::process::exit(1);
            }
        },
    }
}

/// "1234567" -> "1,234,567", matching Python's `{n:,}`.
pub fn thousands(n: u64) -> String {
    let s = n.to_string();
    let len = s.len();
    let mut out = String::with_capacity(len + len / 3);
    for (i, c) in s.chars().enumerate() {
        if i > 0 && (len - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

/// Monotonic seconds since process start, standing in for Python's `time.monotonic()`.
pub fn mono() -> f64 {
    static START: OnceLock<Instant> = OnceLock::new();
    START.get_or_init(Instant::now).elapsed().as_secs_f64()
}

/// Wall-clock milliseconds since the Unix epoch (Python: `time.time_ns() // 1_000_000`).
pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Milliseconds -> "HH:MM:SS.mmm" in UTC (Python: `hhmmss_ms`).
pub fn hhmmss_ms(ms: i64) -> String {
    match DateTime::from_timestamp_millis(ms) {
        Some(t) => t.format("%H:%M:%S%.3f").to_string(),
        None => "??:??.???".to_string(),
    }
}

/// Datetime -> "HH:MM:SS.mmm" in UTC (Python: `hms`).
pub fn hms(t: DateTime<Utc>) -> String {
    t.format("%H:%M:%S%.3f").to_string()
}

/// Parses '2026-12-04 13:07:15.019000+00' -> aware datetime in UTC (Python: `parse_ts`).
/// Accepts the offset-hours-only form the query API returns for `event_ts`, the
/// offset-less form it returns for `CURRENT_TIMESTAMP` (assumed UTC), and full
/// offsets, which are converted to UTC.
pub fn parse_ts(text: &str) -> Option<DateTime<Utc>> {
    let owned;
    let s = if text.ends_with("+00") {
        owned = format!("{text}:00");
        &owned
    } else {
        text
    };
    if let Ok(d) = DateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f%:z") {
        return Some(d.with_timezone(&Utc));
    }
    chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f")
        .ok()
        .map(|n| n.and_utc())
}

pub fn mean(v: &[f64]) -> f64 {
    if v.is_empty() {
        0.0
    } else {
        v.iter().sum::<f64>() / v.len() as f64
    }
}

/// Python `statistics.median`: average of the two middle values for even lengths.
pub fn median(v: &[f64]) -> f64 {
    let mut s = v.to_vec();
    if s.is_empty() {
        return 0.0;
    }
    s.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let n = s.len();
    if n % 2 == 1 {
        s[n / 2]
    } else {
        (s[n / 2 - 1] + s[n / 2]) / 2.0
    }
}

/// JSON number-or-string -> f64, mirroring Python's `float(peak)` tolerance.
pub fn json_f64(v: &serde_json::Value) -> Option<f64> {
    v.as_f64()
        .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
}

/// Zigzag varint as used by Avro long. Returns (value, next position).
fn read_varint(buf: &[u8], pos: &mut usize) -> Option<i64> {
    let mut shift: u32 = 0;
    let mut acc: u64 = 0;
    loop {
        let b = *buf.get(*pos)?;
        *pos += 1;
        acc |= u64::from(b & 0x7f) << shift;
        if b & 0x80 == 0 {
            return Some(((acc >> 1) as i64) ^ -((acc & 1) as i64));
        }
        shift += 7;
        if shift > 63 {
            return None;
        }
    }
}

/// Confluent Avro wire format: magic 0, 4-byte schema id, then sensor_id, seq,
/// event_ts (ms), temp_c (double). The key is (sensor_id, event_ts), not seq:
/// seq restarts when the feeder restarts and clashes if two feeders run.
pub fn decode_reading(payload: &[u8]) -> Option<(String, i64)> {
    if payload.len() < 6 || payload[0] != 0 {
        return None;
    }
    let mut pos = 5usize;
    let len = read_varint(payload, &mut pos)? as usize;
    if len > payload.len() - pos {
        return None;
    }
    let sensor = std::str::from_utf8(&payload[pos..pos + len]).ok()?.to_string();
    pos += len;
    let _seq = read_varint(payload, &mut pos)?;
    let event_ms = read_varint(payload, &mut pos)?;
    Some((sensor, event_ms))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn thousands_matches_python() {
        assert_eq!(thousands(0), "0");
        assert_eq!(thousands(999), "999");
        assert_eq!(thousands(1000), "1,000");
        assert_eq!(thousands(1234567), "1,234,567");
    }

    #[test]
    fn varint_decodes_avro_long() {
        // Confluent wire header (magic 0, schema id 1), string "S-01" (zigzag len 4 -> 8),
        // long seq=7 (zigzag 14), long event_ts=1000 (zigzag 2000 -> varint 0xd0 0x0f), double.
        let mut payload = vec![0u8, 0, 0, 0, 1, 8];
        payload.extend_from_slice(b"S-01");
        payload.push(14);
        payload.extend_from_slice(&[0xd0, 0x0f]);
        payload.extend_from_slice(&42.5f64.to_le_bytes());
        assert_eq!(decode_reading(&payload), Some(("S-01".to_string(), 1000)));
    }

    #[test]
    fn varint_rejects_garbage() {
        assert_eq!(decode_reading(&[0, 0, 0, 0, 1]), None);
        assert_eq!(decode_reading(&[1, 0, 0, 0, 1, 8, b'x']), None);
    }

    #[test]
    fn parse_ts_handles_query_api_format() {
        let t = parse_ts("2026-12-04 13:07:15.019000+00").expect("parses");
        assert_eq!(hms(t), "13:07:15.019");
        // read_ts (CURRENT_TIMESTAMP) arrives without an offset; Python treats it as UTC.
        let t = parse_ts("2026-12-04 13:07:15.019000").expect("parses naive");
        assert_eq!(hms(t), "13:07:15.019");
        // Full offsets are accepted and converted, not discarded.
        let t = parse_ts("2026-12-04 13:07:15.019000+00:00").expect("parses full offset");
        assert_eq!(hms(t), "13:07:15.019");
        let t = parse_ts("2026-12-04 15:07:15.019000+02:00").expect("parses nonzero offset");
        assert_eq!(hms(t), "13:07:15.019");
        assert!(parse_ts("not a timestamp").is_none());
    }

    #[test]
    fn median_matches_python() {
        assert_eq!(median(&[]), 0.0);
        assert_eq!(median(&[3.0, 1.0, 2.0]), 2.0);
        assert_eq!(median(&[4.0, 1.0, 3.0, 2.0]), 2.5);
    }
}
