//! Kafka adapter: bounded replay of `telemetry.raw.v1` through ported jobs into isolated shadow topics.
//!
//!   processor replay --bootstrap localhost:9092 --topic telemetry.raw.v1 --jobs M01 --out-prefix rust.shadow.
//!   processor serve  ... --interval-s 15          # repeat the bounded replay (staging)
//!
//! Output records use the Spark envelope: {"job","source":"rust","run_id","record"}. Rust never writes to
//! `spark.out.*`; which topic a consumer reads is decided by the router, not by this service.

mod kafka;

use std::collections::HashMap;

use anyhow::{bail, Context, Result};
use serde_json::{json, Value};
use telemetry_core::Event;

const CYCLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(300);

fn opts(args: &[String]) -> HashMap<String, String> {
    args.chunks(2)
        .filter_map(|c| match c {
            [k, v] => Some((k.trim_start_matches("--").to_string(), v.clone())),
            _ => None,
        })
        .collect()
}

/// Decodes records one at a time. Like the Spark job, which drops rows whose envelope does not parse, a
/// malformed record is skipped and counted instead of failing the whole cycle.
fn decode(raw: &[Vec<u8>]) -> (Vec<Event>, usize) {
    let events: Vec<Event> = raw
        .iter()
        .filter_map(|v| serde_json::from_slice(v).ok())
        .collect();
    let skipped = raw.len() - events.len();
    (events, skipped)
}

/// The output topic for a job, checked as a whole so no prefix and job id combination reaches `spark.*`.
fn shadow_topic(prefix: &str, job_id: &str) -> Result<String> {
    let topic = format!("{prefix}{}", job_id.to_lowercase());
    kafka::ensure_not_spark(&topic)?;
    Ok(topic)
}

async fn replay_once(o: &HashMap<String, String>) -> Result<()> {
    let bootstrap = o.get("bootstrap").context("missing --bootstrap")?;
    let topic = o
        .get("topic")
        .map(String::as_str)
        .unwrap_or("telemetry.raw.v1");
    let prefix = o
        .get("out-prefix")
        .map(String::as_str)
        .unwrap_or("rust.shadow.");
    kafka::ensure_not_spark(prefix)?;
    let run_id = o
        .get("run-id")
        .cloned()
        .unwrap_or_else(|| format!("{:x}", chrono::Utc::now().timestamp()));
    let jobs = match o.get("jobs") {
        Some(ids) => ids
            .split(',')
            .map(|id| telemetry_jobs::by_id(id).with_context(|| format!("{id} is not ported")))
            .collect::<Result<Vec<_>>>()?,
        None => telemetry_jobs::all(),
    };
    let client = kafka::connect(bootstrap).await?;
    let raw = kafka::read_bounded(&client, topic).await?;
    let (events, skipped) = decode(&raw);
    if skipped > 0 {
        eprintln!("skipped {skipped} malformed records on {topic}");
    }
    for job in jobs {
        let out_topic = shadow_topic(prefix, job.id())?;
        let values: Vec<Vec<u8>> = job
            .run(&events)
            .into_iter()
            .map(|r| json!({"job": job.id(), "source": "rust", "run_id": run_id, "record": Value::Object(r)}).to_string().into_bytes())
            .collect();
        let n = values.len();
        kafka::publish(&client, &out_topic, job.id(), values).await?;
        println!(
            "{} run={run_id} input={} topic={out_topic} records={n}",
            job.id(),
            events.len()
        );
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let o = opts(args.get(1..).unwrap_or_default());
    match args.first().map(String::as_str) {
        Some("replay") => replay_once(&o).await,
        Some("serve") => {
            let interval: u64 = o.get("interval-s").map(|s| s.parse()).transpose()?.unwrap_or(15);
            loop {
                match tokio::time::timeout(CYCLE_TIMEOUT, replay_once(&o)).await {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => eprintln!("replay failed: {e:#}"),
                    Err(_) => eprintln!("replay failed: cycle exceeded {CYCLE_TIMEOUT:?}"),
                }
                tokio::time::sleep(std::time::Duration::from_secs(interval)).await;
            }
        }
        _ => bail!("usage: processor replay|serve --bootstrap HOST:PORT [--topic T] [--jobs M01,..] [--out-prefix rust.shadow.]"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn malformed_records_are_skipped_not_fatal() {
        let ok = br#"{"event_id":"e1","vehicle_id":"SYN-M01-V001","event_type":"ota_status","event_time":"2026-11-02T08:00:00Z","seq":1,"payload":{}}"#;
        let raw = vec![
            ok.to_vec(),
            b"not json".to_vec(),
            br#"{"event_id":"x"}"#.to_vec(),
        ];
        let (events, skipped) = decode(&raw);
        assert_eq!((events.len(), skipped), (1, 2));
    }

    #[test]
    fn output_topic_can_never_be_a_spark_topic() {
        assert_eq!(
            shadow_topic("rust.shadow.", "M01").unwrap(),
            "rust.shadow.m01"
        );
        assert!(shadow_topic("", "spark.out.m01").is_err());
        assert!(shadow_topic("SPARK.", "M01").is_err());
        assert!(shadow_topic("Spark.out.", "M01").is_err());
    }
}
