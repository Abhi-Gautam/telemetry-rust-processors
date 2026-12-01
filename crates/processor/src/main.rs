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

fn opts(args: &[String]) -> HashMap<String, String> {
    args.chunks(2)
        .filter_map(|c| match c {
            [k, v] => Some((k.trim_start_matches("--").to_string(), v.clone())),
            _ => None,
        })
        .collect()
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
    if prefix.starts_with("spark.") {
        bail!("refusing to write Rust output to Spark topics ({prefix})");
    }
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
    let events: Vec<Event> = raw
        .iter()
        .map(|v| serde_json::from_slice(v))
        .collect::<Result<_, _>>()?;
    for job in jobs {
        let out_topic = format!("{prefix}{}", job.id().to_lowercase());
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
                if let Err(e) = replay_once(&o).await {
                    eprintln!("replay failed: {e:#}");
                }
                tokio::time::sleep(std::time::Duration::from_secs(interval)).await;
            }
        }
        _ => bail!("usage: processor replay|serve --bootstrap HOST:PORT [--topic T] [--jobs M01,..] [--out-prefix rust.shadow.]"),
    }
}
