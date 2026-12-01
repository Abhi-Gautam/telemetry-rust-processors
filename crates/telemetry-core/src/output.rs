use std::io::BufRead;

use anyhow::Context;
use serde_json::{Map, Value};

use crate::Event;

/// One output record. Keys keep insertion order; `None` values are dropped like Spark `toJSON`.
pub type Row = Map<String, Value>;

/// Build a [`Row`]: `row! { "vehicle_id" => v, "energy_wh" => Some(1.0) }`. `None` fields are omitted.
#[macro_export]
macro_rules! row {
    ($($k:expr => $v:expr),* $(,)?) => {{
        let mut m = $crate::Row::new();
        $( let v = ::serde_json::to_value($v).expect("serializable");
           if !v.is_null() { m.insert($k.to_string(), v); } )*
        m
    }};
}

pub fn read_events(reader: impl BufRead) -> anyhow::Result<Vec<Event>> {
    reader
        .lines()
        .enumerate()
        .filter(|(_, l)| l.as_ref().map(|l| !l.trim().is_empty()).unwrap_or(true))
        .map(|(i, l)| serde_json::from_str(&l?).with_context(|| format!("line {}", i + 1)))
        .collect()
}

/// Sorted JSON lines, the same shape `IO.writeJsonLines` produces on the Spark side.
pub fn rows_to_jsonl(rows: &[Row]) -> String {
    let mut lines: Vec<String> = rows
        .iter()
        .map(|r| Value::Object(r.clone()).to_string())
        .collect();
    lines.sort();
    lines.iter().map(|l| format!("{l}\n")).collect()
}
