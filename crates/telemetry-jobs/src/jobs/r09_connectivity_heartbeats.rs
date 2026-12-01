//! R09 connectivity_heartbeats: heartbeat counts per vehicle and UTC hour.
//! Port of `demo.telemetry.jobs.R09ConnectivityHeartbeats`.

use std::collections::BTreeMap;

use telemetry_core::{dedupe, of_type, row, Consumer, Event, Job, Row};

pub struct R09;
pub static JOB: R09 = R09;

/// Spark `concat(substring(event_time, 1, 13), ":00:00Z")`: the first 13 characters, or the whole
/// string when shorter, so an unparseable time still forms its own bucket instead of being dropped.
fn hour(event_time: &str) -> String {
    let end = event_time
        .char_indices()
        .nth(13)
        .map_or(event_time.len(), |(i, _)| i);
    format!("{}:00:00Z", &event_time[..end])
}

impl Job for R09 {
    fn id(&self) -> &'static str {
        "R09"
    }
    fn name(&self) -> &'static str {
        "connectivity_heartbeats"
    }
    fn consumer(&self) -> Consumer {
        Consumer::Service
    }

    fn run(&self, events: &[Event]) -> Vec<Row> {
        let mut hours: BTreeMap<(&str, String), usize> = BTreeMap::new();
        for e in dedupe(of_type(events, &["heartbeat"])) {
            *hours
                .entry((e.vehicle_id.as_str(), hour(&e.event_time)))
                .or_default() += 1;
        }
        hours
            .into_iter()
            .map(|((vehicle, hour), n)| {
                row! {
                    "vehicle_id" => vehicle,
                    "hour" => hour,
                    "heartbeats" => n,
                }
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn hb(id: &str, time: &str, seq: i64) -> Event {
        serde_json::from_value(json!({
            "event_id": id, "vehicle_id": "SYN-T-V001", "event_type": "heartbeat",
            "event_time": time, "seq": seq, "payload": {}
        }))
        .unwrap()
    }

    #[test]
    fn redelivered_heartbeat_counts_once() {
        let events = vec![
            hb("e1", "2026-11-02T08:01:00Z", 1),
            hb("e1", "2026-11-02T08:01:00Z", 1),
            hb("e2", "2026-11-02T08:59:59Z", 2),
            hb("e3", "2026-11-02T09:00:00Z", 3),
        ];
        let rows = JOB.run(&events);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["hour"], "2026-11-02T08:00:00Z");
        assert_eq!(rows[0]["heartbeats"], 2);
        assert_eq!(rows[1]["heartbeats"], 1);
    }

    #[test]
    fn short_time_keeps_whole_prefix() {
        assert_eq!(hour("bad"), "bad:00:00Z");
    }
}
