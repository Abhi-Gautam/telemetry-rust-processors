//! M01 OTA campaign status: latest status per vehicle and campaign, plus distinct successful completions.
//! Port of `demo.telemetry.jobs.M01OtaCampaignStatus`.

use std::collections::{BTreeMap, BTreeSet};

use telemetry_core::{dedupe, latest_by, of_type, row, Consumer, Event, Job, Row};

pub struct M01;
pub static JOB: M01 = M01;

impl Job for M01 {
    fn id(&self) -> &'static str {
        "M01"
    }
    fn name(&self) -> &'static str {
        "ota_campaign_status"
    }
    fn consumer(&self) -> Consumer {
        Consumer::Ota
    }

    fn run(&self, events: &[Event]) -> Vec<Row> {
        // Spark's final inner join on campaign_id drops events without one.
        let ota: Vec<&Event> = dedupe(of_type(events, &["ota_status"]))
            .into_iter()
            .filter(|e| e.payload.campaign_id.is_some())
            .collect();
        let key = |e: &Event| (e.vehicle_id.clone(), e.payload.campaign_id.clone());
        let mut completions: BTreeMap<_, BTreeSet<&str>> = BTreeMap::new();
        for e in &ota {
            let ids = completions.entry(key(e)).or_default();
            if e.payload.status.as_deref() == Some("succeeded") {
                ids.insert(&e.event_id);
            }
        }
        latest_by(ota.iter().copied(), key)
            .into_iter()
            .map(|(k, e)| {
                row! {
                    "vehicle_id" => &e.vehicle_id,
                    "campaign_id" => &e.payload.campaign_id,
                    "status" => &e.payload.status,
                    "status_time" => &e.event_time,
                    "completions" => completions[&k].len(),
                }
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn ota(id: &str, minute: u32, seq: i64, status: &str) -> Event {
        serde_json::from_value(json!({
            "event_id": id, "vehicle_id": "SYN-T-V001", "event_type": "ota_status",
            "event_time": format!("2026-11-02T08:{minute:02}:00Z"), "seq": seq,
            "payload": {"campaign_id": "ota-1", "status": status}
        }))
        .unwrap()
    }

    #[test]
    fn late_older_started_does_not_override_succeeded() {
        let events = vec![
            ota("e1", 0, 1, "started"),
            ota("e2", 9, 3, "succeeded"),
            ota("e0", 1, 2, "started"),
        ];
        let rows = JOB.run(&events);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["status"], "succeeded");
        assert_eq!(rows[0]["status_time"], "2026-11-02T08:09:00Z");
    }

    #[test]
    fn redelivered_completion_counts_once() {
        let events = vec![
            ota("e1", 0, 1, "started"),
            ota("e2", 9, 2, "succeeded"),
            ota("e2", 9, 2, "succeeded"),
        ];
        assert_eq!(JOB.run(&events)[0]["completions"], 1);
    }

    #[test]
    fn events_without_campaign_are_dropped() {
        let mut orphan = ota("e9", 5, 1, "started");
        orphan.payload.campaign_id = None;
        assert!(JOB.run(&[orphan]).is_empty());
    }

    #[test]
    fn unparseable_time_ranks_below_valid_times() {
        let mut bad = ota("e3", 30, 9, "failed");
        bad.event_time = "not-a-time".into();
        let rows = JOB.run(&[ota("e1", 0, 1, "started"), bad]);
        assert_eq!(rows[0]["status"], "started");
    }
}
