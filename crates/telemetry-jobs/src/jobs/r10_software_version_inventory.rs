//! R10 software_version_inventory: vehicles per currently reported software version.
//! Port of `demo.telemetry.jobs.R10SoftwareVersionInventory`.

use std::collections::BTreeMap;

use telemetry_core::{dedupe, latest_by, of_type, row, Consumer, Event, Job, Row};

pub struct R10;
pub static JOB: R10 = R10;

impl Job for R10 {
    fn id(&self) -> &'static str {
        "R10"
    }
    fn name(&self) -> &'static str {
        "software_version_inventory"
    }
    fn consumer(&self) -> Consumer {
        Consumer::Ota
    }

    fn run(&self, events: &[Event]) -> Vec<Row> {
        // Spark drops null versions before picking the latest report, so they never mask a real one.
        let reports = dedupe(of_type(events, &["software_version"]))
            .into_iter()
            .filter(|e| e.payload.version.is_some());
        let mut vehicles: BTreeMap<&str, usize> = BTreeMap::new();
        for e in latest_by(reports, |e| e.vehicle_id.clone()).into_values() {
            *vehicles
                .entry(e.payload.version.as_deref().unwrap())
                .or_default() += 1;
        }
        vehicles
            .into_iter()
            .map(|(version, n)| row! { "version" => version, "vehicles" => n })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn report(id: &str, vehicle: &str, minute: u32, seq: i64, version: Option<&str>) -> Event {
        serde_json::from_value(json!({
            "event_id": id, "vehicle_id": vehicle, "event_type": "software_version",
            "event_time": format!("2026-11-02T08:{minute:02}:00Z"), "seq": seq,
            "payload": {"version": version}
        }))
        .unwrap()
    }

    #[test]
    fn late_older_report_does_not_override_newer() {
        let events = vec![
            report("e1", "V1", 0, 1, Some("2.3.9")),
            report("e2", "V1", 30, 2, Some("2.4.1")),
            report("e3", "V1", 10, 3, Some("2.2.0")),
        ];
        let rows = JOB.run(&events);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["version"], "2.4.1");
        assert_eq!(rows[0]["vehicles"], 1);
    }

    #[test]
    fn null_version_does_not_mask_latest_known_version() {
        let events = vec![
            report("e1", "V1", 0, 1, Some("2.3.9")),
            report("e2", "V1", 30, 2, None),
        ];
        assert_eq!(JOB.run(&events)[0]["version"], "2.3.9");
    }

    #[test]
    fn redelivered_reports_count_vehicle_once() {
        let events = vec![
            report("e1", "V1", 0, 1, Some("2.5.0")),
            report("e1", "V1", 0, 1, Some("2.5.0")),
            report("e2", "V2", 0, 1, Some("2.5.0")),
        ];
        assert_eq!(JOB.run(&events)[0]["vehicles"], 2);
    }
}
