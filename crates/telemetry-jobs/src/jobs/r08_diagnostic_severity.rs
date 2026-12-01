//! R08 diagnostic_severity: catalogued DTC severity mapping; codes outside the catalog are `uncatalogued`.
//! Port of `demo.telemetry.jobs.R08DiagnosticSeverity`.

use telemetry_core::{dedupe, of_type, row, Consumer, Event, Job, Row};

const CATALOG: [(&str, &str); 5] = [
    ("P0A80", "critical"),
    ("P0AFA", "high"),
    ("U0100", "high"),
    ("C0035", "medium"),
    ("B1000", "low"),
];

pub struct R08;
pub static JOB: R08 = R08;

impl Job for R08 {
    fn id(&self) -> &'static str {
        "R08"
    }
    fn name(&self) -> &'static str {
        "diagnostic_severity"
    }
    fn consumer(&self) -> Consumer {
        Consumer::Service
    }

    fn run(&self, events: &[Event]) -> Vec<Row> {
        // Only `payload.dtc_code` is read; legacy `payload.dtc` events have a null dtc_code and are dropped.
        dedupe(of_type(events, &["diagnostic"]))
            .into_iter()
            .filter_map(|e| {
                let code = e.payload.dtc_code.as_deref()?;
                // Exact, case-sensitive match, as Spark's `===` lookup.
                let severity = CATALOG
                    .iter()
                    .find(|(k, _)| *k == code)
                    .map_or("uncatalogued", |(_, v)| v);
                Some(row! {
                    "event_id" => &e.event_id,
                    "vehicle_id" => &e.vehicle_id,
                    "dtc_code" => code,
                    "severity" => severity,
                })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn diag(id: &str, payload: serde_json::Value) -> Event {
        serde_json::from_value(json!({
            "event_id": id, "vehicle_id": "SYN-T-V001", "event_type": "diagnostic",
            "event_time": "2026-11-02T08:00:00Z", "seq": 1, "payload": payload
        }))
        .unwrap()
    }

    #[test]
    fn maps_catalogued_and_uncatalogued_codes() {
        let rows = JOB.run(&[
            diag("e1", json!({"dtc_code": "P0A80"})),
            diag("e2", json!({"dtc_code": "P0420"})),
            diag("e3", json!({"dtc_code": "p0a80"})),
        ]);
        let sev: Vec<_> = rows.iter().map(|r| r["severity"].clone()).collect();
        assert_eq!(sev, vec!["critical", "uncatalogued", "uncatalogued"]);
    }

    #[test]
    fn events_without_dtc_code_are_dropped() {
        assert!(JOB.run(&[diag("e1", json!({"dtc": "P0A80"}))]).is_empty());
    }

    #[test]
    fn redelivered_event_emits_once() {
        let e = diag("e1", json!({"dtc_code": "B1000"}));
        assert_eq!(JOB.run(&[e.clone(), e]).len(), 1);
    }
}
