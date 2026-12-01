//! R03 charger_type_normalization: raw charger labels lower-cased, stripped of non-alphanumerics, then mapped by a closed table.
//! Port of `demo.telemetry.jobs.R03ChargerTypeNormalization`.

use telemetry_core::{dedupe, of_type, row, Consumer, Event, Job, Row};

pub struct R03;
pub static JOB: R03 = R03;

impl Job for R03 {
    fn id(&self) -> &'static str {
        "R03"
    }
    fn name(&self) -> &'static str {
        "charger_type_normalization"
    }
    fn consumer(&self) -> Consumer {
        Consumer::Service
    }

    fn run(&self, events: &[Event]) -> Vec<Row> {
        dedupe(of_type(events, &["charge_session"]))
            .into_iter()
            .filter(|e| e.payload.phase.as_deref() == Some("start"))
            .filter_map(|e| {
                let raw = e.payload.charger_type.as_deref()?;
                let key: String = raw
                    .trim_matches(' ')
                    .to_lowercase()
                    .chars()
                    .filter(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
                    .collect();
                let normalized = match key.as_str() {
                    "dcfast" | "dcfc" | "ccs" | "ccs1" | "nacs" | "supercharger" => "DCFC",
                    "l2" | "level2" | "j1772" => "L2",
                    "l1" | "level1" | "120v" | "walloutlet" => "L1",
                    _ => "UNKNOWN",
                };
                Some(row! {
                    "event_id" => &e.event_id,
                    "vehicle_id" => &e.vehicle_id,
                    "session_id" => &e.payload.session_id,
                    "charger_type" => normalized,
                    "raw_charger_type" => raw,
                })
            })
            .collect()
    }
}
