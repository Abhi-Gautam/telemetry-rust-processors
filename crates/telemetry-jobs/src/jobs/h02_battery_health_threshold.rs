//! H02 battery_health_threshold: warranty_review on the latest state-of-health reading when soh_pct < 70.0 (strict).
//! Port of `demo.telemetry.jobs.H02BatteryHealthThreshold`.
//! OWNER DECISION (Warranty policy owner): confirm the warranty cutoff and whether it is inclusive.

use telemetry_core::{dedupe, latest_by, of_type, row, Consumer, Event, Job, Row};

pub struct H02;
pub static JOB: H02 = H02;

impl Job for H02 {
    fn id(&self) -> &'static str {
        "H02"
    }
    fn name(&self) -> &'static str {
        "battery_health_threshold"
    }
    fn consumer(&self) -> Consumer {
        Consumer::Warranty
    }

    fn run(&self, events: &[Event]) -> Vec<Row> {
        let readings = dedupe(of_type(events, &["battery_health"]))
            .into_iter()
            .filter(|e| e.payload.soh_pct.is_some());
        latest_by(readings, |e: &Event| e.vehicle_id.clone())
            .into_values()
            .map(|e| {
                let soh = e.payload.soh_pct.unwrap_or_default();
                row! {
                    "vehicle_id" => &e.vehicle_id,
                    "soh_pct" => soh,
                    "measured_at" => &e.event_time,
                    "warranty_review" => soh < 70.0,
                }
            })
            .collect()
    }
}
