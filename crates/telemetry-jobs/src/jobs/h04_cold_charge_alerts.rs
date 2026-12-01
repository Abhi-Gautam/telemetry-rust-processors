//! H04 cold_charge_alerts: alert on charge session start when ambient_temp_c <= -10.0 (inclusive), for any charger type.
//! Port of `demo.telemetry.jobs.H04ColdChargeAlerts`.
//! OWNER DECISION (Customer experience owner): approve the customer-facing threshold.

use telemetry_core::{dedupe, of_type, row, Consumer, Event, Job, Row};

pub struct H04;
pub static JOB: H04 = H04;

impl Job for H04 {
    fn id(&self) -> &'static str {
        "H04"
    }
    fn name(&self) -> &'static str {
        "cold_charge_alerts"
    }
    fn consumer(&self) -> Consumer {
        Consumer::Service
    }

    fn run(&self, events: &[Event]) -> Vec<Row> {
        dedupe(of_type(events, &["charge_session"]))
            .into_iter()
            .filter(|e| e.payload.phase.as_deref() == Some("start"))
            .filter_map(|e| {
                let temp = e.payload.ambient_temp_c.filter(|t| *t <= -10.0)?;
                Some(row! {
                    "event_id" => &e.event_id,
                    "vehicle_id" => &e.vehicle_id,
                    "session_id" => &e.payload.session_id,
                    "ambient_temp_c" => temp,
                })
            })
            .collect()
    }
}
