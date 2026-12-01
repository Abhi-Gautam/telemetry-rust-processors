//! H05 maintenance_interval: on the latest maintenance reading, km_since_service >= 20000 is service_due, >= 19000 due_soon, else ok.
//! Port of `demo.telemetry.jobs.H05MaintenanceInterval`.
//! OWNER DECISION (Service policy owner): confirm interval and due-soon margin.

use telemetry_core::{dedupe, latest_by, of_type, round_half_up, row, Consumer, Event, Job, Row};

pub struct H05;
pub static JOB: H05 = H05;

impl Job for H05 {
    fn id(&self) -> &'static str {
        "H05"
    }
    fn name(&self) -> &'static str {
        "maintenance_interval"
    }
    fn consumer(&self) -> Consumer {
        Consumer::Service
    }

    fn run(&self, events: &[Event]) -> Vec<Row> {
        let readings = dedupe(of_type(events, &["maintenance"]))
            .into_iter()
            .filter(|e| e.payload.odometer_km.is_some() && e.payload.last_service_km.is_some());
        latest_by(readings, |e: &Event| e.vehicle_id.clone())
            .into_values()
            .map(|e| {
                let since = e.payload.odometer_km.unwrap_or_default()
                    - e.payload.last_service_km.unwrap_or_default();
                let status = if since >= 20000.0 {
                    "service_due"
                } else if since >= 19000.0 {
                    "due_soon"
                } else {
                    "ok"
                };
                row! {
                    "vehicle_id" => &e.vehicle_id,
                    "km_since_service" => round_half_up(since, 1),
                    "status" => status,
                }
            })
            .collect()
    }
}
