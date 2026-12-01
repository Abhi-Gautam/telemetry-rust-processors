//! H08 fleet_cohort_routing: latest cohort per vehicle reporting a software version; employee -> ring0, beta -> ring1, anything else or none -> ring2.
//! Port of `demo.telemetry.jobs.H08FleetCohortRouting`.
//! OWNER DECISION (Release management owner): name the required release owner per ring.

use std::collections::BTreeSet;

use telemetry_core::{dedupe, latest_by, of_type, row, Consumer, Event, Job, Row};

pub struct H08;
pub static JOB: H08 = H08;

impl Job for H08 {
    fn id(&self) -> &'static str {
        "H08"
    }
    fn name(&self) -> &'static str {
        "fleet_cohort_routing"
    }
    fn consumer(&self) -> Consumer {
        Consumer::Ota
    }

    fn run(&self, events: &[Event]) -> Vec<Row> {
        let vehicles: BTreeSet<&str> = dedupe(of_type(events, &["software_version"]))
            .into_iter()
            .map(|e| e.vehicle_id.as_str())
            .collect();
        let cohort_events = dedupe(of_type(events, &["cohort"]))
            .into_iter()
            .filter(|e| e.payload.cohort.is_some());
        let cohorts = latest_by(cohort_events, |e: &Event| e.vehicle_id.clone());
        vehicles
            .into_iter()
            .map(|v| {
                let cohort = cohorts.get(v).and_then(|e| e.payload.cohort.as_deref());
                let ring = match cohort {
                    Some("employee") => "ring0",
                    Some("beta") => "ring1",
                    _ => "ring2",
                };
                row! { "vehicle_id" => v, "cohort" => cohort, "ring" => ring }
            })
            .collect()
    }
}
