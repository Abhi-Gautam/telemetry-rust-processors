//! H07 coarse_region_aggregation: distinct vehicles per 1-degree region and UTC day; regions with fewer than 3 vehicles are suppressed. Raw coordinates never leave this job.
//! Port of `demo.telemetry.jobs.H07CoarseRegionAggregation`.
//! OWNER DECISION (Privacy officer): approve grid size, k=3 suppression and retention of the aggregate.

use std::collections::{BTreeMap, BTreeSet};

use telemetry_core::{dedupe, of_type, row, Consumer, Event, Job, Row};

const MIN_VEHICLES: usize = 3;

pub struct H07;
pub static JOB: H07 = H07;

impl Job for H07 {
    fn id(&self) -> &'static str {
        "H07"
    }
    fn name(&self) -> &'static str {
        "coarse_region_aggregation"
    }
    fn consumer(&self) -> Consumer {
        Consumer::Service
    }

    fn run(&self, events: &[Event]) -> Vec<Row> {
        let mut regions: BTreeMap<(String, &str), BTreeSet<&str>> = BTreeMap::new();
        for e in dedupe(of_type(events, &["location"])) {
            if let (Some(lat), Some(lon)) = (e.payload.lat, e.payload.lon) {
                let region = format!("{}:{}", lat.floor() as i64, lon.floor() as i64);
                let day = e.event_time.get(..10).unwrap_or(&e.event_time);
                regions
                    .entry((region, day))
                    .or_default()
                    .insert(&e.vehicle_id);
            }
        }
        regions
            .into_iter()
            .filter(|(_, vehicles)| vehicles.len() >= MIN_VEHICLES)
            .map(|((region, day), vehicles)| row! { "region" => region, "day" => day, "vehicles" => vehicles.len() })
            .collect()
    }
}
