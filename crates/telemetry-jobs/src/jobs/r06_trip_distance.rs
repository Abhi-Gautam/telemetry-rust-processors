//! R06 trip_distance: trip distance from odometer deltas ordered by event time then seq; negative deltas are ignored.
//! Port of `demo.telemetry.jobs.R06TripDistance`.

use std::collections::BTreeMap;

use telemetry_core::{dedupe, of_type, round_half_up, row, Consumer, Event, Job, Row};

pub struct R06;
pub static JOB: R06 = R06;

impl Job for R06 {
    fn id(&self) -> &'static str {
        "R06"
    }
    fn name(&self) -> &'static str {
        "trip_distance"
    }
    fn consumer(&self) -> Consumer {
        Consumer::Service
    }

    fn run(&self, events: &[Event]) -> Vec<Row> {
        let mut trips: BTreeMap<(&str, Option<&str>), Vec<&Event>> = BTreeMap::new();
        for e in dedupe(of_type(events, &["odometer"])) {
            if e.payload.odometer_km.is_some() {
                trips
                    .entry((e.vehicle_id.as_str(), e.payload.trip_id.as_deref()))
                    .or_default()
                    .push(e);
            }
        }
        trips
            .into_iter()
            .map(|((vehicle, trip), mut readings)| {
                readings.sort_by_key(|e| (e.ts_opt(), e.seq));
                let km: Vec<f64> = readings
                    .iter()
                    .filter_map(|e| e.payload.odometer_km)
                    .collect();
                let distance: f64 = km
                    .windows(2)
                    .map(|w| w[1] - w[0])
                    .filter(|d| *d > 0.0)
                    .sum();
                row! {
                    "vehicle_id" => vehicle,
                    "trip_id" => trip,
                    "distance_km" => round_half_up(distance, 1),
                    "readings" => km.len(),
                }
            })
            .collect()
    }
}
