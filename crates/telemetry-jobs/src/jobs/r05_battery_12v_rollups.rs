//! R05 battery_12v_rollups: 12 V battery sample rollups per vehicle and UTC day; samples below 11.8 V count as low.
//! Port of `demo.telemetry.jobs.R05Battery12vRollups`.

use std::collections::BTreeMap;

use telemetry_core::{dedupe, of_type, round_half_up, row, Consumer, Event, Job, Row};

pub struct R05;
pub static JOB: R05 = R05;

impl Job for R05 {
    fn id(&self) -> &'static str {
        "R05"
    }
    fn name(&self) -> &'static str {
        "battery_12v_rollups"
    }
    fn consumer(&self) -> Consumer {
        Consumer::Service
    }

    fn run(&self, events: &[Event]) -> Vec<Row> {
        let mut days: BTreeMap<(&str, &str), Vec<f64>> = BTreeMap::new();
        for e in dedupe(of_type(events, &["battery_12v"])) {
            if let Some(v) = e.payload.voltage {
                let day = e.event_time.get(..10).unwrap_or(&e.event_time);
                days.entry((e.vehicle_id.as_str(), day))
                    .or_default()
                    .push(v);
            }
        }
        days.into_iter()
            .map(|((vehicle, day), mut vs)| {
                // Sum in a fixed order so the f64 average never depends on arrival order.
                vs.sort_by(f64::total_cmp);
                row! {
                    "vehicle_id" => vehicle,
                    "day" => day,
                    "samples" => vs.len(),
                    "min_v" => vs.iter().copied().fold(f64::INFINITY, f64::min),
                    "max_v" => vs.iter().copied().fold(f64::NEG_INFINITY, f64::max),
                    "avg_v" => round_half_up(vs.iter().sum::<f64>() / vs.len() as f64, 2),
                    "low_samples" => vs.iter().filter(|v| **v < 11.8).count(),
                }
            })
            .collect()
    }
}
