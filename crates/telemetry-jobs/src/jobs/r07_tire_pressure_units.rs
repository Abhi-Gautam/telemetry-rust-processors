//! R07 tire_pressure_units: tire pressure converted to kPa; units outside kPa/psi/bar (any case) are dropped.
//! Port of `demo.telemetry.jobs.R07TirePressureUnits`.

use telemetry_core::{dedupe, of_type, round_half_up, row, Consumer, Event, Job, Row};

pub struct R07;
pub static JOB: R07 = R07;

impl Job for R07 {
    fn id(&self) -> &'static str {
        "R07"
    }
    fn name(&self) -> &'static str {
        "tire_pressure_units"
    }
    fn consumer(&self) -> Consumer {
        Consumer::Service
    }

    fn run(&self, events: &[Event]) -> Vec<Row> {
        dedupe(of_type(events, &["tire_pressure"]))
            .into_iter()
            .filter_map(|e| {
                let v = e.payload.value?;
                let kpa = match e.payload.unit.as_deref()?.to_lowercase().as_str() {
                    "kpa" => v,
                    "psi" => v * 6.894757,
                    "bar" => v * 100.0,
                    _ => return None,
                };
                Some(row! {
                    "event_id" => &e.event_id,
                    "vehicle_id" => &e.vehicle_id,
                    "position" => &e.payload.position,
                    "pressure_kpa" => round_half_up(kpa, 1),
                })
            })
            .collect()
    }
}
