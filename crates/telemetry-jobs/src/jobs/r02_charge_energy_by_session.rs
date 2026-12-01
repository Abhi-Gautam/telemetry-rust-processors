//! R02 charge energy by session: energy summed per vehicle and charging session.
//! Port of `demo.telemetry.jobs.R02ChargeEnergyBySession`.

use std::collections::BTreeMap;

use telemetry_core::{of_type, round_half_up, row, Consumer, Event, Job, Row};

pub struct R02;
pub static JOB: R02 = R02;

impl Job for R02 {
    fn id(&self) -> &'static str {
        "R02"
    }
    fn name(&self) -> &'static str {
        "charge_energy_by_session"
    }
    fn consumer(&self) -> Consumer {
        Consumer::Service
    }

    fn run(&self, events: &[Event]) -> Vec<Row> {
        let mut sums: BTreeMap<(&str, Option<&str>), (f64, usize)> = BTreeMap::new();
        for e in of_type(events, &["charge_session"]) {
            if let (Some("energy"), Some(wh)) = (e.payload.phase.as_deref(), e.payload.energy_wh) {
                let s = sums
                    .entry((e.vehicle_id.as_str(), e.payload.session_id.as_deref()))
                    .or_default();
                s.0 += wh;
                s.1 += 1;
            }
        }
        sums.into_iter()
            .map(|((vehicle, session), (wh, n))| {
                row! {
                    "vehicle_id" => vehicle,
                    "session_id" => session,
                    "energy_wh" => round_half_up(wh, 3),
                    "energy_events" => n,
                }
            })
            .collect()
    }
}
