//! R02 charge energy by session: energy summed per vehicle and charging session.
//! Port of `demo.telemetry.jobs.R02ChargeEnergyBySession`.

use std::collections::BTreeMap;

use telemetry_core::{dedupe, of_type, round_half_up, row, Consumer, Event, Job, Row};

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
        for e in dedupe(of_type(events, &["charge_session"])) {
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn energy(id: &str, seq: i64, wh: f64) -> Event {
        serde_json::from_value(json!({
            "event_id": id, "vehicle_id": "SYN-T-V001", "event_type": "charge_session",
            "event_time": "2026-11-02T08:00:00Z", "seq": seq,
            "payload": {"phase": "energy", "session_id": "chg-1", "energy_wh": wh}
        }))
        .unwrap()
    }

    #[test]
    fn redelivered_energy_event_counts_once() {
        let events = vec![
            energy("e1", 1, 1000.0),
            energy("e2", 2, 2000.0),
            energy("e2", 2, 2000.0),
        ];
        let rows = JOB.run(&events);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["energy_wh"], 3000.0);
        assert_eq!(rows[0]["energy_events"], 2);
    }
}
