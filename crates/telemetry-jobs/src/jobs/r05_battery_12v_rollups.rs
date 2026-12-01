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
                    // Voltages carry at most 3 decimals: snap the f64 sum back to them before dividing, so a
                    // true half (11.525) rounds up instead of landing on 11.524999… from accumulated error.
                    "avg_v" => round_half_up(round_half_up(vs.iter().sum::<f64>(), 6) / vs.len() as f64, 2),
                    "low_samples" => vs.iter().filter(|v| **v < 11.8).count(),
                }
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(id: &str, seq: i64, v: f64) -> Event {
        serde_json::from_value(serde_json::json!({
            "event_id": id, "vehicle_id": "SYN-R05-V900", "event_type": "battery_12v",
            "event_time": "2026-11-02T08:00:00Z", "seq": seq, "payload": {"voltage": v}
        }))
        .unwrap()
    }

    #[test]
    fn exact_half_average_rounds_up() {
        let events: Vec<Event> = [11.4, 11.4, 11.5, 11.8]
            .iter()
            .enumerate()
            .map(|(i, v)| sample(&format!("e{i}"), i as i64, *v))
            .collect();
        let rows = R05.run(&events);
        assert_eq!(rows[0]["avg_v"], serde_json::json!(11.53));
    }
}
