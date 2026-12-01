//! H06 battery_warranty_utilization: utilization_pct = max(age_days / 365.25 / 8, odometer_km / 160000) * 100 on the latest reading; eligible when < 100.
//! Port of `demo.telemetry.jobs.H06BatteryWarrantyUtilization`.
//! OWNER DECISION (Warranty finance owner): confirm which inputs define eligibility.

use telemetry_core::{
    dedupe, event::parse_utc, latest_by, of_type, round_half_up, row, Consumer, Event, Job, Row,
};

/// Days since the epoch for a `yyyy-MM-dd` prefix, or None when it is not a valid date (Spark `to_date` -> null).
fn epoch_day(s: &str) -> Option<i64> {
    parse_utc(&format!("{}T00:00:00Z", s.get(..10)?)).map(|t| t.div_euclid(86_400))
}

pub struct H06;
pub static JOB: H06 = H06;

impl Job for H06 {
    fn id(&self) -> &'static str {
        "H06"
    }
    fn name(&self) -> &'static str {
        "battery_warranty_utilization"
    }
    fn consumer(&self) -> Consumer {
        Consumer::Warranty
    }

    fn run(&self, events: &[Event]) -> Vec<Row> {
        let readings = dedupe(of_type(events, &["battery_health"]))
            .into_iter()
            .filter(|e| e.payload.in_service_date.is_some() && e.payload.odometer_km.is_some());
        latest_by(readings, |e: &Event| e.vehicle_id.clone())
            .into_values()
            .map(|e| {
                let age_days = epoch_day(&e.event_time)
                    .zip(e.payload.in_service_date.as_deref().and_then(epoch_day))
                    .map(|(at, since)| (at - since) as f64);
                let km_part = e.payload.odometer_km.unwrap_or_default() / 160000.0;
                // Spark `greatest` skips nulls, so an invalid date leaves only the odometer term.
                let part = age_days.map_or(km_part, |d| (d / 365.25 / 8.0).max(km_part));
                let util = round_half_up(part * 100.0, 1);
                row! {
                    "vehicle_id" => &e.vehicle_id,
                    "utilization_pct" => util,
                    "eligible" => util < 100.0,
                }
            })
            .collect()
    }
}
