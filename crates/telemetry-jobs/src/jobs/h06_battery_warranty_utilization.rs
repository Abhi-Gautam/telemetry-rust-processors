//! H06 battery_warranty_utilization: utilization_pct = max(age_days / 365.25 / 8, odometer_km / 160000) * 100 on the latest reading; eligible when < 100.
//! Port of `demo.telemetry.jobs.H06BatteryWarrantyUtilization`.
//! OWNER DECISION (Warranty finance owner): confirm which inputs define eligibility.

use telemetry_core::{
    dedupe, event::parse_utc, latest_by, of_type, round_half_up, row, Consumer, Event, Job, Row,
};

/// Days since the epoch for a date string, following Spark `to_date` (non-ANSI): surrounding whitespace is
/// trimmed, `yyyy`, `yyyy-[m]m` and `yyyy-[m]m-[d]d` are accepted, and anything after the date must start with
/// ' ' or 'T'. Everything else is None (Spark null).
fn epoch_day(s: &str) -> Option<i64> {
    let s = s.trim();
    let date = s.split([' ', 'T']).next()?;
    let parts: Vec<&str> = date.split('-').collect();
    let num = |p: &str, len: std::ops::RangeInclusive<usize>| -> Option<u32> {
        (len.contains(&p.len()) && p.bytes().all(|b| b.is_ascii_digit())).then(|| p.parse().ok())?
    };
    let (y, m, d) = match parts.as_slice() {
        [y] => (num(y, 4..=4)?, 1, 1),
        [y, m] => (num(y, 4..=4)?, num(m, 1..=2)?, 1),
        [y, m, d] => (num(y, 4..=4)?, num(m, 1..=2)?, num(d, 1..=2)?),
        _ => return None,
    };
    parse_utc(&format!("{y:04}-{m:02}-{d:02}T00:00:00Z")).map(|t| t.div_euclid(86_400))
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
                let event_date = e.event_time.get(..10).unwrap_or(&e.event_time);
                let age_days = epoch_day(event_date)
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

#[cfg(test)]
mod tests {
    use super::epoch_day;

    #[test]
    fn epoch_day_follows_spark_to_date() {
        assert_eq!(epoch_day("1970-01-02"), Some(1));
        assert_eq!(epoch_day("  1970-01-02 "), Some(1));
        assert_eq!(epoch_day("1970-1-2"), Some(1));
        assert_eq!(epoch_day("1970-01-02T10:00:00Z"), Some(1));
        assert_eq!(epoch_day("1970-01-02 junk"), Some(1));
        assert_eq!(epoch_day("1970-01-02junk"), None);
        assert_eq!(epoch_day("1970-02-30"), None);
        assert_eq!(epoch_day("not-a-date"), None);
    }
}
