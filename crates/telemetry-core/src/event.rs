use serde::{Deserialize, Serialize};

/// Raw telemetry envelope as published to `telemetry.raw.v1`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Event {
    pub event_id: String,
    pub vehicle_id: String,
    pub event_type: String,
    pub event_time: String,
    pub seq: i64,
    #[serde(default)]
    pub payload: Payload,
}

impl Event {
    /// Event time in epoch seconds (UTC), like Spark `unix_timestamp(event_time, "yyyy-MM-dd'T'HH:mm:ss'Z'")`.
    pub fn ts(&self) -> i64 {
        parse_utc(&self.event_time)
            .unwrap_or_else(|| panic!("bad event_time {:?} on {}", self.event_time, self.event_id))
    }

    /// Like [`Event::ts`] but `None` for an unparseable time, which Spark's `unix_timestamp` maps to null.
    pub fn ts_opt(&self) -> Option<i64> {
        parse_utc(&self.event_time)
    }

    /// UTC calendar day of the event, `yyyy-MM-dd`.
    pub fn day(&self) -> &str {
        &self.event_time[..10]
    }
}

/// Union of all payload fields used by the 21 jobs. Absent fields are `None`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Payload {
    pub campaign_id: Option<String>,
    pub attempt_id: Option<String>,
    pub status: Option<String>,
    pub failure_code: Option<String>,
    pub session_id: Option<String>,
    pub phase: Option<String>,
    pub energy_wh: Option<f64>,
    pub charger_type: Option<String>,
    pub ambient_temp_c: Option<f64>,
    pub voltage: Option<f64>,
    pub trip_id: Option<String>,
    pub odometer_km: Option<f64>,
    pub position: Option<String>,
    pub value: Option<f64>,
    pub unit: Option<String>,
    pub dtc_code: Option<String>,
    pub dtc: Option<String>,
    pub sev: Option<i32>,
    pub severity: Option<String>,
    pub payload_version: Option<String>,
    pub version: Option<String>,
    pub soh_pct: Option<f64>,
    pub in_service_date: Option<String>,
    pub last_service_km: Option<f64>,
    pub lat: Option<f64>,
    pub lon: Option<f64>,
    pub cohort: Option<String>,
    pub order_id: Option<String>,
    pub delivered_at: Option<String>,
}

/// Parse `yyyy-MM-ddTHH:mm:ssZ` into epoch seconds.
pub fn parse_utc(s: &str) -> Option<i64> {
    let b = s.as_bytes();
    if b.len() != 20
        || b[4] != b'-'
        || b[7] != b'-'
        || b[10] != b'T'
        || b[13] != b':'
        || b[16] != b':'
        || b[19] != b'Z'
    {
        return None;
    }
    let n = |r: std::ops::Range<usize>| s.get(r)?.parse::<i64>().ok();
    let (y, m, d) = (n(0..4)?, n(5..7)?, n(8..10)?);
    let (hh, mm, ss) = (n(11..13)?, n(14..16)?, n(17..19)?);
    let leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    let month_days = [
        31,
        if leap { 29 } else { 28 },
        31,
        30,
        31,
        30,
        31,
        31,
        30,
        31,
        30,
        31,
    ];
    if !(1..=12).contains(&m)
        || d < 1
        || d > month_days[(m - 1) as usize]
        || hh > 23
        || mm > 59
        || ss > 59
    {
        return None;
    }
    // days from civil (Howard Hinnant)
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * ((m + 9) % 12) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    Some((era * 146_097 + doe - 719_468) * 86_400 + hh * 3600 + mm * 60 + ss)
}

#[cfg(test)]
mod tests {
    use super::parse_utc;

    #[test]
    fn parses_utc_timestamps() {
        assert_eq!(parse_utc("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(parse_utc("2026-11-02T08:00:00Z"), Some(1_793_606_400));
        assert_eq!(parse_utc("2024-02-29T23:59:59Z"), Some(1_709_251_199));
        assert_eq!(parse_utc("2026-11-02 08:00:00"), None);
        assert_eq!(parse_utc("2026-02-30T00:00:00Z"), None);
        assert_eq!(parse_utc("2025-02-29T00:00:00Z"), None);
        assert_eq!(parse_utc("2026-04-31T00:00:00Z"), None);
    }
}
