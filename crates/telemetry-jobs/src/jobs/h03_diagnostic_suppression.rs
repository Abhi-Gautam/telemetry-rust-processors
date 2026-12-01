//! H03 diagnostic_suppression: per vehicle and dtc_code, alert on the first event, then only once 24 h have passed since the last emitted alert.
//! Port of `demo.telemetry.jobs.H03DiagnosticSuppression`.
//! OWNER DECISION (Service engineering owner): when must another alert be raised inside the window?

use std::collections::BTreeMap;

use telemetry_core::{dedupe, of_type, row, Consumer, Event, Job, Row};

const WINDOW_SECONDS: i64 = 86_400;

pub struct H03;
pub static JOB: H03 = H03;

impl Job for H03 {
    fn id(&self) -> &'static str {
        "H03"
    }
    fn name(&self) -> &'static str {
        "diagnostic_suppression"
    }
    fn consumer(&self) -> Consumer {
        Consumer::Service
    }

    fn run(&self, events: &[Event]) -> Vec<Row> {
        let mut groups: BTreeMap<(&str, &str), Vec<&Event>> = BTreeMap::new();
        for e in dedupe(of_type(events, &["diagnostic"])) {
            if let Some(code) = e.payload.dtc_code.as_deref() {
                groups
                    .entry((e.vehicle_id.as_str(), code))
                    .or_default()
                    .push(e);
            }
        }
        let mut alerts = Vec::new();
        for ((vehicle, code), mut diags) in groups {
            diags.sort_by_key(|e| (e.ts_opt(), e.seq));
            let mut last_alert: Option<i64> = None;
            let mut suppressed = 0usize;
            for e in diags {
                let ts = e.ts_opt().unwrap_or(i64::MIN);
                if last_alert.is_none_or(|last| ts.saturating_sub(last) >= WINDOW_SECONDS) {
                    alerts.push(row! {
                        "vehicle_id" => vehicle,
                        "dtc_code" => code,
                        "event_id" => &e.event_id,
                        "alert_time" => &e.event_time,
                        "suppressed_before" => suppressed,
                    });
                    last_alert = Some(ts);
                    suppressed = 0;
                } else {
                    suppressed += 1;
                }
            }
        }
        alerts
    }
}
