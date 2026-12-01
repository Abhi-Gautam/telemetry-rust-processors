//! R01 ota_failure_reasons: failed OTA attempts per campaign and catalog reason; unknown codes become `unknown`.
//! Port of `demo.telemetry.jobs.R01OtaFailureReasons`.

use std::collections::BTreeMap;

use telemetry_core::{dedupe, of_type, row, Consumer, Event, Job, Row};

pub struct R01;
pub static JOB: R01 = R01;

impl Job for R01 {
    fn id(&self) -> &'static str {
        "R01"
    }
    fn name(&self) -> &'static str {
        "ota_failure_reasons"
    }
    fn consumer(&self) -> Consumer {
        Consumer::Ota
    }

    fn run(&self, events: &[Event]) -> Vec<Row> {
        let mut counts: BTreeMap<(Option<&str>, &str), usize> = BTreeMap::new();
        for e in dedupe(of_type(events, &["ota_status"])) {
            if e.payload.status.as_deref() == Some("failed") {
                let reason = match e.payload.failure_code.as_deref() {
                    Some("E100") => "download_timeout",
                    Some("E200") => "insufficient_battery",
                    Some("E300") => "checksum_mismatch",
                    Some("E400") => "install_rollback",
                    _ => "unknown",
                };
                *counts
                    .entry((e.payload.campaign_id.as_deref(), reason))
                    .or_default() += 1;
            }
        }
        counts
            .into_iter()
            .map(|((campaign, reason), n)| row! { "campaign_id" => campaign, "reason" => reason, "failures" => n })
            .collect()
    }
}
