//! H01 ota_attempt_reconciliation: latest status per vehicle, campaign and attempt; events without attempt_id all fall into one `unattributed` attempt.
//! Port of `demo.telemetry.jobs.H01OtaAttemptReconciliation`.
//! OWNER DECISION (OTA release owner): should a new `started` without attempt id open a new attempt?

use telemetry_core::{dedupe, latest_by, of_type, row, Consumer, Event, Job, Row};

pub struct H01;
pub static JOB: H01 = H01;

impl Job for H01 {
    fn id(&self) -> &'static str {
        "H01"
    }
    fn name(&self) -> &'static str {
        "ota_attempt_reconciliation"
    }
    fn consumer(&self) -> Consumer {
        Consumer::Ota
    }

    fn run(&self, events: &[Event]) -> Vec<Row> {
        let ota = dedupe(of_type(events, &["ota_status"]));
        latest_by(ota, |e: &Event| {
            (
                e.vehicle_id.clone(),
                e.payload.campaign_id.clone(),
                e.payload
                    .attempt_id
                    .clone()
                    .unwrap_or_else(|| "unattributed".into()),
            )
        })
        .into_iter()
        .map(|((vehicle, campaign, attempt), e)| {
            row! {
                "vehicle_id" => vehicle,
                "campaign_id" => campaign,
                "attempt_id" => attempt,
                "status" => &e.payload.status,
                "status_time" => &e.event_time,
            }
        })
        .collect()
    }
}
