//! R04 charge_duration: earliest start to latest stop per session; sessions missing a side or ending before they start are skipped.
//! Port of `demo.telemetry.jobs.R04ChargeDuration`.

use std::collections::BTreeMap;

use telemetry_core::{dedupe, of_type, row, Consumer, Event, Job, Row};

type Span = (Option<i64>, Option<i64>);

pub struct R04;
pub static JOB: R04 = R04;

impl Job for R04 {
    fn id(&self) -> &'static str {
        "R04"
    }
    fn name(&self) -> &'static str {
        "charge_duration"
    }
    fn consumer(&self) -> Consumer {
        Consumer::Service
    }

    fn run(&self, events: &[Event]) -> Vec<Row> {
        let mut spans: BTreeMap<(&str, Option<&str>), Span> = BTreeMap::new();
        for e in dedupe(of_type(events, &["charge_session"])) {
            let span = spans
                .entry((e.vehicle_id.as_str(), e.payload.session_id.as_deref()))
                .or_default();
            match (e.payload.phase.as_deref(), e.ts_opt()) {
                (Some("start"), Some(t)) => span.0 = Some(span.0.map_or(t, |s| s.min(t))),
                (Some("stop"), Some(t)) => span.1 = Some(span.1.map_or(t, |s| s.max(t))),
                _ => {}
            }
        }
        spans
            .into_iter()
            .filter_map(|((vehicle, session), span)| match span {
                (Some(start), Some(stop)) if stop >= start => Some(row! {
                    "vehicle_id" => vehicle,
                    "session_id" => session,
                    "duration_s" => stop - start,
                }),
                _ => None,
            })
            .collect()
    }
}
