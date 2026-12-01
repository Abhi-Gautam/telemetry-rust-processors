//! H09 diagnostic_payload_translation: v1 and v2 diagnostic payloads translated to the v2 shape; other versions are dropped.
//! Port of `demo.telemetry.jobs.H09DiagnosticPayloadTranslation`.
//! OWNER DECISION (Diagnostics platform owner): confirm downstream compatibility for unknown severities and versions.

use telemetry_core::{dedupe, of_type, row, Consumer, Event, Job, Row};

pub struct H09;
pub static JOB: H09 = H09;

impl Job for H09 {
    fn id(&self) -> &'static str {
        "H09"
    }
    fn name(&self) -> &'static str {
        "diagnostic_payload_translation"
    }
    fn consumer(&self) -> Consumer {
        Consumer::Service
    }

    fn run(&self, events: &[Event]) -> Vec<Row> {
        dedupe(of_type(events, &["diagnostic"]))
            .into_iter()
            .filter_map(|e| {
                let p = &e.payload;
                let (dtc, severity, version) = match p.payload_version.as_deref()? {
                    "v1" => {
                        let severity = match p.sev {
                            Some(1) => "low",
                            Some(2) => "medium",
                            Some(3) => "high",
                            Some(4) => "critical",
                            _ => "unknown",
                        };
                        (p.dtc_code.as_deref(), severity, "v1")
                    }
                    "v2" => (
                        p.dtc.as_deref().or(p.dtc_code.as_deref()),
                        p.severity.as_deref().unwrap_or("unspecified"),
                        "v2",
                    ),
                    _ => return None,
                };
                Some(row! {
                    "event_id" => &e.event_id,
                    "vehicle_id" => &e.vehicle_id,
                    "dtc" => dtc,
                    "severity" => severity,
                    "source_version" => version,
                })
            })
            .collect()
    }
}
