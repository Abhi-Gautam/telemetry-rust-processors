//! Shared runtime for ported telemetry jobs: event envelope, ingestion, dedupe and latest-state helpers.
//! Semantics mirror `demo.telemetry.core` in telemetry-spark-legacy; parity is checked against its pinned outputs.

pub mod event;
pub mod helpers;
pub mod job;
pub mod output;

pub use event::{Event, Payload};
pub use helpers::{dedupe, latest_by, of_type, round_half_up};
pub use job::{Consumer, Job};
pub use output::{read_events, rows_to_jsonl, Row};
