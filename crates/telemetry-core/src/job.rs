use crate::{Event, Row};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Consumer {
    Ota,
    Service,
    Warranty,
}

/// A ported job: a pure function from the bounded event set to output rows.
/// Each `crates/telemetry-jobs/src/jobs/<id>_*.rs` file exposes `pub static JOB` implementing this.
pub trait Job: Sync {
    fn id(&self) -> &'static str;
    fn name(&self) -> &'static str;
    fn consumer(&self) -> Consumer;
    fn run(&self, events: &[Event]) -> Vec<Row>;
}
