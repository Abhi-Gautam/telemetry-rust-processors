//! Ported telemetry jobs. Add a job by creating `src/jobs/<id>_<name>.rs` with `pub static JOB`.

mod registry {
    include!(concat!(env!("OUT_DIR"), "/registry.rs"));
}

pub use registry::*;
use telemetry_core::Job;

/// Jobs in migration order: M first, then R, then H.
pub fn all() -> Vec<&'static dyn Job> {
    let mut jobs = registered();
    let rank = |id: &str| match &id[..1] {
        "M" => 0,
        "R" => 1,
        _ => 2,
    };
    jobs.sort_by(|a, b| (rank(a.id()), a.id()).cmp(&(rank(b.id()), b.id())));
    jobs
}

pub fn by_id(id: &str) -> Option<&'static dyn Job> {
    all().into_iter().find(|j| j.id().eq_ignore_ascii_case(id))
}
