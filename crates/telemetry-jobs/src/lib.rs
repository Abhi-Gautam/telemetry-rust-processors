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

#[cfg(test)]
mod tests {
    #[test]
    fn job_ids_are_unique_and_well_formed() {
        let mut seen = std::collections::BTreeSet::new();
        for job in super::all() {
            let id = job.id().as_bytes();
            assert!(
                id.len() == 3 && b"MRH".contains(&id[0]) && id[1..].iter().all(u8::is_ascii_digit),
                "job id {:?} must match [MRH][0-9][0-9]",
                job.id()
            );
            assert!(seen.insert(job.id()), "duplicate job id {}", job.id());
        }
    }
}
