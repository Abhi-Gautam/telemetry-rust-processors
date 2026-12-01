//! Deterministic file replay for ported jobs.
//!
//!   replay list
//!   replay run --job R02 --input reference/fixtures/R02.jsonl --out out/cases/R02.jsonl
//!   replay all --fixtures reference/fixtures --out out      # same layout as the Spark `reference` command

use std::{fs, io::BufReader, path::Path};

use anyhow::{bail, Context, Result};
use telemetry_core::{read_events, rows_to_jsonl, Event, Job};

fn load(path: &Path) -> Result<Vec<Event>> {
    read_events(BufReader::new(
        fs::File::open(path).with_context(|| format!("open {}", path.display()))?,
    ))
}

fn write(job: &dyn Job, events: &[Event], out: &Path) -> Result<usize> {
    let rows = job.run(events);
    if let Some(dir) = out.parent() {
        fs::create_dir_all(dir)?;
    }
    fs::write(out, rows_to_jsonl(&rows))?;
    Ok(rows.len())
}

fn flag<'a>(args: &'a [String], name: &str) -> Result<&'a str> {
    args.windows(2)
        .find(|w| w[0] == format!("--{name}"))
        .map(|w| w[1].as_str())
        .with_context(|| format!("missing --{name}"))
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("list") => {
            for j in telemetry_jobs::all() {
                println!("{} {}", j.id(), j.name());
            }
        }
        Some("run") => {
            let job = telemetry_jobs::by_id(flag(&args, "job")?).context("job is not ported")?;
            let n = write(job, &load(Path::new(flag(&args, "input")?))?, Path::new(flag(&args, "out")?))?;
            println!("{} wrote {n} records", job.id());
        }
        Some("all") => {
            let fixtures = Path::new(flag(&args, "fixtures")?);
            let out = Path::new(flag(&args, "out")?);
            let all = load(&fixtures.join("all-events.jsonl"))?;
            for job in telemetry_jobs::all() {
                let full = write(job, &all, &out.join(format!("{}.jsonl", job.id())))?;
                let own = load(&fixtures.join(format!("{}.jsonl", job.id())))?;
                let cases = write(job, &own, &out.join("cases").join(format!("{}.jsonl", job.id())))?;
                println!("{:<4} {:<36} full={full:>3} cases={cases:>3}", job.id(), job.name());
            }
        }
        _ => bail!("usage: replay list | run --job ID --input FILE --out FILE | all --fixtures DIR --out DIR"),
    }
    Ok(())
}
