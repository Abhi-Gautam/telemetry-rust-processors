# telemetry-rust-processors

Rust port of the synthetic Lucid-style telemetry jobs in [telemetry-spark-legacy](https://github.com/Abhi-Gautam/telemetry-spark-legacy). **All data is synthetic.**

## Layout

```
crates/telemetry-core    event envelope, dedupe / latest-state helpers, Spark-compatible rounding, JSON-lines IO
crates/telemetry-jobs    one file per ported job: src/jobs/<id>_<name>.rs exposing `pub static JOB` (auto-registered)
crates/replay            deterministic file replay (list | run | all)
crates/processor         Kafka adapter: bounded replay of telemetry.raw.v1 into isolated rust.shadow.<job> topics
reference/               maintainer-controlled: Spark fixtures + expected outputs, pinned in REFERENCE.json
harness/parity.py        maintainer-controlled independent parity check
```

## Porting a job

Add `crates/telemetry-jobs/src/jobs/<id>_<name>.rs` (see `m01_ota_campaign_status.rs`) and unit tests. Do not edit `reference/`, `harness/` or `.github/`; CI fails if a PR changes them.

## Checks

| Check | What it runs |
|-------|--------------|
| `build` | `cargo fmt --check`, `cargo clippy -D warnings`, `cargo test` |
| `parity` | vendored reference == Spark repo at the pinned SHA; every ported job replayed against it (full stream, own fixture, reversed arrival order, rerun) |
| `security` | `cargo audit` (RustSec) and `cargo deny` (licenses, bans, sources) |

Reproduce locally:

```bash
cargo build --release -p replay && python3 harness/parity.py
cargo run -q -p replay -- run --job M01 --input reference/fixtures/M01.jsonl --out out/M01.jsonl
```
