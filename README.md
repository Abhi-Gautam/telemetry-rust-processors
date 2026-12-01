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

Add `crates/telemetry-jobs/src/jobs/<id>_<name>.rs` (see `m01_ota_campaign_status.rs`) and unit tests. A PR into a port lane (`demo-ready`, `demo-owner-review`) may only add or change files matching that path; the `scope` check fails anything else.

## Checks

| Check | What it runs |
|-------|--------------|
| `build` | `cargo fmt --check`, `cargo clippy -D warnings`, `cargo test` |
| `scope` | port-lane PRs touch only job files (runs from the base branch via `pull_request_target`; never checks out PR code) |
| `parity` | pinned SHA is a full id on the Spark repo's `main` history; vendored reference == Spark repo at that SHA; every job named by a job file (and listed identically by `replay list`) replayed against the Spark copy (full stream, own fixture, reversed arrival order, rerun) |
| `security` | no `.cargo/config` overrides, `cargo audit` (RustSec) and `cargo deny` (licenses, bans, sources) |

Reproduce locally:

```bash
cargo build --release -p replay && python3 harness/parity.py
cargo run -q -p replay -- run --job M01 --input reference/fixtures/M01.jsonl --out out/M01.jsonl
```

## Parity trust model

The code under test never decides its own verdict:

- `parity` runs `harness/parity.py` from the **base commit**, with fixtures and expected outputs taken from the Spark repo at the pinned SHA.
- The candidate is built with `reference/expected` and `harness/` deleted, so expected rows cannot be compiled in.
- The replay binary runs as `nobody` in its own network, PID and mount namespaces (no route out, no surviving processes, private `/tmp`), using the base commit's wrapper (`.github/scripts/replay-sandboxed.sh`). It cannot read the workspace, the expected outputs or the network.
- The job list comes from job file names and must equal `replay list`. Duplicate ids fail the check and `cargo test`.
- `scope` keeps port PRs off `ci.yml`, the harness, the reference and the supply-chain policy (`Cargo.*`, `deny.toml`, `.cargo/`). Actions are pinned to commit SHAs, and the toolchain and CI tools to exact versions.

Open hardening items (owner and rationale):

| Item | Owner | Why it is open |
|------|-------|----------------|
| Kafka authorizer/ACLs so the processor identity can write only `rust.shadow.*` | Staging platform owner | Changes the staging deployment. The processor already refuses any final topic starting with `spark.` (any case) before and inside publish. |
| Memory requests/limits on the `rust-processor` container | Staging platform owner | Changes the staging deployment. Reads are capped at 1,000,000 records and 256 MiB per cycle and produce is batched below 512 KiB. |
| A produce that fails after an earlier batch leaves a partial run on `rust.shadow.*` | Staging platform owner | Only possible above 512 KiB per job per cycle (M01 is one batch). `staging.sh compare` then shows a diff rather than a false match. A run-complete marker would change the topic contract the consumer reads. |
| PRs to `main` build with runner privileges (`build.rs`, `Cargo.*`, `ci.yml` are editable there) | Repo maintainer (@Abhi-Gautam) | `main` is the maintainer lane; the parity trust boundary is the port lanes, where `scope` allows job files only and those cannot run code at build time outside the compiler. Review `main` PRs by hand. |
| Staging runs `apache/kafka:3.8.0` by tag, not digest | Staging platform owner | Changes the staging deployment. The image is loaded into kind from the local Docker cache, not pulled by the cluster. |
| Dependabot for pinned actions | Repo maintainer (@Abhi-Gautam) | Would add bot PRs to the port queues during the demo. Bump pins manually until then. |
| `Event::ts()` / `Event::day()` panic on malformed times | Repo maintainer (@Abhi-Gautam) | Not called by the processor or any port (ports use `ts_opt`). Changing the public signature would touch every port PR. |
| A PR could add its own job named `scope`/`parity` to try to shadow a required check | Repo maintainer (@Abhi-Gautam) | GitHub matches required checks by name. The edit itself fails the real `scope` check, so the PR stays blocked and visible. |
