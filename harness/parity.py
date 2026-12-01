#!/usr/bin/env python3
"""Independent parity check: Rust replay output vs the pinned Spark reference.

Maintainer-controlled. Ports must not change this file or anything under reference/.

  harness/parity.py                   every job the replay binary lists
  harness/parity.py --jobs R02        one job
Writes reports/parity.json and reports/parity.md. Exits 1 on any mismatch.

Per job it checks:
  full      all-events stream (every job's events, cross-job noise)   vs reference/expected/<JOB>.jsonl
  cases     the job's own fixture (late, duplicate, out-of-order...)  vs reference/expected/cases/<JOB>.jsonl
  arrival   the job's fixture in reversed arrival order               vs reference/expected/cases/<JOB>.jsonl
  rerun     a second replay of the fixture is byte-identical          (recovery after restart)
"""
import argparse
import collections
import json
import pathlib
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
REF = ROOT / "reference"
OUT = ROOT / "out" / "parity"
REPORTS = ROOT / "reports"


def canon(line):
    def norm(v):
        if isinstance(v, bool) or v is None:
            return v
        if isinstance(v, (int, float)):
            return round(float(v), 9)
        if isinstance(v, dict):
            return {k: norm(x) for k, x in v.items() if x is not None}
        if isinstance(v, list):
            return [norm(x) for x in v]
        return v
    return json.dumps(norm(json.loads(line)), sort_keys=True)


def rows(path):
    text = path.read_text() if path.exists() else ""
    return collections.Counter(canon(l) for l in text.splitlines() if l.strip())


def replay(*args):
    return subprocess.run([str(BIN), *args], check=True, capture_output=True, text=True).stdout


def diff(name, actual, expected):
    a, e = rows(actual), rows(expected)
    missing, extra = e - a, a - e
    return {
        "check": name,
        "ok": not missing and not extra,
        "expected_rows": sum(e.values()),
        "actual_rows": sum(a.values()),
        "missing": sorted(missing.elements())[:20],
        "extra": sorted(extra.elements())[:20],
    }


def check(job):
    out = OUT / job
    out.mkdir(parents=True, exist_ok=True)
    fixture = REF / "fixtures" / f"{job}.jsonl"
    replay("run", "--job", job, "--input", str(REF / "fixtures" / "all-events.jsonl"), "--out", str(out / "full.jsonl"))
    replay("run", "--job", job, "--input", str(fixture), "--out", str(out / "cases.jsonl"))
    reversed_fixture = out / "fixture-reversed.jsonl"
    reversed_fixture.write_text("".join(reversed(fixture.read_text().splitlines(keepends=True))))
    replay("run", "--job", job, "--input", str(reversed_fixture), "--out", str(out / "arrival.jsonl"))
    replay("run", "--job", job, "--input", str(fixture), "--out", str(out / "rerun.jsonl"))
    expected_cases = REF / "expected" / "cases" / f"{job}.jsonl"
    checks = [
        diff("full", out / "full.jsonl", REF / "expected" / f"{job}.jsonl"),
        diff("cases", out / "cases.jsonl", expected_cases),
        diff("arrival", out / "arrival.jsonl", expected_cases),
        {"check": "rerun", "ok": (out / "rerun.jsonl").read_bytes() == (out / "cases.jsonl").read_bytes()},
    ]
    return {"job": job, "ok": all(c["ok"] for c in checks), "checks": checks,
            "repro": f"cargo run -q -p replay -- run --job {job} --input reference/fixtures/{job}.jsonl --out out/{job}.jsonl"}


def main():
    global BIN
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", help="comma separated job ids (default: every ported job)")
    ap.add_argument("--bin", default=str(ROOT / "target" / "release" / "replay"))
    args = ap.parse_args()
    BIN = pathlib.Path(args.bin)
    ported = [l.split()[0] for l in replay("list").splitlines() if l.strip()]
    jobs = args.jobs.split(",") if args.jobs else ported
    reference = json.loads((REF / "REFERENCE.json").read_text())
    results = [check(j) for j in jobs]
    REPORTS.mkdir(exist_ok=True)
    report = {"reference_repo": reference["repo"], "reference_sha": reference["sha"], "jobs": results,
              "ok": all(r["ok"] for r in results)}
    (REPORTS / "parity.json").write_text(json.dumps(report, indent=2) + "\n")
    md = [f"## Parity vs Spark reference `{reference['sha'][:12]}`", "",
          "| Job | full | cases | arrival | rerun | Result |", "|---|---|---|---|---|---|"]
    for r in results:
        cells = []
        for c in r["checks"]:
            cells.append("pass" if c["ok"] else f"FAIL ({c.get('actual_rows', '-')} vs {c.get('expected_rows', '-')} rows)")
        md.append(f"| {r['job']} | " + " | ".join(cells) + f" | {'PASS' if r['ok'] else 'FAIL'} |")
    for r in results:
        for c in r["checks"]:
            if not c["ok"] and c.get("missing") or c.get("extra"):
                md += ["", f"### {r['job']} {c['check']}", "", f"Repro: `{r['repro']}`", "", "```diff"]
                md += [f"- {m}" for m in c["missing"]] + [f"+ {x}" for x in c["extra"]] + ["```"]
    (REPORTS / "parity.md").write_text("\n".join(md) + "\n")
    print("\n".join(md))
    sys.exit(0 if report["ok"] else 1)


if __name__ == "__main__":
    main()
