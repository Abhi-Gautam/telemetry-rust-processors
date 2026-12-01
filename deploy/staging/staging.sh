#!/usr/bin/env bash
# Disposable local staging (kind). Synthetic data only; no production credentials.
#   ./staging.sh up                 build images, create cluster, seed Kafka, start Spark + Rust shadow + consumer
#   ./staging.sh status             consumer routing and served counts
#   ./staging.sh canary  [cohort]   route one synthetic cohort to Rust (default canary-a)
#   ./staging.sh rollback [cohort]  route that cohort back to Spark
#   ./staging.sh compare            diff latest Spark vs Rust shadow run for M01
#   ./staging.sh reset              delete the kind cluster (only disposable staging state)
set -euo pipefail
cd "$(dirname "$0")"
NS=telemetry-staging; CLUSTER=lucid-demo-staging
SPARK_REPO=${SPARK_REPO:-../../../telemetry-spark-legacy}
k() { kubectl --context "kind-$CLUSTER" -n $NS "$@"; }
route() {  # route <cohort> <source>
  local json; json=$(k get cm consumer-routes -o jsonpath='{.data.routes\.json}')
  json=$(python3 -c 'import json,sys; c=json.loads(sys.argv[1]); c["cohorts"][sys.argv[2]]["source"]=sys.argv[3]; print(json.dumps(c))' "$json" "$1" "$2")
  k create cm consumer-routes --from-literal=routes.json="$json" --dry-run=client -o yaml | k apply -f - >/dev/null
  k rollout restart deploy/mock-consumer >/dev/null && k rollout status deploy/mock-consumer --timeout=120s >/dev/null
  echo "cohort $1 -> $2"
}
status() { k exec deploy/mock-consumer -- python3 -c 'import json,urllib.request as u; s=json.load(u.urlopen("http://localhost:8080")); print(json.dumps({"runs":s.get("runs"),"cohorts":{k:{"source":v["source"],"vehicles":len(v["vehicles"])} for k,v in s.get("cohorts",{}).items()},"served_by_source":{x:sum(1 for r in s.get("served",[]) if r["served_from"]==x) for x in ("spark","rust")}},indent=1))'; }
topic_latest() {  # latest run records of a topic, sorted, without envelope
  k exec deploy/kafka -- /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic "$1" --from-beginning --timeout-ms 8000 2>/dev/null \
  | python3 -c 'import json,sys
rows=[json.loads(l) for l in sys.stdin if l.strip()]
last=rows[-1]["run_id"] if rows else None
print("\n".join(sorted(json.dumps(r["record"],separators=(",",":")) for r in rows if r["run_id"]==last)))'
}
case "${1:-}" in
  up)
    docker build -q -t telemetry-rust-processors:dev ../.. >/dev/null
    (cd "$SPARK_REPO" && sbt -batch -error assembly && docker build -q -t telemetry-spark-legacy:dev . >/dev/null && docker build -q -t mock-consumer:dev consumers/ >/dev/null)
    kind get clusters | grep -qx $CLUSTER || kind create cluster --config kind.yaml
    for i in telemetry-rust-processors:dev telemetry-spark-legacy:dev mock-consumer:dev apache/kafka:3.8.0; do kind load docker-image --name $CLUSTER $i; done
    kubectl --context "kind-$CLUSTER" apply -f kafka.yaml
    k rollout status deploy/kafka --timeout=180s
    k create cm synthetic-events --from-file=all-events.jsonl=../../reference/fixtures/all-events.jsonl --dry-run=client -o yaml | k apply -f -
    k apply -f seed.yaml && k wait --for=condition=complete job/seed-events --timeout=180s
    k apply -f processors.yaml -f consumer.yaml
    k rollout status deploy/spark-legacy --timeout=300s && k rollout status deploy/rust-processor --timeout=120s && k rollout status deploy/mock-consumer --timeout=120s ;;
  status) status ;;
  canary) route "${2:-canary-a}" rust; sleep 8; status ;;
  rollback) route "${2:-canary-a}" spark; sleep 8; status ;;
  compare)
    diff <(topic_latest spark.out.m01) <(topic_latest rust.shadow.m01) && echo "M01 spark.out == rust.shadow ($(topic_latest spark.out.m01 | wc -l) records)" ;;
  reset) kind delete cluster --name $CLUSTER ;;
  *) sed -n 2,9p "$0"; exit 2 ;;
esac
