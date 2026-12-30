#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied. See the License for the
# specific language governing permissions and limitations
# under the License.

set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WORKSPACE_ROOT="$(cd "$SCRIPT_DIR/../../../.." && pwd)"
mode=anomalies
lineage_phase=""
lineage_seed_receipt=""
mutation_seed_receipt=""
namespace=""
prefix=""
output=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --mutation-seed-receipt) mutation_seed_receipt="$2"; shift 2 ;;
    --lineage-seed-receipt) lineage_seed_receipt="$2"; shift 2 ;;
    --lineage-phase) lineage_phase="$2"; shift 2 ;;
    --mode) mode="$2"; shift 2 ;;
    --namespace) namespace="$2"; shift 2 ;;
    --prefix) prefix="$2"; shift 2 ;;
    --output) output="$2"; shift 2 ;;
    *) echo "usage: $0 --output DIR [--mode anomalies|positive|orc-scan|orc-deletes|orc-pruning|orc-scalars|orc-nested|corpus|promotion|manifest-pruning|large-default|large-expanded|large-replay|lineage|mutation-seed|mutation-check] [--lineage-phase mixed|historical|historical-check] [--lineage-seed-receipt FILE] [--mutation-seed-receipt FILE] [--namespace NAME] [--prefix NAME]" >&2; exit 2 ;;
  esac
done
[[ "$mode" == orc-scan || "$mode" == orc-deletes || "$mode" == orc-pruning || "$mode" == orc-nested || "$mode" == orc-scalars || "$mode" == anomalies || "$mode" == positive || "$mode" == corpus || "$mode" == large-default || "$mode" == large-expanded || "$mode" == large-replay || "$mode" == manifest-pruning || "$mode" == promotion || "$mode" == lineage || "$mode" == mutation-seed || "$mode" == mutation-check ]] || { echo "Invalid mode: $mode" >&2; exit 2; }
if [[ "$mode" == lineage ]]; then
  case "$lineage_phase" in
    mixed|historical|historical-check) ;;
    *) echo "--mode lineage requires --lineage-phase mixed|historical|historical-check" >&2; exit 2 ;;
  esac
elif [[ -n "$lineage_phase" ]]; then
  echo "--lineage-phase requires --mode lineage" >&2
  exit 2
fi
if [[ "$lineage_phase" == historical-check ]]; then
  [[ -f "$lineage_seed_receipt" ]] || { echo "Missing historical lineage seed receipt" >&2; exit 2; }
elif [[ -n "$lineage_seed_receipt" ]]; then
  echo "--lineage-seed-receipt requires --lineage-phase historical-check" >&2
  exit 2
fi
if [[ "$mode" == mutation-check ]]; then
  [[ -f "$mutation_seed_receipt" ]] || { echo "Missing materialization seed receipt" >&2; exit 2; }
elif [[ -n "$mutation_seed_receipt" ]]; then
  echo "--mutation-seed-receipt requires --mode mutation-check" >&2
  exit 2
fi
[[ -n "$output" ]] || { echo "--output is required" >&2; exit 2; }
run_uuid="$(python3 -c 'import uuid; print(uuid.uuid4().hex)')"
if [[ -z "$namespace" ]]; then
  namespace="${NOVA_SQL_RUN_ID:+${NOVA_SQL_RUN_ID}_del}"
  namespace="${namespace:-uea4g_${run_uuid}}"
fi
prefix="${prefix:-g02}"
[[ "$namespace" =~ ^[a-zA-Z0-9_]+$ && "$prefix" =~ ^[a-zA-Z0-9_]+$ ]] || { echo "Invalid fixture identifier" >&2; exit 2; }
NOVA_ENV_REST_ENV_FILE="$(python3 -c 'import os,sys; print(os.path.realpath(sys.argv[1]))' \
  "${NOVA_ENV_REST_ENV_FILE:-$WORKSPACE_ROOT/docker/iceberg-rest/runtime/local/env.sh}")"
export NOVA_ENV_REST_ENV_FILE
[[ -f "$NOVA_ENV_REST_ENV_FILE" ]] || { echo "Missing resolved fixture environment" >&2; exit 1; }
mkdir -p "$output"
output="$(cd "$output" && pwd)"
[[ ! -e "$output/receipt.json" && ! -e "$output/spark.log" ]] || { echo "Use a fresh output directory" >&2; exit 1; }
scala_file="$output/fixture.scala"
python3 - "$SCRIPT_DIR" "$scala_file" "$namespace" "$prefix" "$mode" "$lineage_phase" <<'PY'
import json
import pathlib
import sys
source, destination, namespace, prefix, mode, lineage_phase = sys.argv[1:]
root = pathlib.Path(source)
body = (root / "generate.scala").read_text()
if mode in ("anomalies", "manifest-pruning", "lineage"):
    body += "\n" + (root / "avro.scala").read_text()
if mode == "lineage":
    body += "\n" + (root / "row_lineage.scala").read_text()
elif mode in ("mutation-seed", "mutation-check"):
    body += "\n" + (root / "mutation.scala").read_text()
elif mode.startswith("large-"):
    body += "\n" + (root / "large-read.scala").read_text()
elif mode == "orc-pruning":
    for name in ("orc-deletes.scala", "orc-pruning.scala"):
        body += "\n" + (root / name).read_text()
elif mode in ("orc-scan", "orc-deletes", "orc-nested", "orc-scalars", "anomalies", "corpus", "manifest-pruning", "promotion"):
    body += "\n" + (root / (mode + ".scala")).read_text()
body += "\ntry {\n"
body += f"  DeleteApplicabilityFixture.initialize(org.apache.spark.sql.SparkSession.active, {json.dumps(namespace)}, {json.dumps(prefix)})\n"
if mode in ("anomalies", "positive"):
    body += '  val seeds = Seq("position", "equality", "dv").map(kind => DeleteApplicabilityFixture.sameCommit(kind))\n'
if mode == "anomalies":
    body += "  DeleteApplicabilityAnomalies.run(seeds)\n"
elif mode.startswith("large-"):
    body += f"  LargeReadFixture.run({json.dumps(mode[6:])})\n"
elif mode == "orc-pruning":
    body += "  OrcPruningFixture.run()\n"
elif mode == "orc-deletes":
    body += "  OrcDeleteFixture.run()\n"
elif mode == "orc-nested":
    body += "  OrcNestedFixture.run()\n"
elif mode == "orc-scalars":
    body += "  OrcScalarFixture.run()\n"
elif mode == "orc-scan":
    body += "  OrcScanFixture.run()\n"
elif mode == "corpus":
    body += "  DeleteApplicabilityCorpus.run()\n"
elif mode == "manifest-pruning":
    body += "  ManifestPruningFixture.run()\n"
elif mode == "promotion":
    body += "  DeleteApplicabilityPromotion.run()\n"
elif mode in ("mutation-seed", "mutation-check"):
    method = "seed" if mode == "mutation-seed" else "check"
    body += f"  DeleteMaterializationFixture.{method}()\n"
elif mode == "lineage":
    method = {"mixed": "mixed", "historical": "historical", "historical-check": "verifyHistorical"}[lineage_phase]
    body += f"  ManifestLineageFixture.{method}()\n"
body += '  println("UEA4G_COMPLETE")\n'
body += "} catch { case failure: Throwable => failure.printStackTrace(); System.exit(1) }\n"
pathlib.Path(destination).write_text(body)
PY
if ! "$WORKSPACE_ROOT/docker/iceberg-rest/spark-shell.sh" "$scala_file" >"$output/spark.log" 2>&1; then
  grep -v '^UEA4G_RECEIPT ' "$output/spark.log" | tail -80 >&2
  exit 1
fi
receipt_args=(--output "$output" --mode "$mode")
if [[ "$mode" == lineage ]]; then
  receipt_args+=(--lineage-phase "$lineage_phase")
  if [[ "$lineage_phase" == historical-check ]]; then
    receipt_args+=(--lineage-seed-receipt "$lineage_seed_receipt")
  fi
fi
if [[ "$mode" == mutation-check ]]; then
  receipt_args+=(--mutation-seed-receipt "$mutation_seed_receipt")
fi
python3 "$SCRIPT_DIR/validate_receipts.py" "$output/spark.log" "${receipt_args[@]}"
if [[ "$mode" == promotion ]]; then
  printf 'UEA4G_OBSERVATION_OK namespace=%s prefix=%s receipt=%s/receipt.json\n' "$namespace" "$prefix" "$output"
else
  printf 'UEA4G_FIXTURE_OK namespace=%s prefix=%s receipt=%s/receipt.json\n' "$namespace" "$prefix" "$output"
fi
