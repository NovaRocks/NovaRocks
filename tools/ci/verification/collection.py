# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""Check native coverage and cleanup before applying a manual regression policy."""
import argparse
from collections import Counter
import json
from pathlib import Path

from .dispositions import Dispositions
from .materials import read_invocation, read_json, read_rust_batch, read_sql


def _observations(observations, errors):
    blockers = list(errors)
    if not observations:
        blockers.append("no native terminal observations")
    for observation in observations:
        if observation.unit.kind == "system-scenario":
            sources = observation.detail.get("failure_sources", [])
            if observation.result == "fail" and not sources:
                sources = ["unknown"]
            for source in sources:
                if source != "assertion":
                    blockers.append(f"System {source} failure: {observation.unit}")
        if observation.unit.kind == "sql-case":
            for source in observation.detail.get("failure_sources", []):
                if source != "assertion":
                    blockers.append(f"SQL {source} failure: {observation.unit}")
        if not (observation.result in {"pass", "fail"}
                and observation.record_complete and observation.terminated
                and observation.cleanup == "ok"
                and observation.applicability == "canonical"):
            blockers.append("incomplete or unsafe native observation: " + str(observation.unit))
    return blockers


def check(kind, path, raw_exit, invocation_path=None, *, run_id=None, embedded=None, dispositions=None, scope="default"):
    path = Path(path)
    observations, blockers = [], []
    try:
        if kind == "rust":
            observations, errors = read_rust_batch(path, raw_exit, run_id=run_id, embedded=embedded)
        elif kind == "invocation":
            invocation = read_json(path, 2)
            if (invocation.get("kind") != "system-scenario" or raw_exit not in (0, 1)
                    or invocation.get("wrapper_exit") != raw_exit
                    or invocation.get("exit", {}).get("code") != raw_exit):
                blockers.append("System invocation did not have a normal native exit")
            observations, errors = read_invocation(path, path.parent.parent.name, run_id=run_id)
            if any((observation.detail.get("evidence") or {}).get("outcome")
                   != ("passed" if raw_exit == 0 else "failed") for observation in observations):
                blockers.append("System native outcome contradicts its exit")
        elif kind == "sql":
            if invocation_path is None:
                observations, errors = read_sql(path, path.stem)
            else:
                invocation_path = Path(invocation_path)
                invocation = read_json(invocation_path, 2)
                ref = invocation.get("materials", {}).get("sql_results")
                referenced = Path(ref) if isinstance(ref, str) else Path("")
                if not referenced.is_absolute():
                    referenced = invocation_path.parent / referenced
                if (invocation.get("kind") != "sql-suite" or not ref
                        or referenced.resolve() != path.resolve()
                        or invocation.get("exit", {}).get("code") != raw_exit):
                    blockers.append("SQL invocation does not bind this native result and exit")
                observations, errors = read_invocation(invocation_path, invocation_path.parent.parent.name, run_id=run_id)
            records = [json.loads(line) for line in path.read_text().splitlines()]
            end = records[-1] if records else {}
            if (end.get("kind") != "end" or end.get("completed") is not True
                    or end.get("exit_code") != raw_exit or raw_exit not in (0, 1)):
                blockers.append("SQL invocation did not have a complete normal native exit")
        else:
            raise ValueError("unknown collection domain")
        blockers.extend(_observations(observations, errors))
        failures = sum(observation.result == "fail" for observation in observations)
        if (raw_exit == 0 and failures) or (raw_exit != 0 and not failures):
            blockers.append("native case results do not explain the invocation exit")
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as error:
        blockers.append(str(error))
    # SQL has statement-level oracles and its own classifier. A Rust or
    # System quarantine can only cover observed, settled member failures.
    allowances = {}
    if not blockers and dispositions and scope != "full" and kind != "sql":
        for observation in observations:
            if observation.result == "fail" and observation.unit.kind in {"rust-test", "system-scenario"}:
                entry = dispositions.excluded(observation.unit)
                if entry:
                    allowances[str(observation.unit)] = entry
    failed = sum(obs.result == "fail" for obs in observations)
    return {"schema": 1, "domain": kind, "scope": scope, "quarantine": allowances,
            "all_failures_quarantined": bool(allowances) and len(allowances) == failed,
            "material": str(path), "raw_exit_code": raw_exit,
            "safe_to_continue": not blockers,
            "observed_results": dict(Counter(observation.result for observation in observations)),
            "blockers": blockers}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("domain", choices=("rust", "invocation", "sql"))
    parser.add_argument("material", type=Path)
    parser.add_argument("raw_exit", type=int)
    parser.add_argument("--invocation", type=Path, help="Bind SQL to its enclosing native invocation")
    parser.add_argument("--run-id")
    parser.add_argument("--scope", choices=("default", "partial", "full"), default="default")
    parser.add_argument("--dispositions", type=Path)
    options = parser.parse_args(argv)
    value = check(options.domain, options.material, options.raw_exit, options.invocation, run_id=options.run_id,
                  scope=options.scope, dispositions=Dispositions.read(options.dispositions) if options.dispositions else None)
    print(json.dumps(value, sort_keys=True))
    return 0 if value["safe_to_continue"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
