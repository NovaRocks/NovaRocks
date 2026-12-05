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
"""Compose coverage, product counterexamples and cleanup obligations separately."""
from collections import defaultdict
import re

from .dispositions import Dispositions
from .model import Attempt
from .scope import required_scopes


def _confirmed_cleanup(observation, confirmations):
    for value in confirmations:
        if value.get("schema") != 1 or value.get("attempt") != observation.attempt:
            continue
        # Confirmation must identify the actual obligation; an unrelated check
        # or a merely saved manual observation cannot discharge it.
        if value.get("scope") not in (None, observation.scope):
            continue
        if value.get("lifecycle") not in (None, observation.lifecycle):
            continue
        if value.get("observation") not in (None, observation.ref):
            continue
        if not any(value.get(key) for key in ("scope", "lifecycle", "observation")):
            continue
        checks = value.get("checks", [])
        if (value.get("summary") == "ok" and value.get("complete") is True
                and checks and all(check.get("ok") is True for check in checks)):
            return True
    return False


# Design: ADR-0186 (docs/adr/ADR-0186-layered-verification-and-read-only-evidence-composition.md)
def compose(target, layer, attempts, declarations, dispositions=None, confirmations=(), enablement=None, *, admission_current=False):
    """Derive a verdict from native observations belonging to one run."""
    scopes = required_scopes(layer, declarations)
    disposition = dispositions if isinstance(dispositions, Dispositions) else Dispositions(dispositions)
    attempts = [value if isinstance(value, Attempt) else Attempt(**value) for value in attempts]
    if len({value.id for value in attempts}) != len(attempts):
        raise ValueError("duplicate attempt identity")
    run_id = target["run_id"]
    for attempt in attempts:
        if attempt.run_id != run_id:
            raise ValueError("attempt belongs to another verification run")
        attempt.validate_observations()
    source_valid = target.get("source_valid", True)
    current = target.get("current_attempt")
    current_ids = {value.id for value in attempts if value.current or value.id == current}
    if layer == "full" and len(current_ids) > 1:
        raise ValueError("full verification has one current attempt")
    if layer == "admission" and admission_current:
        pool = [value for value in attempts if value.id in current_ids]
    elif layer == "admission":
        pool = [value for value in attempts if value.formal
                and value.source.get("dirty") is False
                and re.fullmatch(r"[0-9a-f]{40}", value.source.get("commit", ""))]
    elif layer == "full":
        pool = [value for value in attempts if value.id in current_ids]
    else:
        pool = attempts
    result = {"schema": 2, "layer": layer, "target": target,
              "attempts": [{"id": value.id, "formal": value.formal,
                            "current": value.id in current_ids, "source": value.source,
                            "root": value.root, "errors": list(value.errors)} for value in attempts],
              "scopes": [], "layer_ok": True}
    if layer == "admission":
        result["admission_gaps"] = {"not_admitted": [], "enumeration": list(enablement.enumeration_gaps) if enablement else []}
    observed_by_scope = defaultdict(list)
    for attempt in pool:
        for observation in attempt.observations:
            observed_by_scope[observation.scope].append(observation)
    for scope in scopes:
        functional_side = scope.key.startswith("functional:")
        members = set(scope.units)
        observations = [obs for obs in observed_by_scope[scope.key] if obs.unit in members]
        quarantined = {unit: disposition.excluded(unit) for unit in scope.units if disposition.excluded(unit)}
        excluded = quarantined if layer == "admission" else {}
        gated = [unit for unit in scope.units if unit not in excluded]
        counter, passes, diagnostic = defaultdict(list), defaultdict(list), defaultdict(list)
        records, obligations = [], {}
        for obs in observations:
            matched = source_valid and obs.run_id == run_id
            category = "inapplicable"
            if obs.result in {"cancelled", "unknown", "not_run"} or obs.detail.get("inputs_observed") is False:
                category = "coverage_gap"
            elif matched and obs.applicability != "canonical":
                category = "diagnostic"
                diagnostic[obs.unit].append(obs)
            elif matched and obs.result == "fail":
                category = "counterexample"
                counter[obs.unit].append(obs)
            elif matched and obs.result == "pass":
                category = "pass"
                passes[obs.unit].append(obs)
            record = obs.to_dict()
            record.update(category=category,
                          source="current" if obs.attempt in current_ids else "earlier_attempt",
                          source_eligible=matched,
                          disposition=disposition.match(obs) if matched else None)
            records.append(record)
            if obs.cleanup != "ok" and not _confirmed_cleanup(obs, confirmations):
                key = (obs.attempt, obs.lifecycle, obs.cleanup)
                obligations[key] = {"attempt": obs.attempt, "scope": scope.key,
                                    "lifecycle": obs.lifecycle, "summary": obs.cleanup,
                                    "ref": obs.ref}

        lifecycles = defaultdict(list)
        for obs in observations:
            lifecycles[(obs.attempt, obs.lifecycle)].append(obs)
        eligible = []
        for (attempt_id, lifecycle), execution in sorted(lifecycles.items()):
            # Duplicate terminal records in one lifecycle are ambiguous. They
            # remain observations but cannot establish positive coverage.
            covered = defaultdict(list)
            for observation in execution:
                covered[observation.unit].append(observation)
            if any(len(covered.get(unit, ())) != 1 for unit in gated):
                continue
            coverage = [covered[unit][0] for unit in gated]
            if not coverage:
                continue
            if not all(source_valid and obs.record_complete and obs.terminated and obs.result in {"pass", "fail"}
                    and (obs.cleanup == "ok" or _confirmed_cleanup(obs, confirmations))
                    and obs.applicability == "canonical"
                    and (not functional_side or obs.detail.get("side_passed") is True)
                    for obs in coverage):
                continue
            eligible.append({"attempt": attempt_id, "lifecycle": lifecycle,
                             "source": "current" if attempt_id in current_ids else "earlier_attempt",
                             "refs": [obs.ref for obs in coverage],
                             "scope": scope.key})
        all_counter = [obs for unit in gated for obs in counter[unit]]
        undisposed = [obs for obs in all_counter if functional_side or not
                      (layer in {"dev", "admission"} and disposition.match(obs))]
        if not gated:
            verdict = "excluded"
        elif any(counter[unit] and passes[unit] for unit in gated):
            verdict = "inconsistent"
        elif undisposed:
            verdict = "failed"
        elif functional_side and any(obs.detail.get("side_terminal") is True
                                     and obs.detail.get("side_passed") is not True
                                     for obs in observations):
            verdict = "failed"
        elif eligible:
            verdict = "known_failure" if all_counter else "satisfied"
        elif all_counter:
            verdict = "not_run"
        elif any(passes[unit] or diagnostic[unit] for unit in gated):
            verdict = "diagnostic_only"
        elif layer == "dev" and scope.deferred:
            verdict = "deferred"
        else:
            verdict = "not_run"
        eligible.sort(key=lambda value: (value["source"] != "current", value["attempt"], value["lifecycle"]))
        item = {"key": scope.key, "units": [str(unit) for unit in scope.units],
                "gated_units": [str(unit) for unit in gated], "verdict": verdict,
                "excluded": {str(unit): entry for unit, entry in excluded.items()},
                "quarantined": {str(unit): entry for unit, entry in quarantined.items()},
                "observations": sorted(records, key=lambda record: (record["attempt"], record["lifecycle"], record["unit"], record["ref"])),
                "accepted_execution": eligible[0] if eligible else None,
                "eligible_executions": eligible,
                "cleanup_obligations": [obligations[key] for key in sorted(obligations)],
                "stale_known_failures": disposition.stale([
                    obs for obs in observations if source_valid
                    and obs.applicability == "canonical"]),
                "deferred": scope.deferred if verdict == "deferred" else None}
        if layer == "admission" and enablement and not enablement.covers(scope):
            item["verdict"] = "not_admitted"
            item["reason"] = enablement.reason(scope)
            result["admission_gaps"]["not_admitted"].append({"key": scope.key, "reason": item["reason"]})
        result["scopes"].append(item)
    if layer in {"admission", "full"}:
        _derive_rust_aggregate(result, pool, current_ids, target, scopes)
    result["layer_ok"] = source_valid and bool(scopes) and all(item["verdict"] in {"satisfied", "known_failure", "excluded", "not_admitted"}
                             and not item["cleanup_obligations"] for item in result["scopes"])
    return result


def _batch_ok(observation):
    index = observation.detail.get("batch_index", {})
    stages = index.get("stages", {})
    return (all(stages.get(name, {}).get("started") is not False
                for name in ("error_manifest", "nextest", "doctest"))
            and observation.record_complete and observation.terminated
            and observation.cleanup == "ok" and observation.applicability == "canonical"
            and index.get("complete") is True and not index.get("errors") and not index.get("error")
            and not index.get("cancelled") and observation.result != "cancelled"
            and all(stages.get(name, {}).get("returncode") == 0 and not stages[name].get("errors")
                    for name in ("prepare", "error_manifest"))
            and stages.get("nextest", {}).get("returncode") in {0, 100}
            and not stages.get("nextest", {}).get("errors")
            # Cargo 101 conflates assertion failures and build/environment errors.
            # Without a native discriminator it cannot establish batch coverage.
            and stages.get("doctest", {}).get("returncode") == 0
            and not stages.get("doctest", {}).get("errors"))


def _derive_rust_aggregate(result, pool, current_ids, target, scopes):
    key = "stage:workspace nextest and doctests"
    aggregate = next((item for item in result["scopes"] if item["key"] == key), None)
    if aggregate is None or aggregate["verdict"] in {"not_admitted", "excluded"}:
        return
    members = [item for item in result["scopes"]
               if item["key"].startswith(("rust-test:", "rust-doctest:")) and item["verdict"] != "not_admitted"]
    observations = [obs for attempt in pool if attempt.id in current_ids for obs in attempt.observations if obs.scope == key]
    declarations = {scope.key: scope for scope in scopes}
    valid_batch = [obs for obs in observations if target.get("source_valid", True) and _batch_ok(obs)]
    member_coverage = any(all(_member_in_batch(item, obs, declarations[item["key"]]) for item in members)
                          for obs in valid_batch)
    if any(item["verdict"] in {"failed", "inconsistent"} for item in members):
        verdict = "failed"
    elif (not valid_batch or not member_coverage or not members or not any(item["key"] == "rust-doctest:workspace" for item in members)
          or any(item["verdict"] not in {"satisfied", "known_failure", "excluded"} for item in members)):
        verdict = "not_run"
    else:
        verdict = "satisfied"
    aggregate["verdict"] = verdict
    aggregate["member_derived"] = {"verdict": verdict, "members": [{"key": item["key"], "verdict": item["verdict"]} for item in members],
                                    "batch_ok": bool(valid_batch), "member_coverage": member_coverage}
    aggregate["native_exit"] = [{"attempt": obs.attempt, "ref": obs.ref,
                                 "code": obs.detail.get("invocation", {}).get("exit", {}).get("code"),
                                 "batch_exit": obs.detail.get("batch_index", {}).get("exit_code")}
                                for obs in observations]


def _member_in_batch(member, batch, declaration):
    if member["verdict"] == "excluded":
        return True
    batch_root = batch.detail.get("batch_root")
    if not batch_root:
        return False
    for execution in member["eligible_executions"]:
        if execution["attempt"] != batch.attempt:
            continue
        observations = [obs for obs in member["observations"]
                        if obs["attempt"] == execution["attempt"] and obs["lifecycle"] == execution["lifecycle"]
                        and obs["ref"] in execution["refs"]]
        if observations and all(obs["detail"].get("batch_root") and
                                (declaration.tier == "heavy" or obs["detail"]["batch_root"] == batch_root)
                                for obs in observations):
            return True
    return False
