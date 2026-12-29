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
"""Read producer-owned raw materials; never repair, rewrite, or infer history.

All paths refer to retained materials. Missing or unsupported facts remain
coverage gaps. A complete execution domain does not require a complete batch.
"""
import hashlib
import json
import os
from pathlib import Path
import re
import xml.etree.ElementTree as ET

from .identity import store_only_tool_config
from .model import Attempt, Observation, Scope, UnitKey
from .scope import default_scope


class MaterialError(ValueError):
    pass


def read_json(path, schema=1, schema_field="schema"):
    try:
        value = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, UnicodeError, ValueError) as error:
        raise MaterialError("cannot read {}: {}".format(path, error)) from error
    allowed = schema if isinstance(schema, tuple) else (schema,)
    if not isinstance(value, dict) or value.get(schema_field) not in allowed:
        raise MaterialError("unsupported schema in " + str(path))
    return value


def _path(root, ref):
    value = ref.get("path") if isinstance(ref, dict) else ref
    if not value:
        raise MaterialError("missing material reference")
    path = Path(value)
    return path if path.is_absolute() else Path(root) / path


def _owned_material(base, ref, owner):
    path = _path(base, ref).resolve()
    if Path(owner).resolve() not in path.parents:
        raise MaterialError("material is outside its owning attempt or batch: " + str(path))
    return path


def _batch_material(root, ref):
    _owned_material(root, ref, root)
    return _verified_path(root, ref)


def _verified_path(root, ref):
    path = _path(root, ref)
    if isinstance(ref, dict) and ref.get("exists") is False:
        raise MaterialError("material did not exist at checkpoint: " + str(path))
    if isinstance(ref, dict) and ref.get("sha256"):
        if hashlib.sha256(path.read_bytes()).hexdigest() != ref["sha256"]:
            raise MaterialError("material digest differs: " + str(path))
    return path


def _read_ref(root, ref, schema=1):
    path = _verified_path(root, ref)
    return read_json(path, schema)


def scope_index(declarations):
    if isinstance(declarations, dict):
        return declarations
    result = {}
    for value in declarations:
        scope = Scope.parse(value)
        for unit in scope.units:
            if unit in result and result[unit] != scope.key:
                raise MaterialError("native unit is declared in more than one scope: " + str(unit))
            result[unit] = scope.key
    return result


def _scope_for(unit, declarations):
    return declarations.get(unit) or default_scope(unit)


def resource_cleanup(resources):
    if not isinstance(resources, list):
        return "unknown"
    states = [item.get("state") for item in resources]
    if "cleanup_failed" in states:
        return "violation"
    return "ok" if all(state == "released" for state in states) else "unknown"


def read_monitor_cleanup(path):
    """Read G6a summary or native monitor events, including pretty JSON."""
    path = Path(path)
    try:
        raw = path.read_bytes()
        if not raw.endswith(b"\n"):
            return "unknown"
        try:
            summary = json.loads(raw)
        except ValueError:
            summary = None
        if isinstance(summary, dict) and "ok" in summary:
            if summary.get("schema") != 1:
                return "unknown"
            if (summary.get("errors") or summary.get("late_registrations")
                    or any(item.get("violations") for item in summary.get("records", []))):
                return "violation"
            return "ok" if (summary.get("ok") is True and summary.get("complete") is True
                            and summary.get("registration_closed") is True) else "unknown"
        events = [json.loads(line) for line in raw.splitlines()]
    except (OSError, UnicodeError, ValueError, TypeError):
        return "unknown"
    if (not events or not all(isinstance(event, dict) and event.get("schema") == 1 for event in events)
            or events[0].get("event") != "Pending"):
        return "unknown"
    final = events[-1]
    required = {"status_raw", "startup_error", "owner_lost", "errors", "cleanup_complete"}
    if (final.get("event") != "Final" or not required.issubset(final)
            or not isinstance(final["errors"], list) or type(final["cleanup_complete"]) is not bool):
        return "unknown"
    if (final["errors"] or final["cleanup_complete"] is False
            or any(event.get("event") == "CleanupIncomplete" for event in events)
            or path.with_name("caller-drop-error.txt").exists()):
        return "violation"
    return "ok"


def system_cleanup(teardown, monitors=()):
    """Only real cleanup failures are violations; launch failure is execution."""
    if not teardown:
        return "unknown"
    if teardown.get("schema") != 1:
        return "unknown"
    fixture, cluster = teardown.get("fixture", {}), teardown.get("cluster", {})
    resources = resource_cleanup(fixture.get("resources"))
    if (resources == "violation" or fixture.get("teardown", {}).get("status") == "failed"
            or cluster.get("shutdown") == "failed" or "violation" in monitors):
        return "violation"
    if (resources == "unknown" or (cluster.get("partial_cleanup") == "monitor"
                                  and (not monitors or any(value != "ok" for value in monitors)))
            or fixture.get("teardown", {}).get("status") not in {"ok", "not_applicable"}
            or cluster.get("shutdown") not in {"ok", "not_applicable"}):
        return "unknown"
    return "ok"


def sql_failure_sources(failure):
    """Only unresolved leaves carry a source. Cleanup is orthogonal to it."""
    sources, pending = set(), [failure]
    while pending:
        current = pending.pop()
        if not isinstance(current, dict):
            continue
        if current.get("cleanup") is True:
            sources.add("cleanup")
        if current.get("primary_failure"):
            pending.append(current["primary_failure"])
        elif current.get("source") in ("assertion", "service", "preparation", "cleanup"):
            sources.add(current["source"])
        else:
            sources.add("unknown")
        pending.extend(current.get("additional_failures") or [])
    return sorted(sources)


def _sql_case_cleanup_failed(failure):
    return 'cleanup' in sql_failure_sources(failure)


def sql_cleanup(records):
    fixtures = [value for value in records if value.get("kind") == "fixture"]
    servers = [value for value in records if value.get("kind") == "server"]
    selection = any(value.get("kind") == "selection" for value in records)
    if not fixtures:
        return "unknown"
    resources = [resource_cleanup(fixture.get("resources")) for fixture in fixtures]
    shutdown = [fixture.get("shutdown", {}).get("status") for fixture in fixtures]
    server_cleanup = [value.get("cleanup", {}).get("status") for value in servers]
    if "violation" in resources or "failed" in shutdown or "failed" in server_cleanup:
        return "violation"
    if "unknown" in resources or (selection and not servers):
        return "unknown"
    if any(status not in {"ok", "not_called"} for status in shutdown):
        return "unknown"
    if any(status not in {"ok", "external", "not_launched"} for status in server_cleanup):
        return "unknown"
    return "ok"


def platform_recorded(value):
    return (isinstance(value, dict) and
            all(isinstance(value.get(key), str) and value[key].strip()
                for key in ('system', 'machine')))


SQL_ORACLES = {"result_set", "expected_error", "explain_contains", "explain_not_contains",
               "be_log", "runtime_lifecycle", "native_fault", "text_assertions", "imv_equivalence",
               "imv_stateless_rebuild", "mv_rest_document_graph", "iceberg_orphan_absent",
               "iceberg_view_fixture", "iceberg_view_fixture_unchanged",
               "update_count", "statement_stats", "statement_stage_exists", "statement_detail"}


SQL_EVIDENCE_VERSION = 2


def sql_regression_run(run):
    """Whether the run is a plain NovaRocks verification of suite members.

    A record that does not state all of this stays readable for investigation,
    but cannot prove which engine and configuration it describes.
    """
    return (run.get("sql_evidence_version") == SQL_EVIDENCE_VERSION
            and run.get("mode") == "verify" and run.get("engines") == ["novarocks"]
            and "verify_profile" in run and run["verify_profile"] is None
            and run.get("ad_hoc") is False)


def sql_obligation(run, case, suite=None):
    verification = run.get("verification", {})
    if (not sql_regression_run(run) or verification.get("verify_enabled") is not True
            or verification.get("update_expected")
            or verification.get("float_epsilon") is not None
            or verification.get("order_sensitive_default")
            or verification.get("rewrite_explain_contains_as_not_contains")
            or verification.get("target_session_sql") or verification.get("dry_run")):
        return False
    if suite is not None and suite.get("verify_enabled") is not True:
        return False
    oracle = case.get("oracle", {})
    if not isinstance(oracle.get("required"), list) or not isinstance(oracle.get("executed"), list):
        return False
    if any(value.get("kind") not in SQL_ORACLES for value in oracle["required"] + oracle["executed"]):
        return False
    if any(value.get("policy", {}).get("explain_rewritten") for value in oracle["executed"]):
        return False
    # On a product failure later oracles may be unreachable. This remains a
    # canonical counterexample, whereas a passing record must prove each oracle.
    if case.get("status") == "pass":
        # The SQL runner aggregates all submissions of a selected step. A
        # later retry cannot supply another verdict or erase its requirement.
        native = [row.get("step") for row in oracle["required"] if row.get("kind") == "native_fault"]
        if any(type(step) is not int or step < 1 for step in native) or len(native) != len(set(native)):
            return False
        if any(row.get("kind") == "native_fault" and row.get("step") not in native
               for row in oracle["executed"]):
            return False
        for required in oracle["required"]:
            actual = [value for value in oracle["executed"]
                      if (value.get("step"), value.get("kind")) == (required.get("step"), required.get("kind"))]
            if len(actual) != 1 or actual[0].get("outcome") != "pass":
                return False
    return True


def _sql_functional_batches(run, records, invocation):
    """Check the actual batch plan and entry facts against the frozen owners."""
    selection = run.get("selection", {})
    storage = selection.get("storage")
    expected = {}
    storage_bound = False
    for row in invocation["batch_requirements"]:
        label = row["fixture"]
        if "fixture_by_storage" in row:
            storage_bound = True
            label = row["fixture_by_storage"].get(storage)
            if label is None:
                return False
        for case in row["cases"]:
            member = f"sql-case:{row['suite']}/{case}"
            if member in expected:
                return False
            expected[member] = (row["profile"], label)
    batches = selection.get("batches", [])
    actual = {}
    membership = {}
    for batch in batches:
        if storage_bound and batch.get("storage") != storage:
            return False
        for member in batch["members"]:
            if member in actual:
                return False
            actual[member] = (batch["profile"], batch["fixture"])
            if storage_bound:
                membership[member] = batch.get("index")
                if type(membership[member]) is not int or membership[member] < 1:
                    return False
    if actual != expected or set(actual) != set(invocation["units"]):
        return False
    if storage_bound:
        observed = {}
        selected = {}
        for record in records:
            if record.get("kind") == "case":
                member = f"sql-case:{record['suite']}/{record['case']}"
                if member in observed:
                    return False
                observed[member] = record.get("batch")
            elif record.get("kind") == "selection":
                for suite in record["suites"]:
                    for case in suite["cases"]:
                        member = f"sql-case:{suite['suite']}/{case['case']}"
                        if member in selected:
                            return False
                        selected[member] = record.get("batch")
        if observed != membership or selected != membership:
            return False
        settled = [record for record in records if record.get("kind") == "batch_end"]
        if ([record.get("index") for record in settled] != [batch["index"] for batch in batches]
                or any(record.get("exit_code") not in (0, 1) for record in settled)):
            return False
    return [record["planned"] for record in records if record.get("kind") == "batch_start"] == batches


def sql_batch_errors(run, records):
    """Compare every launch to the native plan, including batches with no selection."""
    batches = run.get("selection", {}).get("batches")
    if batches is None:
        return [] if run.get("schema") == 2 else ["missing native SQL batch plan"]
    errors = []
    plans = {item.get("index"): item for item in batches}
    if not batches or len(plans) != len(batches) or None in plans:
        return ["invalid SQL launch plan"]
    if ([row.get("planned") for row in records if row.get("kind") == "batch_start"] != batches
            or [row.get("index") for row in records if row.get("kind") == "batch_end"] != list(plans)
            or any(row.get("kind") == "batch_unstarted" for row in records)):
        errors.append("incomplete or contradictory frozen native batches")
    seen = set()
    for index, plan in plans.items():
        rows = [row for row in records if row.get("batch") == index]
        starts = [row.get("planned") for row in rows if row["kind"] == "batch_start"]
        ends = [row for row in rows if row["kind"] == "batch_end"]
        selections = [row for row in rows if row["kind"] == "selection"]
        selected = [f"sql-case:{suite['suite']}/{case['case']}" for row in selections
                    for suite in row["suites"] for case in suite["cases"]]
        cases = [row for row in rows if row["kind"] == "case"]
        actual = [f"sql-case:{row['suite']}/{row['case']}" for row in cases]
        members = plan["members"]
        if (starts != [plan] or len(selections) != 1 or not members
                or seen.intersection(members) or len(set(members)) != len(members)
                or sorted(selected) != sorted(members) or sorted(actual) != sorted(members)):
            errors.append(f"SQL batch {index} does not cover its planned members")
        seen.update(members)
        failure = any(row.get("status") == "fail" for row in cases)
        if (len(ends) != 1 or ends[0].get("error") is not None or ends[0].get("index") != index
                or ends[0].get("exit_code") != int(failure)):
            errors.append(f"SQL batch {index} failed outside its case assertions: {ends}")
        if (sql_cleanup(rows) != "ok" or any(row.get("init", {}).get("status") == "failed"
                                             for row in rows if row["kind"] == "suite")):
            errors.append(f"SQL batch {index} setup or cleanup incomplete")
    if any(row.get("batch") not in plans for row in records if row["kind"] in {"case", "selection"}):
        errors.append("SQL execution outside the planned batches")
    return errors


def sql_records(path):
    records, errors = [], []
    try:
        raw = path.read_bytes()
    except OSError as error:
        return [], [str(error)]
    lines = raw.splitlines(keepends=True)
    for number, line in enumerate(lines, 1):
        if not line.endswith(b"\n"):
            errors.append("unfinished SQL record {}:{}".format(path, number))
            break
        try:
            value = json.loads(line)
            if not isinstance(value, dict):
                raise ValueError("record is not an object")
            records.append(value)
        except (UnicodeError, ValueError) as error:
            errors.append("invalid SQL record {}:{}: {}".format(path, number, error))
            break
    return records, errors


def read_sql(path, attempt_id, declarations=(), invocation=None, *, run_id=None, parsed=None):
    """Return (observations, errors), preserving selected but unexecuted cases."""
    declarations = scope_index(declarations)
    path = Path(path)
    records, errors = parsed if parsed is not None else sql_records(path)
    if not records and errors and not path.is_file():
        return [], errors
    errors = list(errors)
    run = records[0] if records and records[0].get("kind") == "run" else {}
    schema_ok = run.get("schema") in {2, 3}
    if invocation is not None and run:
        expected = {key: invocation.get(key) for key in ("run_id", "attempt_id", "invocation_id")}
        if run.get("verification_run") != expected:
            raise MaterialError("SQL results belong to another verification invocation: " + str(path))
    run_id = run_id or (run.get("verification_run") or {}).get("run_id") or attempt_id
    if not schema_ok:
        errors.append("unsupported or missing SQL run schema")
    selections = [value for value in records if value.get("kind") == "selection"]
    batches = [value.get("batch") for value in selections]
    if (any(type(batch) is not int or batch < 1 for batch in batches if batch is not None)
            or (len(selections) > 1 and (None in batches or len(set(batches)) != len(batches)))):
        errors.append("SQL selections lack distinct launch batches")
    for selection in selections:
        for field in ("unresolved_only", "unresolved_skip"):
            if selection.get(field):
                errors.append("unresolved SQL selection {}: {}".format(field, selection[field]))
    observations = []
    run_end = records[-1] if records and records[-1].get("kind") == "end" else {}
    historical_cleanup = (
        run_end.get("scratch_cleanup", {}).get("status")
        if run.get("schema") == 2 else None
    )
    namespace_diagnostics = [record for record in records if record.get("kind") == "namespace_cleanup"]
    functional_side = invocation is not None and invocation.get("kind") == "functional-sql"
    if functional_side:
        code = invocation.get("exit", {}).get("code")
        exited = type(code) is int and "ended_at" in invocation
        lifecycle_settled = exited and (
            historical_cleanup in {"ok", "not_needed"} if run.get("schema") == 2
            else sql_cleanup(records) == "ok"
        )
    for selection, suite in ((selection, suite) for selection in selections
                             for suite in selection.get("suites", [])):
        if (not isinstance(suite, dict) or not isinstance(suite.get("suite"), str)
                or not isinstance(suite.get("cases"), list)
                or any(not isinstance(case, dict) or not isinstance(case.get("case"), str)
                       for case in suite.get("cases", []))):
            errors.append("invalid SQL suite selection")
            continue
        name = suite["suite"]
        batch_records = [value for value in records if value.get("batch") == selection.get("batch")]
        cleanup = "violation" if historical_cleanup == "failed" else sql_cleanup(batch_records)
        if functional_side and not lifecycle_settled and cleanup != "violation":
            cleanup = "unknown"
        if invocation is not None and invocation.get("materials", {}).get("external_fixture"):
            external = invocation.get("cleanup", {}).get("summary", "unknown")
            if external == "violation":
                cleanup = "violation"
            elif external != "ok" and cleanup != "violation":
                cleanup = "unknown"
        cases = [value for value in batch_records if value.get("kind") == "case" and value.get("suite") == name]
        closure = {(value.get("suite"), value.get("lifecycle_id")): value for value in batch_records if value.get("kind") == "suite"}
        by_case = {}
        for value in cases:
            by_case.setdefault(value.get("case"), []).append(value)
        for selected in suite.get("cases", []):
            unit = UnitKey("sql-case", name + "/" + selected["case"])
            values = by_case.get(selected["case"], []) or [{}]
            for value in values:
                lifecycle = value.get("lifecycle_id", "unexecuted:" + name)
                end = closure.get((name, lifecycle), {})
                status = value.get("status", "not_run")
                if status not in {"pass", "fail", "not_run"}:
                    status = "unknown"
                version = run.get("sql_evidence_version")
                sources = sql_failure_sources(value.get("failure"))
                if version is None:
                    sources = [key for key in sources if key != "unknown"]
                blocked = (bool(set(sources) - {"assertion"}) or
                           (version is not None and status == "fail" and sources != ["assertion"]))
                scope_cleanup = ("violation" if (
                    end.get("cleanup", {}).get("status") == "failed"
                    or "cleanup" in sources) else cleanup)
                if end.get("cleanup", {}).get("status") not in {"ok", "failed"} and scope_cleanup != "violation":
                    scope_cleanup = "unknown"
                stable = (end.get("inputs_stable") is True
                          and end.get("inputs_end_sha256") == suite.get("inputs_sha256")
                          and suite.get("inputs_sha256") is not None)
                failure = value.get("failure") or {}
                actually_executed = (status in {"pass", "fail"}
                                     and value.get("reason") not in {"suite_init_failed", "load_failed"}
                                     and failure.get("class") != "load" and "preparation" not in sources)
                complete = bool(end and selected["case"] in end.get("executed_cases", []) and actually_executed)
                observations.append(Observation(unit, _scope_for(unit, declarations), attempt_id,
                    (invocation["invocation_id"] + ":" if invocation else "") + lifecycle,
                    run_id, status, complete and schema_ok and not errors,
                    actually_executed, scope_cleanup,
                    "canonical" if schema_ok and stable and platform_recorded(run.get("platform"))
                    and not blocked and sql_obligation(run, value, suite) else "diagnostic",
                    value.get("failure"), str(path) + "#" + name + "/" + selected["case"],
                    {"oracle": value.get("oracle"), "reason": value.get("reason"), "raw": value,
                     "failure_sources": sources, "sql_evidence_version": version,
                     "batch": selection.get("batch"),
                     "inputs_observed": stable, "native_lifecycle": lifecycle}))
    if not selections and invocation is not None:
        cleanup = "violation" if historical_cleanup == "failed" else sql_cleanup(records)
        if functional_side and not lifecycle_settled and cleanup != "violation":
            cleanup = "unknown"
        for native in invocation.get("units", []):
            unit = UnitKey.parse(native)
            observations.append(Observation(unit, _scope_for(unit, declarations), attempt_id,
                invocation["invocation_id"], run_id,
                "not_run", False, False, cleanup, "invalid", None, str(path),
                {"reason": "selection was not reached", "raw": records}))
    if (invocation is not None and not functional_side and "batch_requirements" in invocation
            and run_end.get("completed") is True and not _sql_functional_batches(run, records, invocation)):
        errors.append("completed SQL invocation does not match the frozen native batches")
    # Diagnose the whole invocation without erasing a completed earlier batch.
    errors.extend(sql_batch_errors(run, records))
    if (run_end.get("error") is not None or sum(row.get("kind") == "end" for row in records) > 1):
        errors.append("SQL run has a terminal error or conflicting end records")
    # Fixture startup may fail before selection. The caller's saved selection
    # still defines required units; no phantom execution is invented here.
    if functional_side:
        expected = {UnitKey.parse(unit) for unit in invocation.get("units", [])}
        if any(obs.unit not in expected for obs in observations):
            errors.append("SQL results contain a member outside the frozen invocation")
        complete = bool(run_end.get("completed") is True and exited
                        and run_end.get("exit_code") == code and not errors)
        if complete and not _sql_functional_batches(run, records, invocation):
            errors.append("completed SQL invocation does not match the frozen native batches")
        for obs in observations:
            if obs.scope == "functional:sql":
                obs.lifecycle = invocation["invocation_id"]
            obs.detail.update(invocation=invocation, side_terminal=complete,
                              side_passed=complete and code == 0 and lifecycle_settled and not errors,
                              invocation_exited=exited, lifecycle_settled=lifecycle_settled,
                              namespace_cleanup=namespace_diagnostics)
            if run.get("schema") == 2:
                obs.detail.update(scratch_cleanup=historical_cleanup,
                                  budget={"request": run.get("fixture_budget_request"),
                                          "effective": run.get("fixture_run")})
        seen = {obs.unit for obs in observations}
        for unit in sorted(expected - seen):
            observations.append(Observation(unit, _scope_for(unit, declarations), attempt_id,
                invocation["invocation_id"], run_id, "not_run", False, False, "unknown",
                "invalid", None, str(path), {"invocation": invocation, "side_terminal": complete,
                    "reason": "member was not accounted for by a native batch"}))
    return observations, errors


def _rust_cleanup(document):
    if document is None:
        return "unknown"
    if (document.get("errors") or document.get("late_registrations")
            or any(item.get("violations") for item in document.get("records", []))):
        return "violation"
    return "ok" if document.get("complete") is True and document.get("ok") is True else "unknown"


def read_rust_batch(path, raw_exit, *, run_id=None, embedded=None, attempt_id=None, declarations=()):
    """Bind a finished batch to its original preparation and selected actions."""
    blockers = []
    index = read_json(path / "execution-index.json", 2)
    if (index.get("complete") is not True or index.get("cancelled") != []
            or index.get("error")
            or index.get("exit_code") != raw_exit or raw_exit not in (0, 1)):
        blockers.append("Rust batch did not complete normally")
    if run_id and (index["run_id"] != run_id or index["attempt_id"] != (attempt_id or run_id)):
        blockers.append("unexpected Rust run or attempt")
    for name, allowed in (("prepare", (0,)), ("error_manifest", (0,)),
                          ("nextest", (0, 100)), ("doctest", (0, 101))):
        stage = index.get("stages", {}).get(name, {})
        if name == "doctest" and embedded is not None:
            if (stage.get("skipped") is not True or stage.get("started") is not False
                    or stage.get("returncode") is not None or stage.get("errors")):
                blockers.append("embedded batch must explicitly skip doctest")
            continue
        if name == "prepare" and stage.get("adopted") is True:
            origin = index["preparation"]
            inputs = Path(origin["inputs"])
            receipt = read_json(inputs / "preparation.json")
            if (stage.get("started") is not False or stage.get("returncode") != 0
                    or stage.get("errors") or origin.get("adopted") is not True
                    or not origin.get("id") or origin["id"] != stage.get("preparation_id")
                    or inputs.resolve() != (path / index["materials"]["inputs"]["path"]).resolve()
                    or receipt.get("inputs") != str(inputs) or receipt.get("preparation_id") != origin["id"] or receipt.get("exit_code") != 0
                    or (embedded is not None and origin["id"] != embedded["preparation_id"])):
                blockers.append("invalid adopted Rust preparation")
            continue
        if (stage.get("returncode") not in allowed or stage.get("errors") != []
                or stage.get("started") is not True or (name == "prepare" and embedded is not None)):
            blockers.append("incomplete or abnormal Rust stage: " + name)
    observations, errors = read_rust(
        path, index["attempt_id"], declarations, run_id=index["run_id"],
        preparation=embedded["prepared"] if embedded else None,
        mode="loom" if embedded else "default")

    if embedded is not None and sorted("rust-test:" + obs.unit.id for obs in observations) != sorted(embedded["members"]):
        blockers.append("incomplete embedded model coverage")
    if not any(value.unit.kind == "rust-test" for value in observations):
        blockers.append("Rust selection has no native tests")
    return observations, blockers + errors


def read_rust(root, attempt_id, declarations=(), *, run_id=None, preparation=None, mode="default"):
    declarations = scope_index(declarations)
    root = Path(root)
    errors, observations = [], []
    try:
        index = read_json(root / "execution-index.json", 2)
    except MaterialError as error:
        return [], [str(error)]
    native_run = index.get("run_id")
    if (not native_run or index.get("attempt_id") != attempt_id or index.get("batch_id") != root.name
            or (run_id is not None and run_id != native_run)):
        raise MaterialError("Rust batch belongs to another run, attempt or batch: " + str(root))
    materials = index.get("materials", {})
    try:
        inputs = _path(root, materials.get("inputs"))
        if preparation is not None and inputs.resolve() != Path(preparation).resolve():
            raise MaterialError("Rust batch refers to another preparation")
        selected = json.loads(_batch_material(root, materials["selection"]).read_text())
        prepared = read_json(inputs / "prepared.json", 2)
        bindings_path = _path(root, materials["test_bindings"])
        if bindings_path.resolve() != (inputs / "test-artifacts.json").resolve():
            raise MaterialError("Rust test binding is outside the shared preparation")
        bindings = _read_ref(root, materials["test_bindings"], 2)
        tool = _batch_material(root, materials["tool_config"]).read_text()
        tool_ok = store_only_tool_config(tool)
        if not tool_ok:
            errors.append("nextest tool config contains undeclared execution settings")
    except (MaterialError, OSError, ValueError, KeyError) as error:
        return [], [str(error)]
    for domain in ("nextest", "doctest"):
        stage = index.get("stages", {}).get(domain, {})
        if stage.get("skipped") is True:
            continue
        code = stage.get("returncode")
        terminated = code is not None and stage.get("started") is not False
        try:
            cleanup_ref = materials["rust_cleanup" if domain == "nextest" else "doctest_cleanup"]
            cleanup_doc = read_json(_batch_material(root, cleanup_ref))
        except (MaterialError, OSError, KeyError) as error:
            cleanup_doc = None
            if terminated:
                errors.append(str(error))
        cleanup = _rust_cleanup(cleanup_doc)
        execution_root = root / ("rust-run" if domain == "nextest" else "doctest-run")
        if not terminated and stage.get("started") is not True and not execution_root.exists():
            cleanup = "ok"
        complete = bool(terminated and not stage.get("errors") and cleanup_doc
                        and cleanup_doc.get("complete") is True)
        if domain == "doctest":
            unit = UnitKey("rust-doctest", "workspace")
            result = "pass" if code == 0 else "fail" if terminated else "not_run"
            if code is not None and (code < 0 or 129 <= code <= 192):
                result = "cancelled"
            observations.append(Observation(unit, _scope_for(unit, declarations), attempt_id, "doctest",
                native_run, result, complete, terminated, cleanup, "canonical", None,
                str(root / "execution-index.json") + "#stages.doctest",
                {"batch_root": str(root.resolve())}))
            continue
        junit_cases = {}
        report = materials.get("junit", {})
        try:
            tree = ET.parse(_batch_material(root, report))
            for suite in tree.iter("testsuite"):
                for case in suite.findall("testcase"):
                    binary = case.get("classname") or suite.get("name")
                    key = binary + "::" + case.get("name", "")
                    if key in junit_cases:
                        raise MaterialError("duplicate native testcase in JUnit")
                    junit_cases[key] = case
        except (OSError, ET.ParseError, MaterialError, TypeError) as error:
            errors.append(str(error))
            complete = False
        complete = complete and report.get("complete") is True and tool_ok
        for binary_id, suite in selected.get("rust-suites", {}).items():
            for name, case in suite.get("testcases", {}).items():
                if case.get("filter-match", {}).get("status") != "matches":
                    continue
                native = binary_id + "::" + name
                unit = UnitKey("rust-test", native, mode)
                bound = bindings.get("binaries", {}).get(binary_id)
                if not bound:
                    errors.append("missing prepared test binding for " + binary_id)
                raw = junit_cases.get(native)
                result = "not_run"
                if raw is not None:
                    result = "fail" if raw.find("failure") is not None or raw.find("error") is not None else "not_run" if raw.find("skipped") is not None else "pass"
                raw_result = result
                if not terminated and result == "pass":
                    result = "not_run"
                if code is not None and (code < 0 or 129 <= code <= 192) and result == "not_run":
                    result = "cancelled"
                observations.append(Observation(unit, _scope_for(unit, declarations), attempt_id, "nextest",
                    native_run, result, complete and raw is not None and bool(bound), terminated and result in {"pass", "fail"},
                    cleanup, "canonical" if tool_ok else "diagnostic", None,
                    str(_path(root, report)) + "#" + native if report else str(root / "execution-index.json"),
                    {"batch_root": str(root.resolve()), "batch_complete": index.get("complete"), "domain_returncode": code, "raw_result": raw_result}))
    return observations, errors


def system_native_exit(native, argv):
    """Return only a native wait observed by the owner of this command."""
    waited, code = native.get("wait_status"), native.get("returncode")
    if (not argv or native.get("argv") != argv or not native.get("finished_at")
            or type(waited) is not int or type(code) is not int
            or not (os.WIFEXITED(waited) or os.WIFSIGNALED(waited))
            or os.waitstatus_to_exitcode(waited) != code):
        raise ValueError("System process owner did not witness the native command exit")
    return code


def _registered_process_closed(record):
    final = record.get("final") or {}
    return (record.get("complete") is True and not record.get("violations")
            and final.get("cleanup_complete") is True and final.get("errors") == []
            and final.get("owner_lost") is False and final.get("startup_error") is None
            and type(final.get("status_raw")) is int)


def _system_process_owner(journal, invocation, errors, refs):
    materials = invocation["materials"]
    owner_facts = {}
    for key in ("process_exit", "process_cleanup"):
        if key in materials and journal.get(key) == materials[key]:
            owner_facts[key] = refs[key]
    exited, cleanup, monitors = False, "unknown", []
    try:
        native = json.loads(owner_facts["process_exit"].read_text())
        code = system_native_exit(native, invocation.get("native_argv"))
        exited = invocation.get("exit", {}).get("code") in {None, code}
        if not exited:
            return False, "unknown", owner_facts, monitors
        if native.get("errors") or native.get("cancelled") or native.get("display", {}).get("errors"):
            errors.append("System supervisor reported errors or cancellation")
        if invocation["kind"] == "system-scenario" and (
                native.get("started") is not True or native.get("errors") != []
                or native.get("cancelled") != []):
            errors.append("missing System supervisor state")
        summary_path = owner_facts["process_cleanup"]
        summary = read_json(summary_path)
        if invocation["kind"] == "system-scenario":
            monitors = [str(_owned_material(summary_path.parent, row["path"], summary_path.parent))
                        for row in summary["records"]]
        if (summary.get("registration_closed") is True and summary.get("complete") is True
                and summary.get("errors") == [] and summary.get("late_registrations") == []):
            if summary.get("ok") is True and all(
                    _registered_process_closed(record) for record in summary["records"]):
                if all(read_monitor_cleanup(ref) == "ok" for ref in monitors):
                    cleanup = "ok"
            elif summary.get("ok") is False and summary.get("records") and all(
                row.get("complete") is True
                and row.get("final", {}).get("cleanup_complete") is True
                and (not row.get("violations") or (
                    row["violations"] == ["payload owner was lost"]
                    and row["final"].get("owner_lost") is True
                    and not row["final"].get("errors")))
                for row in summary["records"]
            ):
                # The original monitor saw the caller disappear and still
                # accounted for every registered managed process.
                cleanup = "owner_lost_reaped"
            else:
                cleanup = "violation"
    except (KeyError, OSError, ValueError, OverflowError, AttributeError, TypeError):
        pass
    return exited, cleanup, owner_facts, monitors


def _system_managed_only(artifact, row):
    if row.get("resource_scope") != "managed-runtime" or row.get("fixture_registrations") != []:
        return False
    registration = _owned_material(artifact.parent, row["registrations"], artifact.parent)
    try:
        return not any(registration.iterdir())
    except FileNotFoundError:
        return True
    except OSError:
        return False


def _manual_system_command(invocation, journal, unit):
    native, wrapper = invocation["native_argv"], invocation["argv"]
    artifact = Path(invocation["materials"]["system_invocation"])
    owner = artifact.parent / "process-owner"
    if (invocation.get("name") != unit.id or invocation["units"] != [str(unit)]
            or native[-4:] != ["--artifact-root", str(artifact.parent), "--only", unit.id]
            or native.count("--only") != 1 or native.count("--cluster-size") != 1
            or wrapper[2:] != ["functional-side", "--output", str(owner), "--", *native]
            or journal.get("process_owner_root") != str(owner)
            or journal.get("process_exit") != str(owner / "executor.json")
            or journal.get("process_cleanup") != str(owner / "cleanup-summary.json")):
        raise MaterialError("System command or process owner differs from the selected member")
    batches = invocation["batch_requirements"]
    if len(batches) != 1 or batches[0].get("members") != [str(unit)]:
        raise MaterialError("System batch does not identify one member")
    return int(native[native.index("--cluster-size") + 1]), batches[0]["launch_profile"]


def _manual_system_cleanup(artifact, row, teardown, unit, relocate):
    if teardown.get("scenario") != unit.id:
        raise MaterialError("System teardown belongs to another scenario")
    # The journal retains paths relative to the invocation. The fixture
    # producer records the same registrations as absolute paths.
    member = _owned_material(artifact.parent, row["artifact_root"], artifact.parent)
    registered = [_owned_material(artifact.parent, ref, member)
                  for ref in row["fixture_registrations"]]
    resources = teardown["fixture"]["resources"]
    if registered != [_owned_material(artifact.parent, relocate(item["registration"]), member)
                      for item in resources]:
        raise MaterialError("System resource registrations differ from teardown")


def read_functional_system(path, invocation, declarations=(), *, original_root=None):
    declarations = scope_index(declarations)
    root = path.parent.parent

    def relocate(ref):
        if original_root is None:
            return ref
        relative = Path(ref).relative_to(original_root)
        if ".." in relative.parts:
            raise MaterialError("System reference outside original run")
        return root / relative

    refs = {key: _owned_material(path.parent, relocate(ref), root)
            for key, ref in invocation["materials"].items()
            if key in {"process_exit", "process_cleanup", "system_invocation",
                       "evidence", "teardown", "effective_launch_config", "input_bindings"}}
    attempt_id = invocation["attempt_id"]
    run_id = invocation["run_id"]
    invocation_id = invocation["invocation_id"]
    units = {UnitKey.parse(value) for value in invocation["units"]}
    exit_code = invocation.get("exit", {}).get("code")
    exited = type(exit_code) is int and "ended_at" in invocation
    artifact = refs["system_invocation"]
    errors = []
    try:
        journal = read_json(artifact)
    except MaterialError as error:
        errors.append(str(error))
        journal = {}
    expected = {key: invocation[key] for key in ("run_id", "attempt_id", "invocation_id")}
    if journal and journal.get("verification_run") != expected:
        raise MaterialError("System journal belongs to another invocation: " + str(artifact))
    manual = invocation["kind"] == "system-scenario"
    witnessed_exit, process_cleanup, process_refs, monitor_refs = _system_process_owner(
        journal, invocation, errors, refs)
    rows = {}
    for row in journal.get("members", []):
        unit = UnitKey.parse(row["id"])
        if (unit not in units or unit in rows or row.get("name") != unit.id
                or row.get("state") not in {"not-started", "started", "finished"}):
            raise MaterialError("invalid member in System invocation journal: " + str(artifact))
        rows[unit] = row
    if journal and rows.keys() != units:
        raise MaterialError("System journal members differ from frozen selection: " + str(artifact))
    status = journal.get("status")
    terminal = exited and status in {"passed", "failed"}
    batch_plan_matches = journal.get("batches") == invocation["batch_requirements"]
    if manual:
        expected_status = {0: "passed", 1: "failed"}.get(exit_code)
        if (not witnessed_exit or not terminal or status != expected_status
                or invocation.get("wrapper_exit") != exit_code
                or journal.get("failure_phase") != ("scenario" if exit_code == 1 else None)):
            errors.append("System native wait, supervisor exit and journal do not agree")
        if process_cleanup != "ok":
            errors.append("System process ownership did not settle cleanly: " + process_cleanup)
    if (manual or status == "passed") and not batch_plan_matches:
        errors.append("completed System invocation does not match the frozen native batches")
    dispatch_complete = all(row.get("state") == "finished" and row.get("dispatch") == "passed"
                            for row in rows.values())
    if status == "passed" and not dispatch_complete:
        errors.append("completed System invocation contains unsettled members")
    side_passed = (terminal and status == "passed" and exit_code == 0 and batch_plan_matches
                   and dispatch_complete and witnessed_exit and process_cleanup == "ok")
    observations = []
    for unit in sorted(units):
        row = rows.get(unit, {})
        state = row.get("state")
        details = {"journal": str(artifact), "member": row,
                   "invocation_exited": exited or witnessed_exit, "side_terminal": terminal,
                   "side_passed": side_passed, "budget": journal.get("budget"),
                   "process_cleanup": process_cleanup, "monitor_refs": monitor_refs,
                   "process_owner_refs": {key: str(value) for key, value in process_refs.items()}}
        failures = row.get("failures", [])
        sources = [failure["source"] if isinstance(failure, dict) and failure.get("phase")
                   and isinstance(failure.get("source"), str) else "unknown" for failure in failures]
        if row.get("dispatch") == "failed" and not sources:
            sources.append("unknown")
        details.update(failures=failures, failure_sources=sources, inputs=row.get("inputs"))
        if manual and state == "finished":
            try:
                selected = json.loads(refs["input_bindings"].read_text())
                if selected != {str(unit): row.get("inputs")}:
                    errors.append("System inputs differ from preflight: " + str(unit))
            except (KeyError, OSError, ValueError):
                errors.append("missing System preflight binding: " + str(unit))
        if manual and (state != "finished" or row.get("dispatch") != status
                       or row.get("deadline_reached") is not False
                       or not isinstance(row.get("inputs"), dict)
                       or status == "passed" and sources):
            errors.append("System member is incomplete or contradicts dispatch: " + str(unit))
        cleanup = "unknown"
        result, settled, evidence = "not_run", False, None
        material = {}
        if state in {"started", "finished"}:
            for key in ("evidence", "teardown"):
                material[key] = str(_owned_material(artifact.parent, row[key], artifact.parent))
            material["monitors"] = [str(_owned_material(artifact.parent, ref, artifact.parent))
                                    for ref in row.get("monitors", [])]
            try:
                evidence_path = Path(material["evidence"])
                config_path = _owned_material(evidence_path.parent, "scenario-effective-launch-config.json",
                                              artifact.parent)
                evidence = _read_system_evidence(evidence_path, config_path, invocation, [unit])
                result = {"passed": "pass", "failed": "fail"}.get(evidence.get("outcome"), "unknown")
                if manual:
                    size, profile = _manual_system_command(invocation, journal, unit)
                    material["effective_launch_config"] = str(config_path)
                    if (any(Path(material[key]) != refs.get(key)
                            for key in ("evidence", "teardown", "effective_launch_config"))
                            or evidence["cluster_size"] != size or evidence["launch_profile"] != profile
                            or evidence["outcome"] != status):
                        raise MaterialError("System member outcome or launch conditions differ from dispatch")
            except MaterialError as error:
                if state == "finished":
                    errors.append(str(error))
                result = "unknown"
            try:
                teardown = read_json(material["teardown"])
                monitor_facts = [read_monitor_cleanup(ref) for ref in material["monitors"]]
                if not monitor_facts and witnessed_exit and process_cleanup == "ok":
                    monitor_facts = ["ok"]
                cleanup = system_cleanup(teardown, monitor_facts)
                if manual and cleanup == "ok":
                    try:
                        _manual_system_cleanup(artifact, row, teardown, unit, relocate)
                    except (MaterialError, KeyError, TypeError) as error:
                        cleanup = "unknown"
                        errors.append(str(error))
                settled = state == "finished" and evidence is not None
            except MaterialError as error:
                if state == "finished":
                    errors.append(str(error))
            if state == "started" and cleanup == "unknown" and witnessed_exit and (
                    _system_managed_only(artifact, row)
                    and process_cleanup in {"ok", "owner_lost_reaped"}):
                cleanup = "ok"
            elif process_cleanup == "violation" and cleanup != "violation":
                cleanup = "violation"
        elif state == "not-started" and (exited or witnessed_exit):
            # The journal precedes the first effect of each member. A witnessed
            # runner exit closes the dispatch boundary for the unstarted tail.
            cleanup = "ok"
        elif invocation.get("execution", {}).get("started") is False:
            cleanup = "ok"
        details["member_cleanup"] = cleanup
        if (cleanup != "violation" and invocation.get("execution", {}).get("started") is not False
                and (not witnessed_exit or process_cleanup not in {"ok", "owner_lost_reaped"})):
            cleanup = "unknown"
        if manual:
            settled = settled and not errors and witnessed_exit and terminal
            details["side_passed"] = side_passed and settled and cleanup == "ok"
            if exit_code is not None and (exit_code < 0 or 129 <= exit_code <= 192):
                result = "cancelled"
            if not settled and result == "pass":
                result = "unknown"
        details.update(invocation=invocation if manual else dict(invocation, materials=material), evidence=evidence)
        observations.append(Observation(
            unit, _scope_for(unit, declarations), attempt_id, invocation_id, run_id,
            result, settled, settled, cleanup,
            "canonical" if evidence and platform_recorded(invocation.get("platform")) else "diagnostic",
            None, material.get("evidence", str(artifact)), details))
    return observations, errors


def _read_system_evidence(evidence_path, config_path, invocation, units):
    evidence = read_json(evidence_path, 6, "schema_version")
    if any(unit.kind == "system-scenario" and unit.id != evidence.get("scenario") for unit in units):
        raise MaterialError("scenario evidence belongs to a different native unit")

    template = invocation.get("role_template")
    template_path = evidence.get("role_template_dir")
    template_sha256 = evidence.get("role_template_sha256")
    if (not isinstance(template, dict) or not isinstance(template_path, str)
            or not isinstance(template_sha256, str)
            or re.fullmatch(r"[0-9a-f]{64}", template_sha256) is None
            or not isinstance(invocation.get("cwd"), str)
            or template.get("path") != os.path.normpath(Path(invocation["cwd"]) / template_path)
            or template.get("sha256") != template_sha256):
        raise MaterialError("scenario evidence does not match the invoked role template")

    if config_path != evidence_path.with_name("scenario-effective-launch-config.json"):
        raise MaterialError("effective launch config belongs to a different scenario evidence directory")
    try:
        raw = config_path.read_bytes()
    except OSError as error:
        raise MaterialError("cannot read effective launch config: " + str(config_path)) from error
    digest = hashlib.sha256(raw).hexdigest()
    if (evidence.get("effective_launch_config_sha256") != digest
            or evidence.get("effective_launch_config_semantics_sha256") != digest):
        raise MaterialError("effective launch config digest differs: " + str(config_path))
    try:
        config = json.loads(raw)
    except (UnicodeError, ValueError) as error:
        raise MaterialError("cannot read effective launch config: " + str(config_path)) from error
    if not isinstance(config, dict) or config.get("schema_version") != 4:
        raise MaterialError("unsupported effective launch config schema")
    if json.dumps(config, sort_keys=True) != json.dumps(evidence.get("effective_launch_config"), sort_keys=True):
        raise MaterialError("effective launch config differs from embedded scenario evidence")

    semantics = config.get("semantics")
    cluster_size = evidence.get("cluster_size")
    if (not isinstance(semantics, dict) or type(cluster_size) is not int or cluster_size < 1
            or semantics.get("cluster_size") != cluster_size
            or not isinstance(evidence.get("launch_profile"), str)
            or semantics.get("launch_profile") != evidence.get("launch_profile")):
        raise MaterialError("effective launch config has different scenario topology or launch profile")
    roles = semantics.get("roles")
    if not isinstance(roles, list) or len(roles) != cluster_size + 1:
        raise MaterialError("effective launch config is missing a role")
    identities = set()
    for role in roles:
        if not isinstance(role, dict):
            raise MaterialError("invalid effective launch config role")
        name, index = role.get("role"), role.get("backend_index")
        if not ((name == "coordinator" and "backend_index" in role and index is None)
                or (name == "worker" and type(index) is int and 0 <= index < cluster_size)):
            raise MaterialError("invalid effective launch config role identity")
        identities.add((name, index))
        report = role.get("effective_config")
        report_roles = report.get("roles") if isinstance(report, dict) else None
        if (not isinstance(report, dict) or report.get("schema_version") != 2
                or report.get("outcome") != "prepared" or not isinstance(report_roles, list)
                or len(report_roles) != 1 or not isinstance(report_roles[0], dict)
                or report_roles[0].get("role") != name):
            raise MaterialError("invalid product effective configuration report for " + name)
    if len(identities) != len(roles):
        raise MaterialError("effective launch config contains duplicate role identities")
    return evidence


def read_invocation(path, attempt_id, declarations=(), *, run_id=None, preparation=None):
    declarations = scope_index(declarations)
    path = Path(path)
    try:
        invocation = read_json(path, 2)
    except MaterialError as error:
        return [], [str(error)]
    native_run = invocation.get("run_id")
    invocation_id = path.name.removesuffix(".json").removesuffix(".started")
    if (not native_run or invocation.get("attempt_id") != attempt_id
            or invocation.get("invocation_id") != invocation_id
            or (run_id is not None and run_id != native_run)):
        raise MaterialError("invocation belongs to another run or attempt: " + str(path))
    kind = invocation.get("kind")
    if kind not in {"sql-suite", "system-scenario", "stage", "functional-sql", "functional-system"}:
        return [], ["unsupported invocation kind"]
    complete = isinstance(invocation.get("exit", {}).get("code"), int) and "ended_at" in invocation
    if kind == "functional-system" or (kind == "system-scenario" and (
            "native_argv" in invocation or "process_exit" in invocation.get("materials", {}))):
        return read_functional_system(path, invocation, declarations)
    if kind in {"functional-sql", "sql-suite"}:
        ref = invocation.get("materials", {}).get("sql_results")
        if ref:
            output = _owned_material(path.parent, ref, path.parent.parent)
            if output.is_file():
                return read_sql(output, attempt_id, declarations, invocation, run_id=native_run)
    units = [UnitKey.parse(value) for value in invocation.get("units", [])]
    if kind == "stage" and invocation.get("name") == "embedded Loom":
        index_path = _owned_material(path.parent, invocation["materials"]["execution_index"], path.parent.parent)
        if index_path != (path.parent.parent / "rust-loom/execution-index.json").resolve():
            raise MaterialError("unexpected embedded Rust batch")
        inputs = path.parent.parent / "rust/inputs"
        if not complete or (preparation and inputs.resolve() != Path(preparation).resolve()):
            return [], ["incomplete or mismatched embedded invocation"]
        origin = read_json(inputs / "preparation.json")
        return read_rust_batch(index_path.parent, invocation["exit"]["code"], run_id=native_run,
                               attempt_id=attempt_id, declarations=declarations, embedded={
                                   "members": invocation["units"], "prepared": str(inputs),
                                   "preparation_id": origin["preparation_id"]})
    if kind == "functional-sql":
        never_started = invocation.get("execution", {}).get("started") is False
        return [
            Observation(unit, _scope_for(unit, declarations), attempt_id, invocation_id, native_run,
                        "not_run", False, False, "ok" if never_started else "unknown", "invalid",
                        None, str(path), {"invocation": invocation, "reason": "native SQL results missing"})
            for unit in units
        ], ["native SQL results missing"]
    observations, errors = [], []
    code = invocation.get("exit", {}).get("code")
    cleanup = invocation.get("cleanup", {}).get("summary", "unknown")
    evidence = None
    if kind == "system-scenario":
        materials = invocation.get("materials", {})
        try:
            evidence_path = _owned_material(path.parent, materials.get("evidence"), path.parent.parent)
            config_path = _owned_material(path.parent, materials.get("effective_launch_config"), path.parent.parent)
            evidence = _read_system_evidence(evidence_path, config_path, invocation, units)
        except (MaterialError, OSError) as error:
            errors.append(str(error))
            evidence = None
        # Recompute producer cleanup rather than trusting a synthetic exit code.
        teardown_ref = invocation.get("materials", {}).get("teardown")
        if teardown_ref:
            try:
                monitors = [read_monitor_cleanup(_owned_material(path.parent, ref, path.parent.parent))
                            for ref in invocation.get("materials", {}).get("monitors", [])]
                cleanup = system_cleanup(read_json(_owned_material(path.parent, teardown_ref, path.parent.parent)), monitors)
            except MaterialError as error:
                errors.append(str(error))
                cleanup = "unknown"
        elif invocation.get("cleanup", {}).get("source") != "producer":
            cleanup = "unknown"
    for unit in units:
        result = "not_run" if not complete else "pass" if code == 0 else "fail"
        if code is not None and (code < 0 or 129 <= code <= 192):
            result = "cancelled"
        if kind == "system-scenario":
            if evidence is None and result != "cancelled":
                result = "unknown"
            elif evidence and evidence.get("outcome") == "failed":
                result = "fail"
            elif result == "pass" and not (evidence and evidence.get("outcome") == "passed"):
                result = "unknown"
        observations.append(Observation(unit, _scope_for(unit, declarations), attempt_id,
            invocation_id, native_run, result, complete and not errors, complete,
            cleanup if cleanup in {"ok", "violation", "unknown"} else "unknown",
            "canonical" if platform_recorded(invocation.get("platform"))
            and kind not in {"functional-sql", "sql-suite"} else "diagnostic", None,
            str(path), {"invocation": invocation, "evidence": evidence}))
    if kind == "stage" and any(unit.id == "workspace nextest and doctests" for unit in units):
        index = {}
        index_path = None
        try:
            index_path = _path(path.parent, invocation.get("materials", {}).get("execution_index"))
            if path.parent.parent.resolve() not in index_path.resolve().parents:
                raise MaterialError("Rust batch index is outside its owning attempt")
            argv = invocation.get("native_argv") or invocation.get("argv", [])
            if "--output" in argv:
                expected = Path(argv[argv.index("--output") + 1]) / "execution-index.json"
                if expected.resolve() != index_path.resolve():
                    raise MaterialError("stage references a different Rust batch")
            index = read_json(index_path, 2)
            if (index.get("run_id") != native_run or index.get("attempt_id") != attempt_id
                    or index.get("batch_id") != index_path.parent.name
                    or (preparation is not None and
                        _path(index_path.parent, index.get("materials", {}).get("inputs")).resolve() != Path(preparation).resolve())):
                raise MaterialError("stage references a different Rust batch or preparation")
        except (MaterialError, OSError) as error:
            if index_path is not None and index_path.exists():
                raise
            errors.append(str(error))
        for observation in observations:
            observation.detail["batch_index"] = index
            observation.detail["batch_root"] = str(index_path.parent.resolve()) if index else None
        internal = {"prepare": "joint tests and binaries preparation",
                    "main_build_info": "main binary build information",
                    "error_manifest": "SQL error manifest freshness"}
        for native, name in internal.items():
            stage = index.get("stages", {}).get("prepare" if native == "main_build_info" else native, {})
            if native == "main_build_info" and stage.get("returncode") != 0:
                # A failed preparation cannot report an individual build-info result.
                stage = {}
            native_code = stage.get("returncode")
            done = isinstance(native_code, int) and (
                stage.get("started") is not False or stage.get("adopted") is True)
            unit = UnitKey("stage", name)
            observations.append(Observation(unit, _scope_for(unit, declarations), attempt_id,
                invocation_id + ":" + native, native_run,
                "not_run" if not done else "pass" if native_code == 0 and not stage.get("errors") else "fail",
                done, done,
                cleanup if cleanup in {"ok", "violation", "unknown"} else "unknown",
                "canonical" if platform_recorded(invocation.get("platform")) and kind != "sql-suite" else "diagnostic",
                None, str(index_path) + "#stages." + native if index else str(path),
                {"native_stage": native, "raw": stage, "aggregate_invocation": str(path)}))
    return observations, errors


def read_attempt(path, declarations=(), current=False, *, run_id=None, preparation=None):
    root = Path(path)
    declarations = scope_index(declarations)
    attempt = Attempt(root.name, run_id or root.name, current=current, root=str(root))
    source_path = root / "source-start.json"
    if source_path.exists():
        try:
            attempt.source = read_json(source_path, 2).get("source", {})
        except MaterialError as error:
            attempt.errors.append(str(error))
    rust = root / "rust"
    if (rust / "execution-index.json").exists():
        obs, errors = read_rust(rust, attempt.id, declarations, run_id=attempt.run_id, preparation=preparation)
        attempt.observations.extend(obs)
        attempt.errors.extend(errors)
    final = sorted((root / "invocations").glob("*.json"))
    final_paths = set(final)
    for invocation in final:
        if invocation.name.endswith(".started.json") and invocation.with_name(invocation.name.replace(".started.json", ".json")) in final_paths:
            continue
        obs, errors = read_invocation(invocation, attempt.id, declarations, run_id=attempt.run_id, preparation=preparation)
        attempt.observations.extend(obs)
        attempt.errors.extend(errors)
    return attempt
