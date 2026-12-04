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
"""Admission membership and current-attempt composition; raw evidence is read-only."""
import copy
import json
from pathlib import Path
import re
import subprocess

from .model import Scope, UnitKey
from .declarations import native_stage_mode
from .record import write_record

KINDS = {"stage", "rust-test", "rust-doctest", "sql-suite", "system-scenario"}


def _names(value, kind):
    if value == "all" and kind in {"rust-test", "rust-doctest"}:
        return value
    if (not isinstance(value, list) or any(not isinstance(item, str) or not item.strip() for item in value)
            or len(set(value)) != len(value)):
        raise ValueError("admission names must be a unique list; all is only valid for Rust kinds: " + kind)
    return value


def scope_name(scope):
    kind, name = scope.key.split(":", 1)
    if kind == "sql-case":
        return "sql-suite", name.split("/", 1)[0]
    # Stage mode suffixes belong to the unit identity, not native stage names.
    if kind == "stage" and scope.units[0].mode != "default":
        name = scope.units[0].id
    return kind, name


class Enablement:
    def __init__(self, document):
        if (not isinstance(document, dict) or type(document.get("schema")) is not int or document.get("schema") != 1
                or set(document) != {"schema", "enabled", "pending", "enumeration_gaps"}):
            raise ValueError("unsupported admission enablement schema or fields")
        enabled = document["enabled"]
        if not isinstance(enabled, dict) or set(enabled) != KINDS:
            raise ValueError("admission enabled must declare exactly the supported kinds")
        self.enabled = {kind: _names(value, kind) for kind, value in enabled.items()}
        self.pending = copy.deepcopy(document["pending"])
        self.enumeration_gaps = copy.deepcopy(document["enumeration_gaps"])
        if not isinstance(self.pending, list) or not isinstance(self.enumeration_gaps, list):
            raise ValueError("admission pending and enumeration_gaps must be lists")
        for item in self.pending:
            if not isinstance(item, dict) or set(item) != {"selector", "owner", "enable_when"}:
                raise ValueError("invalid admission pending entry")
            if any(not isinstance(item[key], str) or not item[key].strip() for key in ("owner", "enable_when")):
                raise ValueError("admission pending requires owner and enable_when")
            selector = item["selector"]
            if (not isinstance(selector, dict) or not isinstance(selector.get("kind"), str) or selector.get("kind") not in KINDS
                    or set(selector) - {"kind", "names"}):
                raise ValueError("invalid admission pending selector")
            kind = selector["kind"]
            names = _names(selector["names"], kind) if "names" in selector else None
            active = self.enabled[kind]
            if active and (active == "all" or names is None or names == "all" or set(active) & set(names)):
                raise ValueError("admission enabled overlaps pending: " + kind)
        for item in self.enumeration_gaps:
            if (not isinstance(item, dict) or set(item) != {"name", "kind", "reason", "closes_with"}
                    or not isinstance(item.get("kind"), str) or item.get("kind") not in KINDS
                    or any(not isinstance(item[key], str) or not item[key].strip()
                           for key in ("name", "reason", "closes_with"))):
                raise ValueError("invalid admission enumeration gap")

    def validate(self, declarations, unavailable=()):
        names = {kind: set() for kind in KINDS}
        for value in declarations:
            kind, name = scope_name(Scope.parse(value))
            if kind in names:
                names[kind].add(name)
        for kind, selected in self.enabled.items():
            if kind not in unavailable and selected != "all" and set(selected) - names[kind]:
                raise ValueError("unknown admission enabled names for " + kind + ": " + ", ".join(sorted(set(selected) - names[kind])))
        for entry in self.pending:
            selector = entry["selector"]
            kind = selector["kind"]
            selected = selector.get("names", "all")
            if kind not in unavailable and selected != "all" and set(selected) - names[kind]:
                raise ValueError("unknown admission pending names for " + kind)
        for entry in self.enumeration_gaps:
            if entry["name"] in names[entry["kind"]]:
                raise ValueError("enumeration gap is now natively declared: " + entry["name"])
        return self

    def covers(self, scope):
        kind, name = scope_name(Scope.parse(scope))
        selected = self.enabled.get(kind, [])
        return selected == "all" or name in selected

    def reason(self, scope):
        kind, name = scope_name(Scope.parse(scope))
        for item in self.pending:
            selector = item["selector"]
            if selector["kind"] == kind and ("names" not in selector or selector["names"] == "all" or name in selector["names"]):
                return "pending"
        return "no_plan"


def load_enablement(path, declarations=None):
    path = Path(path)
    if not path.exists():
        return None
    value = Enablement(json.loads(path.read_text(encoding="utf-8")))
    return value.validate(declarations) if declarations is not None else value


def check_source_start(source, head):
    if (not isinstance(head, str) or not re.fullmatch(r"[0-9a-f]{40}", head)
            or source.get("commit") != head or source.get("dirty") is not False
            or source.get("porcelain") != ""):
        raise ValueError("formal admission requires the exact clean source at the start; "
                         "expected HEAD {!r}, observed HEAD {!r}, porcelain {!r}".format(
                             head, source.get("commit"), source.get("porcelain")))


def record_membership(repo, attempt, inputs):
    """Freeze the native members while this attempt's preparation is available."""
    from . import run
    from .run_store import verified_preparation
    path = Path(attempt)
    members = {"schema": 1, "run_id": path.name, "declarations": [],
               "errors": [], "unavailable": []}
    try:
        preparation = verified_preparation(repo, inputs)
        members["preparation_id"] = preparation["preparation_id"]
        native = run.inventory(repo, inputs)
        chosen = {"rust_filterset": None, "doctest": True, "sql_suites": [],
                  "system_scenarios": [], "stages": []}
        members["declarations"] = [run.scope_dict(scope) for scope in run.scopes(repo, native, chosen)]
        if not any(scope["key"].startswith("rust-test:") for scope in members["declarations"]):
            raise ValueError("native Rust member enumeration is empty")
    except (OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
        members["errors"].append(str(error))
        members["unavailable"] = ["rust-test", "rust-doctest", "sql-suite", "system-scenario"]
        members["declarations"] = []
        try:
            stages = run.json_command(["bash", str(Path(repo) / "tools/ci/local-full-ci.sh"),
                                       "--list-stages"], repo)["stages"]
            for item in stages:
                unit = UnitKey("stage", item["name"], native_stage_mode(item))
                members["declarations"].append(run.scope_dict(Scope(
                    str(unit), (unit,), tier="heavy" if item["tier"] == "full" else "regular")))
        except (OSError, ValueError, KeyError, subprocess.SubprocessError) as stage_error:
            members["errors"].append(str(stage_error))
            members["unavailable"].append("stage")
    write_record(path / "admission-members.json", members)


def compose_attempt(repo, attempt_dir, declaration_path, run_identity, output_dir,
                    evidence_class="local-rehearsal", *, declarations=None, native_exit=None):
    """Read one native attempt and its persisted membership without preparing."""
    from . import run
    from .compose import compose
    from .dispositions import Dispositions
    from .materials import read_json
    if evidence_class not in {"formal-admission", "local-rehearsal", "diagnostic"}:
        raise ValueError("unknown admission evidence class")
    repo, output_dir, attempt_dir = map(lambda path: Path(path).resolve(),
                                       (repo, output_dir, attempt_dir))
    enablement = load_enablement(declaration_path)
    unavailable, enumeration_errors = [], []
    run_id = attempt_dir.name
    formal = evidence_class == "formal-admission"
    if declarations is None:
        try:
            membership = read_json(attempt_dir / "admission-members.json")
            if membership["run_id"] != run_id:
                raise ValueError("admission membership belongs to another run")
            declarations = membership["declarations"]
            unavailable = membership["unavailable"]
            enumeration_errors = membership["errors"]
        except (ValueError, OSError, KeyError) as error:
            enumeration_errors = [str(error)]
            unavailable = sorted(KINDS)
            declarations = []
            # A failure before inventory can still report already-observed stages.
            for path in sorted((attempt_dir / "invocations").glob("*.json")):
                try:
                    row = read_json(path, 2)
                except ValueError:
                    continue
                for unit in row.get("units", []):
                    unit = UnitKey.parse(unit)
                    if unit.kind == "stage" and all(item.key != str(unit) for item in declarations):
                        declarations.append(Scope(str(unit), (unit,)))
    declarations = [Scope.parse(value) for value in declarations]
    if enablement:
        enablement.validate(declarations, unavailable)
    attempt = run.owned_attempt(attempt_dir, declarations, current=True, run_id=run_id)
    attempt.formal = formal
    if formal:
        check_source_start(attempt.source, run_identity.get("head_sha"))
    target = {"run_id": run_id, "current_attempt": attempt.id}
    value = compose(target, "admission", [attempt], declarations,
                    Dispositions.read(repo / "tools/ci/baselines/dispositions.json"),
                    run.confirmations(attempt_dir), enablement, admission_current=not formal)
    value["evidence_class"] = evidence_class
    if formal:
        value["formal_run"] = run_identity
    value["run_identity"] = run_identity
    value["admission_gaps"]["unenumerated"] = [{"kind": kind, "reason": "; ".join(enumeration_errors)}
                                                for kind in unavailable]
    value["enumeration_errors"] = enumeration_errors
    if enumeration_errors:
        value["layer_ok"] = False
    write_record(output_dir / "composition.json", value)
    return value


def main():
    import argparse
    from .materials import read_json

    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    source = sub.add_parser("source-start")
    source.add_argument("record", type=Path)
    source.add_argument("head")
    members = sub.add_parser("record-membership")
    members.add_argument("repo", type=Path)
    members.add_argument("attempt", type=Path)
    members.add_argument("inputs", type=Path)
    options = parser.parse_args()
    try:
        if options.action == "source-start":
            check_source_start(read_json(options.record, 2)["source"], options.head)
        else:
            record_membership(options.repo, options.attempt, options.inputs)
    except (OSError, ValueError, KeyError) as error:
        parser.exit(2, "error: " + str(error) + "\n")


if __name__ == "__main__":
    main()
