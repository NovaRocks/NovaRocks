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

"""Public maintenance privileges, independent session minima and original HTTP pages."""
from contextlib import nullcontext
import json
import time

from client import access, check
from mvs import at, catalog, ddl, grant, lake, refresh, rest, set_owner, storage, unchanged
import stock

VIEW = "sales_mv"
BASE = "orders"
PROCEDURES = ("optimize('0B')", "optimize_manifests", "expire_snapshots", "remove_orphan_files")
COLUMNS = [("metric_name", "varchar"), ("metric_value", "bigint")]
REWRITE = ["rewritten_data_files_count", "removed_delete_files_count", "added_data_files_count"]
MANIFESTS = ["rewritten_manifests_count", "added_manifests_count", "kept_manifests_count",
             "processed_manifest_entries_count"]
CLEANUP = ["processed_manifests_count", "active_files_count", "scanned_files_count",
           "deleted_files_count", "deleted_bytes"]
BAD = "INVALID_PROCEDURE_ARGUMENT"


def setup(p, c):
    """Both engines start with the same three orders in separate catalogs."""
    admin, etl = c.as_user("admin"), c.as_user("etl")
    admin.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog(c)}.{p.schema}")
    admin.sql(f"CREATE TABLE {at(c, BASE)} (region varchar, amount bigint)"
              + (" WITH (format_version = 3)" if c.nova else ""))
    admin.sql(f"INSERT INTO {at(c, BASE)} VALUES ('east', 10), ('east', 20), ('west', 7)")
    before = lake(p) if c.nova else {}
    etl.sql(ddl(c, VIEW, f"SELECT region, sum(amount) AS total FROM {at(c, BASE)} GROUP BY region"))
    if c.nova:
        p.view(VIEW, "etl", p.schema)
        private = sorted(key.split("/")[1] for key in lake(p).keys() - before.keys()
                         if key.startswith("tables/__novarocks_mv_"))
        check(len(private) == 2 and storage(p, VIEW) in private
              and sum("_mv_state_" in t for t in private) == 1, "missing aggregate storage")
        return private


def statement(c, procedure, name=VIEW):
    return f"ALTER MATERIALIZED VIEW {at(c, name)} EXECUTE {procedure}"


def verify_read(c):
    c.expect(f"SELECT region, total FROM {at(c, VIEW)} ORDER BY region", [["east", 30], ["west", 7]])


def execute(c, procedure, *, headers=None, error=None, detail=None, report=None, name=VIEW):
    """Read all pages. Compare shape and metric order, never one table's counts to two."""
    p = c.probe
    offset = len(p.observations)
    rows = c.sql(statement(c, procedure, name), error, headers)
    pages = [r["page"] for r in p.observations[offset:] if "page" in r]
    check(pages and pages[-1]["id"] == c.last["id"] and "nextUri" not in c.last,
          "missing terminal maintenance response")
    if error:
        check(not rows and all("data" not in page for page in pages), "partial maintenance result")
        if detail:
            check(detail.lower() in c.last["error"]["message"].lower(),
                  f"{c.engine} expected a {detail} refusal")
        return
    check(c.columns == COLUMNS, "wrong metric columns")
    check({page["updateType"] for page in pages if "updateType" in page}
          == {"ALTER MATERIALIZED VIEW EXECUTE"}, "missing or wrong maintenance update type")
    check(all("updateCount" not in page for page in pages), "unexpected update count")
    if not rows:
        check(all("data" not in page for page in pages), "fabricated empty data page")
    kind = procedure.split("(")[0]
    if report is not None:
        check(rows == report, f"unexpected {kind} report: {rows}")
    elif kind == "optimize":
        check(rows == [[metric, 0] for metric in REWRITE], "unexpected rewrite work")
    elif kind == "expire_snapshots":
        check(rows == [], "expected a zero-row report")
    else:
        names = CLEANUP if kind == "remove_orphan_files" else MANIFESTS
        if kind == "optimize_manifests" and not rows:
            return
        check([key for key, _ in rows] == names, f"invalid {kind} metric order")
        check(all(isinstance(v, int) and v >= 0 for _, v in rows), f"invalid {kind} metric value")
        if kind == "remove_orphan_files":
            check([v for _, v in rows[-2:]] == [0, 0], "unexpected orphan deletion")
            check(rows[0][1] >= (2 if c.nova else 1), "missing live storage manifests")


def permissions(p, c, level, *, select=True, session=True, calls=True):
    policy = access(*([grant(VIEW, "alice")] if select else []),
                    catalogs=[dict(catalog=catalog(c), user="alice", allow=level),
                              dict(catalog=".*", allow="all")])
    if not session:
        policy["catalog_session_properties"] = []
    if not calls:
        policy["procedures"] = []
    p.policy(policy)


def file_policy(p, c, level):
    with unchanged(p) if c.nova else nullcontext():
        for calls in (True, False):
            permissions(p, c, level, calls=calls)
            verify_read(c)
            c.reject(f"SELECT * FROM {at(c, BASE)}", BASE)
            if c.nova:
                private = [key.split("/")[1] for key in lake(p)
                           if key.startswith("tables/__novarocks_mv_")]
                check(len(private) == 2, "unexpected number of aggregate tables")
                for table in private:
                    c.reject(f"SELECT * FROM {at(c, table)}", table)
            c.reject(refresh(c, VIEW), VIEW)
            if not calls:
                c.denied("CALL system.runtime.kill_query(query_id => '" + c.last["id"] + "')")
            for procedure in PROCEDURES:
                execute(c, procedure)
        permissions(p, c, level, select=False)
        for procedure in PROCEDURES:
            execute(c, procedure, error="PERMISSION_DENIED", detail="cannot select")
        p.policy()


def minimum(p, c):
    """An HTTP SET response does not mutate the next request without a client header."""
    for action, other in [("expire_snapshots", "remove_orphan_files"),
                          ("remove_orphan_files", "expire_snapshots")]:
        key = f"{catalog(c)}.{action}_min_retention"
        setting = f"SET SESSION {key} = '1d'"
        request = action + "('1d')"
        permissions(p, c, "all", session=False)
        c.denied(setting)
        check("x-trino-set-session" not in c.changes, "denied session setting escaped")
        execute(c, request, error=BAD, detail="minimum retention")
        permissions(p, c, "all")
        c.sql(setting)
        change = c.changes.get("x-trino-set-session", "")
        check(change == key + "=1d", f"unexpected {key} change")
        header = {"X-Trino-Session": change}
        execute(c, request, headers=header)
        execute(c, other + "('1d')", headers=header, error=BAD, detail="minimum retention")
        execute(c, request, error=BAD, detail="minimum retention")
    p.policy()


def wire(p, c):
    setup(p, c)
    for procedure in ("optimize", "optimize(file_size_threshold => '1.5MB')"):
        execute(c, procedure)
    for procedure in ("optimize_manifests", "expire_snapshots"):
        execute(c, procedure, report=[])
    # NovaRocks has no snapshot before the first refresh. With a visible storage
    # table, Trino commits an empty one on CREATE and scans its two metadata files.
    execute(c, "remove_orphan_files", report=[] if c.nova else [
        [metric, count] for metric, count in zip(CLEANUP, [0, 2, 2, 0, 0], strict=True)])
    c.as_user("etl").sql(refresh(c, VIEW))
    for procedure in ("expire_snapshots('7d', 1, true)", "expire_snapshots(retain_last => 1)",
                      "remove_orphan_files(retention_threshold => '7d')"):
        execute(c, procedure)
    with unchanged(p) if c.nova else nullcontext():
        for procedure, error in [
                ("optimize_manifests WHERE true", "NOT_SUPPORTED"),
                ("rebuild", "PROCEDURE_NOT_FOUND"),
                ("expire_snapshots('7d', retain_last => 1)", "INVALID_ARGUMENTS"),
                ("expire_snapshots(retain_last => 1, retain_last => 2)", "DUPLICATE_PROPERTY"),
                ("expire_snapshots(retain_last => 0)", BAD),
                ("expire_snapshots(retain_last => 'one')", BAD),
                ("optimize(file_size_threshold => NULL)", BAD),
                ("remove_orphan_files(older_than => '7d')", BAD),
                ("optimize_manifests(1)", "INVALID_ARGUMENTS")]:
            execute(c, procedure, error=error)
        if c.nova:
            execute(c, "optimize WHERE true", error="NOT_SUPPORTED")
            execute(c, "optimize(sorted_by => ARRAY['region'])", error="NOT_SUPPORTED")
            execute(c, "drop_extended_stats", error="PROCEDURE_NOT_FOUND")
    file_policy(p, c, "all")


def exceptional_storage(p, c):
    """An owner and a live source are unnecessary. The original V binding is mandatory."""
    private = setup(p, c)
    c.as_user("etl").sql(refresh(c, VIEW))
    admin = c.as_user("admin")
    with unchanged(p):
        for table in private:
            admin.reject(f"ALTER TABLE {at(c, table)} EXECUTE optimize",
                         "materialized view", error="GENERIC_INTERNAL_ERROR")
    set_owner(p, VIEW, None)
    permissions(p, c, "all")
    execute(c, "optimize('0B')")
    p.policy()
    admin.sql(f"DROP TABLE {at(c, BASE)}")
    permissions(p, c, "all")
    with unchanged(p):
        execute(c, "expire_snapshots")
        execute(c, "remove_orphan_files")
    p.policy()
    # One unmanaged table and one genuine S bound to another public UUID.
    admin.sql(f"CREATE TABLE {at(c, 'external_storage')} (id bigint) WITH (format_version = 3)")
    for name, target, error in [("external", "external_storage", "NOT_SUPPORTED"),
                                ("wrong_owner", storage(p, VIEW), "REMOTE_TASK_ERROR")]:
        rest(p, f"namespaces/{p.schema}/views", {
            "name": name,
            "schema": {"type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "id", "required": False, "type": "long"}]},
            "view-version": {
                "version-id": 1, "schema-id": 0, "timestamp-ms": int(time.time() * 1000),
                "summary": {}, "default-namespace": [p.schema],
                "representations": [
                    {"type": "sql", "sql": "SELECT id FROM external_storage", "dialect": "trino"}],
                "storage-table": {"namespace": [p.schema], "name": target}},
            "properties": {}})
        p.view(name, None, p.schema)
        with unchanged(p):
            execute(admin, "optimize", name=name, error=error)


def inventory(p, c):
    """Keep these tables intact across both subsequent authorization deployments."""
    private = setup(p, c)
    c.as_user("etl").sql(refresh(c, VIEW))
    verify_read(c)
    files = {p.metadata(VIEW, p.schema, "views")["metadata-location"]}
    for table in private:
        document = p.metadata(table, p.schema)
        files.add(document["metadata-location"])
        files.update(s["manifest-list"] for s in document["metadata"]["snapshots"])
        for suffix, column in [("manifests", "path"), ("files", "file_path")]:
            rows = c.as_user("admin").sql(f'SELECT {column} FROM lake.{p.schema}."{table}${suffix}"')
            check(rows, f"empty {suffix} inventory")
            files.update(row[0] for row in rows)
    (p.root / "maintenance-files.json").write_text(json.dumps(sorted(files)))
    (p.root / "maintenance-heads.json").write_text(json.dumps(lake(p)))


def policies(p, c):
    if c.nova:
        check(lake(p) == json.loads((p.root / "maintenance-heads.json").read_text()),
              "another stage changed the original objects")
    else:
        setup(p, c)
        c.as_user("etl").sql(refresh(c, VIEW))
    if p.stage == "view-mv-maintenance-limited":
        file_policy(p, c, "read-only")
        with unchanged(p) if c.nova else nullcontext():
            minimum(p, c)
    else:
        if not c.nova:
            c = stock.restart_read_only(p)
        with unchanged(p) if c.nova else nullcontext():
            verify_read(c)
            for procedure in PROCEDURES:
                execute(c, procedure, error="PERMISSION_DENIED", detail="cannot execute table procedure")


def run(p):
    if p.stage == "view-mv-maintenance":
        p.schema = "g3_wire"
        for c in p.clients:
            p.verify(c, wire)
        p.schema = "g3_exception"
        p.verify(p.nova, exceptional_storage)
        p.schema = "g3_policy"
        p.verify(p.nova, inventory)
    else:
        p.schema = "g3_policy"
        for c in p.clients:
            p.verify(c, policies)
