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

"""Real commands, original caller, independent catalog observations."""
from urllib.error import HTTPError

from client import ALL, access, check, table


def identity(p, c):
    login = c.as_user("alice", "password")
    sql = "SELECT current_user, current_groups()"
    headers = {"X-Trino-Original-User": "delegate", "X-Trino-User": "bob"}
    first = dict(original_user="alice", new_user="delegate", allow=True)
    second = dict(original_user="delegate", new_user="bob", allow=True)
    denied = [
        {"impersonation": [first]}, {"impersonation": [second]},
        {"principals": [dict(principal="alice", user="delegate", allow=True),
                        dict(principal="alice", user="bob", allow=False),
                        dict(principal="admin", user="admin", allow=True)]}
    ]
    for policy in denied if p.stage == "actions" else [{}]:
        p.policy(policy)
        result = login.submit(sql, headers)
        page = result[0]
        if c.nova:
            check("nextUri" not in page, "impersonation registered")
        login.finish(result, "PERMISSION_DENIED")
        admin = c.as_user("admin")
        admin.status("GET", "/v1/query/" + page["id"], 410 if c.nova else 200)
    if p.stage == "actions":
        p.policy({"impersonation": [first, second], "queries": [{"allow": ["execute"]}]})
        login.expect(sql, [["bob", ["analysts"]]], headers)
        path = "/v1/query/" + login.last["id"]
        c.as_user("bob").status("GET", path, 200)
        c.status("GET", path, 403)
    p.policy()


def properties(p, c):
    for key, system, connector in [
        ("enable_dynamic_filtering", {"system_session_properties": []}, {}),
        ("lake.incremental_refresh_enabled", {"catalog_session_properties": []}, {}),
        ("lake.incremental_refresh_enabled", {}, {"session_properties": []}),
    ]:
        setting = key + "=false"
        header = {"X-Trino-Session": setting}
        for permitted in [True, False]:
            p.policy() if permitted else p.policy(system, connector)
            error = None if permitted else "PERMISSION_DENIED"
            c.sql("SELECT 1", error, header)
            c.sql("SET SESSION " + setting, error)
            check(("x-trino-set-session" in c.changes) == permitted, "SET SESSION effect")
            c.sql("WITH SESSION " + setting + " SELECT 1", error)
            c.sql("RESET SESSION " + key)
            check("x-trino-clear-session" in c.changes, "RESET SESSION effect")
    p.policy({"schemas": [], "tables": []})
    c.denied("USE lake.sales")
    check(not {"x-trino-set-catalog", "x-trino-set-schema"}.intersection(c.changes), "USE effect")
    p.policy()
    c.sql("USE lake.sales")
    check(c.changes["x-trino-set-catalog"] == "lake" and
          c.changes["x-trino-set-schema"] == "sales", "USE session")


def unchanged(p, c, name, statements):
    before = p.snapshot(name)
    for sql in statements:
        c.denied(sql)
        check(p.snapshot(name) == before, "denied command changed metadata")


def missing(p, name):
    try:
        p.metadata(name)
    except HTTPError as error:
        check(error.code == 404, "unexpected catalog error")
        return
    raise AssertionError("denied DDL produced a table")


def mutations(p, c):
    name = "orders_" + c.engine
    dst = "copy_" + c.engine
    t = "lake.sales." + name
    target = "lake.sales." + dst
    admin = p.nova.as_user("admin")
    admin.sql(f"CREATE TABLE {t} (id BIGINT, salary BIGINT) WITH (format_version=3)")
    admin.sql(f"INSERT INTO {t} VALUES (1, 10), (2, 20)")
    # G3 reuses this pair: GRANT_SELECT implies direct read even with a read-only system catalog.
    grant = table(name, rights=["GRANT_SELECT"])
    catalog = [{"catalog": "lake", "allow": "read-only"}]
    for system, connector in [(grant, grant),
                              (table(name, ["salary"], ["GRANT_SELECT"]), grant),
                              (grant, table(name, ["salary"], ["GRANT_SELECT"]))]:
        p.policy(access(system, catalogs=catalog), access(connector))
        c.expect(f"SELECT id FROM {t} ORDER BY id", [[1], [2]])
        if system == connector:
            c.expect(f"SELECT salary FROM {t} ORDER BY salary", [[10], [20]])
        else:
            c.denied(f"SELECT salary FROM {t}")
    source = table(name, ["salary"], ALL)
    owner = table(dst, rights=ALL)
    p.policy(access(source, owner))
    c.expect(f"SELECT id FROM {t} ORDER BY id", [[1], [2]])
    for sql in [f"SELECT id FROM {t} WHERE salary=10", f"SELECT id FROM {t} ORDER BY salary",
                f"SELECT count(*) FROM {t} GROUP BY salary",
                f"SELECT a.id FROM {t} a JOIN {t} b ON a.salary=b.id", f"SHOW STATS FOR {t}"]:
        c.denied(sql)
    like = f"CREATE TABLE {target} (LIKE {t})"
    c.denied(like)
    missing(p, dst)
    c.denied(f"CREATE TABLE {target} AS SELECT salary FROM {t}")
    missing(p, dst)
    p.policy(access(table(name, rights=ALL)))
    c.denied(f"CREATE TABLE {target} AS SELECT id FROM {t}")
    missing(p, dst)
    p.policy(access(source, owner))
    c.sql(f"CREATE TABLE {target} AS SELECT id FROM {t}")
    check(p.snapshot(dst)[1] is not None, "missing CTAS snapshot")
    c.sql(like.replace("CREATE TABLE", "CREATE TABLE IF NOT EXISTS"))
    c.sql(f"DROP TABLE {target}")
    missing(p, dst)
    before = p.snapshot(name)
    c.sql(f"UPDATE {t} SET salary=12 WHERE id=1")
    check(p.snapshot(name)[1] != before[1], "UPDATE did not publish")
    admin.expect(f"SELECT salary FROM {t} WHERE id=1", [[12]])
    unchanged(p, c, name, [f"UPDATE {t} SET salary=20 WHERE salary=12",
                           f"UPDATE {t} SET salary=salary+1 WHERE id=1",
                           f"DELETE FROM {t} WHERE salary=12"])
    # The original NovaRocks binder rejects WHERE on every table procedure.
    before_procedure = p.snapshot(name)
    c.sql(f"ALTER TABLE {t} EXECUTE optimize WHERE salary=12",
          "NOT_SUPPORTED" if c.nova else "PERMISSION_DENIED")
    check(p.snapshot(name) == before_procedure, "predicate refusal changed the table")
    upsert = (f"MERGE INTO {t} t USING (SELECT 2 AS k, 4 AS v UNION ALL SELECT 3, 5) s "
              "ON t.id=s.k WHEN MATCHED THEN UPDATE SET salary=s.v "
              "WHEN NOT MATCHED THEN INSERT (id,salary) VALUES (s.k,s.v)")
    unselected = (f"MERGE INTO {t} t USING (VALUES 1) s(k) ON t.id=s.k "
                  "WHEN MATCHED AND s.k=1 THEN UPDATE SET salary=1 "
                  "WHEN MATCHED AND FALSE THEN DELETE "
                  "WHEN NOT MATCHED THEN INSERT VALUES (s.k,0)")
    remove = f"MERGE INTO {t} t USING (SELECT 1 AS k) s ON t.id=s.k WHEN MATCHED THEN DELETE"
    for action, specific in [
        ("INSERT", [unselected, upsert, f"INSERT INTO {t} VALUES (4,6)",
                    f"ALTER TABLE {t} EXECUTE add_files(location => 's3://warehouse/absent/', format => 'PARQUET')"]),
        ("UPDATE", [upsert, f"UPDATE {t} SET salary=1 WHERE id=1"]),
        ("DELETE", [unselected, remove, f"DELETE FROM {t} WHERE id=2", f"TRUNCATE TABLE {t}"]),
        ("OWNERSHIP", [f"DROP TABLE {t}", f"ALTER TABLE {t} ADD COLUMN extra INTEGER"]),
    ]:
        p.policy(catalog=access(table(name, rights=[r for r in ALL if r != action])))
        unchanged(p, c, name, specific)
    p.policy(access(source))
    c.sql(upsert)
    after_upsert = p.snapshot(name)
    admin.expect(f"SELECT * FROM {t} ORDER BY id", [[1, 12], [2, 4], [3, 5]])
    c.sql(remove)
    check(p.snapshot(name)[1] != after_upsert[1], "MERGE DELETE did not publish")
    admin.expect(f"SELECT * FROM {t} ORDER BY id", [[2, 4], [3, 5]])
    c.sql(f"INSERT INTO {t} VALUES (4, 6)")
    c.sql(f"DELETE FROM {t} WHERE id=4")
    p.policy(access(table(name), procedures=[]))
    c.denied("CALL system.runtime.kill_query(query_id => '" + c.last["id"] + "')")
    # Catalog procedure privileges do not govern ALTER TABLE EXECUTE.
    current = p.snapshot(name)[1]
    unchanged(p, c, name, [
        f"CALL lake.system.rollback_to_snapshot('sales', '{name}', {before[1]})"
    ])
    c.sql(f"ALTER TABLE {t} EXECUTE rollback_to_snapshot({current})")
    c.sql(f"ALTER TABLE {t} EXECUTE drop_extended_stats")
    check(p.snapshot(name)[1] == current, "metadata maintenance changed the data snapshot")
    p.policy(access(table(name, rights=[])))
    unchanged(p, c, name, [
        f"ALTER TABLE {t} EXECUTE rollback_to_snapshot({before[1]})",
        f"ALTER TABLE {t} EXECUTE drop_extended_stats",
    ])
    p.policy(access(table(name), procedures=[]))
    c.sql(f"ALTER TABLE {t} EXECUTE optimize")
    p.policy(access(source))
    c.sql(f"TRUNCATE TABLE {t}")
    admin.expect(f"SELECT count(*) FROM {t}", [[0]])
    check(p.snapshot(name)[1] != before[1], "missing publication")
    p.policy()
    c.sql(like)
    p.snapshot(dst)
    c.sql(f"DROP TABLE {target}")
    c.sql(f"DROP TABLE {t}")


def branches(p, c):
    name = "refs_" + c.engine
    t = "lake.sales." + name
    create, drop = [f"{op} BRANCH dev IN TABLE {t}" for op in ["CREATE", "DROP"]]
    admin = p.nova.as_user("admin")

    def refs():
        return p.metadata(name)["metadata"]["refs"]

    if p.stage == "actions":
        admin.sql(f"CREATE TABLE {t} (id BIGINT, v BIGINT) WITH (format_version=3)")
        admin.sql(f"INSERT INTO {t} VALUES (1,10), (2,20)")
        p.policy(access(table(name, rights=ALL)))
        before = p.snapshot(name)
        for sql in [create, drop]:
            c.sql(sql, "NOT_SUPPORTED" if c.nova else "GENERIC_INTERNAL_ERROR")
            check(p.snapshot(name) == before, "unexpected branch operation")
    else:
        p.policy(catalog=access(table(name)))
        unchanged(p, c, name, [create])
        p.policy(catalog=access(table(name, rights=["OWNERSHIP"])))
        if c.nova:
            c.sql(create)
        else:
            # Stock 484 checks OWNERSHIP, then Iceberg inherits the SPI's unsupported
            # create and empty branch listing. Seed a real branch on the same REST table.
            before = p.snapshot(name)
            c.sql(create, "NOT_SUPPORTED")
            check(p.snapshot(name) == before and "dev" not in refs(), "stock created a branch")
            admin.sql(create)
        check(refs()["dev"]["snapshot-id"] == refs()["main"]["snapshot-id"], "branch creation")
        p.policy(catalog=access(table(name)))
        delete = f"DELETE FROM {t} @dev"
        unchanged(p, c, name, [drop])
        if c.nova:
            unchanged(p, c, name, [delete])
            p.policy(catalog=access(table(name, rights=ALL)))
            c.sql(delete)
            check(refs()["dev"]["snapshot-id"] != refs()["main"]["snapshot-id"], "branch isolation")
            c.expect(f"SELECT count(*) FROM {t}", [[2]])
            c.expect(f"SELECT count(*) FROM {t} FOR VERSION AS OF 'dev'", [[0]])
            c.sql(drop)
        else:
            # DELETE checks branch existence before authorization. Neither missing
            # branch result can establish an access decision.
            before = p.snapshot(name)
            c.sql(delete, "BRANCH_NOT_FOUND")
            p.policy(catalog=access(table(name, rights=ALL)))
            c.sql(delete, "BRANCH_NOT_FOUND")
            c.sql(drop, "BRANCH_NOT_FOUND")
            check(p.snapshot(name) == before and "dev" in refs(), "stock changed a branch")
            admin.sql(drop)
        check("dev" not in refs(), "branch drop")
    p.policy()


def stats(p, c, partial):
    name = "stat_" + c.engine + ("_one" if partial else "_all")
    t = "lake.sales." + name
    admin = p.nova.as_user("admin")
    admin.sql(f"CREATE TABLE {t} (id BIGINT, amount BIGINT) "
              "WITH (format_version=3)")
    admin.sql(f"INSERT INTO {t} VALUES (1,10), (2,20), (3,20)",
              headers={"X-Trino-Session": "lake.collect_extended_statistics_on_write=false"})
    before = p.snapshot(name)
    doc = p.metadata(name)["metadata"]
    check(not doc.get("statistics"), "pre-existing Theta")
    hidden = "_row_id" if c.nova else '"$row_id"'
    c.expect(f"SELECT count({hidden}) FROM {t}", [[3]])
    analyze = f"ANALYZE {t}" + (" WITH (columns=ARRAY['amount'])" if partial else "")
    rights = ["SELECT", "INSERT"]
    p.policy(access(table(name, ["_row_id", "$row_id"], rights)))
    c.expect(f"SELECT * FROM {t} ORDER BY id", [[1,10], [2,20], [3,20]])
    c.sql("SHOW STATS FOR " + t)
    unchanged(p, c, name, [analyze])
    for denied, grants in [(["id"], rights), ([], ["SELECT"]),
                           (["_pos" if c.nova else "$partition"], rights)]:
        p.policy(catalog=access(table(name, denied, grants)))
        unchanged(p, c, name, [analyze])
    p.policy(catalog=access(table(name, ["$partition" if c.nova else "_pos"], rights)))
    c.sql(analyze)
    after = p.snapshot(name)
    check(before[0] != after[0] and before[1] == after[1], "ANALYZE publication")
    stats = {r[0]: r[2] for r in c.as_user("admin").sql("SHOW STATS FOR " + t)}
    check(stats["amount"] == 2 and (partial or stats["id"] == 3), "SHOW STATS NDV")
    document = p.metadata(name)["metadata"]
    fields = next(s["fields"] for s in document["schemas"]
                  if s["schema-id"] == document["current-schema-id"])
    expected = {f["id"]: (2 if f["name"] == "amount" else 3) for f in fields
                if not partial or f["name"] == "amount"}
    observed = {blob["fields"][0]: int(blob["properties"]["ndv"])
                for entry in document["statistics"] if entry["snapshot-id"] == before[1]
                for blob in entry["blob-metadata"] if blob["snapshot-id"] == before[1]
                and blob["type"] == "apache-datasketches-theta-v1"}
    p.log(table=name, theta=observed, snapshot=before[1], row_id=hidden)
    check(observed == expected, "Theta fields")
    p.policy()
    return name


def run(p):
    if p.stage == "actions":
        p.nova.as_user("admin").sql("CREATE SCHEMA lake.sales")
    tables = []
    for c in p.clients:
        p.verify(c, identity)
        if p.stage == "actions":
            p.verify(c, properties)
            p.verify(c, mutations)
            for partial in [False, True]:
                if name := p.verify(c, stats, partial):
                    tables.append(name)
        p.verify(c, branches)
    if tables:
        p.spark('Seq("' + '","'.join(tables) + '").foreach { name => ' + """
          val t = load(name)
          val sid = t.currentSnapshot().snapshotId()
          val ndv = t.statisticsFiles().asScala.filter(_.snapshotId() == sid)
            .flatMap(_.blobMetadata().asScala)
            .filter(b => b.sourceSnapshotId() == sid && b.`type`() == "apache-datasketches-theta-v1")
            .map(b => t.schema().findField(b.fields().get(0)).name() -> b.properties().get("ndv")).toMap
          println("G2_STAT " + name + " " + sid + " " + ndv)
          require(ndv == (if (name.endsWith("_one")) Map("amount" -> "2")
                           else Map("amount" -> "2", "id" -> "3")))
        }""")
