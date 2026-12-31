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

"""Catalog visibility, physical metadata and the original published MV facts."""
import json
import time
from urllib.request import Request, urlopen

from client import ALL, access, check, table

SESSION = {"X-Trino-Catalog": "lake", "X-Trino-Schema": "sales"}
INFO = "lake.information_schema"
OBJECT = "catalog_name='lake' AND schema_name='sales'"
SYSTEM = table(".*", catalog="system", schema="jdbc|runtime|metadata", user="alice|bob")
COLUMNS = [
    "lake.information_schema.columns WHERE table_schema='sales'",
    "system.jdbc.columns WHERE table_cat='lake' AND table_schem='sales'",
]


def version(p, name):
    doc = p.metadata(name, kind="views")["metadata"]
    return next(v for v in doc["versions"] if v["version-id"] == doc["current-version-id"])


def seed(p):
    c = p.nova.as_user("admin")
    c.sql("CREATE SCHEMA lake.sales")
    c.sql("CREATE SCHEMA lake.away")
    for sql in [
        "CREATE TABLE orders (amount BIGINT, salary BIGINT, currency VARCHAR) "
        "WITH (partitioning=ARRAY['currency'], format_version=3)",
        "INSERT INTO orders VALUES (10, 100, 'USD'), (20, 200, 'USD')",
        "CREATE TABLE state_base (k BIGINT NOT NULL, v BIGINT) WITH (format_version=3)",
        "INSERT INTO state_base VALUES (1,10), (2,20)",
        "CREATE VIEW visible_view AS SELECT k FROM state_base",
        "CREATE MATERIALIZED VIEW state_first AS SELECT k, v FROM state_base",
        "REFRESH MATERIALIZED VIEW state_first",
        "CREATE MATERIALIZED VIEW moved AS SELECT v, sum(k) AS total FROM state_base GROUP BY v",
        "REFRESH MATERIALIZED VIEW moved",
        "CREATE TABLE unavailable (id BIGINT)",
    ]:
        c.sql(sql, headers=SESSION)
    before = version(p, "moved")
    data = {key: dict(namespace=[ns], name="moved")
            for key, ns in [("source", "sales"), ("destination", "away")]}
    req = Request(p.fixture["rest"] + "/v1/views/rename", json.dumps(data).encode(),
                  {"Content-Type": "application/json"})
    with urlopen(req, timeout=20) as r:
        check(r.status in (200, 204), "move public view")
    check(before in p.metadata("moved", "away", "views")["metadata"]["versions"], "moved view")
    p.log(moved=before["storage-table"]["name"])
    unreadable = p.snapshot("unavailable")[0]
    facts = p.spark("""
      import org.apache.iceberg.ManifestFiles
      import org.apache.iceberg.types.Conversions
      val t = load("orders")
      val manifests = t.currentSnapshot().dataManifests(t.io()).asScala
      val files = manifests.flatMap { m =>
        val reader = ManifestFiles.read(m, t.io())
        try reader.iterator().asScala.map(_.copy()).toVector finally reader.close()
      }
      val amount = t.schema().findField("amount")
      val id = amount.fieldId()
      def number(b: java.nio.ByteBuffer) = Conversions.fromByteBuffer[java.lang.Long](amount.`type`(), b).longValue()
      require(files.map(_.recordCount()).sum == 2L)
      require(files.map(f => number(f.lowerBounds().get(id))).min == 10L)
      require(files.map(f => number(f.upperBounds().get(id))).max == 20L)
      files.foreach { f =>
        require(f.location().contains("currency=USD"))
        println("G2_FILE " + f.location() + " " + f.recordCount())
      }
      println("G2_MANIFESTS " + manifests.size)
      val broken = load("unavailable")
      val location = """ + json.dumps(unreadable) + """
      require(broken.asInstanceOf[org.apache.iceberg.BaseTable].operations().current().metadataFileLocation() == location)
      broken.io().deleteFile(location)
      require(!broken.io().newInputFile(location).exists())
    """)
    (p.files / "manifest.json").write_text(json.dumps(facts))


def listing(p, c):
    p.policy(access(SYSTEM, table(denied=["salary"]), table(".*", user="bob"),
                    table("unavailable"), schemas=[]))
    for actor, names in [(c, ["amount", "currency"]), (c.as_user("bob"), ["amount", "salary", "currency"])]:
        check([r[0] for r in actor.sql("SHOW COLUMNS FROM lake.sales.orders")] == names, "SHOW COLUMNS")
        for src in COLUMNS:
            q = f"SELECT column_name,ordinal_position FROM {src} AND table_name='orders'"
            actor.expect(q + " ORDER BY ordinal_position", [[n, i+1] for i, n in enumerate(names)])
            actor.expect(q + " AND column_name='currency'", [["currency", len(names)]])
        check("orders" in [r[0] for r in actor.sql("SHOW TABLES FROM lake.sales")], "visible table")
    for src in [INFO + ".tables WHERE table_schema='sales'",
                "system.jdbc.tables WHERE table_cat='lake' AND table_schem='sales'"]:
        c.expect(f"SELECT table_name FROM {src} AND table_name IN ('orders','state_base')", [["orders"]])
    c.expect("SELECT amount FROM lake.sales.orders ORDER BY amount", [[10], [20]])
    c.sql("EXPLAIN SELECT amount FROM lake.sales.orders")
    for sql in ["SELECT * FROM lake.sales.orders", "SELECT t.* FROM lake.sales.orders t",
                "SHOW STATS FOR lake.sales.orders", "SHOW CREATE TABLE lake.sales.orders",
                "EXPLAIN SELECT salary FROM lake.sales.orders"]:
        c.denied(sql)
    c.as_user("bob").sql("SHOW STATS FOR lake.sales.orders")
    for src in COLUMNS:
        c.expect(f"SELECT count(*) FROM {src} AND table_name='unavailable'", [[0]])
    c.sql("SHOW COLUMNS FROM lake.sales.unavailable",
          "REMOTE_TASK_ERROR" if c.nova else "ICEBERG_CATALOG_ERROR")
    p.policy()


def names(p, c):
    system = p.stage == "system-only"
    grant = table(denied=["salary"], rights=["GRANT_SELECT"])
    if system:
        p.policy(access(SYSTEM, grant, schemas=[]))
    else:
        p.policy(catalog=access(grant, schemas=[]))
    expected = ["amount", "currency"] if system else ["amount", "salary", "currency"]
    check([r[0] for r in c.sql("SHOW COLUMNS FROM lake.sales.orders")] == expected, "GRANT_SELECT")
    c.denied("SELECT salary FROM lake.sales.orders")
    c.expect("SELECT count(*) FROM lake.sales.orders", [[2]])
    p.policy(access(SYSTEM) if system else {}, {} if system else access())
    check(["orders"] in c.sql("SHOW TABLES FROM lake.sales"), "schema owner")
    c.denied("SELECT amount FROM lake.sales.orders")
    p.policy()


def physical(p, c):
    facts = json.loads((p.files / "manifest.json").read_text())
    paths = sorted([[s.split()[1]] for s in facts if s.startswith("G2_FILE ")])
    manifests = int(next(s.split()[1] for s in facts if s.startswith("G2_MANIFESTS ")))
    check(paths, "no live files")
    path = "$path"
    explicit = f'SELECT DISTINCT "{path}" FROM lake.sales.orders ORDER BY 1'
    predicate = f"""SELECT count(*) FROM lake.sales.orders WHERE "{path}" LIKE '%currency=USD%'"""
    p.policy(access(table(denied=["currency"])))
    c.expect(explicit, paths)
    c.expect(predicate, [[2]])
    c.denied("SELECT currency FROM lake.sales.orders")
    p.policy(catalog=access(table(denied=[path], rights=ALL)))
    c.denied(explicit)
    c.denied(predicate)
    for name in ["$file_modified_time", "$partition"]:
        p.policy(catalog=access(table(denied=[name], rights=ALL)))
        c.denied(f'SELECT "{name}" FROM lake.sales.orders')
        c.denied(f'SELECT count(*) FROM lake.sales.orders WHERE "{name}" IS NOT NULL')
    p.policy(catalog=access(table(denied=[path], rights=ALL)))
    c.sql("UPDATE lake.sales.orders SET amount=5 WHERE amount=0")
    files, entries, mf, parts = [f'lake.sales."orders{suffix}"' for suffix in
                                 ("$files", "$entries", "$manifests", "$partitions")]

    def grant(suffix, denied=()):
        return table("orders[$]" + suffix, denied)

    p.policy(access(grant("files")))
    c.denied("SELECT count(*) FROM lake.sales.orders")
    c.expect(f"SELECT sum(record_count) FROM {files}", [[2]])
    c.expect(f"SELECT file_path FROM {files} ORDER BY 1", paths)
    c.expect(f'SELECT min(f.lower_bounds."1"), max(f.upper_bounds."1") FROM {files} f', [[10, 20]])
    p.policy(access(table()))
    c.denied(f"SELECT count(*) FROM {files}")
    p.policy(catalog=access(grant("files", ["record_count"])))
    c.expect(f"SELECT file_path FROM {files} ORDER BY 1", paths)
    c.denied(f"SELECT record_count FROM {files}")
    c.denied(f"SELECT file_path FROM {files} WHERE record_count>0")
    entry = f"SELECT sum(e.data_file.record_count) FROM {entries} e"
    manifest = f"SELECT count(partition_summaries) FROM {mf}"
    p.policy(access(grant("entries", ["data_file"]), grant("manifests", ["partition_summaries"])))
    c.denied(entry)
    c.denied(manifest)
    p.policy(access(grant("entries"), grant("manifests")))
    c.expect(entry, [[2]])
    c.expect(manifest, [[manifests]])
    records = f"SELECT sum(record_count) FROM {parts}"
    p.policy(access(grant("files")))
    c.denied(records)
    p.policy(access(grant("files", ["record_count"]), grant("partitions")))
    c.denied(records)
    # The aggregate reads live data and delete files without a content predicate.
    p.policy(access(grant("files", ["content"]), grant("partitions")))
    c.expect(records, [[2]])
    p.policy()


def definitions(p, c):
    cat = "lake" if c.nova else "mv"
    if not c.nova:
        for sql in ["CREATE SCHEMA mv.sales", "CREATE TABLE mv.sales.state_base AS SELECT 1 AS k",
                    "CREATE MATERIALIZED VIEW mv.sales.state_first AS SELECT k FROM mv.sales.state_base",
                    "REFRESH MATERIALIZED VIEW mv.sales.state_first"]:
            c.sql(sql)
    views = ("SELECT view_definition FROM lake.information_schema.views "
             "WHERE table_schema='sales' AND table_name='visible_view'")
    mvs = ("SELECT storage_catalog, storage_schema, storage_table, definition "
           f"FROM system.metadata.materialized_views WHERE catalog_name='{cat}' "
           "AND schema_name='sales' AND name='state_first'")
    [[text]] = c.sql(views)
    [[catalog, schema, storage, definition]] = c.sql(mvs)
    check(catalog == cat and schema == "sales" and storage and "state_base" in definition,
          "original storage and definition")
    check("state_base" in text, "visible view")
    if c.nova:
        v = version(p, "state_first")
        check(storage == v["storage-table"]["name"], "REST storage")
        p.snapshot(storage)
    else:
        check(storage.startswith("st_") and [storage] in c.sql("SHOW TABLES FROM mv.sales"),
              "real storage table")
    for name, value in [("visible_view", text)] + ([("state_first", definition)] if c.nova else []):
        doc = version(p, name)
        check(any(r.get("sql") == value for r in doc["representations"]), "REST SQL " + name)
    show = ["SHOW CREATE VIEW lake.sales.visible_view", f"SHOW CREATE MATERIALIZED VIEW {cat}.sales.state_first"]
    for rights in [["SELECT"], ALL]:
        p.policy(access(SYSTEM, table("visible_view|state_first", rights=rights), schemas=[]))
        c.expect(views, [[text]])
        c.expect(mvs, [[catalog, schema, storage, definition]])
        for query in show:
            if rights == ALL:
                check("state_base" in str(c.sql(query)), "point definition")
            else:
                c.denied(query)
        visible = c.sql("SHOW TABLES FROM " + cat + ".sales")
        check([storage] not in visible and ["state_base"] not in visible, "private dependencies")
    p.policy(access(SYSTEM, table("orders"), schemas=[]))
    c.expect(views, [])
    c.expect(mvs, [])
    p.policy()


def native(p, c):
    storage = version(p, "state_first")["storage-table"]["name"]
    uuid = p.metadata(storage)["metadata"]["table-uuid"]
    states = " FROM system.runtime.materialized_view_states WHERE " + OBJECT + " AND name='state_first'"
    query = ("SELECT base_tables,last_refresh_rows,target_uuid,manageability_reason,"
             "upstream_materialized_views" + states)
    state = table("state_first")
    p.policy(access(SYSTEM, state, schemas=[]))
    c.expect(query, [[["lake.sales.state_base"], 2, uuid, None, []]])
    c.expect("SELECT k FROM lake.sales.state_first ORDER BY k", [[1], [2]])
    restricted = table("materialized_view_states", ["last_refresh_rows"], schema="runtime", catalog="system")
    p.policy(access(restricted, SYSTEM, state, schemas=[]))
    c.denied("SELECT last_refresh_rows" + states)
    c.denied("SELECT name" + states + " AND last_refresh_rows=2")
    c.expect("SELECT target_uuid" + states, [[uuid]])
    orphan = ("SELECT table_name,owner_storage_table,owner_storage_uuid "
              "FROM system.runtime.materialized_view_storage_orphans WHERE " + OBJECT)
    p.policy(access(SYSTEM, table(storage), schemas=[]))
    c.expect("SELECT count(*)" + states, [[0]])
    c.expect(orphan, [])
    owner = json.loads((p.root / "seed.json").read_text())
    owner = next(r["moved"] for r in owner if "moved" in r)
    owner_id = p.metadata(owner)["metadata"]["table-uuid"]
    with urlopen(p.fixture["rest"] + "/v1/namespaces/sales/tables", timeout=20) as r:
        [candidate] = [t["name"] for t in json.load(r)["identifiers"]
                       if t["name"].startswith("__novarocks_mv_state_")]
    p.policy(access(SYSTEM, table(candidate), schemas=[]))
    c.expect(orphan, [[candidate, owner, owner_id]])
    p.policy(access(SYSTEM, state, schemas=[]))
    c.expect(orphan, [])
    p.policy()
    (p.files / "catalog.json").write_text("{}")
    time.sleep(.15)
    for src in COLUMNS:
        c.sql(f"SELECT count(*) FROM {src} AND table_name='orders'", "GENERIC_INTERNAL_ERROR")
    p.policy()
    c.expect(f"SELECT count(*) FROM {COLUMNS[0]} AND table_name='orders'", [[3]])


def run(p):
    if p.stage == "seed":
        seed(p)
        return
    for c in p.clients:
        if p.stage == "metadata":
            p.verify(c, listing)
            p.verify(c, physical)
            p.verify(c, definitions)
            if c.nova:
                p.verify(c, native)
        else:
            p.verify(c, names)
