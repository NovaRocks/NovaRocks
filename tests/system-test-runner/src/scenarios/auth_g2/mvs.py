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

"""Materialized view objects, rules and lake facts shared by both engines.

NovaRocks keeps its views in the private REST lake. Stock 484 cannot create them
through REST, so it uses its own file metadata catalog, named mv.
"""
import json
from contextlib import contextmanager
from urllib.request import Request, urlopen

from client import access, check, table

FULL = {"X-Trino-Session": "lake.incremental_refresh_enabled=false"}


def catalog(c):
    return "lake" if c.nova else "mv"


def at(c, name):
    return f"{catalog(c)}.{c.probe.schema}.{name}"


def rows(c, base):
    return f"SELECT id, region, amount FROM {at(c, base)}"


def totals(c, base):
    return f"SELECT region, count(*) AS c, sum(amount) AS s FROM {at(c, base)} GROUP BY region"


def ddl(c, name, body, replace=False):
    return (f"CREATE {'OR REPLACE ' if replace else ''}MATERIALIZED VIEW {at(c, name)} "
            f"GRACE PERIOD INTERVAL '0' SECOND AS {body}")


def refresh(c, name):
    return "REFRESH MATERIALIZED VIEW " + at(c, name)


def transfer(c, name, owner):
    return f"ALTER MATERIALIZED VIEW {at(c, name)} SET AUTHORIZATION {owner}"


def partition(c, name):
    return (f"ALTER MATERIALIZED VIEW {at(c, name)} "
            "SET PROPERTIES partitioning = ARRAY['truncate(region, 2)']")


def owner_denied(user):
    return f"Materialized view owner '{user}' does not have sufficient privileges"


def grant(name, user, rights=("SELECT",), **extra):
    return table(name, user=user, rights=rights, schema="g3.*", **extra)


def rules(p, *tables, **more):
    policy = access(*tables, **more)
    if p.stage == "view-mv-catalog":
        p.policy(catalog=policy)
    else:
        p.policy(policy)


def orders(c, name, bulk=False):
    """Two known rows. Bulk rows make an aggregate append cheaper than a full scan."""
    admin = c.as_user("admin")
    admin.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog(c)}.{c.probe.schema}")
    admin.sql(f"CREATE TABLE {at(c, name)} (id bigint NOT NULL, region varchar, amount bigint)"
              + (" WITH (format_version = 3)" if c.nova else ""))
    admin.sql(f"INSERT INTO {at(c, name)} VALUES (1, 'east', 10), (2, 'west', 20)")
    if bulk:
        admin.sql(f"INSERT INTO {at(c, name)} SELECT 1000 + i, 'bulk', i * 7919 % 100003 "
                  "FROM TABLE(sequence(1, 20000)) t(i)")


def append(c, name, number):
    c.as_user("admin").sql(
        f"INSERT INTO {at(c, name)} VALUES ({number}, 'east', {number * 10})")


def seed(p, c, prefix, bulk=False):
    """Create and refresh a row view and an aggregate view, both owned by etl."""
    p.policy()
    base = prefix + "_orders"
    orders(c, base, bulk)
    private = {}
    for name, body in [(prefix + "_rows", rows(c, base)), (prefix + "_totals", totals(c, base))]:
        before = lake(p) if c.nova else {}
        c.as_user("etl").sql(ddl(c, name, body))
        if c.nova:
            p.view(name, "etl", p.schema)
            private[name] = sorted(key for key in lake(p).keys() - before.keys()
                                   if key.startswith("tables/__novarocks_mv_"))
            states = [key for key in private[name] if "_mv_state_" in key]
            check(len(states) == ("totals" in name) and "tables/" + storage(p, name) in private[name],
                  f"unexpected private tables for {name}")
        c.as_user("etl").sql(refresh(c, name))
    return private


def same(c, name, base):
    """The view returns what its definition computes now."""
    body = totals(c, base) if name.endswith("_totals") else rows(c, base)
    where = "" if name.endswith("_totals") else " WHERE id < 1000"
    admin = c.as_user("admin")
    expected = sorted(admin.sql(body if not where else body + where))
    check(sorted(admin.sql(f"SELECT * FROM {at(c, name)}{where}")) == expected,
          f"{c.engine} {name} differs from its definition")
    return expected


def rest(p, path, body=None):
    url = p.fixture["rest"] + "/v1/" + path
    data = None if body is None else json.dumps(body).encode()
    with urlopen(Request(url, data, {"Content-Type": "application/json"}), timeout=20) as r:
        return json.load(r)


def lake(p):
    """Metadata location and snapshot of every object published in this schema."""
    facts = {}
    for kind in ("views", "tables"):
        for item in rest(p, f"namespaces/{p.schema}/{kind}")["identifiers"]:
            doc = rest(p, f"namespaces/{p.schema}/{kind}/{item['name']}")
            facts[f"{kind}/{item['name']}"] = [
                doc["metadata-location"], doc["metadata"].get("current-snapshot-id")]
    return facts


@contextmanager
def unchanged(p):
    before = lake(p)
    yield
    after = lake(p)
    p.log(unchanged=len(after), equal=after == before)
    check(after == before, "a rejected or idle statement changed the lake: "
          + ", ".join(sorted(k for k in before.keys() | after.keys()
                             if before.get(k) != after.get(k))))


def version(p, name):
    doc = p.metadata(name, p.schema, "views")["metadata"]
    return next(v for v in doc["versions"] if v["version-id"] == doc["current-version-id"])


def storage(p, name):
    return version(p, name)["storage-table"]["name"]


def head(p, name):
    found = p.metadata(name, p.schema)["metadata"].get("current-snapshot-id")
    return None if found == -1 else found


def steps(p, name, base):
    """Operations published on a table after one snapshot, newest first."""
    doc = p.metadata(name, p.schema)["metadata"]
    snapshots = {s["snapshot-id"]: s for s in doc.get("snapshots", [])}
    at_snapshot, found = head(p, name), []
    while at_snapshot is not None and at_snapshot != base:
        found.append(snapshots[at_snapshot]["summary"]["operation"])
        at_snapshot = snapshots[at_snapshot].get("parent-snapshot-id")
    p.log(table=name, base=base, operations=found)
    check(at_snapshot == base, f"{name} lost its previous snapshot")
    return found


def set_owner(p, name, owner):
    """Edit the owner property directly in REST. None removes it."""
    key = "trino.run-as-owner"
    uuid = p.metadata(name, p.schema, "views")["metadata"]["view-uuid"]
    update = ({"action": "remove-properties", "removals": [key]} if owner is None
              else {"action": "set-properties", "updates": {key: owner}})
    rest(p, f"namespaces/{p.schema}/views/{name}",
         {"requirements": [{"type": "assert-view-uuid", "uuid": uuid}], "updates": [update]})
    p.view(name, owner, p.schema)
