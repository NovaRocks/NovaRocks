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

"""Independent per-engine objects, refreshed rules and snapshot witnesses."""
from contextlib import contextmanager

from client import ALL, access, check, table

EAST = "region = 'east'"
COLUMNS = "(id bigint NOT NULL, region varchar, amount bigint, phone varchar)"
ROWS = "(1, 'east', 10, '1234'), (2, 'west', 20, '5678'), (3, NULL, 30, '9999')"


def run_each(p, case):
    p.groups()
    for c in p.clients:
        p.schema = "g4_" + c.engine
        p.verify(c, case)


def orders(p, c, name="orders", partitioned=False):
    admin = c.as_user("admin")
    t = f"lake.{p.schema}.{name}"
    admin.sql(f"CREATE SCHEMA IF NOT EXISTS lake.{p.schema}")
    properties = ["format_version = 3"] if c.nova else []
    if partitioned:
        properties.append("partitioning = ARRAY['region']")
    spec = " WITH (" + ", ".join(properties) + ")" if properties else ""
    admin.sql(f"CREATE TABLE {t} {COLUMNS}{spec}")
    admin.sql(f"INSERT INTO {t} VALUES {ROWS}")
    return t


def rule(name="orders", where=None, masks=None, user="alice", rights=ALL, **kwargs):
    item = table(name, user=user, schema="g4_.*", rights=rights, **kwargs)
    if where is not None:
        item["filter"] = where
    for column, expression in (masks or {}).items():
        column_rule = {"name": column}
        if isinstance(expression, tuple):
            expression, reader = expression
            column_rule["mask_environment"] = {"user": reader}
        column_rule["mask"] = expression
        item["columns"].append(column_rule)
    return item


def apply(p, *entries, connector=(), **kwargs):
    p.policy(access(*entries, **kwargs), access(*connector) if connector else None)


@contextmanager
def unchanged(p, name="orders"):
    before = p.snapshot(name, p.schema)
    yield
    check(p.snapshot(name, p.schema) == before, f"{name} unexpectedly committed")


def refresh_plan(client, statement, strategy, marked, reason=None, headers=None):
    """Compare the published marker before refresh with the selected action."""
    rows = client.sql("EXPLAIN " + statement, headers=headers)
    lines = [line.strip() for row in rows for line in row[0].splitlines()]
    check(lines[0] == f"MV refresh: {strategy}", f"unexpected refresh strategy: {lines}")
    if reason:
        check(lines[1] == f"Reason: {reason}", f"unexpected refresh reason: {lines}")
    marker = "NoPublication" if marked is None else str(marked).lower()
    check(f"Published policy applied: {marker}" in lines, f"wrong stored marker: {lines}")
