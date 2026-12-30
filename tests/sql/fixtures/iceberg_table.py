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

"""Change an Iceberg table through its REST catalog, as another engine would.

NovaRocks refuses some changes to tables that a materialized view reads, and it
cannot write every schema that it must read. A case uses this program to make
such a change from outside NovaRocks. Each call is one catalog commit that names
the exact table and schema state it was computed from.
"""

import argparse
import copy
import json
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import Request, urlopen

import object_store


def request(method, url, body=None):
    data = None if body is None else json.dumps(body).encode("utf-8")
    call = Request(url, data, {"Content-Type": "application/json"}, method=method)
    try:
        with urlopen(call, timeout=15) as response:
            payload = response.read()
    except HTTPError as error:
        detail = error.read().decode("utf-8", "replace")
        raise SystemExit(f"{method} {url} failed: {error.code} {detail}") from error
    return json.loads(payload) if payload else None


def property_pair(text):
    key, separator, value = text.partition("=")
    if not separator or not key:
        raise argparse.ArgumentTypeError(f"expected KEY=VALUE, got {text!r}")
    return key, value


def parse_type(text):
    return json.loads(text) if text.startswith("{") else text


def parse_columns(columns):
    """Turn NAME TYPE pairs into optional fields. A trailing ! makes one required."""
    if len(columns) % 2:
        raise SystemExit("columns must be NAME TYPE pairs")
    return [
        {
            "id": position,
            "name": name,
            "type": parse_type(kind.removesuffix("!")),
            "required": kind.endswith("!"),
        }
        for position, (name, kind) in enumerate(zip(columns[::2], columns[1::2]), 1)
    ]


def parse_partition(text, fields):
    """Turn transform(column) or transform[n](column) into a partition field."""
    transform, separator, column = text.removesuffix(")").partition("(")
    if not separator:
        raise SystemExit(f"partition field must be TRANSFORM(COLUMN), got {text!r}")
    field, = [field for field in fields if field["name"] == column]
    kind = transform.partition("[")[0]
    name = column if kind == "identity" else f"{column}_{kind}"
    return {"source-id": field["id"], "transform": transform, "name": name}


class Table:
    def __init__(self, rest, namespace, name):
        self.namespace = namespace
        self.name = name
        self.namespace_url = f"{rest.rstrip('/')}/v1/namespaces/{quote(namespace, safe='')}"
        self.url = f"{self.namespace_url}/tables/{quote(name, safe='')}"

    def metadata(self):
        return request("GET", self.url)["metadata"]

    def create(self, columns, partition, properties):
        fields = parse_columns(columns)
        body = {
            "name": self.name,
            "schema": {"type": "struct", "schema-id": 0, "fields": fields},
            "properties": properties,
        }
        if partition:
            body["partition-spec"] = {
                "spec-id": 0,
                "fields": [
                    {**parse_partition(text, fields), "field-id": 1000 + position}
                    for position, text in enumerate(partition)
                ],
            }
        request("POST", f"{self.namespace_url}/tables", body)

    def drop(self, if_exists):
        """Remove the catalog entry and keep every file."""
        if if_exists and self.name not in [
            entry["name"] for entry in request("GET", f"{self.namespace_url}/tables")["identifiers"]
        ]:
            return
        request("DELETE", f"{self.url}?purgeRequested=false")

    def register(self, alias):
        """Give the table's current metadata file a second name."""
        location = request("GET", self.url)["metadata-location"]
        request("POST", f"{self.namespace_url}/register",
                {"name": alias, "metadata-location": location})

    def register_history(self, alias, times):
        """Publish a read-only test alias with controlled main-branch switch times."""
        loaded = request("GET", self.url)
        metadata = loaded["metadata"]
        log = metadata["snapshot-log"]
        for entry, millis in zip(log, times, strict=True):
            entry["timestamp-ms"] = millis
        directory = loaded["metadata-location"].rpartition("/")[0]
        location = f"{directory}/90001-{alias}.metadata.json"
        object_store.put(location, json.dumps(metadata).encode("utf-8"))
        request("POST", f"{self.namespace_url}/register",
                {"name": alias, "metadata-location": location})
        address = f"{self.namespace_url}/tables/{quote(alias, safe='')}"
        observed = request("GET", address)["metadata"]["snapshot-log"]
        if observed != log:
            raise ValueError("REST did not preserve the supplied snapshot log")

    def set_snapshot_id(self, chosen):
        """Give the latest data snapshot a stable ID without changing its ancestors."""
        loaded = request("GET", self.url)
        metadata = loaded["metadata"]
        current = metadata["current-snapshot-id"]
        snapshots = metadata["snapshots"]
        if any(item["snapshot-id"] == chosen for item in snapshots):
            raise ValueError(f"snapshot ID {chosen} already exists")
        snapshot, = [item for item in snapshots if item["snapshot-id"] == current]
        for owner in (snapshot, *metadata["refs"].values(), *metadata["snapshot-log"],
                      *metadata.get("statistics", []), *metadata.get("partition-statistics", [])):
            if owner["snapshot-id"] == current:
                owner["snapshot-id"] = chosen
        metadata["current-snapshot-id"] = chosen
        directory = loaded["metadata-location"].rpartition("/")[0]
        location = f"{directory}/90000-snapshot-{chosen}.metadata.json"
        object_store.put(location, json.dumps(metadata).encode("utf-8"))
        self.drop(if_exists=False)
        request("POST", f"{self.namespace_url}/register",
                {"name": self.name, "metadata-location": location})

    def commit(self, metadata, requirements, updates):
        request("POST", self.url, {
            "identifier": {"namespace": [self.namespace], "name": self.name},
            "requirements": [
                {"type": "assert-table-uuid", "uuid": metadata["table-uuid"]}, *requirements,
            ],
            "updates": updates,
        })

    def change_schema(self, change):
        metadata = self.metadata()
        current, = [schema for schema in metadata["schemas"]
                    if schema["schema-id"] == metadata["current-schema-id"]]
        schema = copy.deepcopy(current)
        last_column = change(schema["fields"], metadata["last-column-id"])
        # Restoring a column name can reproduce an existing schema. Iceberg
        # deduplicates it, so there is no newly added schema for -1 to select.
        existing = next((item["schema-id"] for item in metadata["schemas"]
                         if item == {**schema, "schema-id": item["schema-id"]}), None)
        updates = []
        if existing is None:
            schema["schema-id"] = max(item["schema-id"] for item in metadata["schemas"]) + 1
            updates.append({"action": "add-schema", "schema": schema, "last-column-id": last_column})
        updates.append({"action": "set-current-schema",
                        "schema-id": -1 if existing is None else existing})
        self.commit(metadata, [
            {"type": "assert-current-schema-id",
             "current-schema-id": metadata["current-schema-id"]},
            {"type": "assert-last-assigned-field-id",
             "last-assigned-field-id": metadata["last-column-id"]},
        ], updates)

    def add_partition_field(self, text):
        metadata = self.metadata()
        schema, = [schema for schema in metadata["schemas"]
                   if schema["schema-id"] == metadata["current-schema-id"]]
        spec, = [spec for spec in metadata["partition-specs"]
                 if spec["spec-id"] == metadata["default-spec-id"]]
        field = {**parse_partition(text, schema["fields"]),
                 "field-id": metadata["last-partition-id"] + 1}
        self.commit(metadata, [
            {"type": "assert-default-spec-id", "default-spec-id": metadata["default-spec-id"]},
            {"type": "assert-last-assigned-partition-id",
             "last-assigned-partition-id": metadata["last-partition-id"]},
        ], [
            {"action": "add-spec", "spec": {
                "spec-id": max(item["spec-id"] for item in metadata["partition-specs"]) + 1,
                "fields": [*spec["fields"], field],
            }},
            {"action": "set-default-spec", "spec-id": -1},
        ])

    def set_properties(self, properties):
        self.commit(self.metadata(), [], [{"action": "set-properties", "updates": properties}])

    def keep_sketch(self, column):
        """Register only one column's sketch on the current snapshot, as a narrower ANALYZE would."""
        metadata = self.metadata()
        schema, = [schema for schema in metadata["schemas"]
                   if schema["schema-id"] == metadata["current-schema-id"]]
        field, = [field["id"] for field in schema["fields"] if field["name"] == column]
        statistics, = [item for item in metadata["statistics"]
                       if item["snapshot-id"] == metadata["current-snapshot-id"]]
        statistics["blob-metadata"] = [
            blob for blob in statistics["blob-metadata"] if blob["fields"] == [field]]
        self.commit(metadata, [], [{"action": "set-statistics", "statistics": statistics,
                                    "snapshot-id": statistics["snapshot-id"]}])

    def upgrade(self, version):
        self.commit(self.metadata(), [],
                    [{"action": "upgrade-format-version", "format-version": version}])


def sketch_counts(metadata):
    """Describe the Theta sketches of every snapshot, such as `1:- 2:id=3,k=3`."""
    schema, = [schema for schema in metadata["schemas"]
               if schema["schema-id"] == metadata["current-schema-id"]]
    names = {field["id"]: field["name"] for field in schema["fields"]}
    parts = []
    snapshots = sorted(metadata["snapshots"], key=lambda item: item["sequence-number"])
    for position, snapshot in enumerate(snapshots, 1):
        files = [item for item in metadata.get("statistics", [])
                 if item["snapshot-id"] == snapshot["snapshot-id"]]
        if len(files) > 1:
            raise SystemExit(f"snapshot {position} has {len(files)} statistics files")
        counts = [
            f"{names[column]}={blob['properties']['ndv']}"
            for item in files for blob in item["blob-metadata"]
            if blob["type"] == "apache-datasketches-theta-v1" for column in blob["fields"]
        ]
        parts.append(f"{position}:{','.join(sorted(counts)) or '-'}")
    return " ".join(parts)


def children(field):
    """Return the nested fields of a struct, or of the structs in a list or map."""
    kind = field["type"]
    while kind["type"] in ("list", "map"):
        kind = kind["element" if kind["type"] == "list" else "value"]
    return kind["fields"]


def locate(fields, path):
    """Return the sibling list and position of a column such as details.note."""
    name, _, rest = path.partition(".")
    position, = [index for index, field in enumerate(fields) if field["name"] == name]
    return locate(children(fields[position]), rest) if rest else (fields, position)


def add_column(path, kind):
    def change(fields, last_column):
        parent, _, name = path.rpartition(".")
        if parent:
            siblings, position = locate(fields, parent)
            fields = children(siblings[position])
        if any(field["name"] == name for field in fields):
            raise SystemExit(f"column {path} already exists")
        fields.append({
            "id": last_column + 1, "name": name, "type": kind.removesuffix("!"),
            "required": kind.endswith("!"),
        })
        return last_column + 1
    return change


def edit_column(path, edit):
    def change(fields, last_column):
        edit(*locate(fields, path))
        return last_column
    return change


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("rest")
    parser.add_argument("namespace")
    parser.add_argument("table")
    actions = parser.add_subparsers(dest="action", required=True)

    create = actions.add_parser("create", help="create an empty table")
    create.add_argument("columns", nargs="+", help="NAME TYPE pairs; TYPE! is required")
    create.add_argument("--partition", action="append", default=[], metavar="TRANSFORM(COLUMN)")
    create.add_argument("--property", action="append", default=[], type=property_pair)
    drop = actions.add_parser("drop", help="drop the catalog entry and keep the files")
    drop.add_argument("--if-exists", action="store_true")
    actions.add_parser("location", help="print the table location")
    actions.add_parser("sketches", help="print the distinct counts each snapshot registers")
    actions.add_parser("keep-sketch", help="unregister the current snapshot's other sketches") \
        .add_argument("column")
    actions.add_parser("register", help="register the same metadata file under another name") \
        .add_argument("alias")
    history = actions.add_parser("register-history")
    history.add_argument("alias")
    history.add_argument("times", type=int, nargs="+")
    add = actions.add_parser("add-column", help="append a column; TYPE! is required")
    add.add_argument("column")
    add.add_argument("type")
    for name in ("drop-column", "move-first", "make-optional"):
        actions.add_parser(name).add_argument("column")
    rename = actions.add_parser("rename-column")
    rename.add_argument("column")
    rename.add_argument("to")
    default = actions.add_parser("set-write-default", help="change only the write default")
    default.add_argument("column")
    default.add_argument("value", type=json.loads, help="Iceberg literal in JSON")
    widen = actions.add_parser("set-type")
    widen.add_argument("column")
    widen.add_argument("type")
    actions.add_parser("add-partition-field").add_argument("field", metavar="TRANSFORM(COLUMN)")
    actions.add_parser("set-properties").add_argument("property", nargs="+", type=property_pair)
    actions.add_parser("set-snapshot-id", help="give the current snapshot this ID") \
        .add_argument("id", type=int)
    actions.add_parser("upgrade").add_argument("version", type=int)

    args = parser.parse_args()
    table = Table(args.rest, args.namespace, args.table)
    match args.action:
        case "create":
            table.create(args.columns, args.partition, dict(args.property))
        case "drop":
            table.drop(args.if_exists)
        case "location":
            print(table.metadata()["location"])
            return
        case "sketches":
            print(f"SKETCHES {sketch_counts(table.metadata())}")
            return
        case "register-history":
            table.register_history(args.alias, args.times)
        case "register":
            table.register(args.alias)
        case "add-column":
            table.change_schema(add_column(args.column, args.type))
        case "drop-column":
            table.change_schema(edit_column(args.column, lambda fields, at: fields.pop(at)))
        case "move-first":
            table.change_schema(edit_column(
                args.column, lambda fields, at: fields.insert(0, fields.pop(at))))
        case "make-optional":
            table.change_schema(edit_column(
                args.column, lambda fields, at: fields[at].update(required=False)))
        case "rename-column":
            table.change_schema(edit_column(
                args.column, lambda fields, at: fields[at].update(name=args.to)))
        case "set-write-default":
            table.change_schema(edit_column(
                args.column, lambda fields, at: fields[at].update({"write-default": args.value})))
        case "set-type":
            table.change_schema(edit_column(
                args.column, lambda fields, at: fields[at].update(type=args.type)))
        case "add-partition-field":
            table.add_partition_field(args.field)
        case "set-properties":
            table.set_properties(dict(args.property))
        case "keep-sketch":
            table.keep_sketch(args.column)
        case "set-snapshot-id":
            table.set_snapshot_id(args.id)
        case "upgrade":
            table.upgrade(args.version)
    print("ICEBERG_TABLE_CHANGED")


if __name__ == "__main__":
    main()
