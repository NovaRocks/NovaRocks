# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file for additional
# information. Licensed under the Apache License, Version 2.0.
"""Ordinary Iceberg views authored and read by opposite engines."""
from decimal import Decimal
import json
from pathlib import Path
import re
import shutil
import tempfile
from urllib.parse import quote, urlencode, urlsplit

import fixture_runtime as runtime
from machine_runtime import MachineOwner
from scratch import (
    MAX_REST_BYTES, RunStorageScope, ScratchSweeper, _DeadlineConnection, canonical_s3, contains, s3_parts,
)


class ViewContractError(RuntimeError):
    pass


def require(condition, message):
    if not condition:
        raise ViewContractError(message)


def namespaces(probe):
    identity = probe.budget.identity
    return identity.resource_name("vsav"), identity.resource_name("vcall")


VIEW_DIRECTIONS = (
    ("nova", "trino", "nova_authored", 7, "12.30"),
    ("trino", "nova", "trino_authored", 9, None),
)


def resource_intent(probe):
    saved, caller = namespaces(probe)
    warehouse = canonical_s3(probe.manifest["iceberg_rest"]["server_default_warehouse"])
    return {
        "catalog": probe.nova_catalog,
        "namespace_locations": {name: f"{probe.scope}/{name}" for name in (saved, caller)},
        "views": [[saved, view] for _, _, view, _, _ in VIEW_DIRECTIONS],
        "tables": [[name, "base"] for name in (saved, caller)],
        "storage_prefix": probe.scope,
        "server_view_prefixes": [f"{warehouse}/{saved}/{view}" for _, _, view, _, _ in VIEW_DIRECTIONS],
    }


def oracle_config(probe):
    template = probe.repository / "tests/datasketches-tck/interop/trino/rest-catalog"
    directory = probe.root / "view-trino-config"
    shutil.copytree(template, directory, ignore=shutil.ignore_patterns("iceberg.properties"))
    properties = {
        "iceberg.rest-catalog.uri": probe.values["NOVAROCKS_SPARK_REST_URI"],
        "s3.endpoint": probe.values["NOVAROCKS_SPARK_S3_ENDPOINT"],
        "iceberg.rest-catalog.view-endpoints-enabled": "true",
    }
    path = directory / "catalog" / (probe.nova_catalog + ".properties")
    lines = (template / "catalog" / "iceberg.properties").read_text().splitlines()
    lines = [line for line in lines if line.partition("=")[0] not in properties]
    lines.extend(f"{key}={value}" for key, value in properties.items())
    path.write_text("\n".join(lines) + "\n")
    return directory


def query(probe, endpoint, schema, sql, label):
    result = probe.query(endpoint, sql, label, extra_headers={
        "X-Trino-Catalog": probe.nova_catalog,
        "X-Trino-Schema": schema,
    })
    error = result.get("error")
    require(error is None, f"{endpoint} {label} failed: {error}")
    return result


def typed_rows(result, expected, label):
    columns = result.get("columns", [])
    actual = [(column.get("name"), column.get("typeSignature")) for column in columns]
    signatures = [
        ("id", {"rawType": "integer", "arguments": []}),
        ("amount", {"rawType": "decimal", "arguments": [
            {"kind": "LONG", "value": 8}, {"kind": "LONG", "value": 2},
        ]}),
    ]
    require(actual == signatures, f"{label}: expected integer and decimal(8,2), got {actual}")
    rows = result.get("data", [])
    require(rows == expected, f"{label}: expected {expected}, got {rows}")
    require(all(type(row[0]) is int or isinstance(row[0], Decimal) for row in rows),
            f"{label}: integer column was not a numeric token")
    return [[int(row[0]), row[1]] for row in rows]


def view_body(selected_id):
    return f"SELECT id, amount FROM base WHERE id = {selected_id}"


def current_view(reply, catalog, saved, selected_id):
    metadata = reply["metadata"]
    identity = metadata["current-version-id"]
    versions = [value for value in metadata["versions"] if value.get("version-id") == identity]
    require(type(identity) is int and len(versions) == 1, "view has no unique REST current version")
    version = versions[0]
    require(version.get("default-catalog") == catalog and version.get("default-namespace") == [saved],
            f"view current version has unexpected saved context: {version}")
    representations = [
        representation for representation in version["representations"]
        if representation.get("type") == "sql" and representation.get("dialect") == "trino"
    ]
    require(len(representations) == 1, "view current version has no unique Trino SQL representation")
    sql = " ".join(representations[0]["sql"].split())
    predicate = rf"id\s*=\s*{selected_id}"
    require(re.fullmatch(rf"select id\s*,\s*amount from base where (?:{predicate}|\(\s*{predicate}\s*\))", sql,
                         re.IGNORECASE) is not None, f"unexpected view definition: {sql}")
    schema_id = version["schema-id"]
    schemas = [schema for schema in metadata["schemas"] if schema.get("schema-id") == schema_id]
    require(type(schema_id) is int and len(schemas) == 1, "view current version has no unique bound schema")
    fields = [(field["name"], field["type"].replace(" ", "")) for field in schemas[0]["fields"]]
    require(fields == [("id", "int"), ("amount", "decimal(8,2)")], f"unexpected saved view fields: {fields}")
    return {
        "view_uuid": metadata["view-uuid"], "metadata_location": reply["metadata-location"],
        "current_version_id": identity, "schema_id": schema_id,
        "default_catalog": catalog, "default_namespace": [saved],
        "representation": representations[0], "fields": fields,
    }


class Rest:
    def __init__(self, probe, record, directory, deadline):
        publication = probe.manifest["iceberg_rest"]
        endpoint = urlsplit(publication["uri"])
        require(endpoint.scheme == "http" and endpoint.hostname in {"127.0.0.1", "localhost"}
                and endpoint.port == record["ports"]["rest"] and endpoint.path in {"", "/"}
                and not (endpoint.username or endpoint.password or endpoint.query or endpoint.fragment),
                "published ordinary REST endpoint differs from the original machine")
        require(publication["warehouse"] == probe.values["NOVA_ENV_REST_WAREHOUSE_URI"],
                "published ordinary REST warehouse differs from the Trino launch")
        self.storage = RunStorageScope.from_record(probe.budget.identity, record)
        self.warehouse = canonical_s3(publication["server_default_warehouse"])
        require(self.storage.ranges["rest"]["warehouse"] == self.warehouse + "/",
                "published ordinary REST server warehouse differs from the original machine")
        self.port, self.directory, self.deadline = endpoint.port, directory, deadline
        self.monotonic = probe.budget.monotonic
        self.sequence = 0
        config = self.request("GET", "config?" + urlencode({"warehouse": publication["warehouse"]}))
        options = {**config.get("defaults", {}), **config.get("overrides", {})}
        prefix = quote(options.get("prefix", "").strip("/"), safe="/")
        self.namespace_path = prefix + "/namespaces/" if prefix else "namespaces/"

    def path(self, namespace):
        return self.namespace_path + quote(namespace, safe="")

    def server_view_root(self, namespace, name):
        require(self.storage.owns_namespace(namespace) and re.fullmatch(r"[a-z][a-z0-9_]*", name),
                "server-assigned view location requires an original namespace and exact view name")
        prefix = f"{self.warehouse}/{namespace}/{name}"
        require(self.storage.belongs(prefix), "server-assigned view location is outside the original storage scope")
        return prefix

    def request(self, method, path, *, missing=None):
        self.sequence += 1
        directory = self.directory / f"{self.sequence:04d}"
        directory.mkdir()
        connection = _DeadlineConnection(self.port, self.deadline, self.monotonic)
        response = None
        runtime.atomic_json(directory / "request.json", {"method": method, "path": "/v1/" + path})
        try:
            connection.request(method, "/v1/" + path, headers={"Accept": "application/json"})
            response = connection.getresponse()
            raw = response.read(MAX_REST_BYTES + 1)
            runtime.atomic_json(directory / "response.json", {"status": response.status})
            runtime.atomic_bytes(directory / "body.json", raw)
            require(len(raw) <= MAX_REST_BYTES, f"REST {method} {path} response exceeds fixture bound")
            require(self.monotonic() < self.deadline, f"REST {method} {path} exceeded the original deadline")
            if response.status == 404 and missing:
                error = json.loads(raw)["error"]
                require(error.get("code") == 404 and error.get("type") == missing,
                        f"REST {method} {path} did not confirm absence of the requested object")
                return None
            if method == "DELETE":
                # The Iceberg Java reference fixture through 1.10 returns
                # empty 200 responses for drops. A body cannot confirm deletion.
                require(response.status in (200, 204) and not raw,
                        f"REST {method} {path} did not confirm the drop (HTTP {response.status}); see {directory}")
                return {}
            require(response.status == 200,
                    f"REST {method} {path} returned HTTP {response.status}; see {directory}")
            return json.loads(raw)
        finally:
            if response is not None:
                response.close()
            connection.close()


def machine_owner(probe, *, cleanup=False):
    original = probe.manifest["runtime"]["machine"]
    deadline = probe.budget.deadline - (0 if cleanup else probe.budget.cleanup_grace_seconds)
    owner = MachineOwner(original["control_root"], daemon=original["daemon_id"],
                         timeout=probe.budget.remaining_seconds(work=not cleanup))
    return owner, original, deadline


def scoped_metadata(reply, scope, path):
    metadata = reply["metadata"]
    require(contains(scope, metadata["location"]) and contains(scope, reply["metadata-location"]),
            f"{path} points outside its original namespace location")
    return reply


def owned_view(rest, namespace, name, namespace_location):
    """Load one exact view and resolve both permitted locations for its files."""
    server_root = rest.server_view_root(namespace, name)
    path = rest.path(namespace) + "/views/" + quote(name, safe="")
    reply = rest.request("GET", path, missing="NoSuchViewException")
    if reply is not None:
        # Trino supplies an explicit location from the namespace property.
        # The reference JdbcCatalog assigns an omitted location under its own
        # warehouse, where it ignores the namespace's location property.
        location = reply["metadata"]["location"]
        root = next((candidate for candidate in (namespace_location, server_root)
                     if contains(candidate, location)), None)
        require(root is not None and contains(location, reply["metadata-location"]),
                f"{path} points outside its original view locations")
    return path, reply, server_root


def run(probe):
    probe.require_catalog()
    config_directory = oracle_config(probe)
    probe.start_oracle(config_directory)
    saved, caller = namespaces(probe)
    catalog = probe.nova_catalog
    runtime.atomic_json(probe.root / "view-resource-intent.json", resource_intent(probe))
    probe.namespace_intent = True
    probe.ledger()

    for role, namespace, amounts in (("saved", saved, ("12.30", "NULL")),
                                      ("caller", caller, ("70.00", "90.00"))):
        namespace_location = f"{probe.scope}/{namespace}"
        qualified = f"{catalog}.{namespace}"
        query(probe, "nova", "information_schema",
              f"CREATE SCHEMA {qualified} WITH (location = '{namespace_location}')", f"create-{role}-schema")
        query(probe, "nova", namespace,
              f"CREATE TABLE {qualified}.base (id integer, amount decimal(8, 2)) "
              f"WITH (location = '{namespace_location}/base')", f"create-{role}-base")
        decimals = [f"CAST({amount} AS decimal(8, 2))" for amount in amounts]
        query(probe, "nova", namespace,
              f"INSERT INTO {qualified}.base VALUES (7, {decimals[0]}), (9, {decimals[1]})", f"insert-{role}-base")

    controls = {}
    # Establish both the saved inputs and the caller's distinct lookup before using views.
    for endpoint in ("nova", "trino"):
        controls[endpoint] = {}
        for role, schema, rows in (("saved", saved, [[7, "12.30"], [9, None]]),
                                   ("caller", caller, [[7, "70.00"], [9, "90.00"]])):
            label = f"{endpoint}-{role}-base"
            base = query(probe, endpoint, schema, "SELECT id, amount FROM base ORDER BY id", label)
            controls[endpoint][role] = typed_rows(base, rows, label)
    for author, _, view, selected_id, _ in VIEW_DIRECTIONS:
        query(probe, author, saved, f"CREATE VIEW {catalog}.{saved}.{view} AS {view_body(selected_id)}",
              f"create-{view}")

    reads = {}
    for author, reader, view, selected_id, amount in VIEW_DIRECTIONS:
        label = f"read-{view}"
        result = query(probe, reader, caller, f"SELECT id, amount FROM {catalog}.{saved}.{view}", label)
        reads[view] = {
            "author": author, "writer_schema": saved, "reader": reader, "reader_schema": caller,
            "rows": typed_rows(result, [[selected_id, amount]], label),
        }

    directory = probe.root / "view-rest"
    directory.mkdir()
    owner, original, deadline = machine_owner(probe)
    with owner.operation_snapshot(deadline=deadline, expected_generation=original["generation"]) as record:
        rest = Rest(probe, record, directory, deadline)
        for _, _, view, selected_id, _ in VIEW_DIRECTIONS:
            path, loaded, _ = owned_view(rest, saved, view, f"{probe.scope}/{saved}")
            require(loaded is not None, f"{path} is absent after the confirmed CREATE VIEW")
            reads[view]["current_view"] = current_view(loaded, catalog, saved, selected_id)
    runtime.atomic_json(probe.root / "view-roundtrip.json", {
        "status": "PASS", "catalog": catalog, "saved_schema": saved, "caller_schema": caller,
        "base_controls": controls, "views": reads,
    })


def cleanup_catalog(probe, rest, saved, caller):
    namespace_paths, present, view_roots = {}, [], []
    for name in (saved, caller):
        path = rest.path(name)
        loaded = rest.request("GET", path, missing="NoSuchNamespaceException")
        if loaded is not None:
            location = f"{probe.scope}/{name}"
            require(loaded.get("namespace") == [name] and loaded.get("properties", {}).get("location") == location,
                    f"{path} differs from the original namespace identity and location")
            namespace_paths[name] = path
    # Resolve even unknown CREATE outcomes and prove all loaded locations
    # before removing the first entry.
    for _, _, view, _, _ in VIEW_DIRECTIONS:
        if saved in namespace_paths:
            path, loaded, server_root = owned_view(rest, saved, view, f"{probe.scope}/{saved}")
            if loaded is not None:
                present.append((path, "NoSuchViewException"))
        else:
            server_root = rest.server_view_root(saved, view)
        view_roots.append(server_root)
    for namespace, path in namespace_paths.items():
        table_path = path + "/tables/base"
        table = rest.request("GET", table_path, missing="NoSuchTableException")
        if table is not None:
            scoped_metadata(table, f"{probe.scope}/{namespace}/base", table_path)
            present.append((table_path, "NoSuchTableException"))
    for path, missing in present:
        purge = "?purgeRequested=false" if missing == "NoSuchTableException" else ""
        rest.request("DELETE", path + purge, missing=missing)
        require(rest.request("GET", path, missing=missing) is None, f"{path} remains after delete")
    for path in namespace_paths.values():
        rest.request("DELETE", path, missing="NoSuchNamespaceException")
        require(rest.request("GET", path, missing="NoSuchNamespaceException") is None,
                f"{path} remains after delete")
    return [path for path, _ in present], list(namespace_paths.values()), view_roots


def cleanup_storage(scope, owner, record, deadline):
    storage = ScratchSweeper(record, owner.backend)
    if storage.cloud_owner is None:
        storage._remove_prefixes({"roots": {scope}, "prefixes": set()}, deadline, {"removed": []})
        bucket, key = s3_parts(scope)
        remaining = storage._mc(["ls", "--recursive", f"store/{bucket}/{key}/"], deadline, absent_ok=True)
        require(not remaining, f"owned view objects remain in {scope}")
    else:
        for upload in storage._cloud_rows("list-multipart", scope, deadline):
            storage._oss("abort-multipart", upload["uri"], deadline, "--upload-id", upload["upload_id"])
        for item in storage._cloud_rows("list", scope, deadline):
            storage._oss("delete", item["uri"], deadline)
        require(not (storage._cloud_rows("list", scope, deadline)
                     or storage._cloud_rows("list-multipart", scope, deadline)), f"owned view objects remain in {scope}")


def cleanup(probe):
    # The native owner observes the original cluster exit before recovering
    # any catalog intent, including one with a successful SQL terminal page.
    require(probe.args.mode == "cleanup", "view catalog cleanup awaits original cluster shutdown")
    recorded = json.loads((probe.root / "view-resource-intent.json").read_text())
    require(recorded == resource_intent(probe), "view cleanup intent differs from the original launch")
    directory = Path(tempfile.mkdtemp(prefix="view-rest-cleanup-", dir=probe.root))
    saved, caller = namespaces(probe)
    owner, original, deadline = machine_owner(probe, cleanup=True)
    with owner.operation_snapshot(deadline=deadline, expected_generation=original["generation"]) as record:
        storage = RunStorageScope.from_record(probe.budget.identity, record)
        require(all(storage.owns_namespace(name) for name in (saved, caller))
                and probe.scope == probe.budget.identity.scope_root + "/rest/" + probe.namespace
                and storage.belongs(probe.scope), "view cleanup is outside the original storage scope")
        rest = Rest(probe, record, directory, deadline)
        objects, schemas, view_roots = cleanup_catalog(probe, rest, saved, caller)
        prefixes = [probe.scope, *view_roots]
        for prefix in prefixes:
            cleanup_storage(prefix, owner, record, deadline)
    runtime.atomic_json(directory / "cleanup.json", {
        "complete": True, "catalog_objects_removed": objects, "schemas_removed": schemas,
        "storage_prefixes_absent": prefixes,
    })
