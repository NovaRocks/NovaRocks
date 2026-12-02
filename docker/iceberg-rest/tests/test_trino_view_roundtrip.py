# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file for additional
# information. Licensed under the Apache License, Version 2.0.
"""The opposite-engine view probe checks the selected REST version and ownership."""
from copy import deepcopy
from pathlib import Path
import sys
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import trino_view_roundtrip as views


def load_view():
    current = {
        "version-id": 2, "schema-id": 4, "default-catalog": "ice_rest", "default-namespace": ["saved"],
        "representations": [{"type": "sql", "dialect": "trino", "sql": "SELECT id, amount\nFROM\n  base\nWHERE (id = 9)"}],
    }
    return {
        "metadata-location": "s3://example/saved/imported/metadata/v2.json",
        "metadata": {
            "view-uuid": "0075db1f-92b4-43cf-9f37-7eba09d0f8e4", "current-version-id": 2,
            "versions": [dict(current, **{"version-id": 1, "default-namespace": ["caller"]}), current],
            "schemas": [
                {"schema-id": 1, "fields": [{"name": "discarded", "type": "string"}]},
                {"schema-id": 4, "fields": [{"name": "id", "type": "int"},
                                            {"name": "amount", "type": "decimal(8, 2)"}]},
            ],
        },
    }


class ViewRoundtripTests(unittest.TestCase):
    def test_load_view_uses_the_current_version_and_its_bound_schema(self):
        loaded = load_view()
        fact = views.current_view(loaded, "ice_rest", "saved", 9)
        self.assertEqual(fact["current_version_id"], 2)
        self.assertEqual(fact["schema_id"], 4)
        self.assertEqual(fact["fields"], [("id", "int"), ("amount", "decimal(8,2)")])

    def test_current_definition_rejects_caller_context_wrong_dialect_and_wrong_predicate(self):
        for field, value, reason in (
            ("default-namespace", ["caller"], "saved context"),
            ("default-catalog", "iceberg", "saved context"),
            ("representations", [{"type": "sql", "dialect": "spark", "sql": views.view_body(9)}], "Trino SQL"),
            ("representations", [{"type": "sql", "dialect": "trino", "sql": views.view_body(7)}], "view definition"),
        ):
            with self.subTest(field=field, value=value):
                loaded = load_view()
                loaded["metadata"]["versions"][1][field] = value
                with self.assertRaisesRegex(views.ViewContractError, reason):
                    views.current_view(loaded, "ice_rest", "saved", 9)

    def test_result_requires_the_same_signature_value_and_sql_null(self):
        valid = {
            "columns": [
                {"name": "id", "typeSignature": {"rawType": "integer", "arguments": []}},
                {"name": "amount", "typeSignature": {"rawType": "decimal", "arguments": [
                    {"kind": "LONG", "value": 8}, {"kind": "LONG", "value": 2},
                ]}},
            ],
            "data": [[9, None]],
        }
        self.assertEqual(views.typed_rows(valid, [[9, None]], "reverse"), [[9, None]])
        bad_type = deepcopy(valid)
        bad_type["columns"][1]["typeSignature"]["arguments"][1]["value"] = 3
        with self.assertRaisesRegex(views.ViewContractError, "decimal"):
            views.typed_rows(bad_type, [[9, None]], "reverse")
        for amount in ("90.00", "null"):
            with self.subTest(amount=amount), self.assertRaisesRegex(views.ViewContractError, "expected"):
                views.typed_rows(dict(valid, data=[[9, amount]]), [[9, None]], "reverse")

    def test_other_roles_keep_the_original_oracle_template(self):
        with tempfile.TemporaryDirectory() as root:
            probe = SimpleNamespace(
                root=Path(root), repository=Path(__file__).resolve().parents[3], nova_catalog="ice_rest",
                values={"NOVAROCKS_SPARK_REST_URI": "http://bound-rest:8181",
                        "NOVAROCKS_SPARK_S3_ENDPOINT": "http://bound-minio:9000"},
            )
            config = views.oracle_config(probe)
            properties = (config / "catalog/ice_rest.properties").read_text()
            self.assertFalse((config / "catalog/iceberg.properties").exists())
            self.assertIn("iceberg.rest-catalog.view-endpoints-enabled=true\n", properties)
            self.assertIn("iceberg.rest-catalog.warehouse=${ENV:NOVA_TRINO_REST_WAREHOUSE}\n", properties)
            self.assertIn("iceberg.rest-catalog.uri=http://bound-rest:8181\n", properties)
            self.assertIn("s3.endpoint=http://bound-minio:9000\n", properties)


class RecordedCatalog:
    def __init__(self, entries):
        self.entries = entries
        self.requests = []

    def path(self, name):
        return f"namespaces/{name}"

    def server_view_root(self, namespace, name):
        return f"s3://example/ordinary-warehouse/{namespace}/{name}"

    def request(self, method, path, *, missing):
        self.requests.append((method, path, missing))
        return self.entries.get(path) if method == "GET" else self.entries.pop(path.split("?")[0])


class ViewCleanupTests(unittest.TestCase):
    def setUp(self):
        self.probe = SimpleNamespace(scope="s3://example/run/view")
        self.rest = RecordedCatalog({
            "namespaces/saved": self.namespace("saved"),
            "namespaces/caller": self.namespace("caller"),
            "namespaces/saved/views/nova_authored": self.entry("saved", "nova_authored"),
            "namespaces/saved/tables/base": self.entry("saved", "base"),
            "namespaces/caller/tables/base": self.entry("caller", "base"),
            "namespaces/unrelated": self.namespace("unrelated"),
        })

    def namespace(self, name):
        return {"namespace": [name], "properties": {"location": f"{self.probe.scope}/{name}"}}

    def entry(self, namespace, name):
        location = f"{self.probe.scope}/{namespace}/{name}"
        return {"metadata": {"location": location}, "metadata-location": location + "/metadata/v1.json"}

    def test_cleanup_resolves_unknown_create_then_drops_views_before_tables_and_schemas(self):
        _, _, view_roots = views.cleanup_catalog(self.probe, self.rest, "saved", "caller")
        deleted = [path for method, path, _ in self.rest.requests if method == "DELETE"]
        self.assertEqual(deleted, [
            "namespaces/saved/views/nova_authored",
            "namespaces/saved/tables/base?purgeRequested=false",
            "namespaces/caller/tables/base?purgeRequested=false",
            "namespaces/saved", "namespaces/caller",
        ])
        self.assertEqual(set(self.rest.entries), {"namespaces/unrelated"})
        self.assertEqual(view_roots, [
            "s3://example/ordinary-warehouse/saved/nova_authored",
            "s3://example/ordinary-warehouse/saved/trino_authored",
        ])
        for path in deleted:
            self.assertIn(("GET", path.split("?")[0]), [(method, target) for method, target, _ in self.rest.requests])

    def test_shared_storage_reference_prevents_all_deletes(self):
        self.rest.entries["namespaces/caller/tables/base"]["metadata-location"] = "s3://example/foreign/metadata/v1.json"
        with self.assertRaisesRegex(views.ViewContractError, "outside"):
            views.cleanup_catalog(self.probe, self.rest, "saved", "caller")
        self.assertFalse(any(method == "DELETE" for method, _, _ in self.rest.requests))

    def test_server_assigned_view_allows_only_its_exact_warehouse_directory(self):
        path = "namespaces/saved/views/nova_authored"
        root = self.rest.server_view_root("saved", "nova_authored")
        for location in (root, self.probe.scope + "/saved/nova_authored"):
            with self.subTest(location=location):
                self.rest.entries[path] = {"metadata": {"location": location},
                                           "metadata-location": f"{location}/metadata/v1.json"}
                self.assertEqual(views.owned_view(self.rest, "saved", "nova_authored", self.probe.scope + "/saved"),
                                 (path, self.rest.entries[path], root))
        for location in (root + "-sibling", root.replace("/saved/", "/unrelated/")):
            with self.subTest(location=location):
                self.rest.entries[path] = {"metadata": {"location": location},
                                           "metadata-location": f"{location}/metadata/v1.json"}
                with self.assertRaisesRegex(views.ViewContractError, "outside its original view locations"):
                    views.owned_view(self.rest, "saved", "nova_authored", self.probe.scope + "/saved")

    def test_failed_write_does_not_clean_up_before_recovery(self):
        with tempfile.TemporaryDirectory() as root:
            probe = SimpleNamespace(root=Path(root), args=SimpleNamespace(mode="iceberg-view-roundtrip"))
            with self.assertRaisesRegex(views.ViewContractError, "awaits original cluster shutdown"):
                views.cleanup(probe)
            self.assertEqual(list(probe.root.iterdir()), [])


class RestCleanupReplyTests(unittest.TestCase):
    def test_drop_requires_empty_success_from_both_supported_rest_versions(self):
        with tempfile.TemporaryDirectory() as root, patch.object(views, "_DeadlineConnection") as connection:
            rest = views.Rest.__new__(views.Rest)
            rest.port, rest.directory, rest.sequence = 8181, Path(root), 0
            rest.monotonic, rest.deadline = time.monotonic, time.monotonic() + 60
            for status in (204, 200):
                connection.return_value.getresponse.return_value = Mock(status=status, **{"read.return_value": b""})
                self.assertEqual(rest.request("DELETE", "namespaces/saved/views/nova_authored"), {})
            connection.return_value.getresponse.return_value = Mock(
                status=200, **{"read.return_value": b"<!doctype html>"},
            )
            with self.assertRaisesRegex(views.ViewContractError, "did not confirm the drop"):
                rest.request("DELETE", "namespaces/saved/views/nova_authored")
