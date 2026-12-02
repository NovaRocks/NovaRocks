# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file for additional
# information. Licensed under the Apache License, Version 2.0.
"""G1 comparison rejects protocol drift; released-engine execution stays explicit."""
import sys
from pathlib import Path
import unittest
import subprocess
from types import SimpleNamespace
from unittest.mock import Mock, patch
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import trino_client_protocol_probe as probe
from scratch import ScratchIdentity


def signature(name, *arguments):
    return {"rawType": name, "arguments": list(arguments)}


def number(text):
    return probe.JsonNumber(text)


def result(sig, values):
    return {"columns": [{"name": "value", "typeSignature": sig}], "data": [[value] for value in values]}


class ComparisonTests(unittest.TestCase):
    def test_finite_json_floats_require_float_lexical_form_on_both_engines(self):
        floating = signature("double")
        probe.compare_value(number("1.0"), number("1e0"), floating)
        for a, b in ((number("1"), number("1.0")), (number("1.0"), number("1"))):
            with self.subTest(reference=a, candidate=b), self.assertRaisesRegex(probe.ProbeFailure, "integer token"):
                probe.compare_value(a, b, floating)

    def test_nonfinite_float_strings_are_exact_and_not_numeric_extensions(self):
        floating = signature("real")
        for value in ("NaN", "Infinity", "-Infinity"):
            probe.compare_value(value, value, floating)
        with self.assertRaises(probe.ProbeFailure):
            probe.compare_value("Infinity", "-Infinity", floating)
        for raw in ('{"data":[NaN]}', '{"data":[Infinity]}'):
            with self.assertRaisesRegex(probe.ProbeFailure, "non-JSON"):
                probe.parse_page(raw)

    def test_decimal_numbers_compare_without_binary_float_rounding(self):
        sig = signature("decimal", {"kind": "LONG", "value": 38}, {"kind": "LONG", "value": 18})
        probe.compare_value("-0.125000000000000000", "-0.125000000000000000", sig)
        with self.assertRaises(probe.ProbeFailure):
            probe.compare_value("0.000000000000000001", "0.000000000000000002", sig)
        probe.compare_value(number("9007199254740993"), number("9007199254740993.0"), signature("bigint"))
        with self.assertRaises(probe.ProbeFailure):
            probe.compare_value(number("9007199254740993"), number("9007199254740992"), signature("bigint"))

    def test_map_key_bytes_and_nested_floating_values_are_checked(self):
        sig = signature("map", {"kind": "TYPE", "value": signature("varbinary")},
                        {"kind": "TYPE", "value": signature("array", {"kind": "TYPE", "value": signature("double")})})
        reference = {"AAH/": [number("0.125"), None, "NaN"]}
        probe.compare_value(reference, {"AAH/": [number("1.25e-1"), None, "NaN"]}, sig)
        with self.assertRaisesRegex(probe.ProbeFailure, "map keys"):
            probe.compare_value(reference, {"00 01 FF": [number("0.125"), None, "NaN"]}, sig)
        with self.assertRaisesRegex(probe.ProbeFailure, "integer token"):
            probe.compare_value(reference, {"AAH/": [number("0.125"), None, number("1")]}, sig)

    def test_unicode_string_values_compare_exactly_without_normalization(self):
        with self.assertRaises(probe.ProbeFailure):
            probe.compare_value("é", "e\u0301", signature("varchar"))
        with self.assertRaises(probe.ProbeFailure):
            probe.compare_value("雪\n", "雪\\n", signature("varchar"))

    def test_row_shape_is_positional_and_null_is_not_a_string(self):
        sig = signature("row", {"kind": "NAMED_TYPE", "value": {"fieldName": {"name": "x"}, "typeSignature": signature("varchar")}})
        probe.compare_value([None], [None], sig)
        for candidate in (["null"], [], {"x": None}):
            with self.assertRaises(probe.ProbeFailure):
                probe.compare_value([None], candidate, sig)

    def test_variant_generic_values_preserve_json_types_recursively(self):
        sig = signature("variant")
        probe.compare_value({"a": [number("1.25"), True]}, {"a": [number("1.250"), True]}, sig)
        with self.assertRaises(probe.ProbeFailure):
            probe.compare_value({"a": True}, {"a": number("1")}, sig)

    def test_independent_variant_decoder_handles_nonmonotonic_offset_geometry(self):
        wire = {"metadata": "AQIAAQJhYg==", "value": "AgIAAQIAAwwqAA=="}
        self.assertEqual(probe.decode_variant(wire), ["object", {"a": ["null"], "b": ["int8", 42]}])
        self.assertEqual(probe.decode_variant({"metadata": "AQAA", "value": "AA=="}), ["null"])
        self.assertIsNone(probe.decode_variant(None))
        with self.assertRaises(probe.ProbeFailure):
            probe.decode_variant({"metadata": "AQAA", "value": "AAA="})

    def test_same_signature_mismatch_always_fails_even_with_future_owner(self):
        sig = signature("timestamp")
        with self.assertRaises(probe.ProbeFailure):
            probe.compare_column("ts_zoned", result(sig, ["2024-01-01 00:00:00"]), result(sig, ["2024-01-01 00:00:01"]))

    def test_only_explicit_type_differences_can_enter_g1b(self):
        a, b = result(signature("timestamp"), ["a"]), result(signature("timestamp with time zone"), ["a UTC"])
        difference = probe.compare_column("ts_zoned", a, b)
        self.assertEqual(difference["owner"], "TRC-6c")
        with self.assertRaisesRegex(probe.ProbeFailure, "unregistered"):
            probe.compare_column("text_value", a, b)
        with self.assertRaisesRegex(probe.ProbeFailure, "unregistered"):
            probe.compare_column("binary_value", a, {"error": {"errorName": "NOT_SUPPORTED"}})

    def test_oracle_failure_cannot_be_registered_as_a_candidate_difference(self):
        with self.assertRaisesRegex(probe.ProbeFailure, "oracle rejected"):
            probe.compare_column("ts_zoned", {"error": {"errorName": "REMOTE_TASK_ERROR"}}, result(signature("timestamp"), ["a"]))

    def test_nested_variant_registers_only_the_existing_provider_refusal(self):
        sig = signature("array", {"kind": "TYPE", "value": signature("json")})
        reference = result(sig, [["1", None]])
        error = {"errorName": "GENERIC_INTERNAL_ERROR", "message": (
            "provider read of fixture.variant_values could not be negotiated: Unsupported: "
            "reading Iceberg Variant nested inside STRUCT, LIST or MAP is not supported: column variant_array.element"
        )}
        difference = probe.compare_column("variant_array", reference, {"error": error})
        self.assertEqual(difference["owner"], "IRU-9")
        self.assertEqual(difference["novarocks_error"], error)
        for invalid in ({**error, "message": "unexpected internal failure"},
                        {**error, "message": error["message"].replace(".element", ".value")}):
            with self.assertRaisesRegex(probe.ProbeFailure, "unregistered"):
                probe.compare_column("variant_array", reference, {"error": invalid})
        with self.assertRaisesRegex(probe.ProbeFailure, "NULL differs"):
            probe.compare_column("variant_array", reference, result(sig, [[None, None]]))


class ReferenceInputTests(unittest.TestCase):
    def probe(self, **args):
        value = probe.Probe.__new__(probe.Probe)
        defaults = {"nova": "http://127.0.0.1:8080", "user": "root", "trino_jdbc_jar": "/declared/driver.jar", "mode": "official-cli"}
        value.args = SimpleNamespace(**(defaults | args))
        value.root = Path("/retained/probe")
        value.repository = Path("/repository")
        value.env_file = Path("/original/fixture.env")
        value.image = "exact-entry-image"
        value.nova_catalog = "preset"
        return value

    def test_all_probe_modes_allocate_valid_distinct_scratch_names(self):
        identity = ScratchIdentity.create("s3://test-bucket/worktree")
        names = {identity.resource_name(purpose) for purpose in probe.SCRATCH_PURPOSES.values()}
        self.assertEqual(len(names), 3)
        for name in names:
            self.assertRegex(name, r"^[a-z][a-z0-9_]*$")

    def test_nova_statement_sends_original_sql_as_utf8_wire_bytes(self):
        value = self.probe()
        value.timeout = Mock(return_value=10.0)
        with patch.object(probe.http.client, "HTTPConnection") as connection:
            response = connection.return_value.getresponse.return_value
            response.version = 11
            response.getheaders.return_value = []
            response.read.return_value = b"{}"
            body = "SELECT '雪'"
            value.request("nova", "POST", value.args.nova + "/v1/statement", {}, body)
        connection.return_value.request.assert_called_once_with(
            "POST", "/v1/statement", body=body.encode("utf-8"), headers={})
        connection.return_value.close.assert_called_once_with()

    def test_encoding_preflight_checks_host_http_without_docker_host_network(self):
        value = self.probe(mode="encoding-conformance")
        value.request = Mock(return_value=(200, b"", b'{"nodeVersion":{"version":"test"}}'))
        value.run_image = Mock()
        with patch.object(probe.shutil, "which", return_value="/usr/bin/docker"), patch.object(probe.platform, "system", return_value="Darwin"), patch.object(probe, "write_json") as write:
            value.preflight()
        value.request.assert_called_once_with("nova", "GET", value.args.nova + "/v1/info", {})
        value.run_image.assert_not_called()
        self.assertEqual(write.call_args.args[1]["nova_http_verified_against"], value.args.nova)

    def test_encoding_reads_the_same_table_through_each_published_catalog(self):
        value = self.probe(mode="encoding-conformance")
        value.namespace = "probe_namespace"
        value.query = Mock()
        value.read_encoding_column("trino", "time_values", "time_value", "read-time", "")
        value.read_encoding_column("nova", "time_values", "time_value", "read-time", "")
        self.assertEqual([call.args for call in value.query.call_args_list], [
            ("trino", "SELECT time_value FROM iceberg.probe_namespace.time_values ORDER BY id", "read-time", ""),
            ("nova", "SELECT time_value FROM preset.probe_namespace.time_values ORDER BY id", "read-time", ""),
        ])

    def test_catalog_readiness_retries_only_typed_startup(self):
        value = self.probe()
        value.budget = Mock()
        value.budget.remaining_seconds.return_value = 0.5
        value.query = Mock(side_effect=[{"error": {"errorName": "SERVER_STARTING_UP"}}, {}])
        with patch.object(probe.time, "sleep") as sleep:
            value.require_catalog()
        sleep.assert_called_once_with(0.25)
        self.assertEqual([call.args for call in value.query.call_args_list], [
            ("nova", "USE preset.information_schema", "preconfigured-catalog-1"),
            ("nova", "USE preset.information_schema", "preconfigured-catalog-2"),
        ])
        value.query = Mock(return_value={"error": {"errorName": "CATALOG_NOT_FOUND"}})
        with self.assertRaisesRegex(probe.ProbeFailure, "CATALOG_NOT_FOUND"):
            value.require_catalog()
        value.query.assert_called_once()

    def test_preflight_uses_the_entry_image_without_candidate_inspection(self):
        value = self.probe()
        value.run_image = Mock(return_value=subprocess.CompletedProcess([], 0, b"{}", b""))
        value.ledger = Mock()
        with patch.object(probe.shutil, "which", return_value="/usr/bin/docker"), patch.object(probe.platform, "system", return_value="Linux"), patch.object(probe, "write_json") as write:
            value.preflight()
        self.assertEqual(value.image, "exact-entry-image")
        command = value.run_image.call_args.args[0]
        self.assertEqual(command[0], "curl")
        self.assertNotIn("command -v", " ".join(command))
        self.assertEqual(write.call_args.args[1]["reference"]["trino_image"]["image_id"], "exact-entry-image")

    def test_host_connection_failures_are_distinct_from_actual_operation_failures(self):
        for code, error in [(7, probe.ProbeBlocked), (28, probe.ProbeBlocked),
                            (22, probe.ProbeFailure), (125, probe.ProbeFailure),
                            (126, probe.ProbeFailure), (127, probe.ProbeFailure)]:
            value = self.probe()
            value.run_image = Mock(return_value=subprocess.CompletedProcess([], code, b"", b"original operation failure"))
            value.ledger = Mock()
            with self.subTest(code=code), patch.object(probe.shutil, "which", return_value="/usr/bin/docker"), patch.object(probe.platform, "system", return_value="Linux"), patch.object(probe, "write_json") as write:
                with self.assertRaises(error):
                    value.preflight()
                write.assert_not_called()

    def test_missing_driver_fails_before_any_jdbc_command(self):
        value = self.probe()
        value.args.trino_jdbc_jar = None
        value.command = Mock()
        with self.assertRaisesRegex(probe.ProbeFailure, "--trino-jdbc-jar"):
            value.jdbc()
        value.command.assert_not_called()

    def test_jdbc_requires_validated_version_json_and_both_prepared_modes(self):
        validated = b"JDBC_PROBE_OK validated=true server_version=server-build\n"
        json_values = b"JDBC_JSON_OK direct=true nested=true sql_null=true json_null=true\n"
        variant = b"JDBC_VARIANT_OK object=true embedded_null=true sql_null=true result_closed=true\n"
        show = b"JDBC_SHOW_OK catalogs=true filtered=true tables=true functions=true\n"
        named = b"JDBC_PREPARED_OK explicitPrepare=true\n"
        immediate = b"JDBC_PREPARED_OK explicitPrepare=false\n"
        for output, error in [
            (validated + json_values + variant + show + named + immediate, None),
            (validated + json_values + variant + show + named, "prepared mode"),
            (validated + json_values + variant + show + immediate, "prepared mode"),
            (validated + json_values + show + named + immediate, "Variant object"),
            (validated + variant + show + named + immediate, "direct and nested JSON"),
            (validated + json_values + variant + named + immediate, "SHOW metadata and rows"),
            (b"JDBC_PROBE_OK version=server-build\n", "validated HEAD"),
            (b"JDBC_PROBE_OK validated=false server_version=server-build\n", "validated HEAD"),
            (b"JDBC_PROBE_OK validated=true server_version=\n", "validated HEAD"),
        ]:
            value = self.probe()
            value.namespace = "probe_scope"
            value.scope = "s3://root/probe_scope"
            value.ledger = Mock()
            value.spark = Mock()
            value.require_catalog = Mock()
            value.command = Mock(return_value=subprocess.CompletedProcess([], 0, output, b""))
            with self.subTest(output=output), patch.object(probe, "write_json") as write:
                if error is None:
                    value.jdbc()
                    self.assertEqual(write.call_args.args[1]["status"], "PASS")
                    self.assertEqual(write.call_args.args[1]["json"], ["direct", "nested", "sql_null", "json_null"])
                    self.assertEqual(write.call_args.args[1]["show"], ["catalogs", "filtered", "tables", "functions"])
                else:
                    with self.assertRaisesRegex(probe.ProbeFailure, error):
                        value.jdbc()
                    write.assert_not_called()
            self.assertTrue(value.namespace_intent)
            value.ledger.assert_called_once()
            self.assertIn("ice_rest.probe_scope.jdbc_prepared", value.spark.call_args.args[0])
            value.require_catalog.assert_called_once()
            command = value.command.call_args.args[0]
            self.assertEqual(command[command.index("--image") + 1], "exact-entry-image")
            self.assertEqual(command[command.index("--jdbc-jar") + 1], "/declared/driver.jar")
            self.assertEqual(command[-1], "preset.probe_scope.jdbc_prepared")

    def test_entry_image_argument_is_forwarded_unchanged(self):
        value = self.probe()
        value.preflight = Mock()
        value.jdbc = Mock()
        value.cleanup = Mock()
        arguments = ["jdbc-probe", "--trino-image", "entry-image-id", "--trino-jdbc-jar", "/declared/driver.jar", "--env-file", "fixture.env", "--nova", "http://127.0.0.1:8080", "--nova-catalog", "preset", "--metrics", "http://127.0.0.1:9090/metrics", "--output", "/retained/probe"]
        with patch.object(probe, "Probe", return_value=value) as constructor, patch.object(probe.runtime, "install_signal_handlers"), patch.object(probe, "write_json"):
            self.assertEqual(probe.main(arguments), 0)
        self.assertEqual(constructor.call_args.args[0].trino_image, "entry-image-id")
        self.assertEqual(constructor.call_args.args[0].trino_jdbc_jar, Path("/declared/driver.jar"))
        self.assertEqual(constructor.call_args.args[0].nova_catalog, "preset")


if __name__ == "__main__":
    unittest.main()
