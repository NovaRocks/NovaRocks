# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file for additional
# information. Licensed under the Apache License, Version 2.0.
"""G1 comparison rejects protocol drift; released-engine execution stays explicit."""
import sys
import json
from pathlib import Path
import unittest
import subprocess
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock, patch
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import trino_client_protocol_probe as probe


def signature(name, *arguments):
    return {"rawType": name, "arguments": list(arguments)}


def number(text):
    return probe.JsonNumber(text)


def result(sig, values):
    return {"columns": [{"name": "value", "typeSignature": sig}], "data": [[value] for value in values]}


class CliSessionTests(unittest.TestCase):
    def test_replay_requires_the_original_default_and_the_recursive_fourth_row(self):
        csv_output = (
            b'"max_recursion_depth","3","3","integer","Maximum depth"\n'
            b'"max_recursion_depth","2","3","integer","Maximum depth"\n'
            b'"max_recursion_depth","3","3","integer","Maximum depth"\n'
            b'"depth_rows","1"\n"depth_rows","2"\n"depth_rows","3"\n"depth_rows","4"\n'
            b'"use_schema","0"\n'
        )
        self.assertEqual(probe.cli_session_observations(csv_output), {
            "depth_value_and_default": [["3", "3"], ["2", "3"], ["3", "3"]],
            "recursive_rows_after_reset": [1, 2, 3, 4],
            "first_id_from_used_schema": 0,
        })
        for before, after, message in (
            (b'"2","3","integer"', b'"2","2","integer"', "SET and RESET"),
            (b'"depth_rows","4"\n', b'', "recursion did not converge"),
            (b'"use_schema","0"\n', b'', "fixture schema"),
        ):
            with self.subTest(message=message), self.assertRaisesRegex(probe.ProbeFailure, message):
                probe.cli_session_observations(csv_output.replace(before, after))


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
        value.budget = probe.runtime.CommandDeadline(90)
        defaults = {"nova": "http://127.0.0.1:8080", "user": "root", "trino_jdbc_jar": "/declared/driver.jar", "mode": "official-cli"}
        value.args = SimpleNamespace(**(defaults | args))
        value.root = Path("/retained/probe")
        value.repository = Path("/repository")
        value.env_file = Path("/original/fixture.env")
        value.image = "exact-entry-image"
        value.nova_catalog = "preset"
        value.scope = "s3://test-bucket/probe"
        return value

    def test_cli_requires_both_exact_type_rejections_before_interrupt(self):
        largeint_id = b"20261203_155848_00001_lfnzz"
        decimal_id = b"20261203_155848_00002_lfnzz"
        diagnostic = b" failed: [sql.analyze.type_mismatch] Unknown type: "
        location = b" at line 1 column 18\n"
        largeint = b"Query " + largeint_id + diagnostic + b"largeint" + location
        decimal256 = b"Query " + decimal_id + diagnostic + b"decimal256" + location
        multipage = b"".join(f'"{row}","'.encode() + b"x" * 32768 + b'"\n' for row in range(96))
        session = (
            '"max_recursion_depth","3","3","integer","Maximum depth"\n'
            '"max_recursion_depth","2","3","integer","Maximum depth"\n'
            '"max_recursion_depth","3","3","integer","Maximum depth"\n'
            '"depth_rows","1"\n"depth_rows","2"\n"depth_rows","3"\n"depth_rows","4"\n'
            '"use_schema","0"\n"7","tést,雪"\n"9","retained"\n"cli_ddl"\n'
        ).encode("utf-8")

        def rejected(stderr, returncode=1, stdout=b""):
            return subprocess.CompletedProcess([], returncode, stdout, stderr)

        for observed_largeint, observed_decimal, failure in (
            (rejected(largeint), rejected(decimal256), None),
            (rejected(largeint, returncode=0), rejected(decimal256), "LARGEINT"),
            (rejected(b"", stdout=largeint), rejected(decimal256), "LARGEINT"),
            (rejected(largeint.replace(b"sql.analyze.type_mismatch", b"sql.admit.client_type_unsupported")),
             rejected(decimal256), "LARGEINT"),
            (rejected(largeint), rejected(decimal256.replace(b"decimal256", b"decimal256_extra")), r"DECIMAL256\(50,0\)"),
        ):
            with self.subTest(failure=failure):
                value = self.probe()
                value.namespace = "probe_scope"
                value.require_catalog = Mock()
                value.prepare_tables = Mock()
                value.spark = Mock()
                value.interrupt_cli = Mock()
                value.query = Mock(side_effect=[
                    {"data": [["FAILED", "TYPE_MISMATCH", "USER_ERROR", "SELECT CAST(1 AS LARGEINT)"]]},
                    {"data": [["FAILED", "TYPE_MISMATCH", "USER_ERROR", "SELECT CAST(1 AS DECIMAL256(50,0))"]]},
                ])
                value.invoke_cli = Mock(side_effect=[
                    subprocess.CompletedProcess([], 0, multipage, b""),
                    subprocess.CompletedProcess([], 0, b"", b"CREATE TABLE\n"),
                    subprocess.CompletedProcess([], 0, b"", b"INSERT: 2 rows\n"),
                    subprocess.CompletedProcess([], 0, b"", b""),
                    subprocess.CompletedProcess([], 0, session, b""),
                    observed_largeint,
                    observed_decimal,
                ])
                with patch.object(probe.runtime, "atomic_bytes"), \
                        patch.object(probe, "cli_execution_observations", return_value=(b"{}", {"query_id": "stats-query"})), \
                        patch.object(probe, "write_json") as write:
                    if failure is None:
                        value.cli()
                        value.interrupt_cli.assert_called_once()
                        self.assertEqual(write.call_args.args[1]["status"], "PASS")
                        self.assertEqual(write.call_args.args[1]["execution"]["query_id"], "stats-query")
                        self.assertEqual(write.call_args.args[1]["show_table"], ["cli_ddl"])
                        self.assertEqual(write.call_args.args[1]["rejected_queries"], {
                            "LARGEINT": largeint_id.decode(), "DECIMAL256": decimal_id.decode(),
                        })
                    else:
                        with self.assertRaisesRegex(probe.ProbeFailure, failure):
                            value.cli()
                        value.interrupt_cli.assert_not_called()
                        write.assert_not_called()

    def test_cli_progress_is_compared_with_the_terminal_raw_page_of_the_same_query(self):
        page = (b'{"id":"q1","stats":{"state":"FINISHED","nodes":3,"totalSplits":12,'
                b'"completedSplits":12,"physicalInputBytes":1024,"internalNetworkInputBytes":16,'
                b'"processedBytes":1040,"processedRows":96,"rootStage":{}}}')
        summary = (b"Query q1, \x1b[32mFINISHED\x1b[0m, 3 nodes\n"
                   b"Splits: \x1b[35m12\x1b[0m total, 12 done (0.00%)\n")
        parsed, facts = probe.cli_execution_observations(
            subprocess.CompletedProcess([], 0, b"4560\n", page + b"\n" + summary))
        self.assertEqual(parsed, page)
        self.assertEqual(facts, {"query_id": "q1", "nodes": 3, "total_splits": 12, "done_splits": 12})
        for changed in (summary.replace(b"q1", b"q2"), summary.replace(b"12 done", b"11 done")):
            with self.assertRaises(probe.ProbeFailure):
                probe.cli_execution_observations(
                    subprocess.CompletedProcess([], 0, b"4560\n", page + b"\n" + changed))

    def test_all_probe_modes_allocate_valid_distinct_names(self):
        token = "a" * 32
        names = {probe.namespace_for(purpose, token) for purpose in probe.PROBE_PURPOSES.values()}
        self.assertEqual(len(names), len(probe.PROBE_PURPOSES))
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

    def test_jdbc_oss_cleanup_uses_only_the_original_namespace_and_propagates_errors(self):
        value = self.probe(mode="jdbc-probe")
        value.token = "a" * 32
        value.purpose = "jdbc"
        warehouse = "s3://test-bucket/warehouse"
        value.values = {
            "NOVA_ENV_OBJECT_STORE_KIND": "aliyun-oss",
            "NOVA_OSS_OPS_PYTHON": "/fixture/python",
            "NOVA_ENV_OBJECT_STORE_CONFIG": "/fixture/store.json",
            "NOVAROCKS_ICEBERG_REST_WAREHOUSE": warehouse + "/",
        }
        value.command = Mock(side_effect=probe.ProbeFailure("cleanup failed"))
        with self.assertRaisesRegex(probe.ProbeFailure, "cleanup scope"):
            value.cleanup_owned_prefix()
        value.command.assert_not_called()
        value.scope = warehouse + "/nr_trc_jdbc_" + value.token
        with self.assertRaisesRegex(probe.ProbeFailure, "cleanup failed"):
            value.cleanup_owned_prefix()
        value.command.assert_called_once_with([
            "/fixture/python", Path("/repository/docker/iceberg-rest/oss_ops.py"),
            "--config", "/fixture/store.json", "cleanup-directories",
            "--uri", warehouse, "--directories", json.dumps([value.scope]),
        ], "cleanup-owned-prefix", cleanup=True)

    def test_jdbc_minio_keeps_spark_cleanup(self):
        value = self.probe(mode="jdbc-probe")
        value.purpose = "jdbc"
        value.values = {"NOVA_ENV_OBJECT_STORE_KIND": "minio"}
        with patch.object(probe.trino_view_roundtrip, "cleanup_storage") as cleanup:
            value.cleanup_owned_prefix()
        cleanup.assert_called_once_with(value, value.scope, "cleanup-owned-prefix")

    def test_missing_driver_fails_before_any_jdbc_command(self):
        value = self.probe()
        value.args.trino_jdbc_jar = None
        value.command = Mock()
        with self.assertRaisesRegex(probe.ProbeFailure, "--trino-jdbc-jar"):
            value.jdbc()
        value.command.assert_not_called()

    def test_jdbc_requires_version_results_prepared_modes_and_timeout_effects(self):
        validated = b"JDBC_PROBE_OK sql=true validation=skipped server_version=server-build\n"
        json_values = b"JDBC_JSON_OK direct=true nested=true sql_null=true json_null=true\n"
        variant = b"JDBC_VARIANT_OK object=true embedded_null=true sql_null=true result_closed=true\n"
        show = b"JDBC_SHOW_OK catalogs=true filtered=true tables=true functions=true\n"
        named = b"JDBC_PREPARED_OK explicitPrepare=default\n"
        immediate = b"JDBC_PREPARED_OK explicitPrepare=false\n"
        timeout_fields = b" configured=2s override=1s reset=2s fresh=2s prepared=true\n"
        named_timeout = b"JDBC_SESSION_TIMEOUT_OK explicitPrepare=true" + timeout_fields
        immediate_timeout = b"JDBC_SESSION_TIMEOUT_OK explicitPrepare=false" + timeout_fields
        markers = (b"JDBC_DRIVER version=484\n"
                   b"JDBC_CATALOG_OK catalogs=true schemas=true tables=true columns=true escaped=true ordinal=2\n"
                   b"JDBC_TYPES_OK scalar=true temporal=true collections=true\n"
                   b"JDBC_WRITEBACK_OK default=51 immediate=52\n")
        runtime_evidence = validated + json_values + variant + show
        timeouts = named_timeout + immediate_timeout
        for output, error in [
            (runtime_evidence + named + immediate + timeouts + markers, None),
            (runtime_evidence + named + immediate + timeouts, "JDBC did not confirm"),
            (runtime_evidence + named + named_timeout, "prepared mode.*false"),
            (runtime_evidence + immediate + immediate_timeout, "prepared mode.*default"),
            (runtime_evidence + named + immediate + immediate_timeout, "timeouts.*true"),
            (runtime_evidence + named + immediate + named_timeout, "timeouts.*false"),
            (validated + json_values + show + named + immediate, "Variant object"),
            (validated + variant + show + named + immediate, "direct and nested JSON"),
            (validated + json_values + variant + named + immediate, "SHOW metadata and rows"),
            (b"JDBC_PROBE_OK version=server-build\n", "SQL completion"),
            (b"JDBC_PROBE_OK validated=false server_version=server-build\n", "SQL completion"),
            (b"JDBC_PROBE_OK sql=true validation=skipped server_version=\n", "SQL completion"),
        ]:
            value = self.probe()
            value.namespace = "probe_scope"
            value.scope = "s3://root/probe_scope"
            value.ledger = Mock()
            value.spark = Mock()
            value.register_jdbc_view = Mock()
            value.query = Mock(return_value={})
            value.require_catalog = Mock()
            value.command = Mock(return_value=subprocess.CompletedProcess([], 0, output, b""))
            value.jdbc_queued_timeouts = Mock(return_value={"holder_query_id": "holder", "terminals": []})
            with self.subTest(output=output), patch.object(probe, "write_json") as write:
                if error is None:
                    value.jdbc()
                    self.assertEqual(write.call_args.args[1]["status"], "PASS")
                    self.assertEqual(write.call_args.args[1]["session_timeout"]["override"], "1s")
                    self.assertEqual(write.call_args.args[1]["queue"]["holder_query_id"], "holder")
                    self.assertEqual(write.call_args.args[1]["json"], ["direct", "nested", "sql_null", "json_null"])
                    self.assertEqual(write.call_args.args[1]["show"], ["catalogs", "filtered", "tables", "functions"])
                else:
                    with self.assertRaisesRegex(probe.ProbeFailure, error):
                        value.jdbc()
                    write.assert_not_called()
                    value.jdbc_queued_timeouts.assert_not_called()
            self.assertTrue(value.namespace_intent)
            value.ledger.assert_called_once()
            self.assertIn("ice_rest.probe_scope.jdbc_prepared", value.spark.call_args.args[0])
            value.require_catalog.assert_called_once()
            value.register_jdbc_view.assert_called_once()
            command = value.command.call_args.args[0]
            self.assertEqual(command[command.index("--image") + 1], "exact-entry-image")
            self.assertEqual(command[command.index("--jdbc-jar") + 1], "/declared/driver.jar")
            self.assertEqual(command[-3:], ["preset.probe_scope.jdbc_prepared", "preset", "probe_scope"])

    def test_recorded_pages_keep_wire_numbers_without_continuation_capabilities(self):
        raw = b'{"nextUri":"http://example/private","data":[[1.00010]],"partialCancelUri": "http://example/private"}'
        stored = probe.page_evidence(raw)
        self.assertEqual(stored, raw.replace(b"http://example/private", b"[redacted]"))

    def test_jdbc_queue_requires_live_admission_and_original_terminal_for_both_modes(self):
        holder_id, named_id, immediate_id = ("h" * 27, "n" * 27, "i" * 27)

        def completion(mode, query_id, code=131075):
            stdout = (f"JDBC_QUEUED_TIMEOUT_OK explicitPrepare={mode} query_id={query_id}"
                      f" error_code={code}\n").encode()
            return subprocess.CompletedProcess([], 0, stdout, b"")

        for mode_failure in ("none", "missing_wait", "wrong_code", "reused_identity"):
            with self.subTest(failure=mode_failure):
                value = self.probe()
                live = f"{value.args.nova}/v1/statement/executing/{holder_id}/slug"
                initial = json.dumps({"id": holder_id, "nextUri": f"{live}/0"}).encode()
                executing = json.dumps({"id": holder_id, "nextUri": f"{live}/1"}).encode()
                value.request = Mock(side_effect=[(200, b"", initial), (200, b"", executing), (204, b"", b"")])
                value.invoke_jdbc = Mock(side_effect=[
                    completion("true", named_id),
                    completion("false", named_id if mode_failure == "reused_identity" else immediate_id,
                               131075 if mode_failure != "wrong_code" else 131072),
                ])

                def observe(expected, *, stop=None):
                    if expected == (2, 1, 1) and mode_failure == "missing_wait":
                        raise probe.ProbeFailure("no observed waiter")
                    return {"observed": expected}

                value.wait_jdbc_workload = Mock(side_effect=observe)
                with patch.object(probe.runtime, "atomic_bytes"), patch.object(probe, "write_json") as write:
                    if mode_failure == "none":
                        result = value.jdbc_queued_timeouts()
                        self.assertEqual([entry["query_id"] for entry in result["terminals"]],
                                         [named_id, immediate_id])
                        self.assertEqual([entry[0][0].name for entry in write.call_args_list],
                                         ["idle.json", "before-true.json", "waiting-true.json", "after-true.json",
                                          "before-false.json", "waiting-false.json", "after-false.json", "holder-delete.json", "released.json"])
                    else:
                        with self.assertRaisesRegex(probe.ProbeFailure, "observed waiter|EXCEEDED_TIME_LIMIT"):
                            value.jdbc_queued_timeouts()
                self.assertEqual(value.request.call_args.args[1:3], ("DELETE", f"{live}/1"))
                self.assertTrue(value.request.call_args.kwargs["cleanup"])

    def test_jdbc_queue_observer_rejects_a_closed_window_without_a_waiter(self):
        value = self.probe(metrics="http://127.0.0.1:9090/metrics?type=json")
        value.budget = Mock()
        stop = Event()

        def no_waiter(*args, **kwargs):
            stop.set()
            return 200, b"", b'{"schema_version":8,"workload":{"active":{"statement":2},"governance":{"admitted_queries":1,"queued_queries":0}}}'

        value.request = Mock(side_effect=no_waiter)
        with self.assertRaisesRegex(probe.ProbeFailure, "without an observed FE admission waiter"):
            value.wait_jdbc_workload((2, 1, 1), stop=stop)
        self.assertEqual(value.request.call_args.args[2], "http://127.0.0.1:9090/novarocks/v1/cluster")

    def test_jdbc_queue_observer_requires_the_current_cluster_schema(self):
        value = self.probe(metrics="http://127.0.0.1:9090/metrics?type=json")
        value.budget = Mock()
        data = {"schema_version": 8, "workload": {
            "active": {"statement": 2},
            "governance": {"admitted_queries": 1, "queued_queries": 1},
        }}
        value.request = Mock(return_value=(200, b"", json.dumps(data).encode()))
        self.assertEqual(value.wait_jdbc_workload((2, 1, 1)), data)
        for invalid in ({}, {"queued_queries": False}):
            malformed = {"schema_version": 8, "workload": {
                "active": {"statement": 2},
                "governance": {"admitted_queries": 1, **invalid},
            }}
            value.request.return_value = (200, b"", json.dumps(malformed).encode())
            with self.assertRaisesRegex(probe.ProbeFailure, "JDBC admission counts"):
                value.wait_jdbc_workload((2, 1, 0))
        data["schema_version"] = 6
        value.request.return_value = (200, b"", json.dumps(data).encode())
        with self.assertRaisesRegex(probe.ProbeFailure, "unsupported cluster resource schema.*6"):
            value.wait_jdbc_workload((2, 1, 1))

    def test_original_probe_and_cleanup_are_independent(self):
        args = ["official-cli", "--trino-image", "selected", "--env-file", "fixture.env",
                "--remaining", "90", "--nova", "http://localhost", "--nova-catalog", "preset",
                "--handoff", "/handoff", "--output", "/probe"]
        for error, source, code in [(probe.ProbeBlocked("input"), "preparation", 75),
                                     (probe.ProbeMismatch("row"), "assertion", 1),
                                     (ConnectionError("closed"), "service", 1)]:
            value = self.probe()
            value.preflight = Mock(side_effect=error if code == 75 else None)
            value.cli = Mock(side_effect=error)
            value.cleanup = Mock(side_effect=probe.ProbeFailure("cleanup failed"))
            with patch.object(probe, "Probe", return_value=value), patch.object(
                    probe.runtime, "install_signal_handlers"), patch.object(probe, "write_json") as write:
                self.assertEqual(probe.main(args), 1)
            result = write.call_args.args[1]
            self.assertEqual(result["original"]["exit"], code)
            self.assertEqual([f["source"] for f in result["failures"]], [source, "cleanup"])

    def test_entry_image_argument_is_forwarded_unchanged(self):
        value = self.probe()
        value.preflight = Mock()
        value.jdbc = Mock()
        value.cleanup = Mock()
        arguments = ["jdbc-probe", "--trino-image", "entry-image-id", "--trino-jdbc-jar", "/declared/driver.jar",
                     "--env-file", "fixture.env", "--remaining", "90", "--nova", "http://127.0.0.1:8080", "--nova-catalog", "preset",
                     "--metrics", "http://127.0.0.1:9090/metrics", "--output", "/retained/probe"]
        with patch.object(probe, "Probe", return_value=value) as constructor, patch.object(probe.runtime, "install_signal_handlers"), patch.object(probe, "write_json"):
            self.assertEqual(probe.main(arguments), 0)
        self.assertEqual(constructor.call_args.args[0].trino_image, "entry-image-id")
        self.assertEqual(constructor.call_args.args[0].trino_jdbc_jar, Path("/declared/driver.jar"))
        self.assertEqual(constructor.call_args.args[0].nova_catalog, "preset")


if __name__ == "__main__":
    unittest.main()
