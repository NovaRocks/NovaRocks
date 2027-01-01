# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file for additional
# information. Licensed under the Apache License, Version 2.0.
"""Runtime tooling checks; suspended Paimon product suites stay suspended."""
import importlib.util
import json
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import sys
import unittest
from unittest.mock import patch

path = Path(__file__).resolve().parents[1] / "fixture.py"
spec = importlib.util.spec_from_file_location("paimon_runtime_binding", path)
fixture = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = fixture
spec.loader.exec_module(fixture)


class RuntimeBindingTests(unittest.TestCase):
    def test_cleanup_uses_exact_fixture_prefix_and_records_empty_inventory(self):
        runtime = object()
        scope = fixture.make_scope("run-one", "workspace", "definition")
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory) / "cleanup-report.json"
            with patch.object(fixture, "cleanup_prefix") as cleanup, \
                    patch.object(fixture, "collect_objects", return_value=[]) as objects:
                self.assertTrue(fixture.cleanup_and_assert_empty(runtime, scope.warehouse_uri, report_path=report))
            cleanup.assert_called_once_with(runtime, scope.warehouse_uri)
            objects.assert_called_once_with(runtime, scope.warehouse_uri, allow_empty=True)
            self.assertEqual(json.loads(report.read_text()), {
                "complete": True, "warehouse_uri": scope.warehouse_uri, "objects_reclaimed": True,
            })

    def test_missing_selected_endpoint_fails_before_starting_the_writer(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            env = root / "env.sh"
            env.write_text("NOVA_ENV_ID=workspace\n")
            output = root / "not-created"
            args = SimpleNamespace(output_dir=str(output), env_file=str(env), dry_run=False,
                                   stop_after=fixture.STAGES[0], run_id="run-one")
            with patch.object(fixture, "run_spark_stage") as writer:
                with self.assertRaisesRegex(fixture.FixtureError, "AWS_S3_ENDPOINT"):
                    fixture.execute_prepare(args)
            writer.assert_not_called()
            self.assertFalse(output.exists())

    def test_ready_prepare_is_read_only_without_rebinding_saved_scope(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {}, clear=True):
            root=Path(directory); output=root/"output"; output.mkdir()
            saved={"run_id":"human-label","fixture_definition_sha256":"definition",
                   "fixture_input_lock_sha256":"input-lock","last_stage":fixture.STAGES[0],
                   "warehouse_uri":fixture.make_scope("human-label", "worktree", "definition").warehouse_uri}
            (output/"manifest.json").write_text(json.dumps(saved)); (output/"READY").touch()
            args=SimpleNamespace(output_dir=str(output),env_file=str(root/"env.sh"),dry_run=False,
                                 stop_after=fixture.STAGES[0],fixture_store="unused",run_id="human-label")
            runtime=SimpleNamespace(env_id="worktree", minio_endpoint_host="host",
                                    minio_endpoint_container="container", compose_project="project",
                                    credential_name="name", credential_generation="generation")
            saved.update(fixture_kind=fixture.FIXTURE_KIND, publication_version=2,
                         binding=fixture.runtime_binding(runtime))
            (output/"manifest.json").write_text(json.dumps(saved))
            with patch.object(fixture,"load_versions",return_value={}), \
                    patch.object(fixture,"fixture_definition_sha256",return_value="definition"), \
                    patch.object(fixture,"parse_env_file",return_value={"NOVA_ENV_ID":"worktree"}), \
                    patch.object(fixture,"load_runtime",return_value=runtime), \
                    patch.object(fixture,"prepare_writer_image",side_effect=AssertionError("existing READY must not prepare images")), \
                    patch.object(fixture,"verify_ready",return_value=saved), \
                    patch.object(fixture,"verify_remote_inventory") as inventory, \
                    patch.object(fixture,"run_spark_stage") as writer, \
                    patch.object(fixture,"cleanup_and_assert_empty") as cleanup:
                self.assertEqual(fixture.execute_prepare(args),0)
                with patch.object(fixture, "parse_env_file", return_value={"NOVA_ENV_ID":"different"}):
                    with self.assertRaisesRegex(fixture.FixtureError, "environment"):
                        fixture.execute_prepare(args)
                runtime.credential_generation = "changed"
                with self.assertRaisesRegex(fixture.FixtureError, "binding"):
                    fixture.execute_prepare(args)
            inventory.assert_called_once_with(output.resolve(),runtime,saved["warehouse_uri"])
            writer.assert_not_called(); cleanup.assert_not_called()
            self.assertEqual(json.loads((output/"manifest.json").read_text()),saved)

    def test_private_scope_remains_an_exact_run_owned_prefix(self):
        with patch.dict(os.environ, {}, clear=True):
            first = fixture.make_scope("run-one", "worktree", "definition")
            second = fixture.make_scope("run-two", "worktree", "definition")
        self.assertNotEqual(first.warehouse_uri, second.warehouse_uri)
        self.assertEqual(fixture.validate_warehouse_uri(first.warehouse_uri),
                         ("novarocks", first.prefix))

    def test_path_traversal_and_benchmark_locations_remain_rejected(self):
        for uri in ("s3://novarocks/shared/benchmarks", "s3://novarocks/worktree/scratch/../paimon-read"):
            with self.subTest(uri=uri), self.assertRaises(fixture.FixtureError):
                fixture.validate_warehouse_uri(uri)

if __name__ == "__main__":
    unittest.main()
