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

import importlib.util
import json
import shlex
import subprocess
import sys
import tempfile
import unittest
from argparse import Namespace
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
from unittest import mock


ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("paimon_fixture", ROOT / "fixture.py")
assert SPEC and SPEC.loader
fixture = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = fixture
SPEC.loader.exec_module(fixture)


class WriterInputTest(unittest.TestCase):
    """Tooling contracts stay active without resuming Paimon product suites."""

    def test_new_writer_prepares_only_its_requested_image(self):
        sys.path.insert(0, str(ROOT.parent / "fixture-inputs"))
        import provision
        receipt = {"alias": "writer:existing", "image_id": "sha256:original", "platform": "linux/amd64"}
        with mock.patch.object(provision, "prepare_inputs", return_value={"derived_images": {"paimon-writer": receipt}}) as prepare:
            self.assertEqual(fixture.prepare_writer_image("/local/store"), receipt)
        self.assertEqual(prepare.call_args.kwargs, {"consumer": "derived:paimon-writer"})
        self.assertEqual(prepare.call_args.args[0], Path("/local/store"))

    def test_writer_recommendations_come_from_central_versions(self):
        source = fixture.read_json(ROOT.parent / "fixture-inputs/versions.json")
        versions = fixture.load_versions()
        self.assertEqual(versions["SPARK_VERSION"], source["versions"]["paimon_spark"])
        self.assertEqual(versions["PAIMON_VERSION"], source["versions"]["paimon"])
        self.assertEqual(int(versions["PAIMON_SPARK_JAR_SIZE"]), source["artifacts"]["paimon-spark.jar"]["bytes"])


class FixtureContractTest(unittest.TestCase):
    def test_publication_unset_then_exports_load_without_shell_or_ambient_values(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            env_file = root / "env.sh"
            exported = {
                "NOVA_ENV_ID": "publication-env",
                "NOVA_ENV_COMPOSE_PROJECT": "nr-fx-test-cat-123",
                "NOVA_ENV_COMPOSE_FILE": str(root / "project directory" / "compose.yml"),
                "NOVA_ENV_COMPOSE_ENV": str(root / "project directory" / "compose.env"),
                "AWS_S3_ENDPOINT": "http://127.0.0.1:38000",
                "AWS_S3_ACCESS_KEY_ID": "publication-key",
                "AWS_S3_SECRET_ACCESS_KEY": "secret with 'quotes' and $literal",
                "NOVAROCKS_COORDINATOR_ETC_DIR": str(root / "publication" / "coordinator"),
                "NOVAROCKS_SQL_TEST_CONFIG": str(root / "publication" / "sql-test.toml"),
            }
            env_file.write_text(
                "# Generated fixture publication.\n"
                + "unset " + " ".join(exported) + " AMBIENT_ONLY\n"
                + "".join(f"export {key}={shlex.quote(value)}\n" for key, value in exported.items())
            )
            with (
                mock.patch.dict(fixture.os.environ, {"AWS_S3_ENDPOINT": "http://foreign:9000", "AMBIENT_ONLY": "foreign"}),
                mock.patch.object(fixture.subprocess, "run", side_effect=AssertionError("env parsing must not execute shell")),
            ):
                self.assertEqual(fixture.parse_env_file(env_file), exported)
                runtime = fixture.load_runtime(env_file)
            self.assertEqual(runtime.minio_endpoint_host, exported["AWS_S3_ENDPOINT"])
            self.assertEqual(runtime.secret_key, exported["AWS_S3_SECRET_ACCESS_KEY"])
            self.assertEqual(runtime.compose_file, Path(exported["NOVA_ENV_COMPOSE_FILE"]).resolve())

    def test_unset_removes_only_prior_file_values_and_allows_reexport(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            env_file = Path(temporary) / "env.sh"
            env_file.write_text(
                "export FIRST=old\nSECOND=old\nKEEP=file\n"
                "unset FIRST SECOND ABSENT\nexport FIRST=new\nEMPTY=\n"
                "export LITERAL='$(never-run) ${KEEP}'\n"
            )
            with mock.patch.dict(fixture.os.environ, {"SECOND": "ambient", "KEEP": "ambient"}):
                self.assertEqual(fixture.parse_env_file(env_file), {
                    "FIRST": "new", "KEEP": "file", "EMPTY": "",
                    "LITERAL": "$(never-run) ${KEEP}",
                })

    def test_env_parser_rejects_uncontrolled_unset_and_malformed_assignments(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            env_file = Path(temporary) / "env.sh"
            for invalid in (
                "unset", "unset -v NAME", "unset NAME=other", "unset 1NAME",
                "unset NAME; touch marker", "unset $(command)", "unset 'NAME'",
                "unset NAME OTHER-NAME", "export BAD-NAME=value",
                "export NAME='unterminated", "export NAME=value other",
            ):
                with self.subTest(invalid=invalid), self.assertRaises(fixture.FixtureError):
                    env_file.write_text(invalid + "\n")
                    fixture.parse_env_file(env_file)

    @staticmethod
    def runtime(root: Path) -> fixture.Runtime:
        return fixture.Runtime(
            env_id="test-env",
            compose_project="test-project",
            compose_file=root / "compose.yml",
            compose_env=root / "compose.env",
            minio_endpoint_host="http://127.0.0.1:9000",
            minio_endpoint_container="http://minio:9000",
            docker_network="test-network",
            access_key="test-access",
            secret_key="test-secret",
            credential_name="test-data",
            credential_generation="v1",
            fe_etc_dir=root / "fe",
            sql_config=root / "sql.toml",
        )

    def test_run_scope_is_stable_and_isolated(self) -> None:
        first = fixture.make_scope("run-a", "env-a", "a" * 64)
        repeated = fixture.make_scope("run-a", "env-a", "a" * 64)
        second = fixture.make_scope("run-b", "env-a", "a" * 64)
        self.assertEqual(first, repeated)
        self.assertNotEqual(first.prefix, second.prefix)
        self.assertEqual(fixture.validate_warehouse_uri(first.warehouse_uri), (first.bucket, first.prefix))

    def test_run_scope_rejects_path_traversal(self) -> None:
        for invalid in ("../escape", "/absolute", "space value", "", "a" * 65):
            with self.subTest(invalid=invalid), self.assertRaises(fixture.FixtureError):
                fixture.make_scope(invalid, "env-a", "a" * 64)
        for uri in (
            "s3://novarocks/shared/benchmarks",
            "s3://warehouse/fixtures/paimon-read/env/run-000000000000",
            "s3://novarocks/fixtures/paimon-read/env/../escape-000000000000",
        ):
            with self.subTest(uri=uri), self.assertRaises(fixture.FixtureError):
                fixture.validate_warehouse_uri(uri)

    def test_writer_versions_are_exact(self) -> None:
        versions = fixture.load_versions()
        self.assertEqual(versions["SPARK_VERSION"], "3.5.3")

    def test_writer_versions_are_locked_but_dockerfile_has_no_network_add(self) -> None:
        versions = fixture.load_versions()
        self.assertEqual(versions["PAIMON_VERSION"], "1.3.1")
        self.assertEqual(versions["PAIMON_SPARK_JAR_SIZE"], "41895267")
        self.assertEqual(versions["PAIMON_S3_JAR_SIZE"], "31776897")
        dockerfile = (ROOT / "Dockerfile").read_text()
        self.assertIn("COPY artifacts/paimon-spark.jar", dockerfile)
        self.assertIn("COPY artifacts/paimon-s3.jar", dockerfile)
        self.assertNotIn("ADD http", dockerfile)
        self.assertNotIn("MAVEN_REPOSITORY", dockerfile)



    def test_container_commands_never_pull(self) -> None:
        versions = fixture.load_versions()
        with tempfile.TemporaryDirectory() as root:
            runtime = self.runtime(Path(root))
            spark = fixture.spark_command(runtime, versions, "local/tag:1")
            self.assertEqual(spark[:4], ["docker", "run", "--pull", "never"])
            with mock.patch.object(
                fixture,
                "run_command",
                return_value=subprocess.CompletedProcess([], 0, stdout=""),
            ) as run:
                fixture.compose_mc(runtime, "true", "target")
            command = list(run.call_args.args[0])
            run_at = command.index("run")
            self.assertEqual(command[run_at + 1 : run_at + 3], ["--pull", "never"])

    def test_rendered_sql_covers_fixed_matrix_and_has_no_secret(self) -> None:
        sql = "\n".join(fixture.render_stage(stage) for stage in fixture.STAGES)
        for required in (
            "'file.compression' = 'uncompressed'",
            "'file.compression' = 'snappy'",
            "'file.compression' = 'zstd'",
            "'file.compression' = 'lz4_raw'",
            "'manifest.compression' = 'null'",
            "'manifest.compression' = 'snappy'",
            "'manifest.compression' = 'zstd'",
            "'sequence.field' = 'seq'",
            "'deletion-vectors.enabled' = 'false'",
            "CALL paimon.sys.compact",
            "RENAME COLUMN old_name TO name",
            "DROP COLUMN retired",
            "unsupported_dv",
            "unsupported_nested",
            "unsupported_timestamp_ltz",
            "'postpone.batch-write-fixed-bucket' = 'false'",
            "NR_ORACLE|s1|unsupported_postpone|",
            "'count', count(*)",
        ):
            self.assertIn(required, sql)
        self.assertNotIn("admin123", sql)
        self.assertNotIn("AWS_SECRET_ACCESS_KEY=", sql)
        self.assertNotIn("'manifest.compression' = 'none'", sql)
        self.assertIn(
            {"table": "unsupported_postpone", "value": {"count": 0}},
            fixture.load_expected("s1"),
        )
        for stage in fixture.STAGES:
            rendered = fixture.render_stage(stage)
            for marker in ("SNAPSHOT", "SCHEMA", "FILE", "MANIFEST"):
                for table in fixture.ALL_TABLES:
                    self.assertIn(f"NR_{marker}|{stage}|{table}|", rendered)

    def test_marker_parser_keeps_external_rows_and_metadata_separate(self) -> None:
        output = "\n".join(
            (
                'NR_ORACLE|s2|pk|{"id":1,"value":"winner"}',
                'NR_FILE|s2|pk|{"file_path":"data-a.parquet","level":0}',
                'ignored log line',
            )
        )
        parsed = fixture.parse_markers(output, "s2")
        self.assertEqual(parsed["oracle"], [{"table": "pk", "value": {"id": 1, "value": "winner"}}])
        self.assertEqual(parsed["file"], [{"table": "pk", "value": {"file_path": "data-a.parquet", "level": 0}}])
        self.assertEqual(parsed["snapshot"], [])

    def test_marker_parser_accepts_spark_timing_suffix_only(self) -> None:
        output = 'NR_SNAPSHOT|s2|pk|{"snapshot_id":1}Time taken: 1.87 seconds, Fetched 4 row(s)'
        parsed = fixture.parse_markers(output, "s2")
        self.assertEqual(
            parsed["snapshot"],
            [{"table": "pk", "value": {"snapshot_id": 1}}],
        )
        with self.assertRaises(fixture.FixtureError):
            fixture.parse_markers(
                'NR_SNAPSHOT|s2|pk|{"snapshot_id":1}corrupt',
                "s2",
            )

    def test_marker_validation_rejects_incomplete_metadata(self) -> None:
        markers = {marker.lower(): [] for marker in fixture.MARKERS}
        markers["oracle"] = fixture.load_expected("s1")
        with tempfile.TemporaryDirectory() as temporary, self.assertRaises(
            fixture.FixtureError
        ):
            fixture.validate_stage_markers(Path(temporary), "s1", markers)

    def test_stage_transition_requires_snapshot_advances(self) -> None:
        def markers(stage: str, snapshot_id: int) -> dict[str, list[dict[str, object]]]:
            result = {marker.lower(): [] for marker in fixture.MARKERS}
            result["oracle"] = fixture.load_expected(stage)
            for marker in ("snapshot", "schema", "file", "manifest"):
                for table in fixture.ALL_TABLES:
                    value = {
                        "summary": True,
                        "count": 1,
                        "max_snapshot_id": snapshot_id,
                        "max_schema_id": 0,
                        "commit_kinds": ["APPEND"],
                    }
                    result[marker].append({"table": table, "value": value})
            return result

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "stages").mkdir()
            fixture.write_json(root / "stages" / "s1.json", markers("s1", 1))
            unchanged = markers("s2", 1)
            with self.assertRaises(fixture.FixtureError):
                fixture.validate_stage_markers(root, "s2", unchanged)
            advanced = markers("s2", 1)
            for entry in advanced["snapshot"]:
                if entry["table"] in fixture.SNAPSHOT_ADVANCES["s2"]:
                    entry["value"]["max_snapshot_id"] = 2
            fixture.validate_stage_markers(root, "s2", advanced)

    def test_rename_requires_same_ids_types_order_and_data(self):
        before = {"snapshot": {"snapshot_id": 1, "schema_id": 0}, "files": {"a": 0},
                  "schema_id": 0, "fields": [{"name": "id", "id": 0, "type": "INT"},
                                             {"name": "old_name", "id": 1, "type": "STRING"}]}
        after = {**before, "schema_id": 1,
                 "fields": [before["fields"][0], {**before["fields"][1], "name": "name"}]}
        fixture.check_rename(before, after)
        for change in ({"schema_id": 0}, {"snapshot": {}}, {"files": {}},
                       {"fields": list(reversed(after["fields"]))},
                       {"fields": [after["fields"][0], {**after["fields"][1], "id": 2}]}):
            with self.subTest(change=change), self.assertRaises(fixture.FixtureError):
                fixture.check_rename(before, {**after, **change})

    def test_order_change_needs_cross_file_history(self):
        old = {"base": [(1, 10), (2, 10)]}
        active = {**old, "update": [(1, 50)], "tombstone": [(2, 10)]}
        fixture.check_changes("s2", active, old, active)
        for bad in ({"update": [], "tombstone": []}, {**old, "update": []},
                    {**old, "update": [], "unrelated": []}):
            with self.assertRaises(fixture.FixtureError):
                fixture.check_changes("s2", bad, old, active)

    def test_lower_sequence_and_compaction_need_new_files(self):
        rows = {"old": [(10, "early-higher")], "late": [(9, "late-lower")]}
        fixture.check_sequence("s2", rows, rows, {"old"})
        with self.assertRaises(fixture.FixtureError):
            fixture.check_sequence("s2", rows, rows, {"old", "late"})
        with self.assertRaises(fixture.FixtureError):
            fixture.check_sequence("s2", {"old"}, rows, {"old"})
        new = {"new": {"level": 1}}
        fixture.check_compaction("pk", rows, new, {"commit_kind":"COMPACT"})
        for old, commit in ((new, "COMPACT"), (rows, "APPEND")):
            with self.assertRaises(fixture.FixtureError):
                fixture.check_compaction("pk", old, new, {"commit_kind":commit})

    def test_frozen_relations_reject_lost_duplicates_and_type_coercion(self):
        for stage in fixture.STAGES:
            rows = fixture.load_expected(stage)
            sql = fixture.render_stage(stage)
            self.assertEqual({row["table"] for row in rows},
                             set(fixture.re.findall(r"NR_ORACLE[|]\w+[|](\w+)[|]", sql)))
            order = next(row for row in rows if row["table"] == "orders" and row["value"]["id"] == 1)
            self.assertEqual(rows.count(order), 2)
            with self.assertRaises(fixture.FixtureError):
                fixture.verify_oracle(stage, {"oracle": [r for r in rows if r != order] + [order]})
            order["value"]["id"] = True
            with self.assertRaises(fixture.FixtureError):
                fixture.verify_oracle(stage, {"oracle": rows})

    def test_command_failure_is_redacted_before_it_is_raised(self) -> None:
        with self.assertRaises(fixture.FixtureError) as caught:
            fixture.run_command(
                [sys.executable, "-c", "print('test-secret'); raise SystemExit(7)"],
                redactions=("test-secret",),
            )
        self.assertNotIn("test-secret", str(caught.exception))
        self.assertIn("<redacted>", str(caught.exception))

    def test_published_configs_replace_and_scan_credentials(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            runtime = self.runtime(root)
            runtime.fe_etc_dir.mkdir()
            (runtime.fe_etc_dir / "config.properties").write_text("coordinator=true\n")
            (runtime.fe_etc_dir / "novarocks.properties").write_text(
                "novarocks.internal-communication.port=9080\n"
                "example.s3.access-key=test-access\n"
                "example.s3.secret-key=test-secret\n"
            )
            runtime.sql_config.write_text('oss_ak = "test-access"\noss_sk = "test-secret"\n')
            scope = fixture.make_scope("unit-run", "test-env", "a" * 64)
            output = root / "fixture"
            output.mkdir()
            fixture.publish_configs(output, runtime, scope)
            fixture.assert_artifacts_secret_free(output, runtime)
            self.assertFalse((output / "catalog.sql").exists())
            self.assertNotIn("paimon_", (output / "sql-runner.toml").read_text())
            sidecar = (output / "base-server" / "novarocks.properties").read_text()
            published = sidecar + (output / "sql-runner.toml").read_text()
            self.assertNotIn("test-access", published)
            self.assertNotIn("test-secret", published)
            self.assertIn("${ENV:AWS_S3_ACCESS_KEY_ID}", published)
            self.assertIn("${ENV:AWS_S3_SECRET_ACCESS_KEY}", published)
            self.assertIn("novarocks.internal-communication.port=9080\n", sidecar)
            self.assertEqual((output / "base-server" / "config.properties").read_text(), "coordinator=true\n")
            (output / "leak.txt").write_text("test-secret")
            with self.assertRaises(fixture.FixtureError):
                fixture.assert_artifacts_secret_free(output, runtime)

    def test_remote_inventory_requires_exact_key_size_and_etag(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            runtime = self.runtime(root)
            scope = fixture.make_scope("unit-run", "test-env", "a" * 64)
            objects = [{"key": "fixture.db/t/data.parquet", "size": 10, "etag": "one"}]
            fixture.write_json(root / "objects.json", objects)
            with mock.patch.object(fixture, "collect_objects", return_value=objects):
                self.assertEqual(
                    fixture.verify_remote_inventory(root, runtime, scope.warehouse_uri),
                    objects,
                )
            changed = [{"key": "fixture.db/t/data.parquet", "size": 10, "etag": "two"}]
            with (
                mock.patch.object(fixture, "collect_objects", return_value=changed),
                self.assertRaises(fixture.FixtureError),
            ):
                fixture.verify_remote_inventory(root, runtime, scope.warehouse_uri)

    def test_format_report_comes_from_object_bytes(self) -> None:
        from types import SimpleNamespace

        runtime = self.runtime(Path("/tmp"))
        scope = fixture.make_scope("unit-run", "test-env", "a" * 64)
        payloads: dict[str, bytes] = {}
        objects = []
        for table, codec in (
            ("append_none", "UNCOMPRESSED"),
            ("append_snappy", "SNAPPY"),
            ("append_zstd", "ZSTD"),
            ("append_lz4", "LZ4_RAW"),
        ):
            key = f"fixture.db/{table}/bucket-0/data.parquet"
            payloads[key] = codec.encode()
            objects.append({"key": key, "size": len(codec), "etag": table})
        for table, codec in (
            ("append_none", "null"),
            ("append_snappy", "snappy"),
            ("append_zstd", "zstandard"),
        ):
            key = f"fixture.db/{table}/manifest/manifest-1"
            payloads[key] = codec.encode()
            objects.append({"key": key, "size": len(codec), "etag": table})

        class Column:
            def __init__(self, codec: str) -> None:
                self.compression = codec

        class RowGroup:
            num_columns = 1

            def __init__(self, codec: str) -> None:
                self.codec = codec

            def column(self, _: int) -> Column:
                return Column(self.codec)

        class Metadata:
            num_row_groups = 1

            def __init__(self, codec: str) -> None:
                self.codec = codec

            def row_group(self, _: int) -> RowGroup:
                return RowGroup(self.codec)

        class ParquetFile:
            def __init__(self, source: object) -> None:
                self.metadata = Metadata(source.read().decode())

        class AvroReader:
            def __init__(self, source: object) -> None:
                self.metadata = {"avro.codec": source.read().decode()}

        with (
            mock.patch.object(
                fixture,
                "read_remote_object",
                side_effect=lambda _runtime, _uri, key: payloads[key],
            ),
            mock.patch.dict(sys.modules, {
                "pyarrow": SimpleNamespace(parquet=SimpleNamespace(ParquetFile=ParquetFile)),
                "pyarrow.parquet": SimpleNamespace(ParquetFile=ParquetFile),
                "fastavro": SimpleNamespace(reader=AvroReader),
            }),
        ):
            report = fixture.inspect_object_formats(
                runtime, scope.warehouse_uri, objects
            )
        self.assertEqual(report["parquet"]["append_lz4"], ["LZ4"])
        self.assertEqual(report["avro_manifest"]["append_zstd"], ["zstandard"])
        self.assertEqual(len(report["inspected"]), 7)

    def test_dry_run_never_publishes_ready(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            env_file = root / "env.sh"
            env_file.write_text('export NOVA_ENV_ID="test-env"\n')
            output_dir = root / "fixture"
            result = subprocess.run(
                [
                    sys.executable,
                    str(ROOT / "fixture.py"),
                    "prepare",
                    "--run-id",
                    "unit-run",
                    "--output-dir",
                    str(output_dir),
                    "--env-file",
                    str(env_file),
                    "--stop-after",
                    "s2",
                    "--dry-run",
                ],
                check=False,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertFalse((output_dir / "READY").exists())
            dry_run = json.loads((output_dir / "dry-run.json").read_text())
            self.assertFalse(dry_run["ready_published"])
            self.assertEqual(dry_run["target_stage"], "s2")
            self.assertEqual(
                sorted(path.name for path in (output_dir / "rendered").iterdir()),
                ["s1.sql", "s2.sql"],
            )

    def test_prepare_wrapper_accepts_equals_env_file_without_sourcing_it(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            env_file = root / "env.sh"
            env_file.write_text('export NOVA_ENV_ID="wrapper-env"\n')
            output_dir = root / "fixture"
            result = subprocess.run(
                [
                    str(ROOT / "prepare.sh"),
                    f"--env-file={env_file}",
                    "--run-id",
                    "wrapper-run",
                    "--output-dir",
                    str(output_dir),
                    "--dry-run",
                ],
                check=False,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertTrue((output_dir / "dry-run.json").is_file())
        for name in ("prepare.sh", "cleanup.sh"):
            script = (ROOT / name).read_text()
            self.assertIn("--env-file=*", script)
            self.assertNotIn('source "$ENV_FILE"', script)

    def test_ready_is_content_addressed_and_rejects_tampering(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            output_dir = Path(temporary)
            scope = fixture.make_scope("unit-run", "test-env", "a" * 64)
            artifacts = []
            for name, value in (
                ("state.json", {}),
                ("objects.json", []),
                ("formats.json", {}),
            ):
                path = output_dir / name
                fixture.write_json(path, value)
                artifacts.append(fixture.artifact_entry(path, output_dir))
            manifest = {
                "fixture_kind": fixture.FIXTURE_KIND,
                "warehouse_uri": scope.warehouse_uri,
                "secret_scan": "passed",
                "artifacts": artifacts,
            }
            fixture.write_json(output_dir / "manifest.json", manifest)
            (output_dir / "READY").write_text(
                f"sha256:{fixture.sha256_file(output_dir / 'manifest.json')}\n"
            )
            fixture.verify_ready(output_dir)
            (output_dir / "objects.json").write_text("tampered\n")
            with self.assertRaises(fixture.FixtureError):
                fixture.verify_ready(output_dir)

    def test_four_publications_preserve_prior_receipts_and_clean_up(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            runtime = self.runtime(root)
            env = root / "env"
            env.write_text("NOVA_ENV_ID=test-env\n")
            runtime.fe_etc_dir.mkdir()
            (runtime.fe_etc_dir / "config.properties").write_text("coordinator=true\n")
            runtime.sql_config.write_text('host = "localhost"\n')
            out = root / "staged"
            args = Namespace(env_file=str(env), output_dir=str(out), run_id="run",
                             dry_run=False, stop_after="s1")
            inventory = []

            def write_stage(_runtime, _versions, _scope, _image, stage):
                inventory.append({"key": "fixture.db/data/" + stage, "size": 8, "etag": stage})
                return "ok"

            with (
                mock.patch.object(fixture, "load_runtime", return_value=runtime),
                mock.patch.object(fixture, "prepare_writer_image", return_value={"image_id":"image"}) as image,
                mock.patch.object(fixture, "run_spark_stage", side_effect=write_stage) as writer,
                mock.patch.object(fixture, "validate_stage_markers"),
                mock.patch.object(fixture, "validate_layout"),
                mock.patch.object(fixture, "inspect_object_formats", return_value={"inspected":[]}),
                mock.patch.object(fixture, "collect_objects",
                                  side_effect=lambda *_args, **_kw: sorted(inventory, key=lambda x: x["key"])),
                mock.patch.object(fixture, "cleanup_prefix", side_effect=lambda *_args: inventory.clear()),
                redirect_stdout(StringIO()),
            ):
                fixture.execute_prepare(args)
                first = (out / "READY").read_bytes()
                args.stop_after = "schema"
                fixture.execute_prepare(args)
                self.assertEqual((out / "history/s1/READY").read_bytes(), first)
                image.assert_called_once()
                self.assertEqual(writer.call_count, 4)
                self.assertEqual(fixture.verify_ready(out)["last_stage"], "schema")
                self.assertEqual(len(fixture.read_json(out / "stages/s2.json")["publication"]["objects"]), 2)
                inventory.append({"key":"extra", "size":1, "etag":"changed"})
                with self.assertRaisesRegex(fixture.FixtureError, "drift"):
                    fixture.execute_cleanup(args)
                self.assertTrue((out / "READY").exists())
                inventory.pop()
                fixture.execute_cleanup(args)
                self.assertFalse((out / "READY").exists())
                self.assertTrue((out / "CLEANED").exists())

    def test_prepare_is_idempotent_at_an_exact_ready_stage(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            env_file = root / "env.sh"
            env_file.write_text('export NOVA_ENV_ID="test-env"\n')
            output_dir = root / "fixture"
            runtime = self.runtime(root)
            expected = fixture.load_expected("s1")
            lines = [
                f"NR_ORACLE|s1|{entry['table']}|"
                + json.dumps(entry["value"], separators=(",", ":"))
                for entry in expected
            ]
            for marker in ("SNAPSHOT", "SCHEMA", "FILE", "MANIFEST"):
                for table in fixture.ALL_TABLES:
                    value = {
                        "summary": True,
                        "count": 1,
                        "max_snapshot_id": 1,
                        "max_schema_id": 0,
                        "commit_kinds": ["APPEND"],
                    }
                    lines.append(
                        f"NR_{marker}|s1|{table}|"
                        + json.dumps(value, separators=(",", ":"))
                    )
            spark_output = "\n".join(lines)

            def publish_configs(target: Path, *_: object) -> None:
                for name in ("base-server/config.properties", "sql-runner.toml"):
                    (target / name).parent.mkdir(parents=True, exist_ok=True)
                    (target / name).write_text(f"{name}\n")

            args = Namespace(
                run_id="unit-run",
                output_dir=str(output_dir),
                env_file=str(env_file),
                stop_after="s1",
                dry_run=False,
                fixture_store=str(root / "inputs"),
            )
            output_dir.mkdir()
            with (
                mock.patch.object(fixture, "prepare_writer_image", return_value={"alias":"fixture:image", "image_id":"sha256:image", "platform":"linux/amd64"}),
                mock.patch.object(fixture, "load_runtime", return_value=runtime),
                mock.patch.object(fixture, "run_spark_stage", return_value=spark_output),
                mock.patch.object(
                    fixture,
                    "collect_objects",
                    side_effect=lambda *args, **kw: [] if kw.get("allow_empty") else [
                        {"key": "fixture.db/table/schema/schema-0", "size": 1, "etag": "e"}
                    ],
                ) as inventory,
                mock.patch.object(
                    fixture,
                    "inspect_object_formats",
                    return_value={"parquet": {}, "avro_manifest": {}, "inspected": []},
                ),
                mock.patch.object(fixture, "validate_layout"),
                mock.patch.object(fixture, "publish_configs", side_effect=publish_configs),
                redirect_stdout(StringIO()),
            ):
                self.assertEqual(fixture.execute_prepare(args), 0)
                first_ready = (output_dir / "READY").read_text()
                self.assertEqual(fixture.execute_prepare(args), 0)
                self.assertEqual((output_dir / "READY").read_text(), first_ready)
                self.assertEqual(inventory.call_count, 4)
                args.dry_run = True
                with self.assertRaisesRegex(fixture.FixtureError, "empty output"):
                    fixture.execute_prepare(args)
                self.assertEqual((output_dir / "READY").read_text(), first_ready)
                args.dry_run = False
                args.stop_after = "s2"
                with mock.patch.object(fixture, "run_spark_stage", side_effect=fixture.FixtureError("test-secret")):
                    with self.assertRaisesRegex(fixture.FixtureError, "<redacted>"):
                        fixture.execute_prepare(args)
                self.assertFalse((output_dir / "READY").exists())
                self.assertNotIn("test-secret", (output_dir / "FAILED.json").read_text())
                with self.assertRaisesRegex(fixture.FixtureError, "not READY"):
                    fixture.execute_prepare(args)
                inventory.side_effect = [
                    [{"key": "foreign", "etag": "changed", "size": 1}], [], []
                ]
                with mock.patch.object(fixture, "cleanup_prefix") as remove:
                    with self.assertRaisesRegex(fixture.FixtureError, "inventory drift"):
                        fixture.execute_cleanup(args)
                    remove.assert_not_called()
                    self.assertEqual(fixture.execute_cleanup(args), 0)
                    remove.assert_called_once()
                    self.assertTrue((output_dir / "CLEANED").is_file())
                    with self.assertRaisesRegex(fixture.FixtureError, "already cleaned"):
                        fixture.execute_cleanup(args)

    def test_lock_is_shared_between_distinct_directories(self):
        first = fixture.make_scope("one", "env", "definition")
        other = fixture.make_scope("two", "env", "definition")
        with fixture.prefix_lock(first.warehouse_uri), fixture.prefix_lock(other.warehouse_uri):
            with self.assertRaisesRegex(fixture.FixtureError, "busy"):
                with fixture.prefix_lock(first.warehouse_uri):
                    self.fail("duplicate writer")

    def test_preexisting_prefix_and_missing_image_never_start_writer(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            env = root / "env"
            env.write_text("NOVA_ENV_ID=test-env\n")
            args = Namespace(env_file=str(env), output_dir=str(root / "out"),
                             run_id="run", dry_run=False, stop_after="s1")
            with (
                mock.patch.object(fixture, "load_runtime", return_value=self.runtime(root)),
                mock.patch.object(fixture, "collect_objects", side_effect=[[{"key":"taken"}], []]),
                mock.patch.object(fixture, "prepare_writer_image", return_value={}) as prepare,
                mock.patch.object(fixture, "run_spark_stage") as writer,
            ):
                with self.assertRaisesRegex(fixture.FixtureError, "already owned"):
                    fixture.execute_prepare(args)
                prepare.assert_not_called()
                with self.assertRaisesRegex(fixture.FixtureError, "image is unknown"):
                    fixture.execute_prepare(args)
                writer.assert_not_called()

    def test_cleanup_asserts_owned_prefix_is_empty(self) -> None:
        runtime = self.runtime(Path("/tmp"))
        scope = fixture.make_scope("unit-run", "test-env", "a" * 64)
        with (
            mock.patch.object(fixture, "cleanup_prefix") as cleanup,
            mock.patch.object(
                fixture,
                "collect_objects",
                return_value=[{"key": "leftover", "size": 1, "etag": "e"}],
            ) as inventory,
            self.assertRaises(fixture.FixtureError),
        ):
            fixture.cleanup_and_assert_empty(runtime, scope.warehouse_uri)
        cleanup.assert_called_once_with(runtime, scope.warehouse_uri)
        inventory.assert_called_once_with(runtime, scope.warehouse_uri, allow_empty=True)

    def test_cleanup_dry_run_checks_exact_run_without_docker(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            output_dir = Path(temporary)
            scope = fixture.make_scope("unit-run", "test-env", "a" * 64)
            artifacts = []
            for name, value in (
                ("state.json", {}),
                ("objects.json", []),
                ("formats.json", {}),
            ):
                path = output_dir / name
                fixture.write_json(path, value)
                artifacts.append(fixture.artifact_entry(path, output_dir))
            manifest = {
                "fixture_kind": fixture.FIXTURE_KIND,
                "run_id": "unit-run",
                "warehouse_uri": scope.warehouse_uri,
                "secret_scan": "passed",
                "artifacts": artifacts,
            }
            fixture.write_json(output_dir / "manifest.json", manifest)
            (output_dir / "READY").write_text(
                f"sha256:{fixture.sha256_file(output_dir / 'manifest.json')}\n"
            )
            arguments = Namespace(
                output_dir=str(output_dir),
                env_file="unused",
                run_id="wrong-run",
                dry_run=True,
            )
            with self.assertRaises(fixture.FixtureError):
                fixture.execute_cleanup(arguments)
            arguments.run_id = "unit-run"
            with redirect_stdout(StringIO()):
                self.assertEqual(fixture.execute_cleanup(arguments), 0)
            self.assertTrue((output_dir / "READY").is_file())


if __name__ == "__main__":
    unittest.main()
