#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file for additional
# information. Licensed under the Apache License, Version 2.0.
"""No-Docker bootstrap producer identity tests and lifecycle fixture setup."""
import importlib.util
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[5]
sys.path.insert(0, str(ROOT / "docker/fixture-inputs"))
spec = importlib.util.spec_from_file_location("resolver", ROOT / "tests/sql/fixtures/benchmarks/resolve_benchmark_fixture.py")
resolver = importlib.util.module_from_spec(spec)
spec.loader.exec_module(resolver)


def setup(directory, *, running=True):
    directory.mkdir(parents=True, exist_ok=True)
    project = "nr-test-shared"
    for name in ("compose.env", "compose.yml"):
        (directory / name).touch()
    env = {
        "NOVA_ENV_COMPOSE_ENV": str(directory / "compose.env"),
        "NOVA_ENV_COMPOSE_PROJECT": project,
        "NOVA_ENV_COMPOSE_FILE": str(directory / "compose.yml"),
        "NOVA_ENV_SHARED_BENCHMARK_ROOT": "s3://fixture/shared/benchmarks",
        "NOVA_ENV_BENCHMARK_BUILD_TIMEOUT_SECONDS": "16",
        "AWS_S3_ENDPOINT": "http://unused",
        "AWS_S3_ACCESS_KEY_ID": "test-key",
        "AWS_S3_SECRET_ACCESS_KEY": "test-secret",
    }
    environment = directory / "env.sh"
    environment.write_text("".join(f"export {key}={shlex.quote(value)}\n" for key, value in env.items()))
    log = directory / "calls.jsonl"
    bin_dir = directory / "bin"
    bin_dir.mkdir(exist_ok=True)
    executable = bin_dir / "docker"
    container = "a" * 64
    image = "sha256:" + "1" * 64
    executable.write_text(f'''#!{sys.executable}
import json, sys
args=sys.argv[1:]
with open({str(log)!r}, 'a') as out: out.write(json.dumps(args)+'\\n')
if args[0]=='compose':
    assert args[args.index('-p')+1]=={project!r}, args
    assert args[args.index('--env-file')+1]=={str(directory / 'compose.env')!r}, args
    assert args[-5:]==['ps','--status','running','-q','spark'], args
    if {running!r}: print({container!r})
elif args==['inspect',{container!r},'--format','{{{{.Image}}}}']:
    print({image!r})
else:
    raise SystemExit('unexpected Docker call: '+repr(args))
''')
    executable.chmod(0o755)
    return environment

def populate_ready(resolved, storage):
    def path(uri):
        return storage / uri.removeprefix("s3://")
    warehouse = resolved["staging_parent"] + "/writer-r2/warehouse"
    manifest = warehouse + "/manifest"
    path(manifest).mkdir(parents=True)
    path(manifest + "/_SUCCESS").touch()
    tables = []
    for table in resolved["contract"]["tables"]:
        metadata = warehouse + f"/{table}/metadata/v1.metadata.json"
        statistics = warehouse + f"/{table}/metadata/stats.puffin"
        for uri in (metadata, statistics):
            path(uri).parent.mkdir(parents=True, exist_ok=True)
            path(uri).write_text(table)
        tables.append({"name": table, "metadata_uri": metadata, "statistics_file": statistics})
    path(manifest + "/part-00000").write_text(json.dumps({"dataset_key": resolved["dataset_key"], "fixture_contract": resolved["contract"],
        "producer_fingerprint": resolved["producer_fingerprint"], "tables": tables}))
    path(resolved["ready_uri"]).write_text(json.dumps({"schema_version": 1, "dataset_key": resolved["dataset_key"], "state": "ReadyValid",
        "exact_warehouse": warehouse, "manifest_uri": manifest, "contract": resolved["contract"], "producer_fingerprint": resolved["producer_fingerprint"],
        "publication": {"ready_uri": resolved["ready_uri"], "identity": "writer-r2"}}))


class ProducerBindingTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name)
        self.fixture = self.directory / "fixture"
        self.env_file = setup(self.fixture)
        model = resolver.load_model(ROOT / "tests/sql/fixtures/benchmarks/benchmark_tools.toml")
        self.resolved = resolver.resolve_fixture(model, ROOT, "ssb", "1", "s3://fixture/shared/benchmarks")
        self.resolved_path = self.directory / "resolved.json"
        self.resolved_path.write_text(json.dumps(self.resolved))
        self.storage = self.directory / "storage"
        self.environment = {
            **os.environ,
            "NOVAROCKS_WORKSPACE_ROOT": str(self.directory),
            "NOVA_ENV_REST_ENV_FILE": str(self.env_file),
            "BENCHMARK_FIXTURE_STORAGE_DIR": str(self.storage),
            "PATH": str(self.fixture / "bin") + os.pathsep + os.environ["PATH"],
        }

    def run_bootstrap(self, mode):
        script = ROOT / "tests/sql/fixtures/benchmarks/bootstrap_benchmark_data.sh"
        return subprocess.run(["bash", str(script), "--suite", "ssb", "--scale", "1",
                               "--resolved-dataset", str(self.resolved_path), mode],
                              env=self.environment, capture_output=True, text=True, timeout=20)

    def assert_no_docker(self):
        self.assertFalse((self.fixture / "calls.jsonl").exists())

    def test_check_reads_prepared_data_without_spark(self):
        populate_ready(self.resolved, self.storage)
        result = self.run_bootstrap("--check")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)["dataset_key"], self.resolved["dataset_key"])
        self.assertNotIn("test-secret", result.stdout)
        self.assert_no_docker()

    def test_ensure_reuses_an_existing_publication_without_spark(self):
        populate_ready(self.resolved, self.storage)
        result = self.run_bootstrap("--ensure")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(json.loads(result.stdout)["reused"])
        self.assert_no_docker()

    def test_missing_ready_needs_existing_spark_only_for_ensure(self):
        self.env_file = setup(self.fixture, running=False)
        result = self.run_bootstrap("--check")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(json.loads(result.stdout)["error"], "ready_invalid")
        self.assert_no_docker()

        result = self.run_bootstrap("--ensure")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(json.loads(result.stdout)["error"], "writer_failed")
        self.assertIn("No running Spark", json.loads(result.stdout)["message"])
        calls = [json.loads(line) for line in (self.fixture / "calls.jsonl").read_text().splitlines()]
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0][-5:], ["ps", "--status", "running", "-q", "spark"])

    def test_check_rejects_different_benchmark_root_without_spark(self):
        populate_ready(self.resolved, self.storage)
        body = self.env_file.read_text().replace("fixture/shared/benchmarks", "fixture/other")
        self.env_file.write_text(body)
        result = self.run_bootstrap("--check")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("resolved benchmark root differs", result.stderr)
        self.assert_no_docker()

    def test_dry_run_only_resolves_the_declared_contract(self):
        self.environment["NOVA_ENV_REST_ENV_FILE"] = str(self.directory / "absent-env")
        result = self.run_bootstrap("--dry-run")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(self.resolved["ready_uri"], result.stderr)
        self.assert_no_docker()


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--prepare":
        setup(Path(sys.argv[2]))
    else:
        unittest.main()
