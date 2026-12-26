# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file for additional
# information. Licensed under the Apache License, Version 2.0.
"""Offline SQL and role bindings for the documented Compose projects."""
import importlib.util
import json
import os
from pathlib import Path
import sys
import tempfile
import tomllib
import unittest
from unittest.mock import patch

FIXTURE = Path(__file__).resolve().parents[1]
WORKSPACE = FIXTURE.parents[1]
sys.path.insert(0, str(FIXTURE))
from trino_fixture import env_values

SPEC = importlib.util.spec_from_file_location("generate_fixture_config", FIXTURE / "generate-config.py")
generator = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(generator)


class FixtureConfigTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.output = Path(directory.name)
        for name in ("compose.env", "compose-exclusive.env"):
            (self.output / name).write_text("MC_IMAGE='local-mc'\n")
        environment = patch.dict(os.environ, {}, clear=True)
        environment.start()
        self.addCleanup(environment.stop)

    def render(self, **options):
        return generator.generate(WORKSPACE, self.output, include_exclusive=options.get("exclusive", False),
                                  object_store_config=options.get("cloud"), datasets=options.get("datasets", []))

    def test_shared_and_exclusive_project_inputs_keep_distinct_endpoints(self):
        config = tomllib.loads(self.render(exclusive=True).read_text())
        shared = env_values(self.output / "env.sh")
        exclusive = env_values(self.output / "env-exclusive.sh")
        self.assertEqual(shared["NOVA_ENV_COMPOSE_PROJECT"], "nr-fixture-shared")
        self.assertEqual(exclusive["NOVA_ENV_COMPOSE_PROJECT"], "nr-fixture-exclusive")
        self.assertNotEqual(shared["NOVA_ENV_COMPOSE_NETWORK"], exclusive["NOVA_ENV_COMPOSE_NETWORK"])
        self.assertNotEqual(config["env"]["oss_endpoint"], config["exclusive_fixture"]["oss_endpoint"])
        self.assertEqual(config["exclusive_fixture"]["iceberg_rest_mv_warehouse"],
                         exclusive["NOVA_ENV_REST_MV_SERVER_WAREHOUSE_URI"])
        self.assertEqual(config["exclusive_fixture"]["publication_hook_control_uri"], "http://127.0.0.1:29005")

    def test_invalid_port_bindings_are_rejected_without_rewriting(self):
        self.render()
        path = self.output / "role-bindings.json"
        state = json.loads(path.read_text())
        state["ports"]["unknown"] = 8640
        path.write_text(json.dumps(state))
        with self.assertRaisesRegex(ValueError, "invalid role port map"):
            self.render()
        self.assertEqual(json.loads(path.read_text()), state)

    def test_regeneration_preserves_role_identities_and_runtime_data(self):
        self.render()
        before = (self.output / "role-bindings.json").read_bytes()
        roles = sorted((self.output / "roles").glob("*/node.properties"))
        role_values = [role.read_bytes() for role in roles]
        self.assertEqual(len(set(role_values)), 4)
        marker = self.output / "caller-owned.txt"
        marker.write_bytes(b"caller-owned state")
        config = tomllib.loads(self.render().read_text())
        env = env_values(self.output / "env.sh")
        self.assertEqual(env["NOVA_ENV_TRINO_PORT"], env["NOVA_ENV_FE_HTTP_PORT"])
        self.assertEqual(int(config["cluster"]["trino_port"]), json.loads(before)["ports"]["fe_http"])
        self.assertEqual((self.output / "role-bindings.json").read_bytes(), before)
        self.assertEqual([role.read_bytes() for role in roles], role_values)
        self.assertEqual(marker.read_bytes(), b"caller-owned state")

    def test_oss_renders_compatible_and_native_endpoints_with_role_local_scope(self):
        cloud = self.output / "oss.json"
        cloud.write_text(json.dumps({"kind": "aliyun-oss", "region": "cn-beijing", "bucket": "test-fixture-bucket",
                                    "role_name": "fixture-role", "root_prefix": "test-scope/"}))
        (self.output / "compose.env").write_text("NOVA_OSS_OPS_PYTHON='/fixture/python'\n")
        (self.output / "compose-exclusive.env").unlink()
        config = tomllib.loads(self.render(cloud=cloud, exclusive=True).read_text())
        private_env = env_values(self.output / "env-exclusive.sh")
        self.assertEqual(private_env["NOVA_ENV_OBJECT_STORE_CONFIG"], str(cloud))
        self.assertEqual(private_env["NOVA_ENV_COMPOSE_PROJECT"], "nr-fixture-exclusive")
        self.assertEqual(private_env["NOVA_ENV_COMPOSE_ENV"], str(self.output / "compose.env"))
        private = config["exclusive_fixture"]
        self.assertEqual(private["fixture_object_store_kind"], "aliyun-oss")
        self.assertNotIn("oss_ak", private)
        self.assertNotIn("oss_sk", private)
        self.assertNotIn("publication_hook_control_uri", private)
        self.assertEqual(private["iceberg_rest_mv_uri"], "http://127.0.0.1:29003")
        self.assertEqual(private["iceberg_rest_mv_warehouse"],
                         "s3://test-fixture-bucket/test-scope/fixtures/exclusive/rest-mv")
        self.assertNotEqual(private["iceberg_rest_mv_warehouse"], config["env"]["iceberg_rest_mv_warehouse"])
        self.assertEqual(private["worker2_etc_dir"], config["env"]["worker2_etc_dir"])
        values = config["env"]
        self.assertEqual(values["oss_endpoint"], "https://s3.oss-cn-beijing-internal.aliyuncs.com")
        self.assertEqual(values["oss_native_endpoint"], "https://oss-cn-beijing-internal.aliyuncs.com")
        self.assertNotIn("oss_sk", values)
        for role in ("coordinator", "worker0", "worker1", "worker2"):
            directory = self.output / "roles" / role
            properties = (directory / "catalog/ice_rest.properties").read_text()
            extensions = (directory / "novarocks/catalog-extensions/ice_rest.properties").read_text()
            self.assertIn("s3.endpoint=" + values["oss_native_endpoint"], properties)
            self.assertIn("s3.storage-protocol=oss", extensions)
            self.assertNotIn("secret-key", properties)

    def test_ready_resolution_is_explicit_and_relative_to_generated_config(self):
        config = tomllib.loads(self.render(datasets=["tpc-h=1"]).read_text())
        path = self.output / config["prepared_datasets"]["tpc-h"]["1"]
        resolution = json.loads(path.read_text())
        self.assertTrue(resolution["ready_uri"].endswith("/READY.json"))
        self.assertEqual(resolution["dataset_key"]["suite"], "tpc-h")


if __name__ == "__main__":
    unittest.main()
