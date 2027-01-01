# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file for additional
# information. Licensed under the Apache License, Version 2.0.
"""Hermetic binding checks; actual Trino execution belongs to P08."""
import json
import hashlib
import os
import shutil
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import trino_fixture
import trino_run

class TrinoTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name).resolve()
        self.env = self.root / "env.sh"
        self.env.write_text(
            "export NOVA_ENV_COMPOSE_NETWORK=selected-network\n"
            "export NOVAROCKS_SPARK_REST_URI=http://rest:8181\n"
            "export NOVAROCKS_SPARK_S3_ENDPOINT=http://minio:9000\n"
            "export NOVAROCKS_ICEBERG_REST_WAREHOUSE=s3://novarocks/worktree/rest\n"
            "export AWS_S3_ACCESS_KEY_ID=private-key\n"
            "export AWS_S3_SECRET_ACCESS_KEY=private-secret\n"
        )

    def test_start_binds_selected_network_and_exact_image_argv(self):
        calls=[]
        image={"Id":"sha256:captured", "Config":{"Entrypoint":["/bin/original", "two words"], "Cmd":["$(literal)"]}}
        class Backend:
            timeout=90
            def inspect(inner,kind,identity,**kwargs):
                return image if kind=="image" else {"Id":"c"*64,"Image":image["Id"]}
            def command(inner,args):
                calls.append(args)
                envfile=Path(args[args.index("--env-file")+1])
                self.assertEqual(envfile.stat().st_mode & 0o777,0o600)
                settings = envfile.read_text()
                self.assertIn("private-secret", settings)
                self.assertIn("NOVA_TRINO_REST_URI=http://rest:8181\n", settings)
                self.assertIn("NOVA_TRINO_REST_WAREHOUSE=s3://novarocks/worktree/rest\n", settings)
                return "c"*64
        with patch.dict(os.environ,{},clear=True):
            result=trino_run.start(self.env,"local-pin","unique-run",self.root,Backend())
        args=calls[0]
        self.assertEqual(result,"c"*64)
        self.assertEqual(args[args.index("--network")+1],"selected-network")
        self.assertEqual(args[args.index("--pull")+1],"never")
        self.assertEqual(args[-5:], ["--entrypoint", "/bin/original", "sha256:captured", "two words", "$(literal)"])
        self.assertNotIn("private-secret",json.dumps(args))
        self.assertFalse(envfile_exists(args))

    def test_start_uses_the_same_mv_rest_catalog_as_spark(self):
        image = {"Id": "sha256:captured", "Config": {"Cmd": ["/bin/entry"]}}
        backend = Mock(timeout=90)
        backend.inspect.side_effect = [image, {"Id": "c" * 64, "Image": image["Id"]}]

        def capture_environment(args):
            settings = Path(args[args.index("--env-file") + 1]).read_text()
            self.assertIn("NOVA_TRINO_REST_URI=http://rest-mv:8181\n", settings)
            self.assertIn("NOVA_TRINO_REST_WAREHOUSE=s3://novarocks/worktree/rest-mv\n", settings)
            return "c" * 64

        backend.command.side_effect = capture_environment
        with self.env.open("a") as output:
            output.write("export NOVAROCKS_SPARK_REST_URI=http://rest-mv:8181\n"
                         "export NOVAROCKS_SPARK_REST_MV_URI=http://rest-mv:8181\n"
                         "export NOVAROCKS_ICEBERG_REST_MV_WAREHOUSE=s3://novarocks/worktree/rest-mv\n")
        with patch.dict(os.environ, {}, clear=True):
            trino_run.start(self.env, "pin", "unique", self.root, backend)

    def start_and_capture(self, **options):
        image = {"Id": "sha256:captured", "Config": {"Cmd": ["/bin/entry"]}}
        backend = Mock(timeout=90)
        backend.inspect.side_effect = [image, {"Id": "c" * 64, "Image": image["Id"]}]
        captured = {}

        def capture(args):
            env = Path(args[args.index("--env-file") + 1])
            captured["env"] = dict(line.split("=", 1) for line in env.read_text().splitlines())
            captured["argv"] = ["<private>" if value.startswith(str(env.parent)) else value for value in args]
            return "c" * 64

        backend.command.side_effect = capture
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(trino_run.start(self.env, "pin", "unique", self.root, backend, **options), "c" * 64)
        backend.command.assert_called_once()
        return captured["argv"], captured["env"]

    def add_mv_endpoints(self):
        with self.env.open("a") as output:
            output.write("export NOVAROCKS_SPARK_REST_MV_URI=http://rest-mv:8181\n"
                         "export NOVAROCKS_ICEBERG_REST_MV_WAREHOUSE=s3://novarocks/worktree/rest-mv\n")

    def test_hive_only_reference_uses_network_and_s3_without_rest(self):
        self.env.write_text("".join(line for line in self.env.read_text().splitlines(True)
                                    if "REST" not in line))
        argv, credentials = self.start_and_capture(publish_http=True, without_rest=True)
        self.assertEqual(argv[argv.index("--network") + 1], "selected-network")
        self.assertEqual(credentials, {"NOVA_TRINO_S3_ACCESS_KEY": "private-key",
                                       "NOVA_TRINO_S3_SECRET_KEY": "private-secret"})

    def test_unpublished_start_keeps_its_original_command_and_environment(self):
        argv, env = self.start_and_capture()
        self.assertEqual(argv, [
            "run", "--detach", "--rm", "--pull", "never", "--name", "unique", "--cidfile", "<private>",
            "--label", "org.novarocks.test=trino-fixture", "--network", "selected-network",
            "--env-file", "<private>", "--mount", f"type=bind,src={self.root},dst=/etc/trino,readonly",
            "--entrypoint", "/bin/entry", "sha256:captured"])
        self.assertEqual(set(env), {"NOVA_TRINO_REST_URI", "NOVA_TRINO_REST_WAREHOUSE",
                                    "NOVA_TRINO_S3_ACCESS_KEY", "NOVA_TRINO_S3_SECRET_KEY"})

    def test_published_start_binds_only_loopback_and_every_reference_catalog(self):
        self.add_mv_endpoints()
        argv, env = self.start_and_capture(publish_http=True)
        self.assertEqual([argv[index + 1] for index, value in enumerate(argv) if value == "--publish"],
                         ["127.0.0.1::8080"])
        self.assertLess(argv.index("--publish"), argv.index("sha256:captured"))
        self.assertEqual({key: value for key, value in env.items() if "_S3_" not in key}, {
            "NOVA_TRINO_REST_URI": "http://rest:8181",
            "NOVA_TRINO_REST_WAREHOUSE": "s3://novarocks/worktree/rest",
            "NOVA_TRINO_REST_MV_URI": "http://rest-mv:8181",
            "NOVA_TRINO_REST_MV_WAREHOUSE": "s3://novarocks/worktree/rest-mv",
            "NOVA_TRINO_REST_STOCK_URI": "http://rest:8181",
            "NOVA_TRINO_REST_STOCK_WAREHOUSE": "s3://novarocks/worktree/rest"})
        catalogs = Path(trino_run.__file__).parent / "reference-trino/catalog"
        used = {name for path in catalogs.glob("*.properties")
                for name in re.findall(r"\$\{ENV:([^}]+)\}", path.read_text())}
        self.assertEqual(used, set(env))

    def test_mysql_reference_uses_only_the_selected_networks(self):
        self.add_mv_endpoints()
        mixed, env = self.start_and_capture(publish_http=True, mysql_network="shop-net")
        self.assertEqual([mixed[i+1] for i, arg in enumerate(mixed) if arg == "--network"],
                         ["selected-network", "shop-net"])
        self.assertIn("NOVA_TRINO_REST_URI", env)
        self.env = None
        pure, env = self.start_and_capture(publish_http=True, mysql_network="shop-net")
        self.assertEqual([pure[i+1] for i, arg in enumerate(pure) if arg == "--network"], ["shop-net"])
        self.assertEqual(env, {})
        self.assertEqual(pure[pure.index("--publish") + 1], "127.0.0.1::8080")

    def test_published_exclusive_start_keeps_stock_on_the_original_service(self):
        self.add_mv_endpoints()
        with self.env.open("a") as output:
            output.write("export NOVAROCKS_SPARK_REST_URI=http://rest-mv:8181\n")
        _, env = self.start_and_capture(publish_http=True)
        self.assertEqual((env["NOVA_TRINO_REST_URI"], env["NOVA_TRINO_REST_WAREHOUSE"]),
                         ("http://rest-mv:8181", "s3://novarocks/worktree/rest-mv"))
        self.assertEqual((env["NOVA_TRINO_REST_STOCK_URI"], env["NOVA_TRINO_REST_STOCK_WAREHOUSE"]),
                         ("http://rest:8181", "s3://novarocks/worktree/rest"))

    def test_published_start_names_each_missing_mv_variable_before_docker(self):
        rows = {"NOVAROCKS_SPARK_REST_MV_URI": "http://rest-mv:8181",
                "NOVAROCKS_ICEBERG_REST_MV_WAREHOUSE": "s3://novarocks/worktree/rest-mv"}
        original = self.env.read_text()
        for missing in rows:
            with self.subTest(missing=missing), patch.dict(os.environ, {}, clear=True):
                self.env.write_text(original + "".join(
                    f"export {key}={value}\n" for key, value in rows.items() if key != missing))
                backend = Mock(timeout=90)
                with self.assertRaisesRegex(trino_fixture.RuntimeFailure, missing) as raised:
                    trino_run.start(self.env, "pin", "unique", self.root, backend, publish_http=True)
                self.assertEqual(raised.exception.code, "FixturePrerequisiteMissing")
                backend.command.assert_not_called()

    def test_publish_http_option_reaches_only_start(self):
        common = ["--env-file", str(self.env), "--publish-http"]
        with patch.object(trino_run.runtime, "install_signal_handlers"), \
                patch.object(trino_run, "start", return_value="c" * 64) as start, patch("builtins.print"):
            self.assertEqual(trino_run.main(["start", *common, "--image", "pin", "--name", "unique",
                                             "--config-dir", str(self.root)]), 0)
            self.assertIs(start.call_args.kwargs["publish_http"], True)
            with self.assertRaisesRegex(trino_fixture.RuntimeFailure, "requires start"):
                trino_run.main(["stop", *common, "--container", "c" * 64])

    def test_missing_declared_image_reaches_docker_with_pull_never(self):
        backend = Mock(timeout=90)
        backend.inspect.return_value = None
        backend.command.side_effect = trino_fixture.RuntimeFailure("DockerOperationFailed", "missing:declared")
        with self.assertRaisesRegex(trino_fixture.RuntimeFailure, "missing:declared"):
            trino_run.start(self.env, "missing:declared", "unique", self.root, backend)
        argv = backend.command.call_args.args[0]
        self.assertEqual(argv[argv.index("--pull") + 1], "never")
        self.assertEqual(argv[-1], "missing:declared")

    def test_malformed_image_command_is_rejected(self):
        for command in ({"Entrypoint":"/bin/guess"},{"Entrypoint":[]},{"Cmd":[None]}):
            with self.subTest(command=command), self.assertRaises(trino_fixture.RuntimeFailure):
                trino_run.image_command({"Config":command})

    def test_exec_rejects_replaced_identity_before_command(self):
        class Backend:
            def __init__(inner,**kwargs): pass
            def inspect(inner,*args,**kwargs): return {"Id":"replacement"}
        with patch.dict(os.environ,{},clear=True), patch.object(trino_run.runtime,"Docker",Backend), patch.object(trino_fixture,"communicate") as run:
            with self.assertRaisesRegex(trino_fixture.RuntimeFailure,"exact container"):
                trino_run.main(["exec","--env-file",str(self.env),"--container","c"*64,"--","true"])
            run.assert_not_called()

    def test_stop_preserves_native_cleanup_failure(self):
        class Backend:
            def __init__(inner,**kwargs): pass
            def inspect(inner,*args,**kwargs): return {"Id":"c"*64}
            def command(inner,args):
                self.assertEqual(args,["container","rm","--force","c"*64])
                raise trino_fixture.RuntimeFailure("DockerOperationFailed","native cleanup exit 13")
        with patch.dict(os.environ,{},clear=True):
            with patch.object(trino_run.runtime,"Docker",Backend):
                with self.assertRaisesRegex(trino_fixture.RuntimeFailure,"native cleanup exit 13"):
                    trino_run.main(["stop","--env-file",str(self.env),"--container","c"*64])

    def test_failed_start_settles_only_returned_full_id(self):
        calls=[]
        class Backend:
            timeout=90
            count=0
            def inspect(inner,kind,identity,**kwargs):
                if kind=="image": return {"Id":"sha256:captured","Config":{"Cmd":["/bin/entry"]}}
                inner.count+=1
                return {"Id":identity,"Image":"wrong","Name":"/unique"} if inner.count <= 2 else None
            def command(inner,args):
                calls.append(args)
                return "c"*64
        with patch.dict(os.environ,{},clear=True),self.assertRaisesRegex(trino_fixture.RuntimeFailure,"captured image"):
            trino_run.start(self.env,"pin","unique",self.root,Backend())
        self.assertEqual(calls[-1],["container","rm","--force","c"*64])

    def write_cluster_inputs(self):
        root = self.root.resolve()
        etc, data = {}, {}
        with self.env.open("a") as output:
            output.write(
                "export NOVAROCKS_SPARK_REST_URI=http://rest:8181\n"
                "export NOVAROCKS_SPARK_REST_MV_URI=http://rest-mv:8181\n"
                "export NOVAROCKS_SPARK_S3_ENDPOINT=http://minio:9000\n"
                "export NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET=private-native-secret\n"
                "export NOVA_ENV_FE_HTTP_PORT=18888\n"
            )
        for instance in ("coordinator", "worker0", "worker1", "worker2"):
            place = root / "roles" / instance
            place.mkdir(parents=True)
            files = {"config.properties": f"coordinator={str(instance == 'coordinator').lower()}\n",
                     "node.properties": f"node.id={instance}\nnode.data-dir={root / 'data' / instance}\n"}
            for name, content in files.items():
                path = place / name
                body = content.encode()
                path.write_bytes(body)
            etc[instance] = str(place)
            data[instance] = str(root / "data" / instance)
        with self.env.open("a") as output:
            for instance, key in trino_run.ROLE_VARIABLES.items():
                output.write(f"export {key}={etc[instance]}\n")
        return etc, data

    def migrated_inputs(self, etc):
        root = self.root.resolve() / "scenario"
        roles = {}
        for instance, original in etc.items():
            directory = root / "edited" / instance
            shutil.copytree(original, directory)
            # The stock launch must use this distinct content, not the immutable source.
            path = directory / "config.properties"
            path.write_text(path.read_text() + "query.max-length=32000\n")
            roles[instance] = {
                "etc_dir": str(directory),
                "files": {path.relative_to(directory).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
                          for path in directory.rglob("*") if path.is_file()},
            }
        manifest = {"schema_version": 2, "roles": roles}
        path = root / "migrated.json"
        path.write_text(json.dumps(manifest))
        return path, manifest

    def stock_backend(self, *, unavailable_mount_at=None, migrated=False, on_launch=None):
        etc, data = self.write_cluster_inputs()
        migrated_path, migrated_manifest = self.migrated_inputs(etc) if migrated else (None, None)
        if migrated_manifest:
            etc = {instance: row["etc_dir"] for instance, row in migrated_manifest["roles"].items()}
        events, live, evidence = [], {}, {}
        test = self

        class Backend:
            timeout = 90

            def inspect(self, kind, identity, **_):
                if kind == "image":
                    return {"Id": "sha256:captured", "Config": {"Cmd": ["/bin/entry"]}}
                return live.get(identity)

            def command(self, args):
                if args[:3] == ["container", "rm", "--force"]:
                    events.append(("exit", args[3]))
                    del live[args[3]]
                    return ""
                name = args[args.index("--name") + 1]
                instance = name.removeprefix("cluster-")
                identity = str(len(events) + 1) * 64
                events.append(("launch", identity))
                test.assertIn("novarocks-host:host-gateway", args)
                test.assertIn(f"type=bind,src={etc[instance]},dst=/etc/trino,readonly", args)
                test.assertIn(f"type=tmpfs,tmpfs-mode=1777,dst={data[instance]}", args)
                test.assertNotIn("private-native-secret", json.dumps(args))
                env_file = Path(args[args.index("--env-file") + 1])
                test.assertEqual(env_file.stat().st_mode & 0o777, 0o600)
                private = dict(line.split("=", 1) for line in env_file.read_text().splitlines())
                test.assertEqual(private["NOVA_TRINO_NODE_ADDRESS"], name)
                test.assertEqual(private["NOVA_TRINO_DISCOVERY_URI"], "http://cluster-coordinator:18888")
                test.assertEqual(private["NOVAROCKS_ICEBERG_REST_URI"], "http://rest:8181")
                test.assertEqual(private["NOVAROCKS_ICEBERG_REST_MV_URI"], "http://rest-mv:8181")
                test.assertEqual(private["AWS_S3_ENDPOINT"], "http://minio:9000")
                test.assertEqual(private["AWS_S3_ACCESS_KEY_ID"], "private-key")
                test.assertEqual(private["AWS_S3_SECRET_ACCESS_KEY"], "private-secret")
                test.assertEqual("--publish" in args, instance == "coordinator")
                if instance == "coordinator":
                    test.assertIn("127.0.0.1::18888", args)
                evidence[instance] = env_file
                live[identity] = {
                    "Id": identity, "Image": "sha256:captured", "Name": "/" + name,
                    "NetworkSettings": {"Ports": {"18888/tcp": [{"HostIp": "127.0.0.1", "HostPort": "49154"}]}},
                    "Mounts": [
                        {"Type": "bind", "Source": etc[instance], "Destination": "/etc/trino",
                         "RW": instance == unavailable_mount_at},
                        {"Type": "tmpfs", "Destination": data[instance], "RW": True},
                    ],
                }
                if on_launch:
                    on_launch(instance, Path(etc[instance]))
                return identity

        return Backend(), events, live, evidence, migrated_path, migrated_manifest

    def test_stock_cluster_reuses_four_readonly_directories_and_private_network(self):
        backend, events, live, private_files, _, _ = self.stock_backend()
        path = self.root / "cluster.json"
        with patch.dict(os.environ, {}, clear=True):
            receipt = trino_run.start_cluster(self.env, "pin", "cluster", path, backend)
        self.assertEqual(len(live), 4)
        self.assertEqual(receipt["coordinator_host_port"], 49154)
        self.assertEqual(receipt["coordinator_port"], 18888)
        self.assertTrue(receipt["started"])
        self.assertNotIn("migrated_role_manifest", receipt)
        self.assertTrue(all(row["etc_read_only"] for row in receipt["instances"].values()))
        self.assertFalse(any(path.exists() for path in private_files.values()))
        self.assertNotIn("private-secret", path.read_text())
        self.assertTrue(trino_run.settle_cluster(backend, receipt))
        self.assertFalse(live)
        self.assertEqual([identity for event, identity in events if event == "exit"],
                         [identity for event, identity in reversed(events) if event == "launch"])

    def test_stock_cluster_refuses_wrong_mount_and_waits_for_each_created_container(self):
        backend, events, live, _, _, _ = self.stock_backend(unavailable_mount_at="worker1")
        path = self.root / "cluster.json"
        with patch.dict(os.environ, {}, clear=True), self.assertRaisesRegex(
                trino_fixture.RuntimeFailure, "unexpected role mount"):
            trino_run.start_cluster(self.env, "pin", "cluster", path, backend)
        receipt = json.loads(path.read_text())
        self.assertEqual(events, [("launch", "1" * 64), ("launch", "2" * 64), ("launch", "3" * 64),
                                  ("exit", "3" * 64), ("exit", "2" * 64), ("exit", "1" * 64)])
        self.assertFalse(live)
        self.assertFalse(receipt["started"])
        self.assertTrue(receipt["instances"]["worker1"]["exited"])
        self.assertNotIn("container_id", receipt["instances"]["worker2"])

    def test_stock_cluster_uses_migrated_inputs_and_stops_by_exact_ids(self):
        backend, events, live, _, manifest_path, manifest = self.stock_backend(migrated=True)
        path = manifest_path.with_name("cluster.json")
        with (patch.dict(os.environ, {}, clear=True),
              patch.object(trino_run.runtime, "Docker", return_value=backend), patch("builtins.print")):
            self.assertEqual(trino_run.main(["start-cluster", "--env-file", str(self.env), "--image", "pin",
                "--name", "cluster", "--receipt", str(path), "--migrated-role-manifest", str(manifest_path)]), 0)
            receipt = json.loads(path.read_bytes())
            self.assertTrue(receipt["started"])
            self.assertEqual(receipt["migrated_role_manifest"], {
                "path": str(manifest_path), "sha256": hashlib.sha256(manifest_path.read_bytes()).hexdigest(),
            })
            for instance, row in receipt["instances"].items():
                expected = manifest["roles"][instance]
                self.assertEqual(row["etc_dir"], expected["etc_dir"])
                self.assertEqual(row["sha256"], trino_fixture.digest(expected["files"]))
                self.assertEqual(row["data_dir"], str(self.root / "data" / instance))
                self.assertEqual(row["installation_id"], instance)
                self.assertTrue(row["etc_read_only"])
            manifest_path.unlink()
            self.assertEqual(trino_run.main(["stop-cluster", "--env-file", str(self.env), "--receipt", str(path)]), 0)
        self.assertFalse(live)
        self.assertCountEqual([i for event, i in events if event == "exit"],
                              [i for event, i in events if event == "launch"])

    def test_migrated_cluster_rejects_nonregular_role_files_before_alternate_inputs(self):
        etc, _ = self.write_cluster_inputs()
        alternate, _ = self.migrated_inputs(etc)
        (Path(etc["worker2"]) / "unexpected").symlink_to(Path(etc["worker2"]) / "config.properties")
        backend = Mock()
        path = alternate.with_name("cluster.json")
        with patch.dict(os.environ, {}, clear=True), self.assertRaisesRegex(
                trino_fixture.RuntimeFailure, "non-regular input"):
            trino_run.start_cluster(self.env, "pin", "cluster", path, backend, migrated_role_manifest=alternate)
        self.assertFalse(path.exists())
        self.assertEqual(backend.mock_calls, [])

    def test_migrated_cluster_rejects_invalid_paths_and_manifests_before_docker(self):
        etc, _ = self.write_cluster_inputs()
        alternate, valid = self.migrated_inputs(etc)
        original_json = alternate.read_text()
        path = alternate.with_name("cluster.json")
        fe = Path(valid["roles"]["coordinator"]["etc_dir"])
        fe_file = fe / "config.properties"
        old_content = fe_file.read_bytes()
        backend = Mock()

        def rejects(pattern, manifest_path=alternate):
            with patch.dict(os.environ, {}, clear=True), self.assertRaisesRegex(
                    trino_fixture.RuntimeFailure, pattern):
                trino_run.start_cluster(self.env, "pin", "cluster", path, backend,
                                        migrated_role_manifest=manifest_path)
            self.assertFalse(path.exists())
            self.assertEqual(backend.mock_calls, [])

        fe_file.write_bytes(b"wrong")
        rejects("inventory or hashes")
        fe_file.write_bytes(old_content)
        extra = fe / "extra.properties"
        extra.touch()
        rejects("file inventory")
        extra.unlink()
        extra.symlink_to(fe_file)
        rejects("non-regular input")
        extra.unlink()
        extra.mkdir()
        scandir = os.scandir

        def refuse_subdirectory(directory):
            if Path(directory) == extra:
                raise PermissionError("fixture rejected directory read")
            return scandir(directory)

        with patch.object(os, "scandir", side_effect=refuse_subdirectory):
            rejects("input became unreadable")
        extra.rmdir()
        alias = alternate.with_name("manifest-link.json")
        alias.symlink_to(alternate)
        rejects("canonical under", alias)
        outside = self.root / "outside.json"
        outside.write_text(original_json)
        rejects("canonical under", outside)
        rejects("canonical under", str(alternate.parent) + "/./migrated.json")
        alternate.write_text(original_json.replace('"schema_version": 2', '"schema_version": 2, "schema_version": 2'))
        rejects("unreadable migrated")
        alternate.write_text(original_json.replace('"schema_version": 2', '"schema_version": 1'))
        rejects("requires schema 2")
        row = valid["roles"]["coordinator"]
        node = fe / "node.properties"
        node.write_text("node.id=wrong\n")
        row["files"]["node.properties"] = hashlib.sha256(node.read_bytes()).hexdigest()
        alternate.write_text(json.dumps(valid))
        rejects("node.properties differs")
        valid = json.loads(original_json)
        node.write_bytes((Path(etc["coordinator"]) / "node.properties").read_bytes())
        valid["roles"]["worker0"]["etc_dir"] = str(fe)
        alternate.write_text(json.dumps(valid))
        rejects("disjoint bind sources")
        valid = json.loads(original_json)
        del valid["roles"]["worker2"]
        alternate.write_text(json.dumps(valid))
        rejects("four exact roles")

    def test_migrated_cluster_rejects_invalid_time_limit_before_docker(self):
        etc, _ = self.write_cluster_inputs()
        alternate, _ = self.migrated_inputs(etc)
        backend = Mock()
        with patch.dict(os.environ, {}, clear=True), self.assertRaisesRegex(
                trino_fixture.RuntimeFailure, "positive time limit"):
            trino_run.start_cluster(self.env, "pin", "cluster", alternate.with_name("cluster.json"), backend,
                                    migrated_role_manifest=alternate, remaining=-1)
        self.assertEqual(backend.mock_calls, [])

    def test_migrated_cluster_settles_owned_ids_when_inputs_change_during_start(self):
        def mutate(instance, etc):
            if instance == "worker0":
                (etc / "config.properties").write_text("changed during start")
        backend, events, live, _, manifest_path, _ = self.stock_backend(migrated=True, on_launch=mutate)
        path = manifest_path.with_name("cluster.json")
        with patch.dict(os.environ, {}, clear=True), self.assertRaisesRegex(
                trino_fixture.RuntimeFailure, "inventory or hashes"):
            trino_run.start_cluster(self.env, "pin", "cluster", path, backend, migrated_role_manifest=manifest_path)
        self.assertFalse(live)
        self.assertEqual(events, [("launch", "1" * 64), ("launch", "2" * 64),
                                  ("exit", "2" * 64), ("exit", "1" * 64)])
        self.assertFalse(json.loads(path.read_bytes())["started"])


def envfile_exists(args):
    return Path(args[args.index("--env-file")+1]).exists()

if __name__=="__main__": unittest.main()
