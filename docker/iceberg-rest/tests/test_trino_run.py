# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file for additional
# information. Licensed under the Apache License, Version 2.0.
"""Hermetic binding checks; actual Trino execution belongs to P08."""
import json
import hashlib
import os
import shutil
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import fixture_run
import fixture_runtime
import trino_run

class TrinoTests(unittest.TestCase):
    def setUp(self):
        sweep = patch.object(fixture_run, "startup_sweep", return_value={"complete": True})
        self.sweep = sweep.start()
        self.addCleanup(sweep.stop)
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.env = self.root / "env.sh"
        self.env.write_text("export NOVA_ENV_ID=worktree\nexport NOVAROCKS_SPARK_REST_URI=http://rest:8181\nexport NOVA_ENV_REST_WAREHOUSE_URI=s3://novarocks/worktree/rest\nexport AWS_S3_ACCESS_KEY_ID=private-key\nexport AWS_S3_SECRET_ACCESS_KEY=private-secret\n")
        self.manifest = {"ready":True, "shared_docker":True,"runtime":{"machine":{"id":"exact-machine","control_root":"/owned/machine","daemon_id":"exact-daemon","version":"exact-version","generation":"exact-generation", "config":{"minio_volume":"exact-volume"},"server_warehouses":{"rest":"s3://warehouse/machine/rest","rest-mv":"s3://warehouse/machine/rest-mv"},
            "network":"captured-machine-network", "policy":{"max_run_seconds":86400,
            "cleanup_grace_seconds":300,"scratch_ttl_seconds":604800}}}}
        (self.root / "manifest.json").write_text(json.dumps(self.manifest))

    def test_start_binds_exact_network_image_argv_and_original_deadline(self):
        calls=[]
        image={"Id":"sha256:captured", "Config":{"Entrypoint":["/bin/original", "two words"], "Cmd":["$(literal)"]}}
        class Backend:
            timeout=90
            def inspect(inner,kind,identity,**kwargs):
                return image if kind=="image" else {"Id":"c"*64,"Image":image["Id"]}
            def command(inner,args):
                self.sweep.assert_called_once()
                calls.append(args)
                envfile=Path(args[args.index("--env-file")+1])
                self.assertEqual(envfile.stat().st_mode & 0o777,0o600)
                settings = envfile.read_text()
                self.assertIn("private-secret", settings)
                self.assertIn("NOVA_TRINO_REST_URI=http://rest:8181\n", settings)
                self.assertIn("NOVA_TRINO_REST_WAREHOUSE=s3://novarocks/worktree/rest\n", settings)
                return "c"*64
        with patch.dict(os.environ,{},clear=True):
            context=fixture_run.admit(self.env)[2].as_dict()
            os.environ["NOVA_FIXTURE_RUN_CONTEXT"]=json.dumps(context)
            result=trino_run.start(self.env,"local-pin","unique-run",self.root,Backend())
        args=calls[0]
        self.assertEqual(result,"c"*64)
        self.assertEqual(args[args.index("--network")+1],"captured-machine-network")
        self.assertEqual(args[args.index("--pull")+1],"never")
        self.assertEqual(args[-3:],["/bin/original","two words","$(literal)"])
        self.assertIn("nr_end=" + str(context["deadline_unix_ms"]//1000), "\n".join(args))
        self.assertNotIn("private-secret",json.dumps(args))
        self.assertFalse(envfile_exists(args))
        self.sweep.assert_called_once()
        self.assertEqual(self.sweep.call_args.kwargs["budget"].as_dict(), context)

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
            context = fixture_run.admit(self.env)[2].as_dict()
            os.environ["NOVA_FIXTURE_RUN_CONTEXT"] = json.dumps(context)
            trino_run.start(self.env, "pin", "unique", self.root, backend)

    def test_malformed_image_command_is_rejected(self):
        for command in ({"Entrypoint":"/bin/guess"},{"Entrypoint":[]},{"Cmd":[None]}):
            with self.subTest(command=command), self.assertRaises(fixture_runtime.RuntimeFailure):
                trino_run.image_command({"Config":command})

    def test_exec_rejects_replaced_identity_before_command(self):
        class Backend:
            def __init__(inner,**kwargs): pass
            def inspect(inner,*args,**kwargs): return {"Id":"replacement"}
        with patch.dict(os.environ,{},clear=True), patch.object(trino_run.runtime,"Docker",Backend), patch.object(fixture_run,"communicate") as run:
            with self.assertRaisesRegex(fixture_runtime.RuntimeFailure,"exact container"):
                trino_run.main(["exec","--env-file",str(self.env),"--container","c"*64,"--","true"])
            run.assert_not_called()
        self.sweep.assert_not_called()

    def test_stop_preserves_native_cleanup_failure(self):
        class Backend:
            def __init__(inner,**kwargs): pass
            def inspect(inner,*args,**kwargs): return {"Id":"c"*64}
            def command(inner,args):
                self.assertEqual(args,["container","rm","--force","c"*64])
                raise fixture_runtime.RuntimeFailure("DockerOperationFailed","native cleanup exit 13")
        with patch.dict(os.environ,{},clear=True):
            context=fixture_run.admit(self.env)[2].as_dict()
            os.environ["NOVA_FIXTURE_RUN_CONTEXT"]=json.dumps(context)
            with patch.object(trino_run.runtime,"Docker",Backend):
                with self.assertRaisesRegex(fixture_runtime.RuntimeFailure,"native cleanup exit 13"):
                    trino_run.main(["stop","--env-file",str(self.env),"--container","c"*64])
        self.sweep.assert_not_called()

    def test_failed_start_settles_only_returned_full_id(self):
        calls=[]
        class Backend:
            timeout=90
            count=0
            def inspect(inner,kind,identity,**kwargs):
                if kind=="image": return {"Id":"sha256:captured","Config":{"Cmd":["/bin/entry"]}}
                inner.count+=1
                return {"Id":identity,"Image":"wrong"} if inner.count==1 else None
            def command(inner,args):
                calls.append(args)
                return "c"*64
        with patch.dict(os.environ,{},clear=True),self.assertRaisesRegex(fixture_runtime.RuntimeFailure,"captured image"):
            trino_run.start(self.env,"pin","unique",self.root,Backend())
        self.assertEqual(calls[-1],["container","rm","--force","c"*64])

    def publish_cluster_inputs(self):
        root = self.root.resolve()
        hashes, etc, data, endpoints = {}, {}, {}, {}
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
                hashes[str(path.relative_to(root))] = hashlib.sha256(body).hexdigest()
            etc[instance] = str(place)
            data[instance] = str(root / "data" / instance)
            endpoints[instance] = {"installation_id": instance}
        self.manifest["novarocks"] = {
            "role_etc_dirs": etc, "role_data_dirs": data, "role_endpoints": endpoints,
        }
        (root / "files.json").write_text(json.dumps(hashes))
        (root / "manifest.json").write_text(json.dumps(self.manifest))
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
        etc, data = self.publish_cluster_inputs()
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
        self.assertTrue(trino_run.settle_cluster(backend, None, receipt))
        self.assertFalse(live)
        self.assertEqual([identity for event, identity in events if event == "exit"],
                         [identity for event, identity in reversed(events) if event == "launch"])

    def test_stock_cluster_refuses_wrong_mount_and_waits_for_each_created_container(self):
        backend, events, live, _, _, _ = self.stock_backend(unavailable_mount_at="worker1")
        path = self.root / "cluster.json"
        with patch.dict(os.environ, {}, clear=True), self.assertRaisesRegex(
                fixture_runtime.RuntimeFailure, "unexpected role mount"):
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
                self.assertEqual(row["sha256"], fixture_runtime.digest(expected["files"]))
                self.assertEqual(row["data_dir"], self.manifest["novarocks"]["role_data_dirs"][instance])
                self.assertEqual(row["installation_id"], instance)
                self.assertTrue(row["etc_read_only"])
            manifest_path.unlink()
            self.assertEqual(trino_run.main(["stop-cluster", "--env-file", str(self.env), "--receipt", str(path)]), 0)
        self.assertFalse(live)
        self.assertCountEqual([i for event, i in events if event == "exit"],
                              [i for event, i in events if event == "launch"])

    def test_migrated_cluster_rejects_changed_publication_before_alternate_inputs(self):
        etc, _ = self.publish_cluster_inputs()
        alternate, _ = self.migrated_inputs(etc)
        (Path(etc["worker2"]) / "config.properties").write_text("changed")
        backend = Mock()
        path = alternate.with_name("cluster.json")
        with patch.dict(os.environ, {}, clear=True), self.assertRaisesRegex(
                fixture_runtime.RuntimeFailure, "IncompletePublication"):
            trino_run.start_cluster(self.env, "pin", "cluster", path, backend, migrated_role_manifest=alternate)
        self.assertFalse(path.exists())
        self.sweep.assert_not_called()
        self.assertEqual(backend.mock_calls, [])

    def test_migrated_cluster_rejects_invalid_paths_and_manifests_before_docker(self):
        etc, _ = self.publish_cluster_inputs()
        alternate, valid = self.migrated_inputs(etc)
        original_json = alternate.read_text()
        path = alternate.with_name("cluster.json")
        fe = Path(valid["roles"]["coordinator"]["etc_dir"])
        fe_file = fe / "config.properties"
        old_content = fe_file.read_bytes()
        backend = Mock()

        def rejects(pattern, manifest_path=alternate):
            with patch.dict(os.environ, {}, clear=True), self.assertRaisesRegex(
                    fixture_runtime.RuntimeFailure, pattern):
                trino_run.start_cluster(self.env, "pin", "cluster", path, backend,
                                        migrated_role_manifest=manifest_path)
            self.assertFalse(path.exists())
            self.sweep.assert_not_called()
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
        rejects("canonical under", self.root.resolve() / "files.json")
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

    def test_migrated_cluster_requires_original_admitted_deadline(self):
        etc, _ = self.publish_cluster_inputs()
        alternate, _ = self.migrated_inputs(etc)
        self.manifest["runtime"]["catalog"] = self.manifest["runtime"].pop("machine")
        (self.root / "manifest.json").write_text(json.dumps(self.manifest))
        backend = Mock()
        with patch.dict(os.environ, {}, clear=True), self.assertRaisesRegex(
                fixture_runtime.RuntimeFailure, "bounded fixture run"):
            trino_run.start_cluster(self.env, "pin", "cluster", alternate.with_name("cluster.json"), backend,
                                    migrated_role_manifest=alternate)
        self.sweep.assert_not_called()
        self.assertEqual(backend.mock_calls, [])

    def test_migrated_cluster_settles_owned_ids_when_inputs_change_during_start(self):
        def mutate(instance, etc):
            if instance == "worker0":
                (etc / "config.properties").write_text("changed during start")
        backend, events, live, _, manifest_path, _ = self.stock_backend(migrated=True, on_launch=mutate)
        path = manifest_path.with_name("cluster.json")
        with patch.dict(os.environ, {}, clear=True), self.assertRaisesRegex(
                fixture_runtime.RuntimeFailure, "inventory or hashes"):
            trino_run.start_cluster(self.env, "pin", "cluster", path, backend, migrated_role_manifest=manifest_path)
        self.assertFalse(live)
        self.assertEqual(events, [("launch", "1" * 64), ("launch", "2" * 64),
                                  ("exit", "2" * 64), ("exit", "1" * 64)])
        self.assertFalse(json.loads(path.read_bytes())["started"])


def envfile_exists(args):
    return Path(args[args.index("--env-file")+1]).exists()

if __name__=="__main__": unittest.main()
