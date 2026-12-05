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

"""Machine authority tests; Docker effects are observed independently."""
import copy
import io
import json
from pathlib import Path
import sys
import tempfile
import socket
import threading
import time
from types import SimpleNamespace
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import fixture_runtime as runtime
import machine_runtime as machine


def bom():
    return {"schema": 2, "platform": "linux/arm64", "lock_sha256": "locked-inputs", "images": {
        n: {"alias": n, "image_id": "sha256:" + n, "manifest_digest": "sha256:" + n, "platform": "linux/arm64"}
        for n in ("iceberg-rest",)}, "derived_images": {
        n: {"alias": n + ":current", "image_id": "sha256:" + n,
            "definition_sha256": "definition-" + n, "platform": "linux/arm64"}
        for n in ("minio", "minio-mc", "iceberg-spark", "rest-mv")}}


class Backend:
    def __init__(self, root=None):
        self.events, self.version, self.online = [], None, False
        self.occupied, self.failure, self.counter = False, None, 0
        self.volumes = {}
        self.catalog_present = False

    labels = staticmethod(machine.MachineDocker.labels)
    minio_volume_identity = machine.MachineDocker.minio_volume_identity
    validate_minio_volume = machine.MachineDocker.validate_minio_volume
    ensure_minio_volume = machine.MachineDocker.ensure_minio_volume
    prepare_minio_volume = machine.MachineDocker.prepare_minio_volume
    ensure_authority_volume = machine.MachineDocker.ensure_authority_volume

    def inspect(self, kind, name, **kwargs):
        assert kind == "volume"
        return copy.deepcopy(self.volumes.get(name))

    def command(self, args):
        assert args[:2] == ["volume", "create"]
        labels = dict(value.split("=", 1) for index, value in enumerate(args)
                      if index > 0 and args[index - 1] == "--label")
        self.volumes.setdefault(args[-1], dict(Name=args[-1], CreatedAt="2026-10-21T01:00:00Z",
            Driver="local", Scope="local", Options=None, Labels=labels))
        return args[-1]

    def daemon_id(self):
        return "local-daemon"

    def unsettled_operations(self, base, *, deadline=None):
        return []

    def settle_operations(self, base, *, inventory_deadline=None):
        pass

    def image_id(self, reference):
        return reference if reference.startswith("sha256:") else "sha256:" + reference

    def healthy(self, record):
        return self.online and self.version == record["version"] and self.failure != "health"

    def validate_absent(self, record):
        if self.occupied:
            raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "fixed project exists")

    def ensure_machine(self, record, previous=None):
        self.validate_minio_volume(record)
        self.events.append("ensure")
        if self.failure == "ensure":
            raise runtime.RuntimeFailure("PortUnavailable", "occupied port")
        self.occupied = self.online = True
        self.catalog_present = True
        self.version = record["version"]
        self.counter += 1
        record["containers"] = {s: f"container-{s}-{self.counter}" for s in record["required_services"]}
        record["network_id"] = "fixed-network-id"

    def stop_writers(self, record):
        self.events.append("stop-writers")

    def rotate_root(self, record, previous):
        self.events.append("rotate-root")
        assert self.online

    def assert_old_root_revoked(self, previous):
        self.events.append("verify-fence")
        if self.failure == "fence":
            raise runtime.RuntimeFailure("CredentialFenceUnconfirmed", "old access still works")

    def remove_rest_state(self, record):
        self.events.append("remove-rest-state")
        if self.failure == "remove-rest-state":
            raise runtime.RuntimeFailure("DockerOperationTimeout", "catalog removal outcome is unknown")
        self.catalog_present = False
        return self.rest_state_barrier(record)

    def rest_state_barrier(self, record):
        self.events.append("verify-catalog-absence")
        if self.catalog_present or self.failure == "catalog-absence":
            raise runtime.RuntimeFailure("CatalogRemovalUnconfirmed", "catalog absence is unconfirmed")
        return dict(schema=1, daemon_id=record["daemon_id"], generation=record["generation"],
                    volumes=[machine.PROJECT + "_" + s + "-catalog" for s in ("rest", "rest-mv")],
                    complete=True)

    def validate_resources(self, record):
        self.events.append("validate")

    def connect(self, record, container, alias):
        self.events.append(("connect", container, alias))

    def own_network(self, record):
        return {"Id": "fixed-network-id"}

    def disconnect(self, record, container):
        self.events.append(("disconnect", container))


class DerivedObjectStoreInputTests(unittest.TestCase):
    def test_object_store_uses_creation_outputs_without_environment_inspection(self):
        backend = Backend()
        with mock.patch.object(backend, 'image_id', side_effect=AssertionError('image scan')):
            images, facts = machine.input_facts(bom(), backend)
        self.assertEqual(images['minio']['image_id'], 'sha256:minio')
        self.assertEqual(images['mc']['image_id'], 'sha256:minio-mc')
        self.assertEqual(images['mc-init'], images['mc'])
        self.assertEqual(facts['minio'], 'sha256:minio')

    def test_object_store_creation_requires_actual_outputs_not_definition_proofs(self):
        for name in ('minio', 'minio-mc'):
            supplied = bom()
            supplied['derived_images'][name].pop('definition_sha256')
            machine.input_facts(supplied, Backend())
            supplied['derived_images'][name].pop('image_id')
            with self.assertRaisesRegex(runtime.RuntimeFailure, 'FixtureBuildFailed'):
                machine.input_facts(supplied, Backend())


class SupervisionPrerequisiteTests(unittest.TestCase):
    def assert_blocked_before_effects(self, prerequisite):
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory) / "not-created"
            with prerequisite, \
                    mock.patch.object(runtime.Docker, "command") as command, \
                    mock.patch.object(machine.subprocess, "Popen") as spawn, \
                    mock.patch.object(runtime, "atomic_json") as journal, \
                    mock.patch("sys.stderr"):
                self.assertEqual(machine.main(["--root", str(state), "status"]), 75)
                with self.assertRaisesRegex(runtime.RuntimeFailure, "FixturePrerequisiteMissing"):
                    machine.MachineDocker()
                command.assert_not_called()
                spawn.assert_not_called()
                journal.assert_not_called()
            self.assertFalse(state.exists())

    def test_old_python_rejects_before_docker_or_journal_creation(self):
        self.assert_blocked_before_effects(mock.patch.object(machine.sys, "version_info", (3, 9, 6)))

    def test_missing_native_wait_capability_rejects_before_docker_or_journal_creation(self):
        for name in ("waitid", "killpg", "WNOWAIT", "WEXITED", "WNOHANG", "P_PID"):
            with self.subTest(capability=name):
                self.assert_blocked_before_effects(mock.patch.object(machine.os, name, None))

    def test_unsupported_platform_or_clock_rejects_before_docker_or_journal_creation(self):
        self.assert_blocked_before_effects(mock.patch.object(machine.sys, "platform", "unsupported"))
        for monotonic, adjustable in ((False, False), (True, True)):
            self.assert_blocked_before_effects(mock.patch.object(machine.time, "get_clock_info",
                return_value=SimpleNamespace(monotonic=monotonic, adjustable=adjustable)))

    def test_missing_native_group_observation_rejects_before_docker_or_journal_creation(self):
        if machine.sys.platform == "darwin":
            import ctypes
            prerequisite = mock.patch.object(ctypes, "CDLL", return_value=SimpleNamespace())
        else:
            prerequisite = mock.patch.object(machine.Path, "is_file", return_value=False)
        self.assert_blocked_before_effects(prerequisite)

    def test_fake_backend_does_not_require_native_supervision(self):
        with tempfile.TemporaryDirectory() as directory, \
                mock.patch.object(machine.sys, "version_info", (3, 9, 6)), \
                mock.patch.object(machine.os, "waitid", None):
            backend = Backend()
            owner = machine.MachineOwner(directory, backend=backend, sweeper_factory=Sweeper)
            self.assertEqual(owner.activate(owner.required_definition({}, bom()))["phase"], "ready")


class McTimeoutClassificationTests(unittest.TestCase):
    def invoke(self, changes=None, output="NOVA_SCRATCH_MC_EXIT=0\n", *, absent_stdout=False):
        with tempfile.TemporaryDirectory() as directory:
            backend = machine.MachineDocker()
            backend.maintenance_fd = 42
            record = dict(kind="machine", namespace="owned", control_root=directory,
                version="v", generation="g", network="owned-network",
                compose_file=str(Path(directory) / "compose.yml"),
                credentials={"access_key":"key", "secret_key":"secret"},
                images={"mc":{"image_id":"sha256:mc"}})
            def supervise(journal, request, timeout):
                fact = runtime.read_json(journal)
                fact.update(phase="settled", create_dispatched=True, container_id="exact-owned-id",
                    container_absent=True, group_exit_confirmed=True, group_exit_observed=True,
                    leader_waited=True, command_exit=0, timed_out=False, command_succeeded=True)
                fact.update(changes or {})
                if not absent_stdout:
                    if isinstance(output, bytes):
                        journal.with_suffix(".stdout").write_bytes(output)
                    else:
                        journal.with_suffix(".stdout").write_text(output)
                return fact
            with mock.patch.object(backend, "_supervise", side_effect=supervise):
                return backend.run_mc(record, "private MC script")

    def test_success_returns_original_output_and_native_nonzero_stays_failure(self):
        self.assertEqual(self.invoke(), "NOVA_SCRATCH_MC_EXIT=0\n")
        with self.assertRaisesRegex(runtime.RuntimeFailure, "DockerOperationFailed"):
            self.invoke({"command_succeeded":False, "command_exit":17})

    def test_confirmed_cleaned_timeout_preserves_private_native_output(self):
        output = "private-native-SECRET\nNOVA_SCRATCH_MC_EXIT=17\n"
        with self.assertRaises(runtime.RuntimeFailure) as caught:
            self.invoke({"command_succeeded":False, "timed_out":True}, output)
        self.assertEqual(caught.exception.code, "DockerOperationTimeout")
        self.assertEqual(caught.exception.stdout, output)
        self.assertNotIn("SECRET", str(caught.exception))
        with self.assertRaises(runtime.RuntimeFailure) as caught:
            self.invoke({"command_succeeded":False, "timed_out":True,
                         "create_dispatched":False}, absent_stdout=True)
        self.assertEqual(caught.exception.code, "DockerOperationTimeout")
        self.assertIsNone(caught.exception.stdout)

    def test_missing_started_output_or_unreadable_native_bytes_stays_failure(self):
        changes = {"command_succeeded":False, "timed_out":True, "start_dispatched":True}
        with self.assertRaisesRegex(runtime.RuntimeFailure, "DockerOperationFailed"):
            self.invoke(changes, absent_stdout=True)
        with self.assertRaisesRegex(runtime.RuntimeFailure, "DockerOperationFailed"):
            self.invoke(changes, b"\xff\x80")

    def test_unknown_cleanup_or_observation_or_cancellation_is_never_typed_timeout(self):
        for field, value in (("phase","cleanup-failed"), ("container_absent",False),
                ("container_name","foreign"), ("container_id",None), ("group_exit_confirmed",False),
                ("group_exit_observed",False), ("leader_waited",False), ("interrupted",True),
                ("error","ContainerCleanupFailed"), ("group_observation_error","OSError"),
                ("leader_observation_error","OSError"), ("command_exit",17), ("create_exit",17)):
            with self.subTest(field=field), self.assertRaises(runtime.RuntimeFailure) as caught:
                self.invoke({"command_succeeded":False, "timed_out":True, field:value})
            self.assertEqual(caught.exception.code, "DockerOperationFailed")


class ReadonlyControlTimeoutTests(unittest.TestCase):
    def invoke(self, changes=None, *, args=None, stdout='{"Id":"observed"}', stderr="", undispatched=False,
               missing_output=False):
        with tempfile.TemporaryDirectory() as directory:
            backend = machine.MachineDocker()
            backend.maintenance_fd = 42
            backend.maintenance_base = Path(directory) / "machine-test"
            def supervise(journal, request, timeout):
                fact = runtime.read_json(journal)
                fact.update(phase="settled", command_dispatched=not undispatched, command_exit=124 if undispatched else 0,
                    timed_out=True, interrupted=False, command_succeeded=False)
                if not undispatched:
                    fact.update(cli_pid=12345, group_exit_confirmed=True, group_exit_observed=True, leader_waited=True)
                fact.update(changes or {})
                if not missing_output:
                    output = journal.with_suffix(".stdout")
                    output.write_bytes(stdout if isinstance(stdout, bytes) else stdout.encode())
                    Path(str(output) + ".stderr").write_text(stderr)
                return fact
            with mock.patch.object(backend, "_supervise", side_effect=supervise):
                try:
                    backend.command(args or ["container", "inspect", "owned-id", "--format", "{{json .}}"])
                except runtime.RuntimeFailure as error:
                    return error
            self.fail("deadline command unexpectedly succeeded")

    def test_undispatched_readonly_deadline_and_reaped_readonly_exit_carry_private_evidence(self):
        for kwargs in ({"undispatched":True,"missing_output":True}, {}, {"changes":{"command_exit":-machine.signal.SIGTERM}}):
            with self.subTest(kwargs=kwargs):
                error = self.invoke(**kwargs)
                self.assertEqual(error.code, "DockerOperationTimeout", "ordinary commands retain their failure")
                self.assertIs(error.readonly_deadline_settled, True)

    def test_mutating_command_never_has_readonly_deferral_evidence(self):
        error = self.invoke(args=["container", "rm", "owned-id"])
        self.assertEqual(error.code, "DockerOperationTimeout")
        self.assertIs(error.readonly_deadline_settled, False)

    def test_failed_cleanup_unknown_group_wrong_identity_or_native_failure_is_not_deferrable(self):
        for field,value in (("phase","cleanup-failed"),("mutating",True),("interrupted",True),
                ("group_exit_confirmed",False),("group_exit_observed",False),("leader_waited",False),
                ("cli_pid",None),("control_root","another-root"),("machine","another-machine"),
                ("error","ContainerCleanupFailed"),("cleanup_error","OSError"),
                ("group_observation_error","OSError"),("leader_observation_error","OSError"),
                ("command_exit",17),("command_exit",False),("command_dispatched",None)):
            with self.subTest(field=field,value=value):
                self.assertIs(self.invoke({field:value}).readonly_deadline_settled, False)

    def test_invalid_or_missing_native_output_and_error_stderr_are_not_deferrable(self):
        for kwargs in ({"stdout":"invalid JSON"},{"stdout":"[]"},{"stdout":b"\xff"},
                {"missing_output":True},{"stderr":"Error response from daemon: denied"},
                {"undispatched":True,"stdout":"unexpected dispatched output"},
                {"undispatched":True,"missing_output":True,"changes":{"cli_pid":12345}}):
            with self.subTest(kwargs=kwargs):
                self.assertIs(self.invoke(**kwargs).readonly_deadline_settled, False)


class FailedReadonlyObservationRecoveryTests(unittest.TestCase):
    def fixture(self, directory):
        directory = str(Path(directory).resolve())
        backend = machine.MachineDocker()
        daemon = "test-daemon"
        base = Path(directory) / ("machine-" + runtime.digest(daemon)[:16])
        path = base / "operations" / ("control-" + "a" * 32 + ".json")
        state = dict(schema=machine.PROTOCOL, kind="machine", id=base.name, daemon_id=daemon,
                     control_root=directory, project=machine.PROJECT,
                     required_services=["minio", "mc-init", "rest", "rest-mv", "spark"])
        fact = dict(schema=1, kind="control", phase="cleanup-failed", error="PermissionError",
                    control_root=directory, machine=base.name, mutating=False,
                    command_dispatched=True, cli_pid=12345, group_exit_confirmed=False)
        request = dict(operation="control", deadline_monotonic=1234.5, environment={"PATH": "/usr/bin"},
                       args=["ps", "-a", "--filter", "label=com.docker.compose.project=" + machine.PROJECT,
                             "--filter", "label=com.docker.compose.service=rest-mv", "--format", "{{.ID}}"])
        for name, value in ((base / "state.json", state), (path, fact), (path.with_suffix(".request"), request)):
            runtime.atomic_json(name, value)
        backend.maintenance_fd, backend.maintenance_base = 123, base
        return backend, base, path, fact, request

    def test_explicit_settlement_preserves_failure_and_unknown_exit(self):
        with tempfile.TemporaryDirectory() as directory:
            backend, base, path, fact, request = self.fixture(directory)
            self.assertEqual(backend.unsettled_operations(base), [(path, fact)])
            with mock.patch.object(backend, "command", side_effect=AssertionError("no new Docker command")):
                self.assertTrue(backend.reconcile_failed_readonly_control(path, runtime.read_json(path), base))
            result = runtime.read_json(path)
            self.assertEqual({k: v for k, v in result.items() if k != "observation_disposition"}, fact)
            self.assertNotIn("leader_waited", result)
            self.assertNotIn("group_exit_observed", result)
            self.assertEqual(result["observation_disposition"]["mutation_obligation"], "none")
            self.assertEqual(result["phase"], "cleanup-failed")
            self.assertEqual(backend.unsettled_operations(base), [])
            self.assertEqual(backend.unsettled_operations(base, include_disposed=True), [(path, result)])
            self.assertEqual(runtime.read_json(path.with_suffix(".request")), request)
            status = backend.failed_observation_status(base)
            self.assertEqual(status[0]["error"], "PermissionError")
            self.assertTrue(status[0]["disposition_valid"])

    def test_undisposed_readonly_requires_explicit_owner_lock(self):
        with tempfile.TemporaryDirectory() as directory:
            backend, base, path, fact, _ = self.fixture(directory)
            backend.maintenance_fd = None
            self.assertFalse(backend.reconcile_failed_readonly_control(path, fact, base))
            self.assertEqual(runtime.read_json(path), fact)
            self.assertEqual(len(backend.unsettled_operations(base)), 1)

    def test_mutation_or_forged_request_remains_blocked(self):
        mutations = ("mutating", "exec", "unknown-verb", "mutation-with-inspect-word", "foreign-machine")
        for mutation in mutations:
            with self.subTest(mutation=mutation), tempfile.TemporaryDirectory() as directory:
                backend, base, path, fact, request = self.fixture(directory)
                if mutation == "mutating": fact["mutating"] = True
                if mutation == "exec": request["args"] = ["exec", "container", "sh"]
                if mutation == "unknown-verb": request["args"] = ["unknown", "inspect", "container"]
                if mutation == "mutation-with-inspect-word": request["args"] = ["run", "inspect", "container"]
                if mutation == "foreign-machine": fact["machine"] = "machine-foreign"
                runtime.atomic_json(path, fact)
                runtime.atomic_json(path.with_suffix(".request"), request)
                self.assertFalse(backend.reconcile_failed_readonly_control(path, fact, base))
                self.assertEqual(runtime.read_json(path), fact)
                self.assertEqual(len(backend.unsettled_operations(base)), 1)

    def test_readonly_verbs_and_different_original_failure_shapes_are_preserved(self):
        cases = (["info", "--format", "{{.ID}}"], ["version"], ["inspect", "container"],
                 ["context", "show"], ["context", "inspect", "local"],
                 ["container", "inspect", "container"], ["image", "inspect", "image"],
                 ["network", "inspect", "network"], ["volume", "inspect", "volume"],
                 ["ps", "--all", "--format", "{{.ID}}"])
        for index, args in enumerate(cases):
            with self.subTest(args=args), tempfile.TemporaryDirectory() as directory:
                backend, base, path, fact, request = self.fixture(directory)
                fact.update(phase="command-unknown", error="ArbitraryOriginalFailure",
                            command_exit=1, leader_waited=True, group_exit_observed=True,
                            group_exit_confirmed=True, command_succeeded=False, timed_out=False)
                if index % 2:
                    fact.pop("error")
                    fact.pop("leader_waited")
                    fact.pop("group_exit_observed")
                request["args"] = args
                runtime.atomic_json(path, fact)
                runtime.atomic_json(path.with_suffix(".request"), request)
                self.assertTrue(backend.readonly_command(args))
                self.assertTrue(backend.reconcile_failed_readonly_control(path, fact, base))
                saved = runtime.read_json(path)
                self.assertEqual({k: v for k, v in saved.items() if k != "observation_disposition"}, fact)
                self.assertEqual(backend.unsettled_operations(base), [])
                self.assertTrue(backend.failed_observation_status(base)[0]["disposition_valid"])
                self.assertEqual(runtime.read_json(path.with_suffix(".request")), request)

    def test_copied_disposition_cannot_hide_changed_request_or_failure(self):
        for change in ("request", "failure"):
            with self.subTest(change=change), tempfile.TemporaryDirectory() as directory:
                backend, base, path, _, request = self.fixture(directory)
                self.assertTrue(backend.reconcile_failed_readonly_control(path, runtime.read_json(path), base))
                result = runtime.read_json(path)
                if change == "request":
                    request["args"] = ["rm", "-f", "container"]
                    runtime.atomic_json(path.with_suffix(".request"), request)
                else:
                    result["cli_pid"] += 1
                    runtime.atomic_json(path, result)
                self.assertEqual(len(backend.unsettled_operations(base)), 1)
                self.assertFalse(backend.failed_observation_status(base)[0]["disposition_valid"])


class ReadonlyObservationOwnerTests(unittest.TestCase):
    def fixture(self, directory):
        backend, base, path, fact, request = FailedReadonlyObservationRecoveryTests().fixture(directory)
        state = runtime.read_json(base / "state.json")
        state.update(phase="ready", credentials={"secret_key": "must-not-escape"})
        runtime.atomic_json(base / "state.json", state)
        owner = machine.MachineOwner(directory, backend=backend, daemon="test-daemon")
        return owner, backend, base, path, fact, request

    def test_exact_owner_resolution_is_idempotent_and_does_not_sweep(self):
        with tempfile.TemporaryDirectory() as directory:
            owner, backend, base, path, fact, request = self.fixture(directory)
            with mock.patch.object(backend, "daemon_id", return_value="test-daemon"), \
                    mock.patch.object(backend, "settle_operations", side_effect=AssertionError("no operation loop")), \
                    mock.patch.object(backend, "command", side_effect=AssertionError("no Docker mutation")):
                first = owner.resolve_readonly_observation(path)
                identity = backend._terminal_material(path)
                second = owner.resolve_readonly_observation(path)
                self.assertEqual(backend._terminal_material(path), identity)
            self.assertEqual(first, second)
            self.assertTrue(first["disposition_valid"])
            self.assertEqual(first["phase"], "cleanup-failed")
            self.assertFalse(first["original_completion"]["group_exit_confirmed"])
            self.assertNotIn("leader_waited", first["original_completion"])
            self.assertNotIn("must-not-escape", json.dumps(first))
            self.assertEqual(runtime.read_json(path.with_suffix(".request")), request)
            self.assertIsNone(getattr(backend, "operation_deadline", None))

    def test_mutation_foreign_path_or_daemon_is_rejected_without_rewrite(self):
        for kind in ("mutation", "foreign-path", "daemon"):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as directory:
                owner, backend, base, path, fact, _ = self.fixture(directory)
                if kind == "mutation":
                    fact["mutating"] = True
                    runtime.atomic_json(path, fact)
                before = path.read_bytes()
                target = path if kind != "foreign-path" else base.parent / "foreign" / path.name
                daemon = "foreign-daemon" if kind == "daemon" else "test-daemon"
                with mock.patch.object(backend, "daemon_id", return_value=daemon):
                    with self.assertRaises(runtime.RuntimeFailure): owner.resolve_readonly_observation(target)
                self.assertEqual(path.read_bytes(), before)

    def test_cli_dispatches_only_exact_journal_and_redacts_output(self):
        resolver = mock.Mock(return_value={"phase": "cleanup-failed", "error": "OriginalFailure",
                                          "credentials": {"secret_key": "must-not-escape"}})
        owner = SimpleNamespace(resolve_readonly_observation=resolver)
        target = Path("/exact/machine/operations/control.json")
        output = io.StringIO()
        with mock.patch.object(machine, "MachineOwner", return_value=owner), \
                mock.patch.object(runtime, "install_signal_handlers"), mock.patch.object(sys, "stdout", output):
            self.assertEqual(machine.main(["resolve-readonly-observation", "--journal", str(target)]), 0)
        resolver.assert_called_once_with(target)
        self.assertNotIn("must-not-escape", output.getvalue())
        self.assertEqual(json.loads(output.getvalue())["error"], "OriginalFailure")

    def test_cli_preserves_owner_refusal_as_error(self):
        owner = SimpleNamespace(resolve_readonly_observation=mock.Mock(side_effect=
            runtime.RuntimeFailure("MachineOperationUnconfirmed", "not a readonly request")))
        error = io.StringIO()
        with mock.patch.object(machine, "MachineOwner", return_value=owner), \
                mock.patch.object(runtime, "install_signal_handlers"), mock.patch.object(sys, "stderr", error):
            self.assertEqual(machine.main(["resolve-readonly-observation", "--journal", "/exact/control.json"]), 1)
        self.assertIn("MachineOperationUnconfirmed", error.getvalue())


class TerminalPortRecoveryTests(unittest.TestCase):
    def fixture(self, directory):
        base = Path(directory) / "machine-test"
        path = base / "operations/control-test.json"
        fact = dict(schema=1, kind="control", phase="command-unknown", mutating=True,
            command_dispatched=True, command_exit=1, timed_out=False, group_exit_observed=True,
            control_root=directory, machine=base.name, maintenance_generation="activation-g", maintenance_version="v")
        state = dict(phase="maintenance", generation="activation-g", version="v")
        runtime.atomic_json(base / "state.json", state)
        runtime.atomic_json(path, fact)
        runtime.atomic_json(path.with_suffix(".request"), {"args": ["compose", "-f", "saved.yml", "up", "-d"]})
        stderr = Path(str(path.with_suffix(".stdout")) + ".stderr")
        stderr.write_text("Error response from daemon: failed to set up container networking: driver failed programming external connectivity on endpoint owned: Bind for 127.0.0.1:28000 failed: port is already allocated\n")
        return machine.MachineDocker(), base, path, fact, state, stderr

    def test_native_terminal_port_failure_allows_same_intent_retry_after_exact_preflight(self):
        with tempfile.TemporaryDirectory() as directory:
            backend, base, path, fact, state, _ = self.fixture(directory)
            with mock.patch.object(backend, "activation_preflight") as preflight:
                backend.settle_operations(base)
                preflight.assert_called_once_with(state, None)
            result = runtime.read_json(path)
            self.assertEqual(result["phase"], "settled")
            self.assertFalse(result["command_succeeded"])
            self.assertEqual(result["terminal_failure"], "daemon-port-rejected")
            self.assertEqual(runtime.read_json(base / "state.json")["phase"], "maintenance")

    def test_timeout_transport_missing_group_or_different_intent_stays_unknown(self):
        for mutation in ("timeout", "transport", "group", "intent"):
            with self.subTest(mutation=mutation), tempfile.TemporaryDirectory() as directory:
                backend, base, path, fact, state, stderr = self.fixture(directory)
                if mutation == "timeout": fact["timed_out"] = True
                if mutation == "transport": stderr.write_text("Cannot connect to the Docker daemon; port is already allocated\n")
                if mutation == "group": fact["group_exit_observed"] = False
                if mutation == "intent": fact["maintenance_generation"] = "old-activation"
                runtime.atomic_json(path, fact)
                with mock.patch.object(backend, "activation_preflight") as preflight:
                    with self.assertRaisesRegex(runtime.RuntimeFailure, "MachineOperationUnconfirmed"):
                        backend.settle_operations(base)
                    preflight.assert_not_called()
                self.assertEqual(runtime.read_json(path)["phase"], "command-unknown")

    def test_native_rejection_cannot_bypass_foreign_resource_preflight(self):
        with tempfile.TemporaryDirectory() as directory:
            backend, base, path, _, _, _ = self.fixture(directory)
            with mock.patch.object(backend, "activation_preflight", side_effect=runtime.RuntimeFailure("RuntimeIdentityMismatch", "foreign service")):
                with self.assertRaisesRegex(runtime.RuntimeFailure, "RuntimeIdentityMismatch"):
                    backend.settle_operations(base)
            self.assertEqual(runtime.read_json(path)["phase"], "command-unknown")


class CredentialFenceTests(unittest.TestCase):
    def probe_output(self, output):
        backend = machine.MachineDocker()
        with mock.patch.object(backend, "run_mc", return_value=output) as run:
            backend.assert_old_root_revoked({"saved": "old private env"})
            script = run.call_args.args[1]
            self.assertNotIn("|| true", script)
            self.assertIn("nr_fence_exit=$?", script)

    def probe(self, value, native_exit=1):
        self.probe_output(json.dumps(value, indent=2) + f"\nNOVA_FIXTURE_FENCE_EXIT={native_exit}\n")

    @staticmethod
    def denial(code="InvalidAccessKeyId"):
        return {"status": "error", "error": {"cause": {"error": {"Code": code}}}}

    @staticmethod
    def summary():
        return {"status": "error", "error": {
            "message": "Unable to stat `prior/warehouse`.", "type": "fatal",
            "cause": {"message": "Object does not exist", "error": {}}}}

    def stream(self, values, native_exit=1):
        return "\n".join(json.dumps(value, indent=2) for value in values) + f"\nNOVA_FIXTURE_FENCE_EXIT={native_exit}\n"

    def test_indented_native_access_rejection_proves_fence(self):
        self.probe({"status": "error", "error": {"message": "stat failed", "cause": {
            "error": {"Code": "InvalidAccessKeyId", "Message": "The access key does not exist"}}}})

    def test_root_success_transport_failure_or_diagnostic_substring_is_not_a_fence(self):
        cases = [
            ({"status": "success"}, 0),
            ({"status": "error", "error": {"cause": {"error": {"Code": "AccessDenied"}}}}, 0),
            ({"status": "error", "error": {"message": "AccessDenied", "cause": {"error": {"Code": "ConnectionRefused"}}}}, 1),
            ({"status": "error", "error": {"message": "SignatureDoesNotMatch"}}, 1),
        ]
        for value, native_exit in cases:
            with self.subTest(value=value, native_exit=native_exit):
                with self.assertRaisesRegex(runtime.RuntimeFailure, "CredentialFenceUnconfirmed"):
                    self.probe(value, native_exit)

    def test_native_stat_denial_stream_and_exact_final_summary_prove_fence(self):
        # Native mc reports the S3 rejection, then stat's ObjectMissing summary.
        self.probe_output(self.stream([self.denial(), self.summary()]))
        self.probe_output(self.stream([self.denial(), self.denial("AccessDenied"), self.summary()]))
        self.probe_output(self.stream([self.denial(), self.denial("InvalidToken")]))

    def test_native_summary_cannot_prove_fence_or_hide_another_failure(self):
        cases = [
            [self.summary()],
            [self.summary(), self.denial()],
            [self.denial(), self.summary(), self.summary()],
            [self.denial(), {"status": "success"}, self.summary()],
            [self.denial(), self.denial("ConnectionRefused"), self.summary()],
            [self.denial(), self.denial("InternalError"), self.summary()],
            [self.denial(), self.denial("NoSuchBucket"), self.summary()],
            [self.denial(), {"status": "error", "error": {"type": "fatal", "message": "AccessDenied"}}],
        ]
        for values in cases:
            with self.subTest(values=values):
                with self.assertRaisesRegex(runtime.RuntimeFailure, "CredentialFenceUnconfirmed"):
                    self.probe_output(self.stream(values))

    def test_summary_requires_exact_target_cause_and_shape(self):
        for mutation in ("target", "cause", "native", "extra", "type"):
            summary = self.summary()
            if mutation == "target": summary["error"]["message"] = "Unable to stat `other/bucket`."
            if mutation == "cause": summary["error"]["cause"]["message"] = "Connection refused"
            if mutation == "native": summary["error"]["cause"]["error"]["Code"] = "InternalError"
            if mutation == "extra": summary["error"]["extra"] = "unknown"
            if mutation == "type": summary["error"]["type"] = "error"
            with self.subTest(mutation=mutation):
                with self.assertRaisesRegex(runtime.RuntimeFailure, "CredentialFenceUnconfirmed"):
                    self.probe_output(self.stream([self.denial(), summary]))

    def test_stream_requires_nonzero_native_footer_and_complete_unambiguous_json(self):
        valid = self.stream([self.denial(), self.summary()])
        body = valid[:valid.index("NOVA_FIXTURE_FENCE_EXIT=")]
        cases = [
            "NOVA_FIXTURE_FENCE_EXIT=1\n",
            body,
            self.stream([self.denial(), self.summary()], 0),
            body + "NOVA_FIXTURE_FENCE_EXIT=invalid\n",
            body + "NOVA_FIXTURE_FENCE_EXIT=256\n",
            valid + "unknown trailing diagnostic\n",
            json.dumps(self.denial()) + '\n{"status":"error"\nNOVA_FIXTURE_FENCE_EXIT=1\n',
            body + 'not JSON\nNOVA_FIXTURE_FENCE_EXIT=1\n',
            '{"status":"success","status":"error","error":{"code":"AccessDenied"}}\nNOVA_FIXTURE_FENCE_EXIT=1\n',
            '{"status":"error","error":{"code":"AccessDenied"},"unknown":NaN}\nNOVA_FIXTURE_FENCE_EXIT=1\n',
        ]
        for output in cases:
            with self.subTest(output=output):
                with self.assertRaisesRegex(runtime.RuntimeFailure, "CredentialFenceUnconfirmed"):
                    self.probe_output(output)

    def test_auth_code_cannot_hide_native_http_server_failure(self):
        for status in (500, 503, "403", True):
            denial = self.denial()
            denial["error"]["cause"]["error"]["StatusCode"] = status
            with self.subTest(status=status):
                with self.assertRaisesRegex(runtime.RuntimeFailure, "CredentialFenceUnconfirmed"):
                    self.probe_output(self.stream([denial, self.summary()]))



class SnapshotDeadlineTests(unittest.TestCase):
    def test_command_expiry_before_dispatch_retains_exact_readonly_fact(self):
        backend = machine.MachineDocker()
        backend.operation_deadline = 99.0
        backend.maintenance_fd = 42
        for args, readonly in ((["info"], True), (["container", "inspect", "owned"], True),
                               (["container", "rm", "owned"], False)):
            with self.subTest(args=args), \
                    mock.patch.object(machine.time, "monotonic", return_value=100.0), \
                    mock.patch.object(runtime.Docker, "command") as command, \
                    mock.patch.object(machine.subprocess, "Popen") as spawn, \
                    mock.patch.object(runtime, "atomic_json") as journal:
                with self.assertRaises(machine.MachineCommandDeadlineExpired) as caught:
                    backend.command(args)
                self.assertEqual(caught.exception.code, "RunBudgetExpired")
                self.assertIs(caught.exception.readonly_not_dispatched, readonly)
                command.assert_not_called()
                spawn.assert_not_called()
                journal.assert_not_called()

    def test_short_lock_deadline_does_not_shorten_validation_or_outer_run_clock(self):
        backend = Backend()
        with tempfile.TemporaryDirectory() as directory:
            owner = machine.MachineOwner(directory, backend=backend, daemon="local-daemon")
            owner._save(dict(schema=machine.PROTOCOL, daemon_id=owner.daemon_id,
                control_root=str(owner.root), phase="ready", version="v", generation="g"))
            now = [100.0]
            backend.operation_deadline = 107.0
            def healthy(state, *, deadline):
                self.assertEqual(deadline, 107.0)
                self.assertEqual(backend.operation_deadline, deadline)
                now[0] = 103.0
                return []
            with mock.patch.object(machine.time, "monotonic", side_effect=lambda: now[0]), \
                    mock.patch.object(backend, "unsettled_operations", side_effect=healthy), \
                    mock.patch.object(backend, "validate_minio_volume"):
                with owner.operation_snapshot(deadline=190.0, lock_deadline=102.0):
                    self.assertEqual(backend.operation_deadline, 107.0)
                    self.assertGreater(now[0], 102.0)
            self.assertEqual(backend.operation_deadline, 107.0)

    def test_validation_still_expires_at_original_outer_deadline_and_restores_it(self):
        backend = Backend()
        with tempfile.TemporaryDirectory() as directory:
            owner = machine.MachineOwner(directory, backend=backend, daemon="local-daemon")
            owner._save(dict(schema=machine.PROTOCOL, daemon_id=owner.daemon_id,
                control_root=str(owner.root), phase="ready", version="v", generation="g"))
            now = [100.0]
            backend.operation_deadline = 104.0
            def healthy(state, *, deadline):
                self.assertEqual(deadline, 104.0)
                self.assertEqual(backend.operation_deadline, deadline)
                now[0] = 104.0
                return []
            with mock.patch.object(machine.time, "monotonic", side_effect=lambda: now[0]), \
                    mock.patch.object(backend, "unsettled_operations", side_effect=healthy), \
                    mock.patch.object(backend, "validate_minio_volume"):
                with self.assertRaisesRegex(runtime.RuntimeFailure, "RunBudgetExpired"):
                    with owner.operation_snapshot(deadline=190.0, lock_deadline=102.0):
                        self.fail("expired outer run budget yielded readiness")
            self.assertEqual(backend.operation_deadline, 104.0)

    def test_snapshot_inventory_deadline_refuses_readiness_without_touching_operations(self):
        with tempfile.TemporaryDirectory() as directory:
            owner = machine.MachineOwner(directory, daemon="local-daemon")
            backend = owner.backend
            owner._save(dict(schema=machine.PROTOCOL, daemon_id=owner.daemon_id,
                control_root=str(owner.root), phase="ready", version="v", generation="g"))
            operations = owner.base / "operations"
            journal = operations / "pending.json"
            runtime.atomic_json(journal, {"schema": 1, "phase": "intent"})
            original = journal.read_bytes()
            now = [100.0]
            backend.operation_deadline = 107.0
            scandir = machine.os.scandir

            class SlowEntries:
                def __init__(self, entries):
                    self.entries = entries
                    self.calls = 0

                def __enter__(self):
                    return self

                def __exit__(self, *error):
                    self.entries.close()

                def __iter__(self):
                    return self

                def __next__(self):
                    self.calls += 1
                    if self.calls != 1:
                        raise AssertionError("inventory advanced after its deadline")
                    entry = next(self.entries)
                    now[0] = 107.0
                    return entry

            def slow_scandir(path):
                entries = scandir(path)
                if Path(path) == operations:
                    self.assertIsNotNone(backend.maintenance_fd)
                    return SlowEntries(entries)
                return entries

            read = runtime.read_json
            with mock.patch.object(machine.time, "monotonic", side_effect=lambda: now[0]), \
                    mock.patch.object(machine.os, "scandir", side_effect=slow_scandir), \
                    mock.patch.object(backend, "daemon_id", return_value=owner.daemon_id), \
                    mock.patch.object(runtime, "read_json", side_effect=read) as observe, \
                    mock.patch.object(runtime, "atomic_json") as write, \
                    mock.patch.object(backend, "command") as command, \
                    mock.patch.object(backend, "settle_operations") as settle:
                with self.assertRaisesRegex(runtime.RuntimeFailure, "RunBudgetExpired") as caught:
                    with owner.operation_snapshot(deadline=190.0, lock_deadline=102.0):
                        self.fail("incomplete inventory cannot yield readiness")
                self.assertIsInstance(caught.exception.__cause__, machine.SweepInventoryTimeout)
                self.assertEqual(observe.call_args_list, [mock.call(owner.base / "state.json")])
                write.assert_not_called()
                command.assert_not_called()
                settle.assert_not_called()
            self.assertEqual(journal.read_bytes(), original)
            self.assertEqual(backend.operation_deadline, 107.0)
            self.assertIsNone(backend.maintenance_fd)

    def test_expired_admitted_clock_precedes_daemon_probe(self):
        backend = Backend()
        with tempfile.TemporaryDirectory() as directory:
            owner = machine.MachineOwner(directory, backend=backend, daemon="local-daemon")
            with mock.patch.object(backend, "daemon_id") as probe:
                with self.assertRaisesRegex(runtime.RuntimeFailure, "RunBudgetExpired"):
                    with owner.operation_snapshot(deadline=time.monotonic() - 1):
                        self.fail("expired scope must not be entered")
                probe.assert_not_called()
            self.assertIsNone(backend.operation_deadline)

    def test_slow_health_headers_cannot_renew_original_deadline(self):
        listener = socket.socket()
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        listener.settimeout(2)
        stopped = threading.Event()
        def serve():
            try:
                with listener.accept()[0] as connection:
                    connection.recv(4096)
                    for byte in b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n":
                        connection.sendall(bytes([byte]))
                        if stopped.wait(0.03):
                            break
            except OSError:
                pass
        worker = threading.Thread(target=serve)
        worker.start()
        backend = machine.MachineDocker()
        backend.operation_deadline = time.monotonic() + 0.2
        start = time.monotonic()
        try:
            self.assertFalse(backend.http_ready(f"http://127.0.0.1:{listener.getsockname()[1]}/v1/config"))
            self.assertLess(time.monotonic() - start, 1.0)
        finally:
            stopped.set()
            listener.close()
            worker.join(timeout=3)
        self.assertFalse(worker.is_alive())

    def test_operation_deadline_covers_body_and_restores_outer_clock(self):
        backend = Backend()
        with tempfile.TemporaryDirectory() as directory:
            owner = machine.MachineOwner(directory, backend=backend, daemon='local-daemon')
            owner._save(dict(schema=machine.PROTOCOL, daemon_id=owner.daemon_id,
                control_root=str(owner.root), phase='ready', version='v', generation='g'))
            outer, inner = time.monotonic()+20, time.monotonic()+5
            backend.operation_deadline = outer
            with mock.patch.object(backend, 'healthy', side_effect=AssertionError('health scan')):
                with self.assertRaisesRegex(RuntimeError, 'actual operation failed'):
                    with owner.operation_snapshot(deadline=inner):
                        self.assertEqual(backend.operation_deadline, inner)
                        raise RuntimeError('actual operation failed')
            self.assertEqual(backend.operation_deadline, outer)


class Sweeper:
    def __init__(self, record, backend):
        self.backend = backend
        self.record = record

    def revoke_users(self):
        self.backend.events.append("revoke-users")

    def sweep(self, *, expired_only, deadline):
        assert self.backend.online, "purge requires an online MinIO"
        if not expired_only:
            assert self.record["offline_catalog_barrier"]["complete"]
            assert not self.backend.catalog_present
        self.backend.events.append(("sweep", expired_only))
        return {"complete": self.backend.failure != "purge", "removed": []}


class MachineTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.backend = Backend()
        self.owner = machine.MachineOwner(self.root / "state", backend=self.backend,
                                          sweeper_factory=Sweeper, timeout=0.01)

    def definition(self, **config):
        return self.owner.required_definition(config, bom())

    def start(self):
        return self.owner.activate(self.definition())

    def changed(self):
        return self.definition(ports={"rest": 31002})

    def test_direct_use_missing_diagnostic_retains_report_without_creating_state(self):
        self.assertFalse(self.owner.root.exists())
        report = self.owner.check_environment()
        self.assertIsNone(report["machine"])
        self.assertTrue(report["errors"])
        self.assertFalse(self.owner.root.exists())
        self.assertEqual(self.backend.events, [])

    def test_direct_use_manual_check_observes_health_without_changing_state(self):
        original = self.start()
        before = {str(p): p.read_bytes() for p in self.owner.root.rglob("*") if p.is_file()}
        with mock.patch.object(self.backend, "healthy", return_value=False) as healthy:
            actual = self.owner.check_environment()
        healthy.assert_called_once()
        self.assertFalse(actual["observed_healthy"])
        self.assertEqual(actual["machine"]["generation"], original["generation"])
        self.assertEqual(before, {str(p): p.read_bytes() for p in self.owner.root.rglob("*") if p.is_file()})

    def test_direct_use_existing_fixture_never_builds_or_checks_health(self):
        original = self.start()
        with mock.patch.object(machine, "prepare_inputs", side_effect=AssertionError("build")), \
                mock.patch.object(self.backend, "healthy", side_effect=AssertionError("health")):
            self.assertEqual(original, self.owner.ensure_created())
        broken = dict(original, phase="maintenance")
        self.owner._save(broken)
        with mock.patch.object(machine, "prepare_inputs", side_effect=AssertionError("build")):
            self.assert_code("MachineMaintaining", self.owner.ensure_created)

    def test_direct_use_cli_check_is_explicit_and_does_not_build(self):
        original = self.start()
        with mock.patch.object(machine, "MachineOwner", return_value=self.owner), \
                mock.patch.object(machine, "prepare_inputs", side_effect=AssertionError("build")), \
                mock.patch.object(machine.runtime, "install_signal_handlers"), \
                mock.patch("sys.stdout", new_callable=io.StringIO) as output:
            self.assertEqual(machine.main(["check"]), 0)
        actual = json.loads(output.getvalue())
        self.assertEqual(actual["machine"]["generation"], original["generation"])
        self.assertTrue(actual["observed_healthy"])
        self.assertIn("recommended_versions", actual)
        self.assertNotIn("credentials", actual["machine"])

    def test_machine_configuration_rejects_protected_and_rest_domain_overlap_before_effects(self):
        for root in ("s3://warehouse/fixture-machine", "s3://warehouse/fixture-machine/rest/",
                     "s3://warehouse/fixture-machine/rest/data", "s3://warehouse/fixture-machine/rest-mv"):
            with self.subTest(root=root):
                self.assert_code("InvalidConfiguration", lambda: self.definition(benchmark_root=root))
        self.assertEqual(self.backend.events, [])
        self.definition(benchmark_root="s3://warehouse/fixture-machine/rest-other")

    def assert_code(self, code, operation):
        with self.assertRaises(runtime.RuntimeFailure) as caught:
            operation()
        self.assertEqual(caught.exception.code, code)

    def attach(self, definition, generation=None):
        with self.owner.operation_snapshot(expected_generation=generation) as state:
            return state

    def test_repeated_explicit_start_preserves_fixed_resources_and_activation(self):
        first = self.start()
        self.assertEqual(first["phase"], "ready")
        self.assertEqual(first["project"], "nr-fixture-machine")
        self.assertEqual(first["network"], "nr-fixture-machine_iceberg_net")
        self.assertEqual(self.start()["generation"], first["generation"])
        self.assertEqual(self.backend.events, ["ensure"])

    def test_initial_default_volume_with_foreign_owner_is_never_mounted(self):
        name = machine.PROJECT + "_minio-data"
        self.backend.volumes[name] = dict(Name=name, CreatedAt="2026-10-20T00:00:00Z",
            Driver="local", Scope="local", Options=None, Labels={"novarocks.fixture.control-root": "/foreign"})
        before = copy.deepcopy(self.backend.volumes[name])
        self.assert_code("RuntimeIdentityMismatch", self.start)
        self.assertEqual(self.backend.events, [])
        self.assertEqual(self.backend.volumes[name], before)

    def test_volume_facts_are_saved_before_first_writer_and_survive_retry(self):
        def crash(record, previous=None):
            saved = self.owner.read_saved_state()
            self.assertEqual(saved["minio_volume_identity"], record["minio_volume_identity"])
            self.assertTrue(saved["steps"]["activation_started"])
            raise KeyboardInterrupt()
        with mock.patch.object(self.backend, "ensure_machine", side_effect=crash):
            with self.assertRaises(KeyboardInterrupt):
                self.start()
        identity = self.owner.read_saved_state()["minio_volume_identity"]
        final = self.owner.activate(self.definition(), upgrade=True)
        self.assertEqual(final["minio_volume_identity"], identity)
        self.assertEqual(self.backend.events, ["ensure"])

    def test_default_volume_replacement_missing_or_foreign_fails_before_ready_recover_or_upgrade(self):
        for mutation in ("CreatedAt", "foreign-label", "missing"):
            for operation in ("attach", "start", "recover", "upgrade"):
                with self.subTest(mutation=mutation, operation=operation):
                    self.setUp()
                    state = self.start()
                    name = state["config"]["minio_volume"]
                    if mutation == "missing":
                        del self.backend.volumes[name]
                    elif mutation == "foreign-label":
                        self.backend.volumes[name]["Labels"]["novarocks.fixture.control-root"] = "/foreign"
                    else:
                        self.backend.volumes[name]["CreatedAt"] = "2026-10-21T02:00:00Z"
                    self.backend.events.clear()
                    if operation == "recover": self.backend.online = False
                    call = (lambda: self.backend.validate_minio_volume(self.owner.read_saved_state())) if operation == "attach" else (
                        lambda: self.owner.activate(self.changed(), upgrade=True)) if operation == "upgrade" else self.start
                    self.assert_code("RuntimeIdentityMismatch", call)
                    self.assertEqual(self.backend.events, [])
                    self.assertEqual(self.owner.read_saved_state(), state)

    def test_explicit_import_preserves_native_labels_and_rejects_same_name_replacement(self):
        name = "migrated-minio"
        initial = dict(Name=name, CreatedAt="2026-10-19T00:00:00Z", Driver="local", Scope="local",
            Options={"type": "none", "device": "/data/minio", "o": "bind"}, Labels={"original.owner": "legacy"})
        self.backend.volumes[name] = copy.deepcopy(initial)
        definition = self.definition(minio_volume=name)
        state = self.owner.activate(definition)
        self.assertEqual(state["minio_volume_identity"], initial)
        self.assertEqual(self.backend.volumes[name], initial)
        self.backend.online = False
        recovered = self.owner.activate(definition)
        self.assertEqual(recovered["minio_volume_identity"], initial)
        for field, changed in (("CreatedAt", "2026-10-21T00:00:00Z"), ("Driver", "other"),
                ("Scope", "global"), ("Options", {}), ("Labels", {"new.owner": "foreign"})):
            with self.subTest(field=field):
                self.backend.volumes[name] = {**copy.deepcopy(initial), field: changed}
                self.backend.events.clear()
                self.assert_code("RuntimeIdentityMismatch", lambda: self.owner.activate(definition))
                self.assertEqual(self.backend.events, [])
        self.backend.volumes[name] = copy.deepcopy(initial)
        self.assertEqual(self.owner.activate(definition), recovered)

    def test_existing_unavailable_service_is_not_automatically_recovered(self):
        state = self.start()
        before = list(self.backend.events)
        self.backend.online = False
        self.assertEqual(self.owner.ensure_created(), state)
        self.assertEqual(self.backend.events, before)

    def test_unstarted_create_crash_can_freeze_volume_but_started_missing_facts_cannot(self):
        record = self.owner._record(self.definition())
        self.owner._save(record)
        self.backend.ensure_authority_volume(record)
        identity = self.backend.ensure_minio_volume(record)
        recovered = self.owner.activate(self.definition(), upgrade=True)
        self.assertEqual(recovered["minio_volume_identity"], identity)
        recovered["phase"] = "maintenance"
        recovered["steps"]["activation_started"] = True
        recovered.pop("minio_volume_identity")
        self.owner._save(recovered)
        self.backend.events.clear()
        self.assert_code("RuntimeIdentityMismatch", lambda: self.owner.activate(self.definition(), upgrade=True))
        self.assertEqual(self.backend.events, [])

    def test_absent_attach_has_no_service_effect(self):
        self.assert_code("MachineUnavailable", lambda: self.attach(self.definition()))
        self.assertEqual(self.backend.events, [])

    def test_attach_holds_maintenance_lock_until_publication_can_commit(self):
        self.start()
        with self.owner.operation_snapshot():
            other = machine.MachineOwner(self.owner.root, backend=self.backend,
                                         daemon=self.owner.daemon_id, timeout=0.001)
            with mock.patch.object(self.backend, "daemon_id") as daemon, \
                    mock.patch.object(self.backend, "settle_operations") as settle, \
                    mock.patch.object(self.backend, "healthy") as healthy:
                with self.assertRaises(machine.SweepLockTimeout) as caught:
                    other.sweep(deadline=time.monotonic())
            self.assertEqual(caught.exception.code, "MachineMaintaining")
            daemon.assert_not_called()
            settle.assert_not_called()
            healthy.assert_not_called()
        self.assertEqual(self.backend.events, ["ensure"])

    def test_sweep_does_not_reclassify_an_in_lock_timeout_as_unstarted(self):
        self.start()
        error = machine.MaintenanceLockTimeout()
        with mock.patch.object(self.backend, "validate_minio_volume", side_effect=error):
            with self.assertRaises(machine.MaintenanceLockTimeout) as caught:
                self.owner.sweep(deadline=time.monotonic()+1)
        self.assertIs(caught.exception, error)
        self.assertNotIsInstance(caught.exception, machine.SweepLockTimeout)
        self.assertNotIn(("sweep", True), self.backend.events)

    def test_startup_sweep_pins_original_activation_before_cleanup(self):
        state = self.start()
        before = list(self.backend.events)
        self.assert_code('MachineUnavailable', lambda: self.owner.sweep(expected_generation='other'))
        self.assertEqual(self.backend.events, before)
        self.assertTrue(self.owner.sweep(expected_generation=state['generation'])['complete'])

    def test_sweep_projects_only_confirmed_readonly_timeout_without_extending_deadline(self):
        state = self.start()
        original = time.monotonic() + 100
        self.backend.operation_deadline = original
        failure = runtime.RuntimeFailure("DockerOperationTimeout", "container")
        failure.readonly_deadline_settled = True
        def timed_out(record):
            self.assertLessEqual(self.backend.operation_deadline, deadline)
            raise failure
        deadline = time.monotonic() + 1
        with mock.patch.object(self.backend, "validate_minio_volume", side_effect=timed_out):
            with self.assertRaisesRegex(runtime.RuntimeFailure, "ScratchSweepTimeout") as caught:
                self.owner.sweep(deadline=deadline, expected_generation=state["generation"])
        self.assertIs(caught.exception.__cause__, failure)
        self.assertEqual(self.backend.operation_deadline, original)
        self.assertEqual(self.owner.read_saved_state(), state)
        self.assertNotIn(("sweep", True), self.backend.events)

    def test_sweep_expired_health_boolean_never_dispatches_gc(self):
        state = self.start()
        original = 190.0
        self.backend.operation_deadline = original
        for result in (False, True):
            with self.subTest(health=result):
                now = [100.0]
                def health(record):
                    self.assertEqual(self.backend.operation_deadline, 105.0)
                    now[0] = 105.0
                    return result
                with mock.patch.object(machine.time, "monotonic", side_effect=lambda: now[0]), \
                        mock.patch.object(self.backend, "validate_minio_volume", side_effect=health):
                    self.assert_code("ScratchSweepTimeout", lambda: self.owner.sweep(deadline=105.0))
                self.assertEqual(self.backend.operation_deadline, original)
                self.assertEqual(self.owner.read_saved_state(), state)
                self.assertNotIn(("sweep", True), self.backend.events)

    def test_sweep_does_not_require_unrelated_service_health(self):
        self.start()
        with mock.patch.object(self.backend, 'healthy', side_effect=AssertionError('health scan')):
            self.assertTrue(self.owner.sweep(deadline=time.monotonic()+1)['complete'])

    def test_slow_local_inventory_stops_before_health_or_recovery_consumes_sweep_window(self):
        state = self.start()
        original_deadline = 190.0
        self.backend.operation_deadline = original_deadline
        now = [100.0]
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            operations = base / "operations"
            operations.mkdir()
            settled = operations / "a.json"
            pending = operations / "b.json"
            settled.write_text(json.dumps({"schema": 1, "phase": "settled"}))
            pending.write_text(json.dumps({"schema": 1, "phase": "intent"}))
            pending_bytes = pending.read_bytes()
            backend = machine.MachineDocker()
            read = runtime.read_json

            def slow_read(path):
                value = read(path)
                if Path(path) == settled:
                    # Still inside the original sweep window, but local scanning
                    # must leave time for the remaining external observations.
                    now[0] = 103.0
                return value

            def inventory(unused_base, *, inventory_deadline):
                backend.settle_operations(base, inventory_deadline=inventory_deadline)

            with mock.patch.object(machine.time, "monotonic", side_effect=lambda: now[0]), \
                    mock.patch.object(runtime, "read_json", side_effect=slow_read), \
                    mock.patch.object(self.backend, "settle_operations", side_effect=inventory), \
                    mock.patch.object(self.backend, "healthy") as health, \
                    mock.patch.object(backend, "command") as recovery, \
                    mock.patch.object(runtime, "atomic_json") as write:
                with self.assertRaises(machine.SweepInventoryTimeout):
                    self.owner.sweep(deadline=105.0)
                health.assert_not_called()
                recovery.assert_not_called()
                write.assert_not_called()
            self.assertEqual(pending.read_bytes(), pending_bytes)
        self.assertEqual(self.backend.operation_deadline, original_deadline)
        self.assertEqual(self.owner.read_saved_state(), state)
        self.assertNotIn(("sweep", True), self.backend.events)

    def test_timely_inventory_does_not_shorten_the_remaining_operation_deadline(self):
        state = self.start()
        original_deadline = 190.0
        self.backend.operation_deadline = original_deadline
        now = [100.0]

        def inventory(base, *, inventory_deadline):
            self.assertLess(now[0], inventory_deadline)
            self.assertLess(inventory_deadline, 105.0)
            now[0] = 100.5

        def health(record):
            self.assertEqual(self.backend.operation_deadline, 105.0)
            return True

        with mock.patch.object(machine.time, "monotonic", side_effect=lambda: now[0]), \
                mock.patch.object(self.backend, "settle_operations", side_effect=inventory), \
                mock.patch.object(self.backend, "healthy", side_effect=health):
            self.assertTrue(self.owner.sweep(deadline=105.0)["complete"])
        self.assertEqual(self.backend.operation_deadline, original_deadline)

    def test_sweep_expired_health_never_defers_unsettled_operations(self):
        state = self.start()
        original = 190.0
        self.backend.operation_deadline = original
        now = [100.0]
        def health(record):
            now[0] = 105.0
            return False
        with mock.patch.object(machine.time, "monotonic", side_effect=lambda: now[0]), \
                mock.patch.object(self.backend, "validate_minio_volume", side_effect=health), \
                mock.patch.object(self.backend, "unsettled_operations", return_value=[("owned-journal", {"phase":"command-unknown"})]):
            self.assert_code("MachineUnavailable", lambda: self.owner.sweep(deadline=105.0))
        self.assertEqual(self.backend.operation_deadline, original)
        self.assertEqual(self.owner.read_saved_state(), state)
        self.assertNotIn(("sweep", True), self.backend.events)

    def test_sweep_does_not_defer_unconfirmed_timeout_or_other_failure(self):
        self.start()
        for code,evidence in (("DockerOperationTimeout",False),("DockerOperationFailed",True),
                              ("RunBudgetExpired",False),("ContainerCleanupUnconfirmed",False)):
            with self.subTest(code=code):
                failure = runtime.RuntimeFailure(code, "actual failure")
                failure.readonly_deadline_settled = evidence
                with mock.patch.object(self.backend, "validate_minio_volume", side_effect=failure):
                    self.assert_code(code, lambda:self.owner.sweep(deadline=time.monotonic()+1))

    def test_sweep_defers_readonly_command_not_dispatched_after_lock_window(self):
        state = self.start()
        backend = machine.MachineDocker()
        backend.maintenance_fd = 42
        now = [100.0]
        original_deadline = 190.0
        self.backend.operation_deadline = original_deadline
        def health_after_window(record):
            # The lock succeeded before the window elapsed. The next readonly
            # command must not be mistaken for expiry of the enclosing run.
            now[0] = 105.0
            backend.operation_deadline = self.backend.operation_deadline
            return backend.command(["container", "inspect", "owned"])
        with mock.patch.object(machine.time, "monotonic", side_effect=lambda: now[0]), \
                mock.patch.object(self.backend, "validate_minio_volume", side_effect=health_after_window), \
                mock.patch.object(machine.subprocess, "Popen") as spawn, \
                mock.patch.object(runtime, "atomic_json") as journal:
            with self.assertRaisesRegex(runtime.RuntimeFailure, "ScratchSweepTimeout") as caught:
                self.owner.sweep(deadline=105.0)
        self.assertIsInstance(caught.exception.__cause__, machine.MachineCommandDeadlineExpired)
        self.assertTrue(caught.exception.__cause__.readonly_not_dispatched)
        self.assertEqual(self.backend.operation_deadline, original_deadline)
        self.assertEqual(self.owner.read_saved_state(), state)
        self.assertNotIn(("sweep", True), self.backend.events)
        spawn.assert_not_called()
        journal.assert_not_called()

    def test_sweep_never_defers_before_dispatch_mutation_recovery_or_unknown(self):
        self.start()
        for condition in ("mutation", "recovery", "unknown"):
            with self.subTest(condition=condition):
                error = machine.MachineCommandDeadlineExpired(readonly=condition != "mutation")
                failing = "settle_operations" if condition == "recovery" else "validate_minio_volume"
                pending = [("owned-journal", {"phase":"command-unknown"})] if condition == "unknown" else []
                with mock.patch.object(self.backend, failing, side_effect=error), \
                        mock.patch.object(self.backend, "unsettled_operations", return_value=pending):
                    with self.assertRaises(machine.MachineCommandDeadlineExpired) as caught:
                        self.owner.sweep(deadline=time.monotonic()+1)
                self.assertIs(caught.exception, error)

    def test_sweep_daemon_observation_runs_under_the_same_maintenance_lock(self):
        self.start()
        self.owner._daemon = "local-daemon"
        def daemon():
            self.assertIsNotNone(self.backend.maintenance_fd)
            return "local-daemon"
        with mock.patch.object(self.backend, "daemon_id", side_effect=daemon):
            self.assertTrue(self.owner.sweep(deadline=time.monotonic()+1)["complete"])

    def test_sweep_never_defers_operation_recovery_or_an_unsettled_operation(self):
        self.start()
        failure = runtime.RuntimeFailure("DockerOperationTimeout", "readonly recovery probe")
        failure.readonly_deadline_settled = True
        with mock.patch.object(self.backend, "settle_operations", side_effect=failure):
            self.assert_code("DockerOperationTimeout", lambda:self.owner.sweep(deadline=time.monotonic()+1))
        with mock.patch.object(self.backend, "validate_minio_volume", side_effect=failure), \
                mock.patch.object(self.backend, "unsettled_operations", return_value=[("owned-journal", {"phase":"command-unknown"})]):
            self.assert_code("DockerOperationTimeout", lambda:self.owner.sweep(deadline=time.monotonic()+1))

    def test_direct_use_ignores_recommendation_changes_without_rebuilding(self):
        first = self.start()
        before = copy.deepcopy(self.backend.events)
        with mock.patch.object(self.backend, "healthy", side_effect=AssertionError("environment check")):
            self.assertEqual(first, self.owner.activate(self.changed()))
            self.assertEqual(first, self.attach(self.changed()))
        self.assertEqual(self.backend.events, before)
        self.assertEqual(self.owner.read_saved_state(), first)

    def test_creation_labels_follow_actual_outputs_not_definition_checksums(self):
        first = self.definition()['version']
        supplied = bom()
        supplied['derived_images']['rest-mv']['definition_sha256'] = 'different-source'
        self.assertEqual(first, self.owner.required_definition({}, supplied)['version'])
        supplied['derived_images']['rest-mv']['image_id'] = 'sha256:different-image'
        self.assertNotEqual(first, self.owner.required_definition({}, supplied)['version'])

    def test_supply_timestamps_and_cache_paths_do_not_change_runtime_identity(self):
        supplied = bom()
        supplied["generated_at"] = "later"
        supplied["derived_images"]["rest-mv"].update(created_at="later", cache_path="/another/cache")
        self.assertEqual(self.definition()["version"], self.owner.required_definition({}, supplied)["version"])

    def test_upgrade_fences_before_online_cleanup_and_preserves_minio_volume(self):
        first = self.start()
        self.backend.events.clear()
        final = self.owner.activate(self.changed(), upgrade=True)
        self.assertEqual(self.backend.events, ["stop-writers", "rotate-root", "verify-fence",
            "remove-rest-state", "verify-catalog-absence", "verify-catalog-absence",
            "revoke-users", ("sweep", False), "ensure"])
        self.assertNotEqual(first["credentials"], final["credentials"])
        self.assertEqual(first["volumes"][0], final["volumes"][0])
        self.assertNotEqual(first["generation"], final["generation"])
        self.assertEqual(final["phase"], "ready")

    def test_partial_cleanup_stays_unpublishable_and_reuses_saved_rotation(self):
        self.start()
        self.backend.failure = "purge"
        self.assert_code("ScratchCleanupIncomplete", lambda: self.owner.activate(self.changed(), upgrade=True))
        failed = self.owner.read_saved_state()
        self.assertEqual(failed["phase"], "maintenance")
        self.assert_code("MachineUnavailable", lambda: self.attach(self.changed()))
        self.backend.failure = None
        final = self.owner.activate(self.changed(), upgrade=True)
        self.assertEqual(final["generation"], failed["generation"])
        self.assertEqual(final["credentials"], failed["credentials"])
        self.assertEqual(self.backend.events.count("rotate-root"), 1)

    def test_unknown_catalog_removal_never_revokes_or_purges_and_is_retried(self):
        self.start()
        self.backend.events.clear()
        self.backend.failure = "remove-rest-state"
        self.assert_code("DockerOperationTimeout", lambda: self.owner.activate(self.changed(), upgrade=True))
        failed = self.owner.read_saved_state()
        self.assertEqual(failed["phase"], "maintenance")
        self.assertFalse(failed["steps"].get("rest_removed", False))
        self.assertNotIn("revoke-users", self.backend.events)
        self.assertNotIn(("sweep", False), self.backend.events)
        self.backend.failure = None
        final = self.owner.activate(self.changed(), upgrade=True)
        self.assertEqual(final["generation"], failed["generation"])
        self.assertEqual(self.backend.events.count("remove-rest-state"), 2)
        self.assertEqual(self.backend.events.count("rotate-root"), 1)

    def test_catalog_absence_must_be_observed_before_persisting_barrier(self):
        self.start()
        self.backend.failure = "catalog-absence"
        self.assert_code("CatalogRemovalUnconfirmed", lambda: self.owner.activate(self.changed(), upgrade=True))
        failed = self.owner.read_saved_state()
        self.assertFalse(failed["steps"].get("rest_removed", False))
        self.assertNotIn("offline_catalog_barrier", failed["fenced_store"])
        self.assertNotIn(("sweep", False), self.backend.events)

    def test_resume_rechecks_native_absence_instead_of_trusting_saved_barrier(self):
        self.start()
        self.backend.failure = "purge"
        self.assert_code("ScratchCleanupIncomplete", lambda: self.owner.activate(self.changed(), upgrade=True))
        failed = self.owner.read_saved_state()
        self.assertTrue(failed["steps"]["rest_removed"])
        self.assertTrue(failed["fenced_store"]["offline_catalog_barrier"]["complete"])
        self.backend.events.clear()
        self.backend.failure = None
        self.backend.catalog_present = True
        self.assert_code("CatalogRemovalUnconfirmed", lambda: self.owner.activate(self.changed(), upgrade=True))
        self.assertEqual(self.backend.events, ["verify-catalog-absence"])
        self.assertEqual(self.owner.read_saved_state()["phase"], "maintenance")

    def test_cancelled_catalog_removal_keeps_files_and_maintenance(self):
        self.start()
        self.backend.events.clear()
        with mock.patch.object(self.backend, "remove_rest_state", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                self.owner.activate(self.changed(), upgrade=True)
        failed = self.owner.read_saved_state()
        self.assertEqual(failed["phase"], "maintenance")
        self.assertFalse(failed["steps"].get("rest_removed", False))
        self.assertNotIn("revoke-users", self.backend.events)
        self.assertNotIn(("sweep", False), self.backend.events)

    def test_offline_barrier_is_durable_before_constructing_purge_owner(self):
        first = self.start()
        def factory(record, backend):
            saved = self.owner.read_saved_state()
            self.assertTrue(saved["steps"]["rest_removed"])
            self.assertEqual(saved["fenced_store"]["offline_catalog_barrier"], dict(
                schema=1, daemon_id="local-daemon", generation=first["generation"],
                volumes=["nr-fixture-machine_rest-catalog", "nr-fixture-machine_rest-mv-catalog"],
                complete=True))
            return Sweeper(record, backend)
        self.owner.sweeper_factory = factory
        self.owner.activate(self.changed(), upgrade=True)

    def test_upgrade_records_returned_targets_without_an_environment_health_gate(self):
        self.start()
        with mock.patch.object(self.backend, 'healthy', side_effect=AssertionError('health scan')):
            final = self.owner.activate(self.changed(), upgrade=True)
        self.assertEqual(final['phase'], 'ready')
        self.assertTrue(final['steps']['purged'])
        self.assertEqual(self.backend.events.count('rotate-root'), 1)

    def test_cancelled_target_activation_resumes_without_deleting_new_catalogs(self):
        self.start()
        original = self.backend.ensure_machine
        def interrupted(record, previous=None):
            original(record, previous)
            raise KeyboardInterrupt
        with mock.patch.object(self.backend, "ensure_machine", side_effect=interrupted):
            with self.assertRaises(KeyboardInterrupt):
                self.owner.activate(self.changed(), upgrade=True)
        failed = self.owner.read_saved_state()
        self.assertTrue(failed["steps"]["purged"])
        self.assertTrue(self.backend.catalog_present)
        self.backend.events.clear()
        final = self.owner.activate(self.changed(), upgrade=True)
        self.assertEqual(final["phase"], "ready")
        self.assertEqual(final["generation"], failed["generation"])
        self.assertEqual(self.backend.events, ["ensure"])

    def test_unconfirmed_fence_never_purges_and_retries_without_another_rotation(self):
        self.start()
        self.backend.failure = "fence"
        self.assert_code("CredentialFenceUnconfirmed", lambda: self.owner.activate(self.changed(), upgrade=True))
        self.assertNotIn(("sweep", False), self.backend.events)
        self.backend.failure = None
        self.owner.activate(self.changed(), upgrade=True)
        self.assertEqual(self.backend.events.count("rotate-root"), 1)

    def test_actual_creation_failure_does_not_commit_ready(self):
        self.backend.failure = 'ensure'
        self.assert_code('PortUnavailable', self.start)
        self.assertEqual(self.owner.read_saved_state()['phase'], 'maintenance')

    def test_second_control_directory_cannot_create_a_second_machine_stack(self):
        self.start()
        other = machine.MachineOwner(self.root / "other", backend=self.backend)
        self.assert_code("RuntimeIdentityMismatch", lambda: other.activate(other.required_definition({}, bom())))

    def test_daemon_and_activation_identity_must_match(self):
        state = self.start()
        other = machine.MachineOwner(self.owner.root, daemon="other-daemon", backend=self.backend)
        self.assert_code("RuntimeIdentityMismatch", lambda: other.activate(other.required_definition({}, bom())))
        self.assert_code("MachineUnavailable", lambda: self.attach(self.definition(), "stale"))
        with mock.patch.object(self.backend, "validate_resources", side_effect=AssertionError("whole-machine scan")):
            self.owner.attach_consumer("exact-container", "hms", state["generation"])
        self.assertEqual(self.backend.events[-1], ("connect", "exact-container", "hms"))
        with mock.patch.object(self.backend, "own_network", return_value={"Id": "replacement-network"}):
            self.assert_code("RuntimeIdentityMismatch", lambda: self.owner.attach_consumer(
                "exact-container", "hms", state["generation"]))

    def test_credentials_remain_private_and_status_is_redacted(self):
        state = self.start()
        public = json.dumps(machine.public_snapshot(state))
        for secret in state["credentials"].values():
            self.assertNotIn(secret, public)
        for path in (self.owner.base / "state.json", Path(state["compose_env"])):
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)

    def test_committed_state_is_configuration_authority_after_upgrade(self):
        self.start()
        runtime.atomic_json(self.owner.base / "config.json", {"ports": {"rest": 31009}})
        self.assertEqual(self.owner.load_config()["ports"]["rest"], 28002)
        self.owner.activate(self.changed(), upgrade=True)
        self.assertEqual(self.owner.load_config()["ports"]["rest"], 31002)

    def test_volatile_scratch_observations_do_not_change_attach_snapshot(self):
        state = self.start()
        self.assertEqual(self.owner.scratch_observation(state)["status"], "UNKNOWN")
        report = dict(sampled_at_unix_ms=1800000000000, observed_counts={"s3-prefix": 3},
            oldest_created_unix_ms=1799990000000, counts_are_pre_cleanup=True,
            enumeration_complete=False, enumeration_scope=["s3-prefix"], unknown_counts={"user": 1})
        self.owner._save_scratch_observation(state, report)
        self.assertEqual(self.attach(self.definition()), state)
        observed = self.owner.scratch_observation(state)
        self.assertTrue(observed["sample_is_current_activation"])
        self.assertFalse(observed["enumeration_complete"])
        updated = self.owner.activate(self.changed(), upgrade=True)
        self.assertFalse(self.owner.scratch_observation(updated)["sample_is_current_activation"])

    def test_incomplete_input_or_unsafe_lifetime_policy_is_rejected(self):
        supplied = bom()
        del supplied["derived_images"]["rest-mv"]["image_id"]
        self.assert_code("FixtureBuildFailed", lambda: self.owner.required_definition({}, supplied))
        self.assert_code("InvalidConfiguration", lambda: self.definition(policy={"scratch_ttl_seconds": 100}))
        self.assert_code("InvalidConfiguration", lambda: self.definition(ports={"rest": 28000}))
        for timeout in (float("nan"), float("inf"), 0, -1, True):
            self.assert_code("InvalidConfiguration", lambda: machine.MachineOwner(self.root, backend=self.backend, timeout=timeout))
        for root in ("s3://novarocks/a/../b", "s3://novarocks", "s3://novarocks/a?query", "s3://novarocks/a b"):
            self.assert_code("InvalidConfiguration", lambda: self.definition(benchmark_root=root))


class DockerActivationTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        fake = Backend()
        self.owner = machine.MachineOwner(Path(self.temporary.name), backend=fake, sweeper_factory=Sweeper)
        self.source = self.owner.activate(self.owner.required_definition({}, bom()))
        self.target = self.owner._record(self.owner.required_definition({"ports": {"rest": 31002}}, bom()))
        self.target["minio_volume_identity"] = copy.deepcopy(self.source["minio_volume_identity"])
        self.infos = {}
        for service in self.source["images"]:
            self.install(self.source, service)
        outer = self
        class Docker(machine.MachineDocker):
            def command(self, args, **kwargs):
                service = next((x.split("=", 2)[-1] for x in args if x.startswith("label=com.docker.compose.service=")), None)
                return outer.infos[service]["Id"] if service in outer.infos else ""
            def inspect(self, kind, identity, **kwargs):
                if kind == "network":
                    return {"Id": outer.source["network_id"], "Labels": self.labels(outer.source)}
                if kind == "volume":
                    return copy.deepcopy(fake.volumes.get(identity))
                return next((info for info in outer.infos.values() if info["Id"] == identity), None)
        self.docker = Docker()

    def install(self, record, service, *, identity=None):
        ports = record["service_ports"].get(service, {})
        self.infos[service] = {"Id": identity or record.get("containers", {}).get(service, "new-" + service),
            "Image": record["images"][service]["image_id"],
            "Config": {"Labels": {**machine.MachineDocker.labels(record),
                "novarocks.fixture.version": record["version"], "novarocks.fixture.activation": record["generation"]}},
            "HostConfig": {"PortBindings": {key: [{"HostPort": str(value)}] for key, value in ports.items()}}}

    def test_existing_minio_volume_with_active_consumer_is_never_adopted(self):
        selected = self.target["config"]["minio_volume"]
        def inspect(kind, identity, **kwargs):
            return {"Labels": self.docker.labels(self.target)} if kind == "volume" and identity == selected else None
        def command(args, **kwargs):
            return "active-original-minio" if "volume=" + selected in args else ""
        with mock.patch.object(self.docker, "inspect", side_effect=inspect), mock.patch.object(self.docker, "command", side_effect=command):
            with self.assertRaisesRegex(runtime.RuntimeFailure, "active consumer"):
                self.docker.validate_absent(self.target)

    def test_daemon_authority_from_other_control_root_prevents_compose_activation(self):
        marker = {"Labels": {**self.docker.labels(self.target), "novarocks.fixture.control-root": "/another-owner"}}
        calls = []
        with mock.patch.object(self.docker, "inspect", return_value=marker), mock.patch.object(self.docker, "command", side_effect=lambda args: calls.append(args)):
            with self.assertRaisesRegex(runtime.RuntimeFailure, "another control directory"):
                self.docker.ensure_machine(self.target)
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0][:2], ["volume", "create"])

    def test_partial_activation_accepts_exact_source_and_target_mix(self):
        self.install(self.target, "rest")
        self.docker.activation_preflight(self.target, self.source)

    def test_same_image_foreign_activation_is_rejected_before_compose(self):
        self.install(self.target, "rest")
        self.infos["rest"]["Config"]["Labels"]["novarocks.fixture.activation"] = "foreign"
        with self.assertRaisesRegex(runtime.RuntimeFailure, "RuntimeIdentityMismatch"):
            self.docker.activation_preflight(self.target, self.source)

    def test_external_container_replacement_does_not_pass_saved_identity(self):
        self.install(self.source, "rest", identity="unapproved-replacement")
        with self.assertRaisesRegex(runtime.RuntimeFailure, "replaced outside maintenance"):
            self.docker.container(self.source, "rest")

    def test_catalog_barrier_requires_both_exact_containers_and_volumes_absent(self):
        for service in ("rest", "rest-mv"):
            with self.subTest(service=service, kind="container"):
                self.infos = {}
                self.install(self.source, service)
                with self.assertRaisesRegex(runtime.RuntimeFailure, "CatalogRemovalUnconfirmed"):
                    self.docker.rest_state_barrier(self.source)
            with self.subTest(service=service, kind="volume"):
                self.infos = {}
                original = self.docker.inspect
                name = machine.PROJECT + "_" + service + "-catalog"
                def inspect(kind, identity, **kwargs):
                    return {"Name": name} if kind == "volume" and identity == name else original(kind, identity, **kwargs)
                with mock.patch.object(self.docker, "inspect", side_effect=inspect):
                    with self.assertRaisesRegex(runtime.RuntimeFailure, "CatalogRemovalUnconfirmed"):
                        self.docker.rest_state_barrier(self.source)
        self.infos = {}
        barrier = self.docker.rest_state_barrier(self.source)
        self.assertTrue(barrier["complete"])
        self.assertEqual(barrier["generation"], self.source["generation"])

    def test_catalog_removal_rejects_replacement_before_deleting_any_container(self):
        self.install(self.source, "rest-mv", identity="external-replacement")
        with mock.patch.object(self.docker, "command", wraps=self.docker.command) as command:
            with self.assertRaisesRegex(runtime.RuntimeFailure, "replaced outside maintenance"):
                self.docker.remove_rest_state(self.source)
        self.assertFalse(any(call.args[0][0] in {"rm", "compose"} for call in command.call_args_list))

    def test_catalog_removal_targets_verified_ids_and_confirms_native_absence(self):
        identifiers = [self.source["containers"][s] for s in ("rest", "rest-mv")]
        original = self.docker.command
        mutations = []
        def command(args, **kwargs):
            if args[0] == "rm":
                mutations.append(args)
                for service in ("rest", "rest-mv"):
                    self.infos.pop(service, None)
                return ""
            return original(args, **kwargs)
        with mock.patch.object(self.docker, "command", side_effect=command):
            barrier = self.docker.remove_rest_state(self.source)
        self.assertEqual(mutations, [["rm", *identifiers]])
        self.assertTrue(barrier["complete"])


class BoundedOperationInventoryTest(unittest.TestCase):
    def test_inventory_keeps_both_scopes_and_lexical_journal_order(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory) / "machine"
            journals = [
                base / "operations" / "b.json",
                base / "activations" / "older" / "nested" / "operations" / ".first.json",
                base / "activations" / "operations" / "a.json",
            ]
            fact = {"schema": 1, "phase": "intent"}
            for path in journals:
                runtime.atomic_json(path, fact)
            other = base.parent / "different-machine" / "operations" / "other.json"
            runtime.atomic_json(other, {"schema": -1})
            (base / "activations" / "foreign").symlink_to(other.parent.parent)
            literal = base / "activations" / "newer" / "operations"
            literal.parent.mkdir()
            target = base.parent / "fixture-operation-directory"
            runtime.atomic_json(target / "literal.json", fact)
            literal.symlink_to(target)
            journals.append(literal / "literal.json")
            backend = machine.MachineDocker()
            with mock.patch.object(runtime, "read_json", wraps=runtime.read_json) as observe:
                pending = backend.unsettled_operations(base, deadline=time.monotonic() + 30)
            self.assertEqual(pending, [(path, fact) for path in sorted(journals)])
            self.assertEqual(observe.call_args_list, [mock.call(path) for path in sorted(journals)])

    def test_absent_inventory_dirs_are_distinct_from_broken_links_and_io_failures(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            backend = machine.MachineDocker()
            self.assertEqual(backend.unsettled_operations(base), [])
            operations = base / "operations"
            operations.symlink_to(base / "missing")
            with self.assertRaisesRegex(runtime.RuntimeFailure, "RuntimeStateUnreadable"):
                backend.unsettled_operations(base)
            operations.unlink()
            operations.mkdir()
            scandir = machine.os.scandir

            def unreadable(path):
                if Path(path) == operations:
                    raise PermissionError("test directory read failure")
                return scandir(path)

            with mock.patch.object(machine.os, "scandir", side_effect=unreadable):
                with self.assertRaisesRegex(runtime.RuntimeFailure, "RuntimeStateUnreadable"):
                    backend.unsettled_operations(base)

    def test_expired_inventory_never_returns_partial_mutations_or_starts_recovery(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory) / "machine"
            operations = base / "operations"
            operations.mkdir(parents=True)
            settled = operations / "a.json"
            unknown = operations / "b.json"
            settled.write_text(json.dumps({"schema": 1, "phase": "settled"}))
            fact = {"schema": 1, "phase": "intent", "kind": "control",
                    "control_root": str(base.parent), "machine": base.name}
            unknown.write_text(json.dumps(fact))
            original = unknown.read_bytes()
            backend = machine.MachineDocker()
            now = [100.0]
            read = runtime.read_json

            def slow_read(path):
                value = read(path)
                now[0] = 105.0
                return value

            with mock.patch.object(machine.time, "monotonic", side_effect=lambda: now[0]), \
                    mock.patch.object(runtime, "read_json", side_effect=slow_read) as observe, \
                    mock.patch.object(runtime, "atomic_json") as write, \
                    mock.patch.object(backend, "command") as command:
                with self.assertRaises(machine.SweepInventoryTimeout):
                    backend.settle_operations(base, inventory_deadline=105.0)
                self.assertEqual(observe.call_args_list, [mock.call(settled)])
                write.assert_not_called()
                command.assert_not_called()
            self.assertEqual(unknown.read_bytes(), original)
            self.assertEqual(backend.unsettled_operations(base), [(unknown, fact)])

    def test_timely_inventory_keeps_invalid_journal_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            (base / "operations").mkdir()
            (base / "operations" / "bad.json").write_text('{"schema":1,"phase":"invalid"}')
            with self.assertRaisesRegex(runtime.RuntimeFailure, "RuntimeStateUnreadable"):
                machine.MachineDocker().settle_operations(base, inventory_deadline=time.monotonic() + 30)



class OwnedContainerCleanupSettlementTests(unittest.TestCase):
    """Exercise the real owner entry, lock and two persisted original journals.

    Independent daemon/inspect doubles supply physical postconditions without
    Docker. These tests protect narrow cleanup settlement and retained failure,
    not actual daemon absence or native-run qualification.
    """

    def fixture(self, directory):
        daemon = "test-daemon"
        owner = machine.MachineOwner(Path(directory), daemon=daemon)
        backend, base = owner.backend, owner.base
        generation, version, identity = "b" * 32, "c" * 64, "d" * 64
        state = dict(schema=machine.PROTOCOL, kind="machine", id=base.name,
            namespace=base.name, daemon_id=daemon, control_root=str(owner.root),
            project=machine.PROJECT, phase="ready", generation=generation, version=version,
            network="owned-network", images={"mc": {"image_id": "sha256:" + "e" * 64}})
        journal = base / "operations" / ("control-" + "a" * 32 + ".json")
        creation = base / "activations" / generation / "operations" / (machine.PROJECT + "-mc-" + "f" * 32 + ".json")
        fact = dict(schema=1, kind="control", phase="command-unknown", mutating=True,
            control_root=str(owner.root), machine=base.name, cli_pid=12345,
            command_dispatched=True, command_exit=0, timed_out=True,
            command_succeeded=False, interrupted=False, leader_waited=True,
            group_exit_confirmed=True, group_exit_observed=True,
            group_exit_observed_monotonic=1234.51)
        request = dict(operation="control", args=["container", "rm", "--force", identity],
            environment=backend.environment, deadline_monotonic=1234.5)
        created = dict(schema=1, phase="settled", container_absent=True,
            container_name=creation.stem, generation=generation,
            image_id=state["images"]["mc"]["image_id"],
            labels={**backend.labels(state), "novarocks.fixture.version": version,
                    "novarocks.fixture.activation": generation},
            create_dispatched=True, create_exit=0, create_reply_id=identity,
            container_id=identity, error="ContainerCleanupFailed", timed_out=True,
            command_exit=143, command_succeeded=False)
        created_request = dict(environment=backend.environment, network=state["network"],
            env_file=str(creation.with_suffix(".env")), script="original secret payload must not escape",
            deadline_monotonic=1230.0)
        for path, value in ((base / "state.json", state), (journal, fact),
                (journal.with_suffix(".request"), request), (creation, created),
                (creation.with_suffix(".request"), created_request)):
            runtime.atomic_json(path, value)
        runtime.atomic_bytes(journal.with_suffix(".stdout"), b"")
        runtime.atomic_bytes(Path(str(journal.with_suffix(".stdout")) + ".stderr"), b"")
        return owner, journal, creation, fact

    def test_exact_original_cleanup_settles_without_replaying_rm_or_success(self):
        with tempfile.TemporaryDirectory() as directory:
            owner, journal, creation, fact = self.fixture(directory)
            other = owner.base / "operations" / ("control-" + "9" * 32 + ".json")
            runtime.atomic_json(other, {"schema": 1, "phase": "command-unknown", "mutating": True})
            originals = {path: path.read_bytes() for path in
                (journal.with_suffix(".request"), creation, creation.with_suffix(".request"),
                 owner.base / "state.json", other)}

            def absent(kind, identity, *, absent_ok):
                self.assertIsNotNone(owner.backend.maintenance_fd)
                self.assertEqual(owner.backend.maintenance_base, owner.base)
                with (owner.base / "maintenance.lock").open("rb") as contender:
                    with self.assertRaises(BlockingIOError):
                        machine.fcntl.flock(contender, machine.fcntl.LOCK_EX | machine.fcntl.LOCK_NB)
                return None

            with mock.patch.object(owner.backend, "daemon_id", return_value="test-daemon"), \
                    mock.patch.object(owner.backend, "inspect", side_effect=absent) as inspect, \
                    mock.patch.object(owner.backend, "command", side_effect=AssertionError("no mutation replay")), \
                    mock.patch.object(owner.backend, "settle_operations", side_effect=AssertionError("one exact obligation only")):
                result = owner.resolve_owned_container_cleanup(journal, creation)
            inspect.assert_called_once_with("container", "d" * 64, absent_ok=True)
            saved = runtime.read_json(journal)
            self.assertEqual(saved["phase"], "settled")
            for key, value in fact.items():
                if key != "phase":
                    self.assertEqual(saved[key], value)
            self.assertFalse(saved["command_succeeded"])
            self.assertTrue(saved["timed_out"])
            self.assertEqual(result["cleanup_obligation"], "settled")
            self.assertNotIn("secret payload", json.dumps(result))
            self.assertEqual({path: path.read_bytes() for path in originals}, originals)
            self.assertIsNone(getattr(owner.backend, "operation_deadline", None))

    def test_missing_foreign_or_incomplete_original_facts_refuse_without_rewrite(self):
        changes = ("foreign-id", "unknown-create", "missing-exit", "wrong-verb",
                   "name-selector", "wrong-image", "wrong-generation", "not-absent", "not-timeout",
                   "foreign-label", "missing-group-exit", "missing-material", "wrong-current-generation",
                   "malformed-image-state", "nonzero-native-exit", "nonempty-original-output")
        for change in changes:
            with self.subTest(change=change), tempfile.TemporaryDirectory() as directory:
                owner, journal, creation, _ = self.fixture(directory)
                target = journal.with_suffix(".request") if change in ("wrong-verb", "name-selector") else creation
                value = runtime.read_json(target)
                if change == "foreign-id":
                    value["container_id"] = "0" * 64
                elif change == "unknown-create":
                    value.pop("create_reply_id")
                elif change == "wrong-verb":
                    value["args"] = ["volume", "rm", "--force", "d" * 64]
                elif change == "name-selector":
                    value["args"][-1] = creation.stem
                elif change == "wrong-image":
                    value["image_id"] = "sha256:" + "0" * 64
                elif change == "wrong-generation":
                    value["generation"] = "0" * 32
                elif change == "not-absent":
                    value["container_absent"] = False
                elif change == "foreign-label":
                    value["labels"]["novarocks.fixture.owner"] = "foreign-machine"
                elif change in ("wrong-current-generation", "malformed-image-state"):
                    target = owner.base / "state.json"
                    value = runtime.read_json(target)
                    if change == "wrong-current-generation":
                        value["generation"] = "0" * 32
                    else:
                        value["images"]["mc"] = None
                elif change in ("missing-exit", "missing-group-exit", "not-timeout", "nonzero-native-exit"):
                    target, value = journal, runtime.read_json(journal)
                    key = {"missing-exit": "leader_waited", "missing-group-exit": "group_exit_observed",
                           "not-timeout": "timed_out", "nonzero-native-exit": "command_exit"}[change]
                    value[key] = 1 if change == "nonzero-native-exit" else False
                if change == "missing-material":
                    creation.with_suffix(".request").unlink()
                elif change == "nonempty-original-output":
                    runtime.atomic_bytes(journal.with_suffix(".stdout"), b"not an empty native reply")
                else:
                    runtime.atomic_json(target, value)
                before = journal.read_bytes()
                with mock.patch.object(owner.backend, "daemon_id", return_value="test-daemon"), \
                        mock.patch.object(owner.backend, "inspect", side_effect=AssertionError("reject before daemon absence")):
                    with self.assertRaises(runtime.RuntimeFailure):
                        owner.resolve_owned_container_cleanup(journal, creation)
                self.assertEqual(journal.read_bytes(), before)

    def test_daemon_absence_error_or_changed_material_never_settles(self):
        for change in ("present", "daemon-error", "daemon-replaced", "changed-request", "deadline-after-observation"):
            with self.subTest(change=change), tempfile.TemporaryDirectory() as directory:
                owner, journal, creation, _ = self.fixture(directory)
                before = journal.read_bytes()
                now = [1000.0]

                def inspect(*args, **kwargs):
                    if change == "present":
                        return {"Id": "d" * 64}
                    if change == "daemon-error":
                        raise runtime.RuntimeFailure("DockerUnavailable", "native absence not observed")
                    if change == "changed-request":
                        request = runtime.read_json(journal.with_suffix(".request"))
                        request["args"][-1] = "0" * 64
                        runtime.atomic_json(journal.with_suffix(".request"), request)
                    if change == "deadline-after-observation":
                        now[0] += owner.timeout + 1
                    return None

                observed = ["test-daemon", "foreign-daemon"] if change == "daemon-replaced" else None
                with mock.patch.object(machine.time, "monotonic", side_effect=lambda: now[0]), \
                        mock.patch.object(owner.backend, "daemon_id", side_effect=observed, return_value="test-daemon"), \
                        mock.patch.object(owner.backend, "inspect", side_effect=inspect):
                    with self.assertRaises(runtime.RuntimeFailure):
                        owner.resolve_owned_container_cleanup(journal, creation)
                self.assertEqual(journal.read_bytes(), before)


if __name__ == "__main__":
    unittest.main()
