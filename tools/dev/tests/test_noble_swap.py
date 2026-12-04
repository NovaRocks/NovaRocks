#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied. See the License for the
# specific language governing permissions and limitations
# under the License.

"""Exercise worker swap ownership without touching the host kernel."""
import importlib.util
import os
from pathlib import Path
import signal
import sys
import subprocess
import tempfile
import traceback
import unittest
from unittest.mock import patch


source = Path(__file__).resolve().parents[1] / "noble_swap.py"
spec = importlib.util.spec_from_file_location("noble_swap", source)
swap = importlib.util.module_from_spec(spec)
spec.loader.exec_module(swap)


class NobleSwapTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        base = Path(folder.name).resolve()
        self.calls = []
        self.enabled = False
        self.size = os.sysconf("SC_PAGE_SIZE") * 8
        for key, value in {"SWAP": base / "swapfile", "SWAPS": base / "proc-swaps",
                "SWAPPINESS": base / "vm-swappiness", "LOCK": base / "lock",
                "IMAGE_GUARD": base / "guard", "BOOT_ID": base / "kernel-boot-id",
                "PRIVATE_WORKER_SWAP": base / "old-worker-swap", "HELPER": base / "system/helper",
                "UNIT": base / "unit/novarocks-dev-swap.service", "SYSCTL": base / "sysctl/99-novarocks.conf",
                "ROOT_UID": os.geteuid(), "ROOT_GID": base.stat().st_gid, "SIZE": self.size}.items():
            setting = patch.object(swap, key, value)
            setting.start()
            self.addCleanup(setting.stop)
        cmds = patch.object(swap, "command", side_effect=self.command)
        cmds.start()
        self.addCleanup(cmds.stop)
        swap.SWAPPINESS.write_text("10\n")
        swap.BOOT_ID.write_text("74a93b39-3ab5-42c3-b535-16211f30bbd8\n")
        self.kernel()

    def kernel(self, active=None):
        header = "Filename Type Size Used Priority\n"
        kib = (self.size - os.sysconf("SC_PAGE_SIZE")) // 1024
        swap.SWAPS.write_text(header + (f"{active} file {kib} 12 -2\n" if active else ""))

    def file(self, *, signed=False):
        swap.SWAP.write_bytes((b"SWAP" if signed else b"DATA") + os.urandom(self.size - 4))
        swap.SWAP.chmod(0o600)

    def command(self, *args, pass_fds=()):
        self.calls.append(args)
        name = Path(args[0]).name
        if name == "findmnt":
            return "tmpfs"
        if name == "blkid":
            return "swap" if Path(args[-1]).read_bytes()[:4] == b"SWAP" else "foreign"
        if name == "mkswap":
            self.assertNotEqual(Path(args[-1]), swap.SWAP)
            with Path(args[-1]).open("r+b") as file:
                file.write(b"SWAP")
        elif name == "swapon":
            self.kernel(swap.SWAP)
        elif name == "systemctl":
            if args[1] == "enable":
                self.enabled = "enabled"
                link = swap.UNIT.parent / "sysinit.target.wants" / swap.UNIT.name
                link.parent.mkdir(exist_ok=True)
                if not link.is_symlink():
                    link.symlink_to(swap.UNIT)
            elif args[1] == "restart":
                swap.apply()
            elif args[1] == "is-enabled":
                if not self.enabled:
                    raise subprocess.CalledProcessError(1, args)
                return self.enabled
        else:
            self.fail(f"unexpected command {args}")
        return ""

    def commands(self, name):
        return [argv for argv in self.calls if Path(argv[0]).name == name]

    def test_existing_active_file_is_adopted_without_reading_or_writing_pages(self):
        self.file()
        content = swap.SWAP.read_bytes()
        self.kernel(swap.SWAP)
        installed = swap.install(image=False)
        self.assertTrue(installed["active"])
        self.assertEqual(installed["swappiness"], 60)
        self.assertEqual(swap.SWAP.read_bytes(), content)
        self.assertFalse(self.commands("blkid"))
        self.assertFalse(self.commands("mkswap"))
        self.assertFalse(self.commands("swapon"))
        self.assertTrue(self.enabled)
        self.assertEqual(swap.check(), installed)

    def test_image_stays_empty_and_worker_creates_then_reactivates_signed_file_on_reboot(self):
        self.assertFalse(swap.install(image=True)["active"])
        self.assertTrue(self.enabled)
        self.assertFalse(swap.SWAP.exists())
        self.assertEqual(swap.SWAPPINESS.read_text(), "10\n")
        self.assertIn("WantedBy=sysinit.target", swap.UNIT.read_text())
        self.assertIn("ConditionPathExists=!/run/novarocks-dev-swap-image", swap.UNIT.read_text())
        self.assertFalse([c for c in self.commands("systemctl") if c[1] == "restart"])
        with self.assertRaisesRegex(swap.SwapError, "image builder"):
            swap.apply()
        swap.IMAGE_GUARD.unlink()  # /run on a new instance is fresh.
        with patch.object(swap, "create_swap", side_effect=lambda: self.file(signed=True)) as create:
            self.assertTrue(swap.apply()["active"])
        create.assert_called_once_with()
        inode = swap.SWAP.stat().st_ino
        self.kernel()
        swap.SWAPPINESS.write_text("25\n")
        self.assertEqual(swap.apply()["swappiness"], 60)
        self.assertEqual(swap.SWAP.stat().st_ino, inode)
        self.assertEqual(len(self.commands("swapon")), 2)

    def test_invalid_file_and_foreign_swap_are_preserved(self):
        self.file()
        original = swap.SWAP.read_bytes()
        with self.assertRaisesRegex(swap.SwapError, "signature"):
            swap.install(image=False)
        self.assertEqual(swap.SWAP.read_bytes(), original)
        self.assertFalse(swap.UNIT.exists())
        self.kernel("/different/path")
        with self.assertRaisesRegex(swap.SwapError, "active swap path"):
            swap.apply()
        self.assertFalse(self.commands("swapon"))
        self.assertFalse(self.commands("mkswap"))

    def test_wrong_file_geometry_or_links_are_not_formatted(self):
        self.file(signed=True)
        target = swap.SWAP.with_name("target")
        swap.SWAP.rename(target)
        swap.SWAP.symlink_to(target)
        with self.assertRaisesRegex(swap.SwapError, "single-link"):
            swap.apply()
        swap.SWAP.unlink()
        os.link(target, swap.SWAP)
        with self.assertRaisesRegex(swap.SwapError, "single-link"):
            swap.apply()
        target.unlink()
        swap.SWAP.chmod(0o644)
        with self.assertRaisesRegex(swap.SwapError, "0600"):
            swap.apply()
        swap.SWAP.chmod(0o600)
        swap.SWAP.write_bytes(b"short")
        with self.assertRaisesRegex(swap.SwapError, "bytes"):
            swap.apply()
        self.assertFalse(self.commands("mkswap"))

    def test_capture_rejects_active_inactive_and_orphan_swap_payloads(self):
        self.file(signed=True)
        for active in (swap.SWAP, None):
            self.kernel(active)
            with self.assertRaisesRegex(swap.SwapError, "image builder"):
                swap.install(image=True)
        swap.SWAP.rename(swap.SWAP.with_name(".novarocks-swap-interrupted"))
        with self.assertRaisesRegex(swap.SwapError, "image builder"):
            swap.install(image=True)
        self.assertFalse(swap.UNIT.exists())

    def test_pre_capture_check_is_readonly_and_rejects_config_or_boot_drift(self):
        prepared = swap.install(image=True)
        self.assertEqual(swap.check_image(), prepared)
        self.assertTrue(prepared["unit_enabled"])
        self.assertFalse(prepared["file_present"])
        self.calls.clear()
        self.assertEqual(swap.check_image(), prepared)
        self.assertEqual([call[1] for call in self.commands("systemctl")], ["is-enabled"])
        self.assertFalse(swap.SWAP.exists())
        for path in (swap.IMAGE_GUARD, swap.UNIT, swap.SYSCTL, swap.HELPER):
            with self.subTest(path=path):
                original = path.read_bytes()
                path.write_bytes(b"changed")
                with self.assertRaises(swap.SwapError):
                    swap.check_image()
                self.assertEqual(path.read_bytes(), b"changed")
                path.write_bytes(original)
        self.enabled = False
        with self.assertRaises(subprocess.CalledProcessError):
            swap.check_image()
        self.enabled = "enabled-runtime"
        with self.assertRaisesRegex(swap.SwapError, "persistently enabled"):
            swap.check_image()
        self.enabled = "enabled"
        link = swap.UNIT.parent / "sysinit.target.wants" / swap.UNIT.name
        link.unlink()
        with self.assertRaisesRegex(swap.SwapError, "persistently enabled"):
            swap.check_image()
        link.symlink_to(swap.UNIT)
        swap.BOOT_ID.write_text("16f77b9b-129f-4c77-8ac5-4ddbba070640\n")
        with self.assertRaisesRegex(swap.SwapError, "configuration differs"):
            swap.check_image()

    def test_pre_capture_check_rejects_swap_created_after_preparation(self):
        swap.install(image=True)
        self.file(signed=True)
        with self.assertRaisesRegex(swap.SwapError, "image builder"):
            swap.check_image()
        swap.SWAP.unlink()
        self.kernel("/other-swap")
        with self.assertRaises(swap.SwapError):
            swap.check_image()
        self.kernel()
        swap.PRIVATE_WORKER_SWAP.mkdir()
        with self.assertRaisesRegex(swap.SwapError, "image builder"):
            swap.check_image()

    def test_warm_check_observes_only_and_fails_on_drift(self):
        self.file(signed=True)
        self.kernel(swap.SWAP)
        with self.assertRaisesRegex(swap.SwapError, "swappiness"):
            swap.check()
        self.assertEqual(swap.SWAPPINESS.read_text(), "10\n")
        self.assertFalse(self.calls)


@unittest.skipUnless(sys.platform == "linux" and hasattr(os, "O_TMPFILE")
                     and Path("/usr/sbin/mkswap").exists() and Path("/usr/sbin/blkid").exists(),
                     "requires Linux O_TMPFILE, mkswap and blkid")
class SwapPublicationTests(unittest.TestCase):
    """Exercise real descriptor publication; virtualize only kernel swap activation."""

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        self.disk = root / "disk"
        self.disk.mkdir()
        self.active = False
        self.formats = []
        for key, value in {"SWAP": self.disk / "swapfile", "SIZE": 4 * 1024 ** 2,
                "ROOT_UID": os.geteuid(), "ROOT_GID": self.disk.stat().st_gid,
                "LOCK": root / "lock", "IMAGE_GUARD": root / "guard",
                "SWAPPINESS": root / "swappiness"}.items():
            changed = patch.object(swap, key, value)
            changed.start()
            self.addCleanup(changed.stop)
        swap.SWAPPINESS.write_text("60\n")
        kernel = patch.object(swap, "kernel_swap", side_effect=lambda: self.active)
        kernel.start()
        self.addCleanup(kernel.stop)
        real_command = swap.command

        def run(*argv, **kwargs):
            if argv[0] == "/usr/sbin/swapon":
                self.active = True
                return ""
            if argv[0] == "/usr/sbin/mkswap":
                self.formats.append(argv[-1])
            return real_command(*argv, **kwargs)

        commands = patch.object(swap, "command", side_effect=run)
        commands.start()
        self.addCleanup(commands.stop)

    def kill_after(self, operation):
        # A fresh process owns all descriptors, so SIGKILL also exercises kernel
        # cleanup even when no Python finally block or signal handler can run.
        pid = os.fork()
        if pid == 0:
            original = getattr(os, operation)
            def interrupt(*args, **kwargs):
                original(*args, **kwargs)
                os.kill(os.getpid(), signal.SIGKILL)
            try:
                with patch.object(os, operation, side_effect=interrupt):
                    swap.create_swap()
            except BaseException:
                traceback.print_exc()
            os._exit(2)
        _, status = os.waitpid(pid, 0)
        self.assertEqual(os.waitstatus_to_exitcode(status), -signal.SIGKILL)

    def test_kill_after_allocation_releases_disk_for_retry(self):
        self.kill_after("posix_fallocate")
        self.assertEqual(list(self.disk.iterdir()), [])
        self.assertTrue(swap.apply()["active"])
        self.assertEqual(len(self.formats), 1)
        self.assertEqual(swap.SWAP.stat().st_nlink, 1)

    def test_kill_after_link_leaves_one_signed_inode_which_retry_adopts(self):
        self.kill_after("link")
        self.assertEqual(list(self.disk.iterdir()), [swap.SWAP])
        previous = swap.SWAP.stat()
        self.assertEqual(previous.st_nlink, 1)
        self.assertTrue(swap.apply()["active"])
        self.assertEqual(swap.SWAP.stat().st_ino, previous.st_ino)
        self.assertEqual(self.formats, [])

    def test_interleaved_creator_is_never_overwritten(self):
        foreign = b"other creator"
        link = os.link
        def interleave(*args, **kwargs):
            swap.SWAP.write_bytes(foreign)
            return link(*args, **kwargs)
        with patch.object(os, "link", side_effect=interleave), self.assertRaises(swap.SwapError):
            swap.apply()
        self.assertEqual(swap.SWAP.read_bytes(), foreign)
        self.assertFalse(self.active)
        self.assertEqual(list(self.disk.iterdir()), [swap.SWAP])


if __name__ == "__main__":
    unittest.main()
