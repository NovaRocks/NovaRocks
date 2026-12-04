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

"""Manage the system-disk swap of a NovaRocks Ubuntu 24.04 amd64 OSS worker."""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import platform
import stat
import subprocess
import sys
import tempfile
import uuid


SWAP = Path("/swapfile")
SWAPS = Path("/proc/swaps")
SWAPPINESS = Path("/proc/sys/vm/swappiness")
SIZE = 16 * 1024 ** 3
POLICY = 60
ROOT_UID = ROOT_GID = 0
LOCK = Path("/run/novarocks-dev-swap.lock")
IMAGE_GUARD = Path("/run/novarocks-dev-swap-image")
BOOT_ID = Path("/proc/sys/kernel/random/boot_id")
PRIVATE_WORKER_SWAP = Path("/var/lib/novarocks-ci/private-swap")
HELPER = Path("/usr/local/libexec/novarocks-dev-swap")
UNIT = Path("/etc/systemd/system/novarocks-dev-swap.service")
SYSCTL = Path("/etc/sysctl.d/99-novarocks-dev-swap.conf")
UNIT_TEXT = """[Unit]
Description=Prepare the NovaRocks development worker system-disk swap
DefaultDependencies=no
ConditionPathExists=!/run/novarocks-dev-swap-image
After=local-fs.target swap.target systemd-sysctl.service
Before=sysinit.target shutdown.target
Conflicts=shutdown.target

[Service]
Type=oneshot
ExecStart=/usr/bin/python3 -I /usr/local/libexec/novarocks-dev-swap apply
RemainAfterExit=yes

[Install]
WantedBy=sysinit.target
"""
SYSCTL_TEXT = f"vm.swappiness = {POLICY}\n"


class SwapError(RuntimeError):
    pass


def command(*argv, pass_fds=()):
    return subprocess.run(argv, check=True, text=True, stdout=subprocess.PIPE, pass_fds=pass_fds).stdout.strip()


def kernel_swap():
    lines = SWAPS.read_text().splitlines()
    if not lines or lines[0].split() != ["Filename", "Type", "Size", "Used", "Priority"]:
        raise SwapError("unrecognized kernel swap table")
    if not lines[1:]:
        return False
    if len(lines) != 2:
        raise SwapError("the worker has additional active swap areas")
    fields = lines[1].split()
    expected_usable = SIZE - os.sysconf("SC_PAGE_SIZE")
    if (len(fields) != 5 or fields[:2] != [str(SWAP), "file"]
            or int(fields[2]) * 1024 != expected_usable):
        raise SwapError("the active swap path, type or kernel-reported capacity differs from the worker profile")
    return True


def file_exists(path):
    try:
        path.lstat()
        return True
    except FileNotFoundError:
        return False


def verify_file(path):
    info = path.lstat()
    if (not stat.S_ISREG(info.st_mode) or info.st_dev != SWAP.parent.stat().st_dev
            or info.st_uid != ROOT_UID or info.st_gid != ROOT_GID or info.st_nlink != 1
            or stat.S_IMODE(info.st_mode) != 0o600 or info.st_size != SIZE
            or info.st_blocks * 512 < SIZE):
        raise SwapError(f"swap must be a fully allocated, single-link root:root 0600 file of {SIZE} bytes on the system disk: {path}")


def verify_signature(path, *, pass_fds=()):
    if command("/usr/sbin/blkid", "-p", "-s", "TYPE", "-o", "value", str(path), pass_fds=pass_fds) != "swap":
        raise SwapError(f"existing file has no Linux swap signature: {path}")


def create_swap():
    # Linux reclaims the unnamed allocation if the process dies before linkat.
    # The only published name points to a fully formatted, single-link inode.
    parent = os.open(SWAP.parent, os.O_DIRECTORY | os.O_RDONLY)
    try:
        fd = os.open(".", os.O_TMPFILE | os.O_RDWR, 0o600, dir_fd=parent)
        with os.fdopen(fd, "r+b") as file:
            os.fchmod(fd, 0o600)
            os.posix_fallocate(fd, 0, SIZE)
            private = f"/proc/self/fd/{fd}"
            command("/usr/sbin/mkswap", private, pass_fds=(fd,))
            verify_signature(private, pass_fds=(fd,))
            os.fsync(file.fileno())
            try:
                # dst_dir_fd selects linkat(AT_SYMLINK_FOLLOW) for the proc fd.
                os.link(private, SWAP.name, dst_dir_fd=parent, follow_symlinks=True)
            except FileExistsError:
                return
            os.fsync(parent)
    finally:
        os.close(parent)


def inspect_existing():
    active = kernel_swap()
    if active or file_exists(SWAP):
        verify_file(SWAP)
        if not active:
            verify_signature(SWAP)
    return active


def observe():
    if not kernel_swap():
        raise SwapError(f"{SWAP} is not active")
    verify_file(SWAP)
    value = int(SWAPPINESS.read_text().strip())
    if value != POLICY:
        raise SwapError(f"vm.swappiness is {value}, expected {POLICY}")
    return {"path": str(SWAP), "file_bytes": SIZE, "usable_bytes": SIZE - os.sysconf("SC_PAGE_SIZE"),
            "swappiness": value, "active": True}


def apply():
    with LOCK.open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if file_exists(IMAGE_GUARD):
            raise SwapError("swap allocation is deferred on this image builder until the next boot")
        if not inspect_existing():
            if not file_exists(SWAP):
                create_swap()
            # Validate even if another process installed a file while ours was prepared.
            if not inspect_existing():
                try:
                    command("/usr/sbin/swapon", str(SWAP))
                except subprocess.CalledProcessError:
                    if not kernel_swap():
                        raise
        if int(SWAPPINESS.read_text().strip()) != POLICY:
            SWAPPINESS.write_text(f"{POLICY}\n")
        return observe()


def install_file(path, data, mode):
    path.parent.mkdir(parents=True, exist_ok=True)
    if file_exists(path):
        info = path.lstat()
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != ROOT_UID or info.st_gid != ROOT_GID
                or info.st_nlink != 1 or info.st_mode & 0o022):
            raise SwapError(f"unsafe managed configuration path: {path}")
        if path.read_bytes() == data and stat.S_IMODE(info.st_mode) == mode:
            return
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as file:
        temporary = Path(file.name)
        try:
            file.write(data)
            file.flush()
            os.fchmod(file.fileno(), mode)
            os.fsync(file.fileno())
            os.replace(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)


def check_enabled():
    link = UNIT.parent / "sysinit.target.wants" / UNIT.name
    if (command("/usr/bin/systemctl", "is-enabled", UNIT.name) != "enabled"
            or not link.is_symlink() or link.resolve(strict=True) != UNIT):
        raise SwapError(f"{UNIT.name} is not persistently enabled for sysinit.target")


def check():
    facts = observe()
    check_enabled()
    if SYSCTL.read_text() != SYSCTL_TEXT:
        raise SwapError(f"persistent vm.swappiness setting differs in {SYSCTL}")
    return facts


def empty_image():
    if (kernel_swap() or file_exists(SWAP) or any(SWAP.parent.glob(".novarocks-swap-*"))
            or file_exists(PRIVATE_WORKER_SWAP)):
        raise SwapError("the image builder must have no active swap or swapfiles to capture")


def builder_boot_id():
    if command("/usr/bin/findmnt", "-n", "-o", "FSTYPE", "-T", str(IMAGE_GUARD.parent)) != "tmpfs":
        raise SwapError("the image boot guard requires a temporary /run filesystem")
    return str(uuid.UUID(BOOT_ID.read_text().strip()))


def installed_bytes(path, mode, expected):
    info = path.lstat()
    if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_uid != ROOT_UID
            or info.st_gid != ROOT_GID or stat.S_IMODE(info.st_mode) != mode or path.read_bytes() != expected):
        raise SwapError(f"managed image configuration differs from the prepared input: {path}")
    return expected


def check_image():
    empty_image()
    boot = builder_boot_id()
    installed_bytes(IMAGE_GUARD, 0o644, (boot + "\n").encode())
    installed_bytes(UNIT, 0o644, UNIT_TEXT.encode())
    installed_bytes(SYSCTL, 0o644, SYSCTL_TEXT.encode())
    helper = installed_bytes(HELPER, 0o755, Path(__file__).read_bytes())
    check_enabled()
    return {"path": str(SWAP), "file_bytes": SIZE, "swappiness": POLICY, "activate_on_boot": True,
            "active": False, "file_present": False, "image_guard_boot_id": boot,
            "unit": UNIT.name, "unit_enabled": True, "helper_sha256": hashlib.sha256(helper).hexdigest()}


def install(*, image):
    with LOCK.open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if image:
            empty_image()
            # /run is fresh on a captured worker. Other units started by the
            # remaining image preparation cannot pull swap into the builder boot.
            install_file(IMAGE_GUARD, (builder_boot_id() + "\n").encode(), 0o644)
        else:
            inspect_existing()
            IMAGE_GUARD.unlink(missing_ok=True)
    install_file(HELPER, Path(__file__).read_bytes(), 0o755)
    install_file(UNIT, UNIT_TEXT.encode(), 0o644)
    install_file(SYSCTL, SYSCTL_TEXT.encode(), 0o644)
    command("/usr/bin/systemctl", "daemon-reload")
    command("/usr/bin/systemctl", "enable", UNIT.name)
    if image:
        return check_image()
    # The oneshot has no stop command. Rerunning it also repairs runtime
    # swappiness when a previously successful unit is already marked active.
    command("/usr/bin/systemctl", "restart", UNIT.name)
    return check()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("install", "install-image", "apply", "check", "check-image"))
    args = parser.parse_args()
    try:
        release = platform.freedesktop_os_release()
        if (sys.platform, platform.machine(), release.get("ID"), release.get("VERSION_ID")) != (
                "linux", "x86_64", "ubuntu", "24.04"):
            raise SwapError("the worker swap policy requires native Ubuntu 24.04 amd64")
        if args.action not in ("check", "check-image") and os.geteuid() != 0:
            raise SwapError("only root can install or apply the worker swap policy")
        if command("/usr/bin/findmnt", "-n", "-o", "FSTYPE", "-T", "/") not in ("ext4", "xfs"):
            raise SwapError("the worker swap policy requires an ext4 or XFS system disk")
        if args.action == "check":
            facts = check()
        elif args.action == "check-image":
            facts = check_image()
        elif args.action == "apply":
            facts = apply()
        else:
            facts = install(image=args.action == "install-image")
        print(json.dumps(facts, sort_keys=True))
        return 0
    except (SwapError, OSError, ValueError, subprocess.CalledProcessError) as error:
        print(f"WorkerSwapFailed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
