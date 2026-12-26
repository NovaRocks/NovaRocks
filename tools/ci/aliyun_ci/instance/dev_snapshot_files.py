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

"""Inventory and copy the selected files without linking back to a working disk."""
from __future__ import annotations

import errno
import os
from pathlib import Path
import stat

from . import dev_build


def empty_disk(path):
    path = Path(path)
    if path.resolve(strict=True) != path or any(p.name != 'lost+found' for p in path.iterdir()):
        raise ValueError('snapshot destination must be an empty mounted directory')
    return path


def _copy_data(src, dst, size):
    with src.open('rb', buffering=0) as source, dst.open('xb') as target:
        # SEEK_DATA skips holes, including a trailing hole or an entirely sparse file.
        offset = 0
        while offset < size:
            try:
                data = source.seek(offset, os.SEEK_DATA)
            except OSError as error:
                if error.errno == errno.ENXIO:
                    break
                raise
            end = min(source.seek(data, os.SEEK_HOLE), size)
            source.seek(data)
            target.seek(data)
            while data < end:
                block = source.read(min(end - data, 1024 * 1024))
                if not block:
                    raise ValueError('snapshot source changed during copy')
                target.write(block)
                data += len(block)
            offset = end
        target.truncate(size)


class Selection:
    """Keep physical roots separate from the canonical paths on a publication disk."""

    def __init__(self, roots):
        self.roots = roots
        self.items = {}

    @classmethod
    def disk(cls, path):
        return cls({name: Path(path) / name for name in ('tasks', 'cargo-git', 'cargo-registry')})

    def add(self, name, *, recursive=False):
        name = Path(name)
        if name.is_absolute() or '..' in name.parts or not name.parts or name.parts[0] not in self.roots:
            raise ValueError(f'invalid snapshot member: {name}')
        if name.parent != Path('.'):
            if name.parent not in self.items:
                self.add(name.parent)
            if not stat.S_ISDIR(self.items[name.parent][1].st_mode):
                raise ValueError(f'redirected snapshot parent: {name}')
        src = self.roots[name.parts[0]].joinpath(*name.parts[1:])
        info = src.lstat()
        if not (stat.S_ISDIR(info.st_mode) or stat.S_ISREG(info.st_mode) or stat.S_ISLNK(info.st_mode)):
            raise ValueError(f'unsupported snapshot member: {name}')
        if info.st_mode & (stat.S_ISUID | stat.S_ISGID):
            raise ValueError(f'privileged snapshot member: {name}')
        self.items[name] = src, info
        if recursive and stat.S_ISDIR(info.st_mode):
            for child in src.iterdir():
                self.add(name / child.name, recursive=True)

    def usage(self, prefix=Path('.')):
        seen = set()
        allocated = logical = 0
        for name, (_, info) in self.items.items():
            identity = info.st_dev, info.st_ino
            if identity in seen or not name.is_relative_to(prefix):
                continue
            seen.add(identity)
            allocated += info.st_blocks * 512
            if not stat.S_ISDIR(info.st_mode):
                logical += info.st_size
        return dict(logical_bytes=logical, allocated_bytes=allocated, inodes=len(seen))

    def manifest(self, *, closed=False):
        entries, linked, references = {}, {}, {}
        for name in sorted(self.items):
            src, info = self.items[name]
            item = entries[str(name)] = dict(mode=stat.S_IMODE(info.st_mode), mtime_ns=info.st_mtime_ns,
                                           uid=info.st_uid, gid=info.st_gid)
            if stat.S_ISDIR(info.st_mode):
                item.update(kind='directory')
            elif stat.S_ISLNK(info.st_mode):
                target = os.readlink(src)
                if (os.path.isabs(target) or src.resolve(strict=True) not in self._allowed
                        or src.resolve() != self._link_target(name, target)):
                    raise ValueError(f'symlink leaves the selected files: {name}')
                item.update(kind='symlink', target=target)
            else:
                identity = info.st_dev, info.st_ino
                references[identity] = references.get(identity, 0) + 1
                if identity in linked:
                    item.update(kind='hardlink', target=linked[identity])
                else:
                    linked[identity] = str(name)
                    item.update(kind='file', size=info.st_size, sha256=dev_build.sha256(src))
        if closed:
            for name, (_, info) in self.items.items():
                if stat.S_ISREG(info.st_mode) and info.st_nlink != references[info.st_dev, info.st_ino]:
                    raise ValueError(f'external hard link on snapshot: {name}')
        return entries

    @property
    def _allowed(self):
        return {src for src, info in self.items.values() if not stat.S_ISLNK(info.st_mode)}

    def _link_target(self, name, target):
        relative = Path(os.path.normpath(name.parent / target))
        if relative not in self.items or relative.parts[0] != name.parts[0]:
            raise ValueError(f'unselected snapshot symlink target: {name}')
        return self.items[relative][0].resolve(strict=True)

    def copy(self, destination, entries):
        """Create a private copy. Restore directory attributes after the last child."""
        destination = empty_disk(destination)
        for name in sorted(self.items):
            src, _ = self.items[name]
            dst = destination / name
            item = entries[str(name)]
            if item['kind'] == 'directory':
                dst.mkdir()
            elif item['kind'] == 'symlink':
                dst.symlink_to(item['target'])
            elif item['kind'] == 'hardlink':
                os.link(destination / item['target'], dst)
            else:
                _copy_data(src, dst, item['size'])
        for name in sorted(self.items, reverse=True):
            item = entries[str(name)]
            dst = destination / name
            if item['kind'] != 'symlink':
                dst.chmod(item['mode'])
            os.utime(dst, ns=(item['mtime_ns'],) * 2, follow_symlinks=False)
        copied = Selection.disk(destination)
        for root in copied.roots:
            copied.add(root, recursive=True)
        if copied.manifest(closed=True) != entries:
            raise ValueError('snapshot contents, attributes or hard links changed during copy')
        return copied
