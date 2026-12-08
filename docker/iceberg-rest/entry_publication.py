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

"""Atomic, immutable worktree configuration; no service ownership or references."""
from __future__ import annotations

import copy
import hashlib
import os
from pathlib import Path
import shutil
import uuid

import fixture_runtime as runtime

SCHEMA = 2
# Presentation changes get a fresh immutable identity without rewriting files
# still pinned by an existing consumer. Readers verify older schema-2 records.
ROLE_VOCABULARY_REVISION = 16
COORDINATOR_STATE_STORE_REVISION = 17
RENDERER_REVISION = COORDINATOR_STATE_STORE_REVISION
REST_ONLY_REVISION = 14
ROLE_CATALOGS_REVISION = 10
ROLE_DIRECTORIES_REVISION = 11
# Stable slots keep installation IDs and application data roots across publication revisions.
STABLE_ROLE_SLOTS = {
    "coordinator": "fe",
    "worker0": "be0",
    "worker1": "be1",
    "worker2": "be2",
}
ROLE_INSTANCES = tuple(STABLE_ROLE_SLOTS)
LEGACY_CATALOG_SQL = "ice-rest-catalog.sql"
_LEGACY_ROLE_CONFIGS = ("fe.toml", "be.toml")
_PUBLICATION_LINKS = tuple(name for name in runtime.ENTRY_FILES if name not in _LEGACY_ROLE_CONFIGS)
_ROLE_INPUTS = (
    "catalog/ice_rest.properties",
    "catalog/ice_rest_mv.properties",
    "novarocks/catalog-extensions/ice_rest.properties",
    "novarocks/catalog-extensions/ice_rest_mv.properties",
    "novarocks/catalog-extensions/storage-scope.json",
)
_LEGACY_ROLE_INPUTS = (*_ROLE_INPUTS, "novarocks/catalog/ice_hadoop.properties")


def role_etc_path(instance, revision=ROLE_VOCABULARY_REVISION):
    if instance not in ROLE_INSTANCES:
        raise ValueError(f"Invalid role instance: {instance}")
    name = STABLE_ROLE_SLOTS[instance] if revision < ROLE_VOCABULARY_REVISION else instance
    return f"roles/{name}"


def files_for_renderer(revision):
    if revision < 8:
        return (*runtime.ENTRY_FILES, LEGACY_CATALOG_SQL)
    if revision < ROLE_CATALOGS_REVISION:
        return runtime.ENTRY_FILES
    role_inputs = _LEGACY_ROLE_INPUTS if revision < REST_ONLY_REVISION else _ROLE_INPUTS
    if revision < ROLE_DIRECTORIES_REVISION:
        return (*_PUBLICATION_LINKS, *(
            f"roles/{role}/{part}" for role in ("fe", "be")
            for part in (f"{role}.toml", *role_inputs)
        ))
    return (*_PUBLICATION_LINKS, *(
        f"{role_etc_path(instance, revision)}/{part}" for instance in ROLE_INSTANCES
        for part in ("node.properties", "config.properties", "novarocks.properties", "jvm.config", *role_inputs)
    ))


def _publication_file(directory, name):
    path = directory / name
    parents = Path(name).parents
    if not path.is_file() or path.is_symlink() or any((directory / part).is_symlink() for part in parents):
        raise runtime.RuntimeFailure("IncompletePublication", name)
    return path


def _hash(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def read(entry: Path):
    entry = entry.resolve()
    pointer = entry / "published"
    if not pointer.is_symlink():
        if pointer.exists() or any((entry / n).exists() or (entry / n).is_symlink() for n in runtime.ENTRY_FILES):
            raise runtime.RuntimeFailure("RuntimeStateUnreadable", "entry has no publication pointer")
        return None
    directory = pointer.resolve(strict=False)
    if directory.parent != (entry / "publications").resolve():
        raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "publication points outside its entry")
    metadata = runtime.read_json(directory / "entry.json")
    if metadata.get("schema") != SCHEMA or metadata.get("entry_root") != str(entry):
        raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "obsolete or foreign entry; prepare it explicitly")
    if runtime.digest(metadata) != directory.name:
        raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "publication metadata changed")
    files = runtime.read_json(directory / "files.json")
    if set(files) != set(files_for_renderer(metadata.get("renderer_revision", 0))):
        raise runtime.RuntimeFailure("IncompletePublication", "publication file set differs")
    for name, expected in files.items():
        path = _publication_file(directory, name)
        if _hash(path) != expected:
            raise runtime.RuntimeFailure("IncompletePublication", name)
    return {**metadata, "published_dir": str(directory)}


def publish(entry: Path, metadata, renderer, *, hook=lambda name: None):
    """Caller holds the entry lock, and the machine lock for ready publications."""
    entry = entry.resolve()
    value = copy.deepcopy(metadata)
    value.pop("published_dir", None)
    value.update(schema=SCHEMA, entry_root=str(entry), renderer_revision=RENDERER_REVISION)
    config = value['config']
    if config.get('update_current'):
        current = Path(config['current_link'])
        if current.parent.resolve() != entry.parent or (current.exists() and not current.is_symlink()):
            raise runtime.RuntimeFailure('RuntimeIdentityMismatch', 'invalid current entry locator')
    identity = runtime.digest(value)
    directory = entry / "publications" / identity
    staging = directory.with_name(".prepare-" + uuid.uuid4().hex)
    staging.mkdir(parents=True, mode=0o700)
    context = {**value, "env_id": value["worktree"], "publication_dir": str(directory),
               "stable_runtime_dir": str(entry)}
    try:
        runtime.atomic_json(staging / "entry.json", value)
        renderer(context, staging)
        hashes = {}
        for name in files_for_renderer(value["renderer_revision"]):
            hashes[name] = _hash(_publication_file(staging, name))
        runtime.atomic_json(staging / "files.json", hashes)
        paths = [staging / name for name in (*hashes, "entry.json", "files.json")]
        directories = {staging}
        for path in paths:
            with path.open("rb") as handle:
                os.fsync(handle.fileno())
            directories.update(parent for parent in path.parents if staging in parent.parents)
        for path in sorted(directories, key=lambda directory: len(directory.parts), reverse=True):
            runtime.fsync_directory(path)
        hook("publication.prepared")
        if directory.exists():
            if runtime.read_json(directory / "entry.json") != value or runtime.read_json(directory / "files.json") != hashes:
                raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "immutable publication differs")
            for name, expected in hashes.items():
                if _hash(_publication_file(directory, name)) != expected:
                    raise runtime.RuntimeFailure("IncompletePublication", name)
        else:
            os.rename(staging, directory)
            runtime.fsync_directory(directory.parent)
        links = runtime.ENTRY_FILES if value["renderer_revision"] < ROLE_CATALOGS_REVISION else _PUBLICATION_LINKS
        for name in links:
            link = entry / name
            target = "published/" + name
            if link.is_symlink() and os.readlink(link) == target:
                continue
            temporary = entry / (".link-" + uuid.uuid4().hex)
            temporary.symlink_to(target)
            os.replace(temporary, link)
        runtime.fsync_directory(entry)
        hook("publication.before_swap")
        temporary = entry / (".published-" + uuid.uuid4().hex)
        temporary.symlink_to(Path("publications") / identity)
        os.replace(temporary, entry / "published")
        retired_links = [LEGACY_CATALOG_SQL] if value["renderer_revision"] >= 8 else []
        if value["renderer_revision"] >= ROLE_CATALOGS_REVISION:
            retired_links.extend(_LEGACY_ROLE_CONFIGS)
        for name in retired_links:
            retired = entry / name
            if retired.is_symlink() and os.readlink(retired) == "published/" + name:
                retired.unlink()
        runtime.fsync_directory(entry)
        config = value["config"]
        if config.get("update_current"):
            current = Path(config["current_link"])
            if current.parent.resolve() != entry.parent or (current.exists() and not current.is_symlink()):
                raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "invalid current entry locator")
            temporary = current.with_name(".current-" + uuid.uuid4().hex)
            temporary.symlink_to(entry.name)
            os.replace(temporary, current)
            runtime.fsync_directory(current.parent)
        return {**value, "published_dir": str(directory)}
    finally:
        if staging.exists():
            shutil.rmtree(staging)
