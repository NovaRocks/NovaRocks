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

"""Select the developer's Cargo source without copying credentials or personal configuration."""
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile
import tomllib

ALIYUN = 'sparse+https://mirrors.aliyun.com/crates.io-index/'
CHOICES = ('aliyun', 'crates-io')
MIRROR = f'''[source.crates-io]
replace-with = "aliyun"

[source.aliyun]
registry = "{ALIYUN}"
'''


def account_config(cargo):
    # Cargo gives the extensionless file precedence when both names exist.
    for name in ('config', 'config.toml'):
        path = cargo / name
        if path.exists() or path.is_symlink():
            if not path.is_file():
                raise ValueError('invalid Cargo configuration path')
            return path
    return None


def identify(path):
    if path is None:
        return 'crates-io'
    values = tomllib.loads(path.read_text())
    sources = values.get('source', {})
    default = sources.get('crates-io', {})
    if not default:
        return 'crates-io'
    alias = default.get('replace-with')
    if (set(default) == {'replace-with'} and isinstance(alias, str)
            and sources.get(alias) == {'registry': ALIYUN}):
        return 'aliyun'
    # Never export URLs, local paths or credentials from arbitrary user sources.
    return 'custom-' + hashlib.sha256(json.dumps(sources, sort_keys=True).encode()).hexdigest()


def install(cargo, source):
    """Install a public mapping only when the account has no explicit configuration."""
    if source == 'crates-io':
        return
    if source != 'aliyun':
        raise ValueError('restore the original explicit Cargo source before using this disk')
    cargo.mkdir(mode=0o700, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=cargo, mode='w') as staged:
        staged.write(MIRROR)
        staged.flush()
        try:
            os.link(staged.name, cargo / 'config.toml')
        except FileExistsError:
            pass  # Read the winner below. Never truncate a competing configuration.


def configure(home, requested, *, snapshot=False):
    if requested not in CHOICES:
        raise ValueError('invalid development Cargo registry')
    cargo = home / '.cargo'
    receipt = home / '.novarocks-dev' / '.cargo-registry.json'
    original = json.loads(receipt.read_bytes())['source'] if receipt.exists() else None
    current = account_config(cargo)
    if current is None:
        install(cargo, original if original is not None else requested)
        current = account_config(cargo)
    source = identify(current)
    if snapshot and source != requested:
        raise ValueError('effective Cargo source differs from the selected snapshot')
    if original is not None and source != original:
        raise ValueError('Cargo source changed on a retained work disk')
    if original is None:
        with tempfile.NamedTemporaryFile(dir=receipt.parent, mode='w') as staged:
            json.dump({'source': source}, staged)
            staged.flush()
            try:
                os.link(staged.name, receipt)
            except FileExistsError:
                if json.loads(receipt.read_bytes())['source'] != source:
                    raise ValueError('different Cargo sources selected concurrently')
    return source


if __name__ == '__main__':
    home, requested, mode = sys.argv[1:]
    if os.geteuid() == 0 or Path.home() != Path(home):
        raise ValueError('configure Cargo as the verified development account')
    print(json.dumps({'source': configure(Path(home), requested, snapshot=mode == 'snapshot')}))
