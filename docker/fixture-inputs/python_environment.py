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

"""Build isolated Python fixture environments from verified local artifacts."""
import json
import os
from pathlib import Path
import shutil
from fixture_inputs import FixtureInputError, normalize_platform, require_relative, run


def interpreter_identity(item):
    version = item["python_version"]
    executable = shutil.which(f"python{version}")
    if executable is None:
        raise FixtureInputError(f"fixture Python interpreter python{version} is required")
    # Preserve the path used to invoke the interpreter, including venv symlinks.
    executable = os.path.abspath(executable)
    identify = (
        "import json, platform, sys, sysconfig; "
        "print(json.dumps([sys.implementation.name, '.'.join(map(str, sys.version_info[:2])), "
        "platform.system().lower() + '/' + platform.machine(), sysconfig.get_config_var('SOABI')]))"
    )
    implementation, actual_version, platform, abi = json.loads(
        run([executable, "-I", "-c", identify], capture=True))
    if (implementation != "cpython" or actual_version != version or not abi
            or normalize_platform(platform) != item["platform"]):
        raise FixtureInputError(
            f"unexpected fixture Python identity: {implementation} {actual_version} {platform} {abi}; "
            f"expected CPython {version} on {item['platform']}"
        )
    return executable, abi


def prepare_environment(item, inputs, store, directory, *, executable=None):
    directory = Path(directory)
    # The command itself reports a missing or unusable interpreter.
    run([executable or f"python{item['python_version']}", "-I", "-m", "venv",
         "--without-pip", str(directory)])
    python = directory / "bin/python"
    actual = run([str(python), "-I", "-c", "import sys; print('%d.%d' % sys.version_info[:2])"], capture=True).strip()
    if actual != item["python_version"]:
        raise FixtureInputError(f"fixture Python version mismatch: expected {item['python_version']}, observed {actual}")
    artifacts = Path(store) / "artifacts"
    pip = artifacts / require_relative(item["pip_artifact"])
    runner = ("import sys,runpy; wheel=sys.argv.pop(1); sys.path.insert(0,wheel); "
              "sys.argv[0]='pip'; runpy.run_module('pip',run_name='__main__')")
    bootstrap = [str(artifacts / require_relative(value)) for value in item["bootstrap_artifacts"]]
    run([str(python), "-I", "-c", runner, str(pip), "--isolated", "install",
         "--no-index", "--no-deps", "--no-compile", *bootstrap])
    requirements = directory / "requirements.txt"
    requirements.write_text("".join(f"{name}=={version} --hash=sha256:{inputs['artifacts'][item['package_artifacts'][name]]['sha256']}\n"
                                    for name, version in sorted(item["packages"].items())))
    if "distribution" in item:
        parents = sorted({(artifacts / require_relative(name)).parent
                          for name in item["package_artifacts"].values()})
    else:
        parents = [artifacts / require_relative(item["wheelhouse"])]
    install = [str(python), "-I", "-m", "pip", "--isolated", "install", "--no-index"]
    for parent in parents:
        install.extend(("--find-links", str(parent)))
    run(install + ["--no-deps", "--no-build-isolation", "--no-compile",
                   "--require-hashes", "-r", str(requirements)])
    run([str(python), "-I", "-m", "pip", "--isolated", "check"])
    if "oss2" in item["packages"]:
        run([str(python), "-I", "-c",
             "from oss2.credentials import Credentials; from alibabacloud_credentials.provider import EcsRamRoleCredentialsProvider"])


def check_distribution(python, distribution, expected_version):
    actual = run([str(python), "-I", "-c",
                  "from importlib.metadata import version; import sys; print(version(sys.argv[1]))",
                  distribution], capture=True).strip()
    if actual != expected_version:
        raise FixtureInputError(
            f"fixture Python distribution {distribution} reports {actual!r}, expected {expected_version!r}"
        )
