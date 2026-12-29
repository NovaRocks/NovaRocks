#!/usr/bin/env python3
"""Prepare only missing fixture inputs from the project's recommended recipes."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import shutil
import sys
import tempfile
import urllib.request
from urllib.parse import urlsplit

from fixture_inputs import (
    FixtureInputError, CONSUMER_INPUT_ROOTS, canonical_bytes, definition_sha256,
    fixture_store, fixture_store_lock,
    helm_configmaps, inspect_image, load_inputs, read_json, read_recommendations, resolve_inputs,
    native_platform, require_relative, run, run_owned_check, sha256_bytes, sha256_file, validate_artifact,
    verify_aws_emulator, write_trino_helm_directories,
)

SCRIPT_DIR = Path(__file__).resolve().parent


def download(url: str, output: Path) -> None:
    request = urllib.request.Request(url, headers={"User-Agent": "NovaRocks-fixture-provision/1"})
    try:
        with urllib.request.urlopen(request, timeout=90) as source, output.open("xb") as target:
            shutil.copyfileobj(source, target)
    except OSError as error:
        raise FixtureInputError(f"fixture artifact download failed: {url}: {error}") from error


def parse_image_sources(specs: list[str], image_names: set[str]) -> dict[str, str]:
    """Parse explicit transport-only source overrides.

    The override selects the acquisition repository; the declared release and
    requested build platform remain explicit recipe inputs.
    """
    overrides: dict[str, str] = {}
    for spec in specs:
        name, separator, source = spec.partition("=")
        if not separator or not name or not source:
            raise FixtureInputError(
                "--image-source must use logical-name=transport-repository"
            )
        if name not in image_names:
            raise FixtureInputError(f"unknown fixture image override: {name}")
        if any(character.isspace() for character in source) or "@" in source:
            raise FixtureInputError(
                "fixture image transport repository must not contain whitespace or a digest"
            )
        if name in overrides:
            raise FixtureInputError(f"duplicate fixture image override: {name}")
        overrides[name] = source
    return overrides


def parse_artifact_url_prefixes(specs: list[str] | None) -> dict[str, str]:
    """Choose explicit HTTPS transports without changing locked content identity."""
    overrides: dict[str, str] = {}
    for spec in specs or []:
        if not isinstance(spec, str):
            raise FixtureInputError("--artifact-url-prefix must use ORIGINAL=TRANSPORT")
        original, separator, transport = spec.partition("=")
        if not separator:
            raise FixtureInputError("--artifact-url-prefix must use ORIGINAL=TRANSPORT")
        for prefix in (original, transport):
            try:
                parsed = urlsplit(prefix)
                valid = (prefix.startswith("https://") and prefix.endswith("/")
                         and bool(parsed.hostname) and parsed.port != 0
                         and parsed.username is None and parsed.password is None
                         and not parsed.query and not parsed.fragment
                         and not any(c.isspace() or ord(c) < 32 or ord(c) == 127 for c in prefix)
                         and not any(c in prefix for c in "?#\\"))
            except ValueError:
                valid = False
            if not valid:
                raise FixtureInputError("artifact URL prefixes require HTTPS directory URLs without userinfo, query or fragment")
        if any(original.startswith(previous) or previous.startswith(original) for previous in overrides):
            raise FixtureInputError("duplicate or overlapping artifact URL prefixes")
        overrides[original] = transport
    return overrides


def artifact_transport_url(url: str, prefixes: dict[str, str]) -> str:
    # Match exactly once against the locked URL, never against a rewritten URL.
    for original, transport in prefixes.items():
        if url.startswith(original):
            return transport + url[len(original):]
    return url


def build_context(
    lock: dict[str, Any], name: str, repo_root: Path, artifacts_dir: Path, out: Path
) -> Path:
    """Assemble only declared repository files and already verified artifacts."""
    item = lock["derived_images"][name]
    repo_root = repo_root.resolve()
    definitions = {require_relative(path) for path in item["definition_files"]}
    dockerfile = require_relative(item["dockerfile"])
    if dockerfile not in definitions:
        raise FixtureInputError(f"fixture Dockerfile is not a definition input: {dockerfile}")
    sources: list[tuple[Path, Path]] = []
    if "context" in item:
        context = repo_root / require_relative(item["context"])
        if not context.resolve().is_relative_to(repo_root) or not context.is_dir():
            raise FixtureInputError(f"fixture build context is not a repository directory: {name}")
        if out.resolve().is_relative_to(context.resolve()):
            raise FixtureInputError("fixture build output must not be inside its source context")
        for path in sorted(context.rglob("*")):
            if path.is_symlink():
                raise FixtureInputError(f"fixture build context must not contain symlinks: {path.relative_to(repo_root)}")
            if path.is_dir():
                continue
            relative = path.relative_to(repo_root)
            if not path.is_file() or relative not in definitions:
                raise FixtureInputError(f"fixture context file is not a definition input: {relative}")
            destination = path.relative_to(context)
            if destination.parts[0] == "artifacts":
                raise FixtureInputError("fixture build context reserves artifacts/ for locked artifacts")
            if destination == Path("Dockerfile") and relative != dockerfile:
                raise FixtureInputError("fixture build context Dockerfile differs from the declared Dockerfile")
            sources.append((path, destination))
    for source_name, destination_name in item.get("copy_inputs", {}).items():
        source_relative = require_relative(source_name)
        destination = require_relative(destination_name)
        source = repo_root / source_relative
        if source_relative not in definitions or not source.resolve().is_relative_to(repo_root) or not source.is_file():
            raise FixtureInputError(f"fixture copy source is not declared: {source_name}")
        if destination.parts[0] == "artifacts" or destination == Path("Dockerfile"):
            raise FixtureInputError(f"fixture copy destination conflicts with build inputs: {destination_name}")
        sources.append((source, destination))
    source_dockerfile = repo_root / dockerfile
    if not source_dockerfile.resolve().is_relative_to(repo_root) or not source_dockerfile.is_file():
        raise FixtureInputError(f"fixture Dockerfile is missing from the repository: {dockerfile}")
    if out.exists() and (not out.is_dir() or any(out.iterdir())):
        raise FixtureInputError(f"fixture build output must be an empty directory: {out}")
    out.mkdir(parents=True, exist_ok=True)
    for source, destination in sources:
        target = out / destination
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, target)
    shutil.copy2(source_dockerfile, out / "Dockerfile")
    (out / "artifacts").mkdir()
    for artifact in item["artifacts"]:
        relative = require_relative(artifact)
        target = out / "artifacts" / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(artifacts_dir / relative, target)
    return out


def artifact_url_prefix_build_args(item: dict[str, Any], url_prefixes: dict[str, str] | None) -> list[str]:
    """Only an explicitly declared recipe may consume acquisition transports."""
    argument = item.get("artifact_url_prefix_build_arg")
    if argument is None:
        return []
    payload = json.dumps(url_prefixes or {}, sort_keys=True, separators=(",", ":"))
    return ["--build-arg", f"{argument}={payload}"]



def report_input_action(action: str, name: str) -> None:
    # A single action line survives both direct and nested provisioning.
    print("NOVA_FIXTURE_INPUT " + json.dumps({"action": action, "input": name}),
          file=sys.stderr, flush=True)


class InputBuilder:
    """The selected creation owns its dependencies; existing services need no builder."""

    def __init__(self, store, repo, inputs, *, image_sources=None, url_prefixes=None, timeout=180):
        self.store, self.repo, self.inputs = Path(store), Path(repo), inputs
        self.image_sources = image_sources or {}
        self.url_prefixes = url_prefixes or {}
        self.timeout = timeout
        self.outputs = {kind: {} for kind in (
            "images", "derived_images", "python_environments", "derived_directories",
        )}

    def image(self, kind, name):
        if name in self.outputs[kind]:
            return self.outputs[kind][name]
        item = self.inputs[kind][name]
        alias = item["alias"]
        info = inspect_image(alias)
        if item.get("local_only"):
            if info is None:
                raise FixtureInputError(f"local fixture image required: {alias} (no automatic acquisition)")
            if name == "aws-emulator":
                verify_aws_emulator(info, item, timeout_seconds=self.timeout, work_dir=self.store / "builds")
        elif info is None:
            if kind == "images":
                source = self.image_sources.get(name, item["source"])
                reference = f"{source}@{item['digest']}" if "digest" in item else f"{source}:{item['version']}"
                info = inspect_image(reference)
                if info is None:
                    report_input_action("image_pull", name)
                    run(["docker", "pull", "--platform", item["platform"], reference],
                        timeout_seconds=self.timeout)
                    info = inspect_image(reference)
                if info is None:
                    raise FixtureInputError(f"Docker did not retain the pulled image: {reference}")
                if item.get("creation_check") == "trino-cli-version":
                    checked = run_owned_check(str(info["Id"]), item["platform"],
                        timeout_seconds=self.timeout, work_dir=self.store / "builds")
                    if checked.stdout.strip() != f"Trino CLI {item['version']}":
                        raise FixtureInputError(
                            f"fixture image creation check mismatch: {' '.join(checked.args)}; "
                            f"stdout={checked.stdout!r}; stderr={checked.stderr!r}; cleanup=confirmed absent")
                run(["docker", "tag", str(info["Id"]), alias])
            else:
                arguments = []
                for argument, base in item["bases"].items():
                    arguments += ["--build-arg", f"{argument}={self.image('images', base)['alias']}"]
                for argument, base in item.get("derived_bases", {}).items():
                    arguments += ["--build-arg", f"{argument}={self.image('derived_images', base)['alias']}"]
                for artifact in item["artifacts"]:
                    self.artifact(artifact)
                work = Path(tempfile.mkdtemp(prefix=f"{name}-", dir=self.store / "builds"))
                context = build_context(self.inputs, name, self.repo, self.store / "artifacts", work / "context")
                arguments += [argument for key, value in item.get("build_args", {}).items()
                              for argument in ("--build-arg", f"{key}={value}")]
                arguments += artifact_url_prefix_build_args(item, self.url_prefixes)
                iid = work / "image.iid"
                report_input_action("derived_build", name)
                run(["docker", "build", "--platform", item["platform"], *arguments,
                     "--iidfile", str(iid), "--tag", alias, str(context)])
                try:
                    image_id = iid.read_text().strip()
                except OSError as error:
                    raise FixtureInputError(f"fixture build did not return its image: {name}") from error
                if not image_id:
                    raise FixtureInputError(f"fixture build returned an empty image: {name}")
                info = {"Id": image_id}
        result = {"alias": alias, "image_id": str(info["Id"]), "platform": item["platform"]}
        if "version" in item:
            result["version"] = item["version"]
        self.outputs[kind][name] = result
        return result

    def artifact(self, name):
        item = self.inputs["artifacts"][name]
        path = self.store / "artifacts" / require_relative(name)
        try:
            path.stat()
        except FileNotFoundError:
            path.parent.mkdir(parents=True, exist_ok=True)
            work = Path(tempfile.mkdtemp(prefix="download-", dir=self.store / "builds"))
            temporary = work / "payload"
            report_input_action("artifact_download", name)
            download(artifact_transport_url(item["url"], self.url_prefixes), temporary)
            validate_artifact(temporary, item)
            temporary.replace(path)
        except OSError as error:
            raise FixtureInputError(f"cannot read fixture artifact: {path}") from error
        # This is integrity of an actual build input, not environment admission.
        validate_artifact(path, item)
        return path

    def python(self, name):
        if name in self.outputs["python_environments"]:
            return self.outputs["python_environments"][name]
        item = self.inputs["python_environments"][name]
        directory = self.store / "python-environments" / require_relative(item.get("storage_name", name))
        if "distribution" in item:
            value = self.locked_python(item, directory)
        else:
            value = self.legacy_python(item, directory)
        self.outputs["python_environments"][name] = value
        return value

    def legacy_python(self, item, directory):
        from python_environment import prepare_environment

        pending = directory.with_name(f".{directory.name}.installing")
        # Venv scripts embed their final absolute path. Keep that path during
        # installation and reclaim only a creation interrupted under the store lock.
        if pending.exists():
            if directory.exists():
                shutil.rmtree(directory)
            pending.unlink()
        try:
            directory.stat()
        except FileNotFoundError:
            for artifact in item["artifacts"]:
                self.artifact(artifact)
            directory.parent.mkdir(parents=True, exist_ok=True)
            pending.touch(exist_ok=False)
            report_input_action("python_create", directory.name)
            try:
                prepare_environment(item, self.inputs, self.store, directory)
            except BaseException:
                # An incomplete venv contains bin/python before pip has installed its closure.
                if directory.is_dir():
                    shutil.rmtree(directory)
                pending.unlink()
                raise
            pending.unlink()
        except OSError as error:
            raise FixtureInputError(f"cannot read fixture Python environment: {directory}") from error
        # A partial existing environment is not silently rebuilt.
        try:
            (directory / "bin/python").stat()
        except OSError as error:
            raise FixtureInputError(f"fixture Python interpreter is unavailable: {directory}") from error
        return {"path": str(directory / "bin/python")}

    def locked_python(self, item, directory):
        from python_environment import check_distribution, interpreter_identity, prepare_environment

        executable, abi = interpreter_identity(item)
        distribution = item["distribution"]
        version = item["packages"][distribution]
        identity = {
            "abi": abi, "platform": item["platform"], "version": version,
        }
        recipe = {
            **identity, "distribution": distribution, "packages": item["packages"],
            "package_artifacts": item["package_artifacts"],
            "bootstrap_artifacts": item["bootstrap_artifacts"], "pip_artifact": item["pip_artifact"],
            "checksums": {name: self.inputs["artifacts"][name]["sha256"] for name in item["artifacts"]},
            "definition": definition_sha256(self.repo, item["definition_files"]),
        }
        directory /= sha256_bytes(canonical_bytes(recipe))
        python = directory / "bin/python"
        incomplete = directory / "installation-incomplete"
        complete = directory / "installation-complete"
        if not directory.exists():
            for artifact in item["artifacts"]:
                self.artifact(artifact)
            directory.mkdir(parents=True)
            incomplete.touch(exist_ok=False)
            report_input_action("python_create", directory.parent.name)
            prepare_environment(item, self.inputs, self.store, directory, executable=executable)
            check_distribution(python, distribution, version)
            incomplete.replace(complete)
        if incomplete.exists() or not complete.is_file() or not python.is_file():
            raise FixtureInputError(f"fixture Python installation is incomplete: {directory}")
        return {"path": str(python), **identity}

    def directory(self, name):
        outputs = self.outputs["derived_directories"]
        if name in outputs:
            return outputs[name]
        item = self.inputs["derived_directories"][name]
        chart_name, helm_name = item["chart_artifact"], item["helm_image"]
        chart = self.inputs["artifacts"][chart_name]
        helm = self.inputs["images"][helm_name]
        identity = {
            "schema": 1, "recipe": item["recipe"], "chart": chart_name,
            "chart_sha256": chart["sha256"], "helm_version": helm["version"],
            "helm_digest": helm.get("digest"), "platform": helm["platform"],
        }
        destination = (self.store / "derived-directories" / require_relative(name)
                       / sha256_bytes(canonical_bytes(identity)))
        receipt_name = "receipt.json"
        try:
            destination.stat()
        except FileNotFoundError:
            chart_path = self.artifact(chart_name)
            image = self.image("images", helm_name)
            report_input_action("directory_build", name)
            work = Path(tempfile.mkdtemp(prefix=f"{destination.parent.name}-", dir=self.store / "builds"))
            configmaps = helm_configmaps(image, chart_path, work, timeout_seconds=self.timeout)
            staged = work / "directories"
            write_trino_helm_directories(configmaps, staged)
            rendered = staged / "rendered.yaml"
            shutil.copyfile(work / "decoder" / "rendered.yaml", rendered)
            write_result(staged / receipt_name, {
                **identity, "helm_image_id": image["image_id"], "rendered_sha256": sha256_file(rendered),
            })
            destination.parent.mkdir(parents=True, exist_ok=True)
            staged.rename(destination)
        except OSError as error:
            raise FixtureInputError(f"cannot read fixture directory: {destination}") from error
        receipt = read_json(destination / receipt_name)
        if receipt.get("schema") != 1:
            raise FixtureInputError(f"unknown fixture directory receipt schema: {destination}")
        # Reuse a published directory without reading its role files or recreating dependencies.
        outputs[name] = {**receipt, "coordinator": str(destination / "fe"), "worker": str(destination / "be")}
        return outputs[name]

    def prepare(self, consumer, without=frozenset()):
        roots = CONSUMER_INPUT_ROOTS.get(consumer)
        for prefix, kind in (("derived:", "derived_images"), ("image:", "images"),
                             ("artifact:", "artifacts"), ("python:", "python_environments"),
                             ("directory:", "derived_directories")):
            if consumer.startswith(prefix):
                roots = ((kind, consumer.removeprefix(prefix)),)
                break
        if consumer == "all":
            roots = [(kind, name) for kind in self.outputs for name in self.inputs.get(kind, {})]
        if roots is None:
            raise FixtureInputError(f"unknown fixture consumer: {consumer}")
        for kind, name in (root for root in roots if root not in without):
            if kind == "python_environments": self.python(name)
            elif kind == "derived_directories": self.directory(name)
            elif kind == "artifacts": self.artifact(name)
            else: self.image(kind, name)
        return {"platform": self.inputs["platform"], "artifact_dir": str(self.store / "artifacts"),
                "versions": self.inputs.get("versions", {}), **self.outputs}


def prepare_inputs(store, repo_root, *, consumer="iceberg-rest", platform=None, oss_sdk_python=None,
                   versions_path=None, image_source_specs=(), artifact_url_prefix_specs=(),
                   pull_timeout_seconds=180, without=frozenset()):
    if pull_timeout_seconds < 1:
        raise FixtureInputError("--docker-pull-timeout-seconds must be positive")
    source = read_recommendations(Path(versions_path or SCRIPT_DIR / "versions.json"))
    inputs = resolve_inputs(source, platform or native_platform(consumer),
                            consumer=consumer, oss_sdk_python=oss_sdk_python)
    sources = parse_image_sources(list(image_source_specs), set(source["images"]))
    prefixes = parse_artifact_url_prefixes(list(artifact_url_prefix_specs))
    store = Path(store).resolve()
    store.mkdir(parents=True, exist_ok=True)
    with fixture_store_lock(store, exclusive=True, create=True):
        (store / "builds").mkdir(exist_ok=True)
        return InputBuilder(store, Path(repo_root), inputs, image_sources=sources,
                            url_prefixes=prefixes, timeout=pull_timeout_seconds).prepare(consumer, without)


_COMPOSE_IMAGES = {
    "iceberg-rest": {
        "MINIO_IMAGE": ("derived_images", "minio"),
        "MC_IMAGE": ("derived_images", "minio-mc"),
        "REST_IMAGE": ("images", "iceberg-rest"),
        "REST_MV_IMAGE": ("derived_images", "rest-mv"),
        "SPARK_IMAGE": ("derived_images", "iceberg-spark"),
    },
    "iceberg-rest-exclusive": {
        "MINIO_IMAGE": ("derived_images", "minio"),
        "MC_IMAGE": ("derived_images", "minio-mc"),
        "REST_IMAGE": ("images", "iceberg-rest"),
        "REST_MV_IMAGE": ("derived_images", "rest-mv-publication"),
        "SPARK_IMAGE": ("derived_images", "iceberg-spark"),
    },
    "iceberg-rest-oss": {
        "REST_IMAGE": ("derived_images", "iceberg-rest-oss"),
        "REST_MV_IMAGE": ("derived_images", "rest-mv-oss"),
        "SPARK_IMAGE": ("derived_images", "iceberg-spark-oss"),
    },
}


def write_compose_env(path: Path, result: dict, consumer: str, without=frozenset()) -> None:
    """Write aliases from the actual successful platform-specific build result."""
    entries = {
        key: result[kind][name]["alias"]
        for key, (kind, name) in _COMPOSE_IMAGES[consumer].items()
        if (kind, name) not in without
    }
    if consumer == "iceberg-rest-oss":
        entries["NOVA_OSS_OPS_PYTHON"] = result["python_environments"]["oss-sdk"]["path"]
    for key, value in entries.items():
        if not isinstance(value, str) or not value or any(c in value for c in "\r\n'\\"):
            raise FixtureInputError(f"invalid Compose environment value for {key}")
    # Compose single quotes retain literal values, including a path with spaces.
    atomic_text(path, "".join(f"{key}='{value}'\n" for key, value in sorted(entries.items())))


def write_result(path: Path, result: dict) -> None:
    """Publish a complete result atomically, separately from child diagnostics."""
    atomic_text(path, json.dumps(result, sort_keys=True) + "\n")


def atomic_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, prefix=f".{path.name}.",
                                         suffix=".tmp", delete=False) as target:
            temporary = Path(target.name)
            target.write(content)
        temporary.replace(path)
    except OSError as error:
        raise FixtureInputError(f"cannot publish fixture result: {path}: {error}") from error
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--store")
    parser.add_argument("--repo-root", type=Path, default=SCRIPT_DIR.parents[1])
    parser.add_argument("--versions", type=Path, default=SCRIPT_DIR / "versions.json")
    parser.add_argument("--platform")
    parser.add_argument("--oss-sdk-python", help="host Python minor version selected by the OSS profile")
    parser.add_argument("--consumer", default="iceberg-rest")
    parser.add_argument("--without-spark", action="store_true",
                        help="skip the Spark image, which only explicit tests use")
    parser.add_argument("--image-source", action="append", default=[])
    parser.add_argument("--artifact-url-prefix", action="append", default=[])
    parser.add_argument("--docker-pull-timeout-seconds", type=int,
                        default=int(os.environ.get("NOVA_FIXTURE_DOCKER_PULL_TIMEOUT_SECONDS", "180")))
    parser.add_argument("--context-only")
    parser.add_argument("--out", type=Path)
    parser.add_argument("--result", type=Path)
    parser.add_argument("--compose-env", type=Path)
    args = parser.parse_args()
    without = frozenset()
    if args.without_spark:
        if args.context_only or args.consumer not in _COMPOSE_IMAGES:
            parser.error("--without-spark requires an Iceberg REST Compose consumer")
        without = frozenset({_COMPOSE_IMAGES[args.consumer]["SPARK_IMAGE"]})
    if args.compose_env is not None:
        if args.context_only or args.consumer not in _COMPOSE_IMAGES:
            parser.error("--compose-env requires an Iceberg REST Compose consumer")
        if args.result is not None and args.result.resolve() == args.compose_env.resolve():
            parser.error("--result and --compose-env require distinct output paths")
    try:
        if args.context_only:
            if args.result is not None: parser.error("--result cannot be used with --context-only")
            if args.out is None: parser.error("--context-only requires --out")
            consumer = f"derived:{args.context_only}"
            inputs = load_inputs(args.versions, platform=args.platform, consumer=consumer)
            store = fixture_store(args.store)
            store.mkdir(parents=True, exist_ok=True)
            with fixture_store_lock(store, exclusive=True, create=True):
                (store / "builds").mkdir(exist_ok=True)
                builder = InputBuilder(store, args.repo_root, inputs,
                    image_sources=parse_image_sources(args.image_source, set(inputs["images"])),
                    url_prefixes=parse_artifact_url_prefixes(args.artifact_url_prefix),
                    timeout=args.docker_pull_timeout_seconds)
                item = inputs["derived_images"][args.context_only]
                for kind, bases in (("images", item["bases"]), ("derived_images", item.get("derived_bases", {}))):
                    for base in bases.values(): builder.image(kind, base)
                for name in item["artifacts"]: builder.artifact(name)
                build_context(inputs, args.context_only, args.repo_root, store / "artifacts", args.out)
            print(args.out)
        else:
            result = prepare_inputs(fixture_store(args.store), args.repo_root,
                consumer=args.consumer, platform=args.platform, oss_sdk_python=args.oss_sdk_python,
                versions_path=args.versions,
                image_source_specs=args.image_source, artifact_url_prefix_specs=args.artifact_url_prefix,
                pull_timeout_seconds=args.docker_pull_timeout_seconds, without=without)
            if args.compose_env is not None:
                write_compose_env(args.compose_env, result, args.consumer, without)
            if args.result is not None:
                write_result(args.result, result)
            else:
                print(json.dumps(result, sort_keys=True))
    except FixtureInputError as error:
        print(f"FIXTURE BUILD FAILED: {error}", file=__import__("sys").stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
