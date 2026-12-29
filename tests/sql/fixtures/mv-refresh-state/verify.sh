#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements. See the NOTICE file distributed
# with this work for additional information regarding copyright ownership.
# The ASF licenses this file to you under the Apache License, Version 2.0.

set -euo pipefail
readonly pinned=9a1686578d7a7ba2fe8ea09cb82236d00bc0518f
readonly here=$(cd "$(dirname "$0")" && pwd)
usage() {
    echo "usage: bash verify.sh --revision $pinned --index FILE --work-dir NEW_DIRECTORY" >&2
    exit 2
}

revision= index= work=
while (( $# )); do
    (( $# >= 2 )) || usage
    case "$1" in
        --revision) revision=$2 ;;
        --index) index=$2 ;;
        --work-dir) work=$2 ;;
        *) usage ;;
    esac
    shift 2
done
[[ $revision == "$pinned" && -f $index && -n $work ]] || usage
index=$(cd "$(dirname "$index")" && printf '%s/%s' "$PWD" "$(basename "$index")")
mkdir -- "$work"
work=$(cd "$work" && pwd)
trap 'echo "$?" > "$work/exit-code"' EXIT
cp "$index" "$work/index.json"
printf '%s\n' "$index" >"$work/input-path"
{
    java -version
    javac -version
    git --version
} >"$work/tools.log" 2>&1

# Reuse objects, never the user's checkout or uncommitted sources.
repo=$work/iceberg
for source in "${ICEBERG_REPO:-}" "$PWD/../iceberg" "$HOME/project/iceberg"; do
    if [[ -d $source ]] && git -C "$source" cat-file -e "$revision^{commit}" 2>/dev/null; then
        git clone --shared --no-checkout "$source" "$repo"
        break
    fi
done
if [[ ! -d $repo/.git ]]; then
    git init --quiet "$repo"
    git -C "$repo" remote add origin https://github.com/apache/iceberg.git
    git -C "$repo" fetch --depth=1 --no-tags origin "$revision" ||
        git -C "$repo" fetch --depth=1 --no-tags origin refs/pull/9830/head
fi
git -C "$repo" checkout --detach "$revision"
git -C "$repo" rev-parse HEAD >"$work/revision"
[[ $(cat "$work/revision") == "$pinned" ]]

cat >"$work/classpath.gradle" <<'GRADLE'
gradle.projectsEvaluated {
    def core = gradle.rootProject.project(':iceberg-core')
    def runtime = core.sourceSets.main.runtimeClasspath
    core.tasks.register('writeVerifierClasspath') {
        dependsOn runtime
        doLast {
            new File(System.getenv('MV_REFRESH_CLASSPATH')).text = runtime.asPath
        }
    }
}
GRADLE
(
    cd "$repo"
    ./gradlew --no-daemon --version >>"$work/tools.log" 2>&1
    MV_REFRESH_CLASSPATH="$work/classpath" ./gradlew --no-daemon \
        -I "$work/classpath.gradle" :iceberg-core:classes :iceberg-core:writeVerifierClasspath
) >"$work/build.log" 2>&1
mkdir "$work/classes"
classpath=$(cat "$work/classpath")
javac -cp "$classpath" -d "$work/classes" "$here/VerifyRefreshState.java" >>"$work/build.log" 2>&1
java -cp "$work/classes:$classpath" VerifyRefreshState "$work/index.json" "$(dirname "$index")" \
    2>"$work/errors.log" | tee "$work/samples.jsonl"
