<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# 在 Linux 容器中运行两个角色

[部署手册](README.md) · [客户端](../clients/README.md)

以下在一个 Docker 网络内启动 1 FE 和 1 BE，不使用基准数据。准备 Docker、Bash 和 Git，在仓库根目录按[创建角色目录](../getting-started/README.md#2-创建两个角色目录)建立新的 `RUN` 和密钥，先执行 `mkdir -p logs/experiments`。确保宿主 18040 端口空闲。

## 构建 Linux 可执行文件

使用匹配 Docker 引擎架构的 Rust 镜像，镜像仓库须提供所选版本。确认 `rustc -Vv` 的 host 为目标 Linux 平台，如 `aarch64-unknown-linux-gnu`。macOS 编译的文件不能直接用于 Linux。容器共享 Docker 虚拟机的 CPU 和内存。

```bash
stack=demo-$(openssl rand -hex 6)
for role in fe be1; do
  dir="$RUN/linux/$role"
  mkdir -p "$dir"
  cp "$RUN/$role/secrets.toml" "$dir/"
  sed "s|http://127.0.0.1:18040|http://$stack-fe:18040|" \
    "$RUN/$role/config.properties" > "$dir/config.properties"
  cat > "$dir/node.properties" <<EOF
node.environment=demo
node.id=demo-$role
node.data-dir=/data
node.internal-address=$stack-$role
node.bind-ip=0.0.0.0
EOF
done
```

这里把宿主角色目录复制到 `linux/`，保留两个角色原来的不同身份。容器内发现依赖 FE 的容器名，数据写在各自的可写层。只对宿主的回环地址发布 FE 端口。

```bash
REV=$(git rev-parse HEAD)
version=$(awk -F'"' '/^channel = / {print $2}' rust-toolchain.toml)
image="rust:$version-bookworm"
mkdir -p "$RUN/src"
git archive "$REV" | tar -xf - -C "$RUN/src"
docker volume create "$stack-build"
docker run --rm -w /src -v "$RUN/src:/src:ro" -v "$stack-build:/build" \
  -v "$RUN/linux:/out" -e CARGO_TARGET_DIR=/build/target -e CARGO_HOME=/build/cargo \
  -e NOVAROCKS_NATIVE_BUILD_IDENTITY="$REV" -e NOVAROCKS_SOURCE_COMMIT="$REV" \
  "$image" bash -ec '
    apt-get update && apt-get install -y clang cmake libclang-dev libssl-dev pkg-config
    rustc -Vv
    cargo build --locked --release -j 2 -p novarocks-server --bin novarocks
    cp /build/target/release/novarocks /out/novarocks
    /out/novarocks --build-info
  '
```

构建仅取已提交源码。网络受限时需先让 Docker 能拉取基础镜像、系统包和 Cargo 依赖。以下直接挂载新程序，使用同一基础镜像运行，不依赖预发布的引擎镜像。

## 启动和检查

```bash
docker network create "$stack"
common=(--network "$stack" -e NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET
  -v "$RUN/linux/novarocks:/app/novarocks:ro" --entrypoint /app/novarocks)
docker run -d --name "$stack-fe" "${common[@]}" -p 127.0.0.1:18040:18040 \
  -v "$RUN/linux/fe:/config:ro" "$image" run --etc-dir /config
FE=http://127.0.0.1:18040
curl -fsS --retry 20 --retry-connrefused --retry-delay 1 "$FE/v1/info"
docker run -d --name "$stack-be1" "${common[@]}" \
  -v "$RUN/linux/be1:/config:ro" "$image" run --etc-dir /config
```

在宿主按[成员检查](README.md#启动两个进程)确认 `demo-be1` 可调度，再用 CLI 执行 `SELECT 1`。若容器退出，先看 `docker logs "$stack-fe"` 和 `docker logs "$stack-be1"`。此例无需对外暴露 BE 的监听。

## 清理

仅停止并删除本次创建的容器、网络和构建缓存。应用数据随容器可写层删除，宿主的二进制和配置仍保留。

```bash
docker stop --timeout -1 "$stack-fe"
docker stop --timeout -1 "$stack-be1"
docker rm "$stack-fe" "$stack-be1"
docker network rm "$stack"
docker volume rm "$stack-build"
```
