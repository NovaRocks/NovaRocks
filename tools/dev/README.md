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

# Linux 开发环境

日常开发与验证默认在本机 macOS 上原生进行，见 [AGENTS.md §7.3](../../AGENTS.md#73-local-test-environment-iceberg-rest--minio--spark)。本文只服务于获批 plan 明确列出的 Linux 加测点，操作入口是 workbench 的 [`novarocks-aliyun-ecs-dev`](../../.agents/skills/workbench/skills/novarocks-aliyun-ecs-dev/SKILL.md)。加测时每个子任务独占一台临时阿里云 ECS。独立 ECS 使用 Ubuntu 24.04 amd64、两个 Iceberg REST catalog 和同地域 OSS。默认 CI 仅启动 REST 和 REST-MV。全量回归根据所选场景另外准备 Spark 等依赖。本机编辑，加测机只验证准确候选提交上列出的测试点。同一子任务在实例存续期间可复用编译结果。Rust 全批次已有[按需申请、执行和回收入口](../ci/aliyun_ci/README.md)。SQL 在具备 fixture 的实例上走下文的准备入口。

## 从基础系统开始

可信源码是引导输入。只有 SSH 和发行版基础系统时，先按正常发行版源安装取得源码所需的种子，再检出选择的完整源码 SHA：

```bash
sudo apt-get update
sudo apt-get install -y ca-certificates git
# Clone the project from its authorized repository and checkout the chosen full commit.
```

在源码根目录，以实际用于测试的账户运行下面对应的命令。安装器通过 passwd 取得该账户的 home。需要安装时，它会准备 native 编译依赖、libclang、protoc、OpenSSL、Rust、nextest、Docker/Compose/Buildx 和 locale。系统包来自发行版，Rust 版本取自 `rust-toolchain.toml`，rustup 和 nextest 按 `linux-env.inputs.json` 的 SHA-256 校验。Docker 使用已有的 `data-root`。

### Ubuntu 24.04 与阿里云 OSS

使用有权访问本次测试数据的 ECS RAM 角色。在下例中填入部署的实际地域、bucket 和角色，给每个子任务和实例尝试分配独立前缀。保留 G16 运行证据的 OSS 目录单独使用。

```json
{
  "kind": "aliyun-oss",
  "region": "cn-beijing",
  "bucket": "YOUR_TEST_BUCKET",
  "role_name": "YOUR_ECS_ROLE",
  "root_prefix": "novarocks-development/tasks/example-42/attempt-01"
}
```

```bash
object_store_config=/absolute/path/object-store.json
install_user="$(id -un)"
sudo tools/dev/linux-env.sh prepare --user "$install_user" \
  --profile tools/dev/profiles/aliyun-ubuntu24-amd64.json --fixture iceberg-rest --default-ci \
  --object-store-config "$object_store_config" --worktree /absolute/path/to/candidate
```

`--object-store-config` 必须是绝对路径。字段与前缀由 [OSS 操作模块](../../docker/iceberg-rest/oss_ops.py) 的同一校验作者解析；缺失或错误时直接失败，不回退到 MinIO。准备在安装账户的 `~/.cache/novarocks/linux-env/` 原子保存规范化的 `object-store.json` ，环境变量 `NOVA_ENV_OBJECT_STORE_CONFIG` 指向前者。生成的配置绑定本次角色、地域、bucket 和前缀。

安装器按 profile 显式供给 `iceberg-rest-oss`，写入候选 checkout 的 `docker/iceberg-rest/runtime/local`。
用该目录的 `env.sh` 启动 `nr-fixture-shared`，日常启动使用 `--no-recreate` 保留长驻服务。
未指定 `--worktree` 时就地生成，当前 checkout 需允许测试账户写入。Ubuntu 26.04 amd64 既有机器
可显式选择 `tools/dev/profiles/aliyun-ubuntu26-amd64.json`，继续使用 Python 3.14。

推荐版本不同不会阻止使用已有机器；需要切换已有环境时，先确认资源、旧数据和维护窗口，再按 [fixture 文档](../../docker/iceberg-rest/README.md) 执行原 upgrade。不会自动清卷、删除云端旧数据、复制旧 READY 或创建第二套共享项目。释放旧 ECS 后，在新实例绑定同一角色，取得同一源码和非秘密配置，再执行相同准备命令；旧机器的磁盘、venv、运行状态和 target 都不能冒充新机器的创建事实。

### 标准测试机的编译并发与 swap

`aliyun-ubuntu24-amd64.json` 默认导出 `CARGO_BUILD_JOBS=6`。调用者可在当前 shell 中显式设置 Cargo 接受的非零整数。该 profile 在系统盘根目录使用一个 16 GiB 的 `/swapfile`，并设置 `vm.swappiness=60`。冷机需要在根文件系统上留出 16 GiB 给 swap。

冷装自动安装并启动 `novarocks-dev-swap.service`。以后每次开机，systemd 在 `sysinit.target` 前运行该服务。已有大小正确、root 所有、权限为 0600 的活动 `/swapfile` 会继续使用，包括当前已写入的页。首次创建在系统盘的无名文件中分配并格式化，再原子发布到 `/swapfile`。发布前中断时，内核回收这次分配。发布后及重启时，服务检查同一文件的 swap 签名再启用。其他活动 swap、错误大小、符号链接或其他用途的文件会使准备失败，便于管理员保留现场。

已经在编译的标准测试机可以只部署这项策略。由管理员从可信准备源码目录执行第一行，普通账户可执行其余命令。内核会为 swap 头保留一页，所以 `/proc/swaps` 的可用容量比 16 GiB 少一页。

```bash
sudo /usr/bin/python3 -I tools/dev/noble_swap.py install
/usr/bin/python3 -I /usr/local/libexec/novarocks-dev-swap check
systemctl is-enabled novarocks-dev-swap.service
cat /proc/swaps
cat /proc/sys/vm/swappiness
```

### 独立 ECS 默认 CI 镜像清单

受管制镜由 [dev-image](../ci/aliyun_ci/README.md) 调用 `--oss-image-inputs --default-ci`。下表列出新增内容，版本取自 [安装输入](linux-env.inputs.json)、[Rust 工具链](../../rust-toolchain.toml) 和 [fixture 版本表](../../docker/fixture-inputs/versions.json)。

| 用途 | 系统盘内容 |
|---|---|
| 开发账户与系统工具 | 普通账户、Git、curl、unzip、ca-certificates、ripgrep、locales 和 zh_CN.UTF-8 |
| 编译 | build-essential、Clang、libclang-dev、CMake、Ninja、pkg-config、protoc、libssl-dev |
| Rust 与日常检查 | rustup、rustc、Cargo、rustfmt、Clippy、cargo-nextest、cargo-deny、cargo-machete |
| 服务与对象存储 | Docker、Compose v2、Buildx、Python 3.12、venv、OSS SDK 和 ECS 角色凭证提供程序 |
| 容器 | Iceberg REST、REST-MV 的 OSS 版本。构建使用 Gradle 和 JDK 17 容器，Docker 会缓存基础层和构建材料。 |

新机从系统盘首次启动时创建 16 GiB swap，默认 Cargo 6 路。工作盘独立保留源码、未提交改动、Cargo registry 和 git 缓存、target 及任务证据。制镜不写入任务配置、凭据、CI runner、MinIO、mc、Spark、HMS、nightly 和 Miri。原生 OSS 与 S3 兼容访问使用相同地域的真实 OSS。

### 快速启动

制作可复用的 SQL 开发镜像时，在干净的 Ubuntu 24.04 amd64 构建机从源码根目录执行。选择新实例将使用的测试账户。

```bash
sudo tools/dev/linux-env.sh prepare --user "$(id -un)" --oss-image-inputs --default-ci
```

制镜时，安装器以测试账户准备两个运行镜像 `iceberg-rest-oss`、`rest-mv-oss` 和 Python 3.12 的 OSS SDK。准备回执 `~/.cache/novarocks/linux-env/oss-image-inputs.json` 保存实际镜像 ID 和 SDK 路径。捕获镜像时保留 Docker 数据目录、测试账户 home 和 venv 的原绝对路径。此时尚未绑定任务角色与前缀，也未启动 catalog。[fixture 输入说明](../../docker/fixture-inputs/README.md)

制镜只安装持久化 unit 和 sysctl 配置。构建机本次启动的 `/run` 标记会阻止分配 swapfile。制镜入口遇到活动 swap、已有 `/swapfile` 或旧版遗留的具名 swap 临时文件时会拒绝继续。捕获前在同一次启动中执行只读的 `/usr/bin/python3 -I /usr/local/libexec/novarocks-dev-swap check-image`，与准备回执逐项比较。它重新读取交换区、已知 swap 文件、当前 boot ID 的 guard、已启用的 unit、脚本摘要及 sysctl 策略。新实例首次启动时由 systemd 在自己的系统盘分配文件；普通账户激活时会核对容量、权限、当前 swappiness 和开机配置。

从已验收镜像启动实例后，以测试账户从可信准备源码目录执行下列命令。激活直接绑定任务并发布候选 checkout，缺失的 fixture 输入由原供给器补齐。供给日志中的 `NOVA_FIXTURE_INPUT` JSON 行记录实际开始的镜像拉取、镜像构建、构件下载和 venv 创建。

```bash
tools/dev/linux-env.sh activate --user "$(id -un)" --fixture iceberg-rest --default-ci \
  --object-store-config /absolute/path/object-store.json --worktree /absolute/path/to/candidate
```

### Ubuntu 24.04 与本机 MinIO

已有共享测试机可显式选本地配置。该配置准备 MinIO、mc、两个 REST catalog 和 Spark。

```bash
install_user="$(id -un)"
sudo tools/dev/linux-env.sh prepare --user "$install_user" --fixture iceberg-rest \
  --profile tools/dev/profiles/ubuntu24-amd64-minio.json
```

## 日常使用与检查

在安装账户的新 Bash 会话中，给 `env` 和手动诊断 `check` 传入与 `prepare` 相同的参数。以下为 ECS 示例。共享 MinIO 机器将数组中的 profile 换成 `tools/dev/profiles/ubuntu24-amd64-minio.json` 并移除 `--default-ci`、`--object-store-config` 及其值。

```bash
install_user="$(id -un)"
fixture_args=(--user "$install_user" --fixture iceberg-rest --default-ci --profile tools/dev/profiles/aliyun-ubuntu24-amd64.json
              --object-store-config /absolute/path/object-store.json)
account_env=$(tools/dev/linux-env.sh env "${fixture_args[@]}") && eval "$account_env"
tools/dev/linux-env.sh check "${fixture_args[@]}"
```

登录环境按账户实际 shell 与 Bash 启动文件优先级接线，保留原内容。SSH 非交互命令不保证读取登录配置，因此先显式求值 `env` 的输出。环境包含账户自己的工具目录和来源设置；Ubuntu 24.04 OSS 配置默认导出 6 路 Cargo 并发，显式 `CARGO_BUILD_JOBS` 优先。通用开发入口的半核默认不变。`env` 只输出环境，不能证明 fixture ready。

 `linux-env.sh check` 观察安装材料与当前共享 Compose 服务。开发人员主动运行该诊断。

手动 check 只观察本机实际工具、daemon 和保存的机器配置，不访问外部下载源，不下载、构建、安装或重启。缺 Python 时 check/env 直接失败，不运行 apt。权限不足时使用具有观察权限的账户，不能用 root 的成功代替普通账户可用。修改 docker 组成员后须开启新会话。

再次 prepare 使用同一个项目和 `--no-recreate` 保留已有服务。Docker 配置只合并受管字段，保留不相关配置；配置相同时不重启。有活动容器且配置必须改变时先报告维护冲突，操作员安排窗口后重试。

## 来源与失败诊断

复制 profile 到自己的受管配置位置再修改来源，无需改锁定内容。`docker_registry_mirrors` 改 Docker Hub 传输路径；`fixture_image_sources` 按逻辑输入指定 repository；rustup 的 dist/update URL、Cargo registry index 及 `tool_download_urls` 可以调整下载位置。镜像版本取推荐清单，不锁定环境 digest；工具 SHA-256 和 Maven 构建输入内容校验继续保留。第三方镜像站可用性由部署者维护；来源失败不是 Docker daemon 必然故障。401/403 表示先检查该 registry 的访问权限或同内容镜像来源；超时要检查路由和传输期限。推荐的缺失输入无法取得时保留实际失败，交人工维护，不自动换 tag、回退来源或从旧机器复制状态冒充恢复。

`download_timeout_seconds` 同时传给 curl 和原 fixture owner 的单次镜像传输期限，避免冷拉取大镜像仍落入供给工具的较短默认值；不为整个构建/维护进程另加会丢弃子进程的外层期限。下载校验失败不安装；重新执行会观察真实状态并续做未满足阶段。磁盘不足保留材料并失败，不 prune 镜像、删除源码/旧卷或诊断。失败时保留真实命令、退出与阶段日志，secret 不入库；不要将一次安装回执当作成功权威。

## 验证与维护

```bash
bash -n tools/dev/linux-env.sh
python3 -m unittest discover -s tools/dev/tests -p 'test_*.py' -v
```

这些标准库功能测试维护安装、账户与幂等合同；命令适配器不证明冷系统安装。实际部署还应检查 native 编译、nextest、Docker 拉取/构建/Compose 网络、Compose 启动与实际状态。独立 ECS 默认 CI 验证 OSS 读写和删除，使用 Spark 的环境还需验证最小 Spark SQL。专门验证首次创建的独立空白机器应从无旧镜像、运行状态和 target 开始，成功后用相同配置复执行，对比所选服务的长驻容器 ID。已安装机器复验只证明当前条件。

实际部署保留机器规格、候选源码、非秘密 profile、命令和真实退出到实例外；旧机释放前核对材料可恢复。部署者负责网络与实例生命周期，本工具不申请/释放实例、不注册 GitHub Runner；未来 CI 平台可消费同一准备入口。Linux 扩展测试矩阵和整工作区构建不属于环境准备。

## 仅准备 Rust 工具

固定 CI 镜像使用独立的工具 profile：

```sh
sudo tools/dev/linux-env.sh prepare --user runner --profile tools/dev/profiles/aliyun-ubuntu26-amd64-tools.json --tools-only
tools/dev/linux-env.sh check --user runner --profile tools/dev/profiles/aliyun-ubuntu26-amd64-tools.json --tools-only
```

`--tools-only`、`--fixture iceberg-rest` 或制镜用的 `--oss-image-inputs` 互斥。制镜选项仅供 `prepare` 使用。工具模式只处理 native 包、locale、Rust、nextest 与账户环境；拒绝 fixture、Docker 和对象存储配置。测试 owner 为 Linux 准备入口维护者，低成本命令适配器测试随入口变更运行，冷机验收独立记录。
