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

# Fixture 推荐版本与缺失输入构建

`versions.json` 是软件推荐版本、平台变体、构建配方和下载输入的唯一声明来源。运行者消费显式配置。版本清单描述供给者准备的输入，服务当前版本来自实际运行。

## 创建缺失输入

本目录的 `provision.sh` 创建显式选中的缺失目标，已有镜像直接复用。

```bash
docker/fixture-inputs/provision.sh --consumer iceberg-rest --platform linux/amd64 \
  --compose-env docker/iceberg-rest/runtime/local/compose.env
# Only the OSS closure; no MinIO/mc inputs.
docker/fixture-inputs/provision.sh --consumer iceberg-rest-oss --platform linux/amd64
# Only object storage or HMS inputs.
docker/fixture-inputs/provision.sh --consumer object-store --platform linux/amd64
docker/fixture-inputs/provision.sh --consumer derived:hive-metastore --platform linux/amd64
```

`--without-spark` 让 Iceberg REST 的 consumer 跳过 Spark 镜像，供默认回归使用。省略 platform 时按本机平台选择 recipe，不额外核对全机 daemon/platform 环境。Iceberg recipe 声明 `linux/amd64` 和 `linux/arm64`；Paimon writer 和 HMS 只声明 amd64，不自动仿真。Paimon 产品读取仍暂停，迁移工具接口不恢复测试能力。默认 consumer 不保证适合所有平台，应明确选择所需闭包。

`--store` 指定构建缓存位置；本任务的临时脚本、构建日志和实验数据放在自己的 worktree，例如 `logs/experiments/<task>/`。

镜像使用推荐的可读版本 tag，不做环境 digest 锁定。实际创建输出记录所选目标的 image ID 和配置，供原 owner 操作准确目标；这些事实不是后续消费者的 BOM 准入证明。已有但损坏、不可访问、部分创建或状态不明的输入保留并报错，交人工维护，不自动修复或换版本。

### MySQL 参照环境

[SQL 兼容性用例](../../tests/sql/correctness/mysql/README.md)按 `--mysql-version` 选择 `images.mysql-8` 或 `images.mysql-9`，分别支持 Linux amd64、arm64。按需供给下列独立目标。只跑一条线时只需对应的 MySQL 和自启 Trino 所用镜像。

```bash
docker/fixture-inputs/provision.sh --consumer image:mysql-8
docker/fixture-inputs/provision.sh --consumer image:mysql-9
docker/fixture-inputs/provision.sh --consumer image:trino
```

runner 预检本机平台、镜像 ID 和 [shop.sql](../../tests/sql/correctness/mysql/shop.sql)，不会拉取缺失镜像或切换版本。服务在独立网络上提供 `mysql:3306`，同时把容器端口映射到 `127.0.0.1` 的动态端口。宿主进程按当批 `mysql_start.host_address` 取址。目录使用固定测试账号，只适用于一次性的隔离环境。原生客户端复用该 MySQL 镜像。数据卷、网络和私有配置随批次回收。

### 其他参照服务

仅蓝绿切换和启动对照需要 `trino-gateway` 这组输入。供给方使用 `--consumer trino-gateway` 一起准备 Gateway 与 PostgreSQL。场景预检按本机平台检查两个本地别名，启动时使用本次解析的镜像 ID 和 `--pull=never`。普通 REST 和 Trino 参照不会选择这两个镜像。

Trino 参照声明在 `images.trino`，同时声明 amd64 与 arm64；`jdbc_artifact` 指向独立下载的 JDBC 驱动。版本只在该条目及其驱动 artifact 中声明，不在消费者中重复固定。需要参照时可手工准备：

```bash
docker/fixture-inputs/provision.sh --consumer image:trino
docker/fixture-inputs/provision.sh --consumer artifact:trino-jdbc-484.jar --result /absolute/path/trino-jdbc.json
docker/fixture-inputs/provision.sh --consumer directory:trino-helm-directories --result /absolute/path/trino-helm.json
docker/fixture-inputs/provision.sh --consumer python:trino-client --result /absolute/path/trino-python.json
```

SQL runner 按 `[reference_inputs]` 读取选中的结果文件。TOML 路径可相对配置文件。
System 可选择环境变量 `NOVA_REFERENCE_TRINO_JDBC_RESULT`、
`NOVA_REFERENCE_TRINO_HELM_RESULT`、`NOVA_REFERENCE_TRINO_PYTHON_RESULT`。
System 预检仅查询已供应的本地镜像。启动按已核对的镜像 ID 使用 `--pull never`，现场引用变化会阻止原调用。LDAP 消费者使用 `NOVA_AUTH_LDAP_RESULT`。只用 JWT keys 的场景无需 LDAP。Python DB-API 在宿主机上运行，使用独立的 Trino 虚拟环境回执。`python:` 消费者默认按宿主机选择平台，已锁定 Linux amd64、Linux arm64 和 macOS arm64。入口沿原路径运行解释器并以 `-I -B` 核对 CPython 主次版本、SOABI、平台、包版本和导入。OSS SDK 回执不能代替它。
本地仓库只需对应的普通或 MV REST 镜像。完整私有 Compose 还需 Spark、MinIO 和 mc。真实列举按运行中镜像 ID 分别核实 ARM64 和 AMD64。

```toml
[reference_inputs]
trino_jdbc_driver = "/absolute/path/trino-jdbc.json"
trino_helm_directories = "/absolute/path/trino-helm.json"
trino_python_client = "/absolute/path/trino-python.json"
```

`creation_check` 当前只接受 `trino-cli-version`。仅在缺失本地别名、准备创建别名时，builder 对准确 image ID 运行 `trino --version`，与声明的版本比较；已有别名直接复用，不做版本核对。核对通过后才打别名，结果记录 `alias`、`image_id`、`platform` 与 `version`。

核对容器通过独占目录中的 `--cidfile` 记录准确身份；正常退出后确认 Docker 明确报告容器不存在，超时、SIGINT、SIGTERM 或命令失败时结束客户端、按准确 CID 强制移除并确认不存在。执行、移除及确认沿用 `--docker-pull-timeout-seconds` 的设置。原错误与清理失败同时报告；Docker 失联或创建后没有返回 CID 时保持未知，保留工作目录，不能据此声称已清理。该目录位于 fixture store 的 `builds/` 中。

`--result <path>` 在所选输入全部准备成功后，以同目录临时文件和原子改名写入 JSON；失败不写结果。它与原标准输出 JSON 结构相同，镜像项含声明的 `version`，artifact 通过 `artifact_dir` 返回目录。指定该选项后标准输出与标准错误只承载诊断和子命令日志；省略时仍把结果 JSON 打印到标准输出。

## 下载完整性与来源

下载 artifact 的 URL、长度和 SHA-1/SHA-256 保留在推荐清单，Gradle 的 `verification-metadata.xml` 继续严格校验构建依赖。这些校验针对实际取得的构建输入，不是对运行环境的检查。缺失文件在独占临时位置下载，验证成功后原子移交；已有文件不符则报错，不覆盖原件。失败材料保留以便调查。

镜像来源可通过 `--image-source logical-name=transport-repository` 显式指定；版本仍取推荐清单。artifact 可使用 HTTPS 前缀映射：

```bash
docker/fixture-inputs/provision.sh --consumer iceberg-rest-oss --platform linux/amd64 \
  --artifact-url-prefix https://repo.maven.apache.org/maven2/=https://maven.aliyun.com/repository/public/ \
  --artifact-url-prefix https://files.pythonhosted.org/packages/=https://mirrors.aliyun.com/pypi/packages/ \
  --artifact-url-prefix https://plugins.gradle.org/m2/=https://maven.aliyun.com/repository/gradle-plugin/
```

映射两侧必须是以 `/` 结尾的 HTTPS 目录，不带 userinfo、query 或 fragment；重复或相互包含的原始前缀拒绝。仅改写一次，不递归映射或自动 fallback；artifact 内容校验不变。Linux profile 的 `fixture_artifact_url_prefixes` 传给首次创建，已有机器直接复用。

派生配方的 `bases` 和 `derived_bases` 分别声明外部和派生基础镜像。`artifact_url_prefix_build_arg` 允许该配方显式接收传输映射，不向未声明配方或运行环境注入。REST-MV 的 `transport.init.gradle` 仅改写匹配的原 Maven/Gradle 仓库地址，保持数量、顺序与未匹配地址；严格依赖校验不变。

## OSS 与源码构建

`iceberg-rest-oss` 包含 REST、REST-MV、Spark 的 ECS RAM Role 凭证桥和宿主机对象操作 SDK。Ubuntu 24.04 amd64 的 profile 传入 `--oss-sdk-python 3.12`，在 store 的 `python-environments/oss-sdk-3.12/` 建立 venv。Ubuntu 26.04 的 profile 显式使用 3.14，沿用 `python-environments/oss-sdk/`。直接调用 provision 时，省略 ABI 选择仍使用原 3.14 配方。首次创建按选定 ABI 下载固定构件，以哈希校验的离线依赖安装，检查实际解释器版本、依赖完整性和 SDK 导入。后续创建请求复用选定路径，已有目录缺少解释器时报告错误。

供给不申请 Bucket、不绑定 ECS 角色或安装长期密钥。新机使用已有 RAM 角色和 [Linux 准备入口](../../tools/dev/README.md)；对象存储配置和原 activation 路径遵守 [机器维护说明](../iceberg-rest/README.md)。OSS 不替代 MinIO IAM/STS、vended、Paimon 或 Hadoop 条件提交能力。

MinIO 与 mc 从清单所列的官方发布源码构建，保留原源码、许可证、Go 模块及 checksum 约束。Go 工具链归档按声明下载并校验，`GOTOOLCHAIN=local` 禁止构建期间自动换编译器。版本、源码和工具链的修改须由维护者审查并实际验证；共享服务按文档在维护窗口更新。

## 手动诊断与测试

运行项目的实际状态可由操作者用相同 Compose 参数执行 `ps` 查看。
见 [共享和独占项目](../iceberg-rest/README.md)。供给与现场运行的实际失败直接保留。

输入工具测试使用原入口：

```bash
bash docker/fixture-inputs/tests/run.sh
NOVA_FIXTURE_TEST_GRADLE=/absolute/path/gradle-8.14.3/bin/gradle \
  python3 -m unittest discover -s docker/fixture-inputs/tests -p test_gradle_transport.py
```

Gradle 合约只在显式提供 host Gradle 时运行；普通单元入口不要求安装它。首次空白机器构建、真实 Java 互操作和 SQL 正确性均须由实际消费者另行取证，不能用单元通过或诊断报告代替。现行裁决见 [ADR-0155](../../docs/adr/ADR-0155-fixture-provisioning-and-offline-verification.md)。

## AWS Emulator 独立输入

[AWS Docker 指南](https://docs.aws.amazon.com/emulator/latest/userguide/getting-started-docker.html)说明上游只提供 Linux 包和自建镜像的方法。运行者事先准备以 `aws-emulator` 为入口的本地镜像，并按 `images.aws-emulator` 对应平台的别名标记。供应工具只检查本机的别名、平台和实际二进制版本，缺失时直接报错。版本探针关闭网络，启动时只使用回执中的实际镜像 ID 和 `--pull=never`。该输入不引入 Spark。

```bash
docker/fixture-inputs/provision.sh --consumer aws-emulator --result "$attempt/aws-emulator.json"
export NOVA_AWS_EMULATOR_RESULT="$attempt/aws-emulator.json"
```

场景将回执路径交给 `AwsEmulator::start`。每次启动独占 Docker 网络、容器、桶、前缀与凭据目录，容器仅向宿主机发布 `127.0.0.1` 上的同号端口，传入 `--telemetry off --auth on -p <port>`。按[上游说明](https://docs.aws.amazon.com/emulator/latest/userguide/point-sdk-to-emulator.html)，只信任本次启动生成的 `ca.pem`，从同目录的 `emulator_credentials` 读取临时身份。传给测试进程的回执不含凭据。场景使用显式区域、文件和回环端点，清除继承的 AWS 身份来源并禁用 EC2 元数据访问。回收前先结束使用该目录的进程。

| 探测 | 观察内容 |
|---|---|
| HTTPS | `GET /__admin/health` 表示启动就绪 |
| STS | `GetCallerIdentity` 返回账号与 ARN |
| Glue | 创建及读取库、表，核对名称，删除表与库 |
| S3 | 建桶、写入、独立读取并逐字节对照、删除对象 |
| 收尾 | `finish` 检查分段上传和对象列表，按本次标签删除容器和网络，核对退出并删除私有目录 |

`nr-aws-*-capabilities.json` 保留镜像 ID、各次探测的 HTTP 状态和读回结论。没有收到响应的 API 不记录 HTTP 状态。资源登记保留清理结果。受控失答、过期、拒绝和并发响应使用单独的 `AwsProtocol` 回环服务，仅验证客户端行为。模拟器探测也不证明真实 AWS 权限策略或 Glue REST 支持。
