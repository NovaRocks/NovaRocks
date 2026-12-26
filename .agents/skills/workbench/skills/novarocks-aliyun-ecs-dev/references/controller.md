# 控制端、实例模板和镜像

## 在开发者本机准备一次

控制端需要 Git、Python、阿里云 CLI（`aliyun`）和官方 Workbench CLI（`workbench`）。选择包含 `tools/ci/aliyun_ci/dev_task.py` 的可信 NovaRocks checkout 作为 `controller_repo`。它的 Git 对象库须能解析部署里的 `preparation_sha`。另一个本地 worktree 可以保存尚未合入的产品候选。

本机已有同名 OAuth profile 时直接验证身份。这里使用团队已有的 `novarocks-ci-audit` 示例，名称可换为本部署实际值。

```bash
export ALIBABA_CLOUD_PROFILE=novarocks-ci-audit
aliyun sts GetCallerIdentity --profile "$ALIBABA_CLOUD_PROFILE"
workbench version
```

首次配置或认证过期时，由用户执行 `aliyun configure --mode OAuth --profile "$ALIBABA_CLOUD_PROFILE"`，在浏览器完成登录。Workbench 首次配置用 `workbench config --mode AliyunCLI --profile "$ALIBABA_CLOUD_PROFILE"`，选择复用上述阿里云 CLI profile。控制端 OAuth 用于申请、查询和释放实例；来宾读写任务数据使用实例 RAM 角色。登录缓存、临时令牌和私钥留在各自持有端。[阿里云 CLI OAuth](https://help.aliyun.com/zh/cli/oauth-credentials) · [Workbench CLI](https://help.aliyun.com/zh/ecs/user-guide/connect-to-an-instance-through-workbench-cli/)

已有 operator venv 时直接使用其 Python。新建时从可信控制端的依赖锁安装。

```bash
venv="$HOME/.local/share/novarocks/aliyun-ci-venv"
python3 -m venv "$venv"
operator_python="$venv/bin/python"
"$operator_python" -m pip install --require-hashes -r "$controller_repo/tools/ci/aliyun_ci/requirements.lock"
```

## 选择部署配置

优先复用本部署已有的非秘密 JSON。新建配置时，在源码树外另存 `tools/ci/aliyun_ci/config.dev.example.json`，把占位值替换为部署实值，设置 `dev_config` 为文件绝对路径。可从控制端目录执行 `"$operator_python" -m aliyun_ci --config "$dev_config" validate-config` 检查格式。云上的可用容量、镜像状态和权限由实际申请核对。[仓库配置样例](../../../../../../tools/ci/aliyun_ci/config.dev.example.json)

独立盘部署使用专门的计算模板。北京 F 区实验目标为 `novarocks-dev-compute`、`ecs.c9i.2xlarge` 和 40 GiB ESSD PL0 系统盘，模板无数据盘。原 `novarocks-dev` 和日常部署配置保持原样。只在获准的部署使用已核实的模板 ID 和数字版本。不要向旧模板添加版本。首次独立配置 Workbench 时，若守护进程找不到默认 profile，在隔离 HOME 内选择 `workbench config switch -P "$ALIBABA_CLOUD_PROFILE"`。macOS 的 Unix 套接字需要较短的 HOME 路径。

```bash
: "${region:?set the deployment region}"
: "${template_id:?set the authorized template ID}"
: "${template_version:?set the authorized numeric version}"
[[ "$template_version" =~ ^[1-9][0-9]*$ ]] || exit 1
aliyun ecs DescribeLaunchTemplateVersions --profile "$ALIBABA_CLOUD_PROFILE" \
  --region "$region" --RegionId "$region" --LaunchTemplateId "$template_id" --LaunchTemplateVersion.1 "$template_version"
```

回查镜像、规格、交换机、角色、安全组及抢占条件。模板保留 `SpotAsPriceGo` 和 1 小时保护期，按工作、上传和收尾窗口确定自动释放时间。

用户明确授权临时按量实例时，在独立工作盘部署的临时配置中设置 `launch_overrides.spot_strategy` 为 `NoSpot`。仅本次启动覆盖购买方式，模板与日常配置不动。核对实例实际为 `PostPaid` 和 `NoSpot`，单独看到 `PostPaid` 不能排除抢占式。重连与原盘换机默认沿用已登记的选择。按量授权仅限原机时，先确认原机已释放，再执行 `dev-resume --task "$task" --use-template-spot`。新计算尝试使用原数字模板的抢占策略，核对实际为 `SpotAsPriceGo`，盘和镜像绑定不变。此参数不能修改已登记的按量尝试。

| 配置项 | 取值依据 |
|---|---|
| `execution_kind`、`deployment_id`、`account_id`、`region` | 使用 `dev-task`、稳定部署名、已验证的账号和同地域 ECS / OSS。恢复时沿用同一配置。 |
| `template`、`base_image_id`、`preparation_sha` | 使用部署模板 ID、固定数字版本号和启动模式。独立盘预装模式用 `template.image_id` 覆盖模板中的基础镜像。准备提交是生成或安装环境的可信版本。每轮产品候选通过 `dev-run --sha` 单独传入。 |
| `instance_ram_role`、`ssh` | 本部署示例角色 `novarocks-ecs`；`ssh.transport` 选 `workbench`，填实际 Workbench profile、开发账户及其 home。镜像激活使用制镜时的账户和 home。 |
| `oss`、`data` | 前者存控制记录、源码交付和归档，后者存 SQL 数据。可以共用桶，两条前缀必须互不包含。控制端会在数据前缀下分配 `<task>/<attempt>/`。 |
| `deadline`、`launch_overrides` | 为编译测试、上传和释放留出时间。按部署给出所需安全组、交换机等，默认沿用模板的购买方式。 |
| `work_disk` | 选择相同可用区、`cloud_essd`、`PL0` 和容量。关闭快照时设 `snapshots=false`。原申请按已保存参数恢复。 |
| `cargo_registry` | 独立工作盘部署的可选顶层字段。新任务默认 `aliyun`，显式选择官方源用 `crates-io`。 |

## 冷机与预制机

日常目标为 Ubuntu 24.04 x86_64、8 vCPU、16 GiB 内存，Cargo 6 路。Ubuntu 24.04 OSS profile 在系统盘建立 16 GiB swap，`vm.swappiness=60`。标准单系统盘镜像预装 Rust 工具链、nextest、cargo-deny、cargo-machete、Docker、OSS REST 和 REST-MV 镜像、Python OSS SDK。默认验证只启动这两个服务。Spark、HMS 和其他全量专用输入由回归入口按需准备。工作盘保存任务 checkout、`target/`、Cargo registry/git 缓存。系统盘和工作盘的实际容量以当次模板与申请回执为准。

- 独立工作盘部署设置 `template.mode=prebaked` 和 `template.image_id`。控制端向 ECS 查询指定镜像，核对自有、可用、x86_64 和单系统盘容量，在 `RunInstances` 中直接传该 ID 并回查。首次启动和原盘换机均不读取 OSS 的 `dev-images/`。换机沿用原任务登记的镜像和盘。任务记录与测试数据继续使用各自的 OSS 前缀。旧版由模板附带数据盘的部署仍按原绑定恢复。
- 无需等待 `dev-image qualify` 即可使用独立盘预装镜像。该命令单独验证工具、分布式 SQL、OSS 读写删除及收尾，结果只证明所测组合。镜像能开机不代表这些测试已通过。
- `template.mode=cold` 使用部署绑定的官方 Ubuntu 24.04 amd64 镜像。控制端在首轮调用安装器 `prepare`，后续调用 `activate`。需要冷装时显式选择冷机配置。预装镜像启动失败时不转冷装。
- 2026-12-04 北京单系统盘候选 `m-2zeb7p7uzhdqi7oyeznf` 在 80 和 200 GiB 工作盘上验证了免拉取启动容器和离线 Rust 小程序。该次记录未取得原生 OSS SQL 通过回执。若该候选仍在 Iceberg 写入处返回 OSS 400，将原始失败归档。镜像及实机记录见项目文档根的 `workflow/plans/2026-12-04-task-scoped-aliyun-ecs-oss-test-environment-plan.md`，OSS 条件写入见同目录的 `2026-12-04-aliyun-oss-iceberg-conditional-create-plan.md`。文档根按 workbench 开发工作流契约第 1 节解析；计划归档后到 `workflow/archive/` 查找。

## 受管运行

只在合格镜像的独立任务上提交。描述只含非秘密引用。身份由机内获准来源提供。模式为 `probe`、`rehearsal`、`full`、`retest`，每次使用获准的 scope 和新的运行请求 ID。输入示例如下。

```json
{"schema":1,"mode":"probe","config":"object-store.json","identity":"instance-role","scope":"probe-01","output":"regression"}
```

```bash
cloud dev-run --task "$task" --source "$repo" --sha "$sha" --test regression \
  --request-id "$request_id" --run-input "$input" --evidence-root "$evidence"
cloud dev-status --task "$task" --follow --evidence-root "$evidence"
```

控制端核对原请求及摘要。固定候选入口 `tools/ci/ecs-regression.sh` 自管准备和收尾。在本轮目录保存 `native.json` 的运行 ID、相对目录 `regression/<run_id>`、退出码，以及独立 `cleanup.json` 的同一 ID、写者退出和清理结果。只传回这两份公开回执、请求与终态，日志和原始测试材料留在盘上。入口退出和原生退出分列。连接中断后观察同一服务。活动、未知或清理缺证时不能用普通关闭取代回收。明确取消后还需核实写者和清理。

## 开发机 Cargo 源

新任务首次准备时，控制端以开发账户运行配置步骤。冷装与预装镜像共用这一步。账户没有 `~/.cargo/config` 或 `config.toml` 时，默认通过 `source.crates-io.replace-with` 指向 `sparse+https://mirrors.aliyun.com/crates.io-index/`。已有文件原样保留，两者并存时 `config` 优先。保留原有构建配置检查与 `--locked` 校验。超时、缺包和校验失败均停止，使用官方源须在首次申请前设置 `"cargo_registry": "crates-io"` 并使用新任务名。

原申请固定部署选择。控制端的 `cargo-registry.json` 和工作盘的 `~/.novarocks-dev/.cargo-registry.json` 记录实际源标识。换机时按原盘恢复公开源，未知自定义源只保存摘要，须在开发账户恢复原配置后继续。已有任务缺少选源记录时保持原有行为。部署默认值变化不会让已有任务重选源或盘。

开启编译快照后，按实际源区分基线。构建回执须由含选源逻辑的 `preparation_sha` 生成。缺少源信息的旧回执和不可重建的自定义源无法发布。整理盘在临时 HOME 只重建公开源映射，离线复用对应的索引和包缓存。个人配置和凭据不进入快照。普通空盘任务更新控制端即可使用已封存的工具镜像。

## 镜像资格与编译快照

独立部署固定北京 F 区 `novarocks-dev-compute` 的 `lt-2ze35zyxh9agmeeoynic` 第 1 版。原 `novarocks-dev` 模板不变。新建部署先核实账号、数字版本、交换机和授权。制镜、资格验证和业务任务各有自己的实例及费用。以下命令在本地可信控制端执行，`cloud` 取自[开发机技能](../SKILL.md#从本机提交第一轮)。

```bash
# Use a separate authorized cold deployment for image maintenance.
mkdir -p "$evidence"
cloud dev-image build --build-id "$build_id" --evidence-root "$evidence" > "$evidence/build.json"
# Optional validation on a separate instance.
cloud dev-image qualify --image-id "$image_id" --source "$repo" --sha "$sha" --evidence-root "$evidence"
```

制镜任务由原实例上的 systemd 单元执行。云助手重启或工作站断线时，沿用原 `build_id` 和准备提交观察该单元。观察失败时先查原机、单元及自动释放时间。不要重复制镜或按观察错误直接释放。成功封存或单元明确失败才走正常停机和非强制释放。如需查验 `qualified.json`，核对镜像、准备提交、模板数字版本和绑定摘要。日常配置切换需要单独授权。

**选盘与恢复。** 默认 `work_disk.snapshots=false`，新任务直接建空盘，不配置 `snapshot_image`。只有主动启用编译快照时才需要目标工具链信息。将可信制镜输出中的四个字段随部署配置交付，控制端从配置计算兼容键，挂盘时来宾再核对实际工具。以下示例基于已指定同一预装镜像和准备提交的独立部署，输出到新文件。

```bash
jq --slurpfile image "$evidence/build.json" '
  .work_disk.snapshots = true |
  .work_disk.snapshot_image = ($image[0] | {image_id, preparation_sha, home, build_tools})
' "$dev_config" > "$snapshot_config"
```

新任务直接查询 ECS 上已发布的快照，已有请求继续使用原盘。分组依据是构建工具与原生依赖、主机和目标、固定绝对路径、构建命令、配置和增量设置。Git 提交、分支、依赖版本和实例 ID 不参与分组。同代保留完整可核实的增量会话，换代时移出活动目录。Cargo 自行判定源码和依赖升级后的重编范围。

同一键内按创建时间、快照 ID 升序取最后一份已发布快照。没有匹配项或申请容量明确不足时记录原因并选空盘。查询不完整或恢复校验失败时停止。创盘明确返回 `InvalidSnapshotId.NotFound` 且原申请确定没有盘和实例，原轮次记 `not_started` 并关闭，随后用原输入重新选盘。其他结果未知时只查原请求。重连和换机均按原盘 ID 继续。已启用的每次新构建触发一次历史清理。每个键保留最新基线，仅对已核实没有派生盘且未使用的旧快照尝试普通删除。查看 `snapshot_cleanup` 核对跳过项和错误。

**手动发起发布。** 来源须为最新已结束的受管构建或[手动构建回执](workbench.md#手动构建回执)。受管轮次必须已确认写者退出、清理和归档。编译结果与测试结论分别核对。先在本机选定一个来源并估算。省略授权文件时会读取原机和价格，不创建磁盘或快照。

```bash
source_args=(--task "$task" --attempt "$attempt" --round "$round")
# For a manual build, use this instead.
# source_args=(--instance-id "$instance_id" --build-record "$remote_record")
publication_args=(--request-id "$request_id" --evidence-root "$evidence")
cloud dev-snapshot-publish "${source_args[@]}" "${publication_args[@]}"
cloud dev-snapshot-status "${publication_args[@]}"
```

将估算结果中的 `record_sha256`、原 `request_id`、费用承担方 `payer`、三盘并存的容量上限 `max_total_gib` 和小时费用上限 `max_disk_cny_per_hour` 与用户核实。授权文件还须提供配额中心核实的地域 ESSD 总额 `regional_essd_quota_gib` 和依据 `quota_source`，快照单价 `snapshot_cny_per_gib_month`、依据 `snapshot_price_source` 及月费用上限 `max_snapshot_cny_per_month`。以上十项组成单个 JSON 对象。容量用正整数，价格和金额用人民币正数，其他字段用非秘密字符串。只在获准后传入该文件。

```bash
cloud dev-snapshot-publish "${source_args[@]}" "${publication_args[@]}" --authorization "$authorization"
cloud dev-snapshot-status "${publication_args[@]}"
```

原工作盘保留。整理盘用于离线重放，发布盘只接收清单文件，试创盘只读核对快照。核实试创盘脱离后才写入并回查 `Status=published`。中断时用原请求查 `resources.json`、`publication.jsonl` 和 ECS 实际状态，重提原命令核实未完成步骤。三块临时盘都独立计费，脱离后仍需逐 ID 确认删盘，试创盘还会阻止源快照清理。不得把发布、回收计算或删快照授权扩大为删盘授权。

**权限。** 沿用任务所需的 ECS 实例、固定模板、镜像、云助手和 OSS 权限。工作盘与发布需要 `DescribeDisks`、`CreateDisk`、`AttachDisk`、`DetachDisk`。估算和查账使用 `DescribeAvailableResource`、`DescribePrice`、`DescribeSnapshotLinks`。发现及发布使用 `ListTagResources`、`DescribeSnapshots`、`CreateSnapshot`、`TagResources`，历史清理用 `DeleteSnapshot`。按账户、部署与资源作用域核准。任务记录和测试继续用原 OSS 前缀，快照发现直接查询 ECS。权限缺失时记录缺口，RAM 调整另行授权。
