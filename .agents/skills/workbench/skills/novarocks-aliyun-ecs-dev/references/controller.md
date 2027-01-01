# 控制端、实例模板和镜像

## 在开发者本机准备一次

控制端需要 Git、Python、阿里云 CLI（`aliyun`）和官方 Workbench CLI（`workbench`）。选择包含 `tools/ci/aliyun_ci/dev_task.py` 的可信 NovaRocks checkout 作为 `controller_repo`。它的 Git 对象库须能解析部署里的 `preparation_sha`。另一个本地 worktree 可以保存尚未合入的产品候选。

本机已有同名 OAuth profile 时直接验证身份。这里使用团队已有的 `novarocks-ci-audit` 示例，名称可换为本部署实际值。

```bash
export ALIBABA_CLOUD_PROFILE=novarocks-ci-audit
aliyun sts GetCallerIdentity --profile "$ALIBABA_CLOUD_PROFILE"
workbench version
```

首次配置或认证过期时，由用户执行 `aliyun configure --mode OAuth --profile "$ALIBABA_CLOUD_PROFILE"`，在浏览器完成登录。Workbench 首次配置用 `workbench config --mode AliyunCLI --profile "$ALIBABA_CLOUD_PROFILE"`，选择复用上述阿里云 CLI profile。控制端 OAuth 用于申请、查询、续期和释放实例。来宾读写任务数据使用实例 RAM 角色。登录缓存、临时令牌和私钥留在各自持有端。[阿里云 CLI OAuth](https://help.aliyun.com/zh/cli/oauth-credentials) · [Workbench CLI](https://help.aliyun.com/zh/ecs/user-guide/connect-to-an-instance-through-workbench-cli/)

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
| `template`、`base_image_id`、`preparation_sha` | 使用部署模板 ID、固定数字版本号和启动模式。独立盘预装模式用 `template.image_id` 覆盖模板中的基础镜像。顶层 `preparation_sha` 指定运行时脚本的完整受信 Git 提交。使用新脚本无需重制系统镜像。每轮产品候选通过 `dev-run --sha` 单独传入。 |
| `instance_ram_role`、`ssh` | 本部署示例角色 `novarocks-ecs`；`ssh.transport` 选 `workbench`，填实际 Workbench profile、开发账户及其 home。镜像激活使用制镜时的账户和 home。 |
| `oss`、`data` | 前者存控制记录、源码交付和归档，后者存 SQL 数据。可以共用桶，两条前缀必须互不包含。控制端会在数据前缀下分配 `<task>/<attempt>/`。 |
| `deadline`、`launch_overrides` | 为编译测试、上传和释放留出时间。按部署给出所需安全组、交换机等，默认沿用模板的购买方式。 |
| `storage_sha` | 可选。独立工作盘的挂载、扩容和卸载脚本单独固定到受信完整提交，省略时用原任务的 `preparation_sha`。 |
| `work_disk` | 指定 `zone_id`、`category=cloud_essd`、`performance_level=PL0` 和新盘的 `size_gib`。指定已有盘时按实际容量登记。 |
| `cargo_registry` | 独立工作盘部署的可选顶层字段。默认 `aliyun`，显式选择官方源用 `crates-io`。 |

## 独立工作盘在线扩容

独立工作盘按盘 ID 和原文件系统身份恢复，容量从 ECS 现查。用户批准目标容量和费用后，可按[在线扩容独立工作盘](../../../../../../tools/ci/aliyun_ci/README.md#在线扩容独立工作盘)运行 `dev-resize`。云端扩容需要目标盘的 `ecs:ResizeDisk` 权限。旧任务应固定支持扩容的 `storage_sha`，不改既有任务记录。

多任务共用一份 RAM 策略时，在授权 `ecs:ModifyDiskAttribute` 管理已有工作盘的 `Action` 数组中添加 `ecs:ResizeDisk`，保留部署地域、账户下的 `disk/*` 资源范围和 `acs:ResourceTag/deployment`、`acs:ResourceTag/repository` 两个标签条件。新建资源使用的 `acs:RequestTag` 条件不适用于这一步。使用该策略的其他开发任务也能按原有标签范围操作。控制端仍逐次核对任务、当前挂载和原盘 ID。权限不足时报告请求 ID，由管理员核实策略，勿自行变更 RAM。

## 托管实例续期

按[原机续期](../SKILL.md#原机续期)运行。旧控制端缺少 `dev-extend` 时，切换到支持它的可信 checkout，沿用原部署、任务和 `preparation_sha`。同一任务的续期、新轮提交和关闭串行执行。不改镜像、不切换抢占策略、不新建任务。制镜、镜像资格验证和 G16 单批次不使用这个入口。

1. 从 `dev-status` 取原机 ID 和两项期限。新 `auto_release` 等于预计需要工作到的时间加上原来的 `auto_release - deadline`，向上取整到 UTC 整分钟，格式为 `YYYY-MM-DDTHH:MM:00Z`。例如 09:05 UTC 时工作截止 09:12、自动释放 09:42，还需多用一小时，就把自动释放延到 10:42，工作截止同步到 10:12。原工作截止已过、原机仍在自动释放前运行时，也可以续期。
2. [ModifyInstanceAutoReleaseTime](https://help.aliyun.com/zh/ecs/developer-reference/api-ecs-2014-05-26-modifyinstanceautoreleasetime) 支持按量和抢占式实例，需要控制端有 `ecs:ModifyInstanceAutoReleaseTime` 权限。新释放时间须比当前时间至少晚 30 分钟、至多晚三年。原机只剩几分钟也能申请。延期不增加抢占保护期。[抢占式实例仍可能因库存或价格被回收](https://help.aliyun.com/zh/ecs/instance-management-and-operations-faqs)。若 `OperationLocks` 显示 `Recycling`，优先保存现场并核实回收状态。
3. 控制端先在原尝试下追加续期请求，用原实例 ID 修改并回读 `AutoReleaseTime`，确认后追加回执。核对本地 `extend.json` 与 `dev-status`。启动时的 `deadline` 标签和 `open.json` 保留原值。后续新轮次使用新期限，已经写入 `request.json` 的轮次沿用其原截止时间和 systemd 的 `RuntimeMaxSec`。
4. 断线或回执未确认时，从本次证据目录的 `invocation.json` 取原实例 ID 和原目标时间，按相同参数重试。已生效的延期不会叠加。任务已进入关闭流程时，只能补记云端已生效的原申请，再继续收尾。续期被明确拒绝或原目标已过有效窗口时，先核实原机仍按旧时间释放，再按需要选新目标。遇到权限或实例状态异常，记录错误并暂停提交，不擅自改权限、取消自动释放、释放原机或另开一台。
5. 续期后恢复旧请求时，如果原截止时间已过且确认从未派发，控制端将该轮记为 `not_started`。核对后用新 `--request-id` 提交未完成的工作。已派发或结果不明时继续用 `dev-status --follow` 查原轮次。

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

冷装和预装激活前，控制端以开发账户配置 Cargo。账户没有 `~/.cargo/config` 或 `config.toml` 时，默认通过 `source.crates-io.replace-with` 指向 `sparse+https://mirrors.aliyun.com/crates.io-index/`。已有文件原样保留，两者并存时 `config` 优先。保留原有构建配置检查与 `--locked` 校验。超时、缺包和校验失败均停止，不自动回源。

控制端的 `cargo-registry.json` 和工作盘的 `~/.novarocks-dev/.cargo-registry.json` 记录实际源标识。换机时按原盘恢复公开源，以便复用缓存。自定义源只保存摘要，须在开发账户恢复原配置后继续。

## 镜像资格

独立部署固定北京 F 区 `novarocks-dev-compute` 的 `lt-2ze35zyxh9agmeeoynic` 第 1 版。原 `novarocks-dev` 模板不变。新建部署先核实账号、数字版本、交换机和授权。制镜、资格验证和业务任务各有自己的实例及费用。以下命令在本地可信控制端执行，`cloud` 取自[开发机技能](../SKILL.md#从本机提交第一轮)。

```bash
# Use a separate authorized cold deployment for image maintenance.
mkdir -p "$evidence"
cloud dev-image build --build-id "$build_id" --evidence-root "$evidence" > "$evidence/build.json"
# Optional validation on a separate instance.
cloud dev-image qualify --image-id "$image_id" --source "$repo" --sha "$sha" --evidence-root "$evidence"
```

制镜任务由原实例上的 systemd 单元执行。云助手重启或工作站断线时，沿用原 `build_id` 和准备提交观察该单元。观察失败时先查原机、单元及自动释放时间。不要重复制镜或按观察错误直接释放。成功封存或单元明确失败才走正常停机和非强制释放。如需查验 `qualified.json`，分别核对 `qualification.image_preparation_sha` 的制镜来源、`qualification.preparation_sha` 的脚本提交、待测 SHA、模板数字版本和绑定摘要。不同脚本版本的验证结果独立保存。日常配置切换需要单独授权。

## 按 ID 交接工作盘

同一受信开发环境内，一块盘同时只交给一个任务。用户用阿里云控制台或 `DescribeDisks` 选择盘。只传准确 DiskId，不按名称查找。核实同账号、部署、仓库、地域、可用区，盘为独立保留的数据盘。手动盘没有托管任务和原卷回执，不能直接交接。整盘保留本地文件，只在允许共享这些内容的任务间交接。

下面示例使用[开发机技能](../SKILL.md#从本机提交第一轮)的 `cloud` 函数。`task_a`、`task_b` 为两个不同的 Workbench 任务名。两项任务的实例和盘操作须获授权。先执行 A 的关闭，核实回执后再单独执行 B。

```bash
cloud dev-close --task "$task_a" --evidence-root "$a_close"
```

确认 `compute=released`、`disk.state=retained`，已挂载的盘有正常卸载记录，各轮写者均已退出且清理、归档已核实。按 `disk.disk_id` 对照阿里云，应为 `Available`、无挂载且 `DeleteWithInstance=false`。仅实例消失无法证明任务结束。原任务意外中断时先 `dev-resume` 检查现场，处理未决工作，再正常关闭。

```bash
cloud dev-run --task "$task_b" --source "$repo_b" --sha "$sha_b" \
  --data-disk-id "$disk_id" --test oss-smoke --evidence-root "$b_first"
```

- 首次省略 ID 会新建盘，容量可用 `--data-disk-size-gib` 覆盖。已有盘不能同时传容量。重试省略 ID 仍按原申请继续。接盘和旧任务换机竞争同一个后继记录。只有获选者能申请计算。失败时看原始回执，禁止改用其他盘重试同一任务。
- B 的脚本、轮次、实例和 OSS 前缀单独固定。原卷按 UUID、设备和账户接回。工作树、Cargo 依赖和 `target/` 保留原路径。发现未提交、未跟踪或会被覆盖的忽略文件时停止切换，由原作者保存工作。Cargo 按当前锁文件自行判断复用。
- 名称为 `nr-dev-<任务名>-<已核实提交前 12 位>`。例如 `nr-dev-BUILD-02-8ca24ee3c3fa`。从右侧取短 SHA，必要时用原轮次的完整提交与 tree 核对。在拥有两个提交的仓库内用 `git diff --stat "$old_sha" "$new_sha"` 比较。名称不表示 PR、通过状态、盘归属或缓存命中。
- 每次源码核实后按单个 ID 更新，包括换任务沿用相同提交、后续测试失败的情况。仅挂回或导入失败保留原名。核对 `disk_name.expected`、`observed` 和 `state`。未确认时按 ID 查看实际名称与保留设置，原生结果照常记录。若无权限，不改 RAM。
- 保留原实例、模板、镜像、云助手和任务 OSS 权限。工作盘使用 `DescribeDisks`、`CreateDisk` 和 `AttachDisk`。改名只向 `ModifyDiskAttribute` 传 `DiskId`、`DiskName`。关闭只回收计算。脱离的盘继续计费，删除须逐 ID 确认。
