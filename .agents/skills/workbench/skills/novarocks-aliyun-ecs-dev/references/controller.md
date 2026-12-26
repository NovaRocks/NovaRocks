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

优先复用本部署已有的非秘密 JSON。新建配置时，在源码树外另存 `tools/ci/aliyun_ci/config.dev.example.json`，把占位值替换为部署实值，设置 `dev_config` 为文件绝对路径。可从控制端目录执行 `"$operator_python" -m aliyun_ci --config "$dev_config" validate-config` 检查格式。云上的可用容量、镜像资格和权限由实际申请核对。[仓库配置样例](../../../../../../tools/ci/aliyun_ci/config.dev.example.json)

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
| `template`、`base_image_id`、`preparation_sha` | 使用部署模板 ID、已固定的数字版本号、该版本的模式和准确 ImageId。准备提交是生成或安装环境的可信版本。每轮产品候选通过 `dev-run --sha` 单独传入。 |
| `instance_ram_role`、`ssh` | 本部署示例角色 `novarocks-ecs`；`ssh.transport` 选 `workbench`，填实际 Workbench profile、开发账户及其 home。镜像激活使用制镜时的账户和 home。 |
| `oss`、`data` | 前者存控制记录、源码交付和归档，后者存 SQL 数据。可以共用桶，两条前缀必须互不包含。控制端会在数据前缀下分配 `<task>/<attempt>/`。 |
| `deadline`、`launch_overrides` | 为编译测试、上传和释放留出时间。按部署给出所需安全组、交换机等，默认沿用模板的购买方式。 |
| `work_disk` | 选择相同可用区、`cloud_essd`、`PL0` 和容量。关闭快照时设 `snapshots=false`。原申请按已保存参数恢复。 |

## 冷机与预制机

日常目标为 Ubuntu 24.04 x86_64、8 vCPU、16 GiB 内存，Cargo 6 路。Ubuntu 24.04 OSS profile 在系统盘建立 16 GiB swap，`vm.swappiness=60`。标准单系统盘镜像预装 Rust 工具链、nextest、cargo-deny、cargo-machete、Docker、OSS REST 和 REST-MV 镜像、Python OSS SDK。默认验证只启动这两个服务。Spark、HMS 和其他全量专用输入由回归入口按需准备。工作盘保存任务 checkout、`target/`、Cargo registry/git 缓存。系统盘和工作盘的实际容量以当次模板与申请回执为准。

- `template.mode=prebaked` 用于已取得匹配资格的镜像。控制端核对同地域 ImageId、准备提交以及本次选中版本的绑定与 `qualified.json`，然后在新机激活本任务的 OSS 前缀。后续轮次继续复用原盘。
- `template.mode=cold` 使用部署绑定的官方 Ubuntu 24.04 amd64 镜像。控制端在首轮调用安装器 `prepare`，后续调用 `activate`。预制资格尚未取得而任务允许冷启动时，显式选用该部署的冷机配置。
- 2026-12-04 北京单系统盘候选 `m-2zeb7p7uzhdqi7oyeznf` 在 80 和 200 GiB 工作盘上验证了免拉取启动容器和离线 Rust 小程序。该次记录未取得原生 OSS SQL 通过回执。使用时读取当前部署资格；若候选仍在 Iceberg 写入处返回 OSS 400，将原始失败归档。镜像及实机记录见项目文档根的 `workflow/plans/2026-12-04-task-scoped-aliyun-ecs-oss-test-environment-plan.md`，OSS 条件写入见同目录的 `2026-12-04-aliyun-oss-iceberg-conditional-create-plan.md`。文档根按 workbench 开发工作流契约第 1 节解析；计划归档后到 `workflow/archive/` 查找。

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
