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

北京部署的开发模板名为 `novarocks-dev`，开发账户为 `ubuntu`。新任务以云端的 `DefaultVersionNumber` 为准。模板 ID 和地域取现有部署配置。下面的查询只读取默认版本号和该版本的配置，方便核对 ImageId、规格、角色、计费、网络和工作盘。

```bash
: "${region:?set the deployment region}"
: "${template_id:?set the deployment launch template ID}"
template_version=$(aliyun ecs DescribeLaunchTemplates --profile "$ALIBABA_CLOUD_PROFILE" \
  --region "$region" --LaunchTemplateId.1 "$template_id" \
  --cli-query 'LaunchTemplateSets.LaunchTemplateSet[0].DefaultVersionNumber')
[[ "$template_version" =~ ^[1-9][0-9]*$ ]] || exit 1
aliyun ecs DescribeLaunchTemplateVersions --profile "$ALIBABA_CLOUD_PROFILE" \
  --region "$region" --LaunchTemplateId "$template_id" --LaunchTemplateVersion.1 "$template_version"
```

把查到的数字填入本次 `dev_config.template.version`。`dev-run` 用该值冻结一次实际申请并执行幂等找回。恢复、后续轮次和 `dev-close` 沿用原任务配置；下一个新任务再读当时的默认版本。

| 配置项 | 取值依据 |
|---|---|
| `execution_kind`、`deployment_id`、`account_id`、`region` | 使用 `dev-task`、稳定部署名、已验证的账号和同地域 ECS / OSS。恢复时沿用同一配置。 |
| `template`、`base_image_id`、`preparation_sha` | 使用部署模板 ID、刚查询的默认版本号、该版本的模式和准确 ImageId。准备提交是生成或安装环境的可信版本。每轮产品候选通过 `dev-run --sha` 单独传入。 |
| `instance_ram_role`、`ssh` | 本部署示例角色 `novarocks-ecs`；`ssh.transport` 选 `workbench`，填实际 Workbench profile、开发账户及其 home。镜像激活使用制镜时的账户和 home。 |
| `oss`、`data` | 前者存控制记录、源码交付和归档，后者存 SQL 数据。可以共用桶，两条前缀必须互不包含。控制端会在数据前缀下分配 `<task>/<attempt>/`。 |
| `deadline`、`launch_overrides` | 为编译测试、上传和释放留出时间。按部署给出所需安全组、交换机等，启动模板决定规格与购买方式。 |

## 冷机与预制机

日常目标为 Ubuntu 24.04 x86_64、8 vCPU、16 GiB 内存，Cargo 6 路。Ubuntu 24.04 OSS profile 在系统盘建立 16 GiB swap，`vm.swappiness=60`。标准单系统盘镜像预装 Rust 工具链、Docker 与三个 OSS fixture 镜像、Python OSS SDK。工作盘保存任务 checkout、`target/`、Cargo registry/git 缓存。系统盘和工作盘的实际容量以当次模板与申请回执为准。

- `template.mode=prebaked` 用于已取得匹配资格的镜像。控制端核对同地域 ImageId、准备提交以及本次选中版本的绑定与 `qualified.json`，然后在新机激活本任务的 OSS 前缀。后续轮次继续复用原盘。
- `template.mode=cold` 使用部署绑定的官方 Ubuntu 24.04 amd64 镜像。控制端在首轮调用安装器 `prepare`，后续调用 `activate`。预制资格尚未取得而任务允许冷启动时，显式选用该部署的冷机配置。
- 2026-12-04 北京单系统盘候选 `m-2zeb7p7uzhdqi7oyeznf` 在 80 和 200 GiB 工作盘上验证了免拉取启动容器和离线 Rust 小程序。该次记录未取得原生 OSS SQL 通过回执。使用时读取当前部署资格；若候选仍在 Iceberg 写入处返回 OSS 400，将原始失败归档。镜像及实机记录见项目文档根的 `workflow/plans/2026-12-04-task-scoped-aliyun-ecs-oss-test-environment-plan.md`，OSS 条件写入见同目录的 `2026-12-04-aliyun-oss-iceberg-conditional-create-plan.md`。文档根按 workbench 开发工作流契约第 1 节解析；计划归档后到 `workflow/archive/` 查找。
