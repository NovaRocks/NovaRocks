---
id: ADR-0413
title: "Pin development runtime scripts independently and hand off retained work disks by ID"
domain: [test-fixtures]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0405
    scope: "Rules 1 and 2 on disk ownership and publication, rules 3 through 5, and the build snapshot inputs of rule 6."
    link: "ADR-0405-retain-development-work-disks-and-publish-verified-builds.md"
  - id: ADR-0299
    scope: "Rule 3. Explicit qualification covers the runtime revision as well as the image and numeric template."
    link: "ADR-0299-separate-development-images-from-task-work-disks.md"
date: 2026-12-26
provenance:
  - "discussion: 2026-12-26 reuse the default CI image and update trusted development scripts independently"
  - "discussion: 2026-12-26 replace build snapshots with explicit handoff and name the disk after verified source import"
code-anchors:
  - "tools/ci/aliyun_ci/dev_disk.py (previous_user, claim, name_verified)"
  - "tools/ci/aliyun_ci/dev_task.py (observe_round, finish_round, close_dev)"
  - "tools/ci/aliyun_ci/dev_cloud.py (open_attempt, replacement)"
  - "tools/ci/aliyun_ci/dev_storage.py (prepare_guest)"
  - "tools/ci/aliyun_ci/dev_transport.py (SSHGuest.configure_registry, preparation_archive)"
  - "tools/ci/aliyun_ci/dev_image.py (qualify, qualification_proof)"
  - "tools/ci/aliyun_ci/image/dev-storage.py (retained_identity)"
---

## 问题

如何用同一张系统镜像运行更新后的开发脚本，让换机保住现场，并让下一项任务按需接用原工作盘？

## 背景与执行事实

系统镜像提供默认 CI 工具、开发账户和 OSS 服务输入。制镜、脚本升级和源码迭代的频率不同。开发者希望在阿里云查看上次导入的源码，选择与新任务接近的基线。

一次隔离重编后，增量目录多占约 14.4 GiB。发布盘和试创盘的估算容量各从 68 GiB 增至 83 GiB。识别 rustc 内部文件并重放构建会引入额外的存储费用和维护工作。串行开发可以直接保留原卷。

## 考虑过的选项

- **让制镜提交决定运行脚本。** 成本否决。修复挂盘或回执逻辑也要重做系统镜像。
- **从当前候选取得特权脚本。** 设计否决。候选源码没有控制开发机的权限。
- **发布可复制的编译基线。** 成本否决。当前需求可以用整盘交接满足，维护文件清单、重放和试创流程的开销缺乏对应收益。
- **固定脚本，按 ID 交接整盘。** 采用。复用范围限于同一受信环境内的串行任务。

## 裁决

1. **分别固定镜像、运行脚本和源码。** ECS 镜像 ID 决定系统盘。制镜回执和机内 `image.json` 记录制镜提交。部署顶层 `preparation_sha` 指定受信脚本提交，换机沿用原申请。每轮独立核对候选 SHA 和 tree。独立盘直启无需 OSS 镜像资格记录。显式验证只证明受测镜像、模板、脚本和候选组合。
2. **新建或指定原盘。** 新任务省略 ID 就单独建盘，指定 ID 只接回该盘。盘的创建标签保持不变。沿指定盘在 OSS 上的任务记录核对实际使用者、正常收尾和原卷身份。原任务恢复和跨任务交接竞争同一次关闭的唯一后继。获选后才能申请计算，接盘不得格式化。抢占后实例消失不足以交出工作盘。继续采用 [ADR-0405](ADR-0405-retain-development-work-disks-and-publish-verified-builds.md) 的保留设置、换机核实和写者退出要求。
   独立工作盘容量是可变的观测值。创盘、首次挂载的记录保持原样，恢复与交接核实盘 ID、来源、保留属性、设备和文件系统 UUID。在线扩容由显式命令发起，云盘和 ext4 分别确认。同一目标的重试可补完文件系统扩展。对于长期保留的工作盘，受信部署可用 `storage_sha` 单独固定挂盘脚本，便于接回早期任务。其余准备脚本沿用原提交。
3. **Cargo 管理复用。** 交接后使用新任务的脚本、轮次、OSS 前缀和原生结果。保留既有源码路径与缓存，阻止覆盖用户修改。编译器自行决定增量文件的去留。没有缓存时正常构建。
4. **按核实的源码命名。** 来宾核实导入文件并给出完整提交和 tree 后，控制端只更新对应工作盘的名称为 `nr-dev-<任务名>-<提交前 12 位>`。仅挂回、导入失败和旧轮次重放不改名。后续测试失败保留新名称。改名错误独立报告。盘名仅用于选择基线，操作依据为完整 DiskId 和任务回执。

## 接受的妥协（诚实记录）

操作端需要能取得受信提交。整盘保留旧文件和费用，不能承担跨信任域隔离、备份或并行分发。短 SHA 可能无法唯一解析。名称更新和源码交付分别进行，读回失败时需核对原始记录。缓存复用程度取决于实际工具链、构建参数和本地文件。

## 何时重新评估

若新脚本需要系统盘缺少的工具，重新评估制镜。若多项并行任务重复冷编译的实测成本足以覆盖基线制作、分发和存储，再比较独立缓存与工作盘交接。
