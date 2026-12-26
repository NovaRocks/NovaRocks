---
id: ADR-0405
title: "Keep development work disks across compute replacement and publish verified builds separately"
domain: [test-fixtures]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0413
    scope: "Rules 1 and 2 on disk ownership and publication, rules 3 through 5, and the build snapshot inputs of rule 6."
    link: "ADR-0413-pin-development-runtime-scripts-independently-of-system-images.md"
partially-supersedes:
  - id: ADR-0299
    scope: "Rules 2 and 3 for independent work disks. Retain the disk and launch the configured image without requiring a qualification report."
    link: "ADR-0299-separate-development-images-from-task-work-disks.md"
date: 2026-12-26
provenance:
  - "discussion: 2026-12-26 independent ECS compute, retained work disks and opt-in Cargo snapshots"
code-anchors:
  - "tools/ci/aliyun_ci/dev_cloud.py (open_attempt, replacement)"
  - "tools/ci/aliyun_ci/dev_disk.py (ensure, release_compute)"
  - "tools/ci/aliyun_ci/dev_task.py (Actions, resume_dev)"
  - "tools/ci/aliyun_ci/instance/dev_snapshot_cache.py (stage, replay, seal, verify)"
  - "tools/ci/aliyun_ci/dev_snapshot.py (select, cleanup)"
---

## 问题

开发任务怎样在计算实例消失后继续工作，并让其他任务安全地复用已编译的 Rust 工作区？

## 背景与执行事实

| 对象 | 识别依据 | 可以恢复的内容 |
|---|---|---|
| 系统镜像 | 部署指定的镜像 ID、数字模板版本和准备提交 | 安装在固定路径的工具和默认测试服务镜像 |
| 计算尝试 | 任务名、尝试号、申请 token 和实例 ID | OSS 原轮次、派发及退出记录 |
| 任务工作盘 | 可用区、云盘 ID、设备序列号、ext4 UUID 和账户 | 已落盘的文件、Git 状态、依赖、编译目录和任务材料 |
| 已发布快照 | 部署、仓库、构建兼容键、快照 ID 和盘内清单 | 经核实的源码和构建输入输出，供新任务独立创盘 |

Cargo 依据文件时间、依赖图和工具链判断哪些单元需要重编。只复制 `target/` 再签出相同提交也可能改变源码时间。编译成功与一轮测试是否通过各有回执。发布所用的构建必须能在隔离副本上重放。

## 考虑过的选项

- **工作盘随计算销毁。** 回收简单。设计否决，抢占会丢失尚未提交的现场，机外轮次记录无法恢复这些文件。
- **直接给任务盘拍快照。** 省去整理和重放。设计否决，会把无关历史产物、回归材料和可能含凭据的文件交给下一任务。
- **用 OSS 维护一个全局最新指针。** 可以串行切换。成本否决，需要独立的并发控制、故障恢复及权限。多个编译环境各有可用基线，控制端可直接按 ECS 标签查询。
- **保留任务盘，按需另行发布。** 原任务保留自己的全部现场。新任务按相同布局恢复已验证文件，代价是整理、试创和存储开销。

## 裁决

1. **工作盘归任务。** 计算模板只带随实例释放的系统盘。单独申请工作盘，将初始 UUID、请求和盘 ID 保存在机外。挂载时显式指定并回查 `DeleteWithInstance=false`。换机先确认原机已释放且原盘已脱离，核对同区、原盘、文件系统和账户后再接回。只允许正常 ext4 日志恢复，额外修复须先停下。换机不重跑测试，不覆盖未提交内容。
2. **运行和关闭共用轮次。** 先登记后派发。普通关闭遇到活跃或未确认的回归时保留计算。主动释放前核实原写者退出、清理、归档和工作盘保留状态。机内发布与编译、切换源码、卸载互斥。控制连接中断只表明失去观察，须按原身份找回作业。
3. **发布只接受已验证构建。** 将成功编译绑定到源码、工具和原工作盘。按清单将文件送入独立整理盘，以开发账户在隔离环境中补编并复验。保留同代可信增量目录，换代隔离旧目录。用独立发布盘封存，卸载脱离后拍快照。试创盘只读核实通过并脱离后才写入和回查发布标签。各类盘都单独核算，删盘逐 ID 授权。
4. **按键独立选盘。** 新任务显式启用后，按固定路径、编译工具、目标、构建参数和实际 Cargo 源选兼容键内最新的已发布基线。Cargo 按源划分本地缓存，隔离重放须在临时 HOME 恢复对应的公开源映射。创建时间相同按快照 ID 排序。保留每个键的基线，只尝试普通删除已核实空闲的较旧快照。清理失败与测试结论分列。已有申请沿用原选择。
5. **明确拒绝才能重新选择。** 仅当创盘明确报告所选快照已消失，且能排除本次盘和实例已创建，才按原尝试封存未启动记录。新尝试重新选盘和生成 token。结果未知时按原请求查证。
6. **独立盘开发机直接使用指定镜像。** 控制端通过 ECS 核对镜像可用性、架构及系统盘布局，按配置传入镜像 ID，换机沿用任务记录。镜像验证可单独执行，启动无需读取 OSS 上的镜像记录。任务记录和测试对象仍使用 OSS。选用编译快照时，部署配置携带制镜时观察到的工具版本，来宾核对盘内清单和实际环境。

## 接受的妥协（诚实记录）

保留盘脱离后继续收费。原机内存、运行中的进程和未落盘写入无法靠换机恢复。整理、发布及试创盘可能同时计费。两个会话可能看到不同的最新快照，选择和创盘之间也可能遇到清理。

## 何时重新评估

当并发发布或清理导致频繁重新申请，或 ECS 查询开销显著增加时，重新比较独立索引的代价。若清单重放、试创和保留成本长期超过减少的编译开销，重新评估发布频率和复用范围。编译器或 Cargo 改变磁盘布局后，先核对识别规则和实际复用范围。
