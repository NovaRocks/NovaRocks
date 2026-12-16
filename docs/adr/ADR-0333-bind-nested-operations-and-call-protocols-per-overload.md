---
id: ADR-0333
title: "Bind nested operations and call protocols per overload"
domain: [sql-compiler, pipeline-execution]
status: active
supersedes: []
superseded-by: null
date: 2026-12-16
provenance:
  - "discussion: 2026-12-16 nested scalar registration and element conversion"
code-anchors:
  - "novarocks/scalar/collection-functions/src/order.rs (register)"
  - "novarocks/scalar/functions/src/authoring/registration.rs (AuthoredScalar)"
  - "novarocks/scalar/functions/src/authoring/row/nested/operations.rs (PreparedOperations)"
  - "novarocks/scalar/conversion-functions/src/temporal_assignment.rs (maps)"
---

## 问题

当同名函数的不同重载需要自然顺序、用户比较器或元素转换时，怎样让首次绑定、冻结重放和实际求值使用同一组操作？

## 背景与执行事实

函数名用于查找候选。重载决定实参目标、结果、效应和调用协议。一个 ARRAY 的元素类型可以同时出现在不同位置，单看类型无法确定要准备的操作。

| 调用 | 绑定与准备 | 执行 |
|---|---|---|
| 自然排序 | 在第一个参数的元素上声明自然顺序 | 普通行体按准备的顺序稳定排序 |
| 比较器排序 | 先定集合与 lambda 形状，再核对体结果和原重载 | 高阶实现按需请求比较，保留体错误与停止位置 |
| 元素连接 | 在元素上准备选定的文本转换 | 跳过或替换 NULL，转换失败走原错误作用域 |
| 时间写入 | 按用途与完整目标准备递归转换 | 在原父行可达的子列中保留转换和重键检查的先后 |

## 考虑过的选项

- 由函数名统一选择调用协议。入口简单，但会让比较器依赖本来用不到的自然顺序，或使普通调用携带 lambda 请求。设计否决。
- 在行体看到具体值时重新选择转换。可少传准备信息，但物理载体不能恢复逻辑域和原转换权限，冻结重放也无法核对这次选择。设计否决。
- 保留每个集合函数的独立整批分派。可沿用特化循环，但会重复选行、输出撤回和来源处理。成本否决。

## 裁决

1. **按重载登记协议。** 同名贡献合入同一目录。普通调用走 ScalarV1，带 lambda 的调用保留 HigherOrderV1 的两阶段绑定与请求。声明与实际安装分别核对。缺少准备回调时保留应装声明，让受检封存报告缺项。
2. **按路径准备操作。** 签名指出操作及其所在的参数和子项。结果构造只推导类型。对选定重载核对操作能力，冻结重放使用已经转换的实参和准确目标。比较涉及 JSON 叶时同时关闭行复用和标量广播。只传递 JSON 值的路径仍按实际操作判断。
3. **按操作核对宿主。** 实例本身的分配量和计算过程对宿主的需求分别申报。需要宿主的操作在无宿主的可选常量折叠中保留原调用，实际执行时仍须取得宿主。
4. **按父行提交。** 逐行计算只访问选中且可达的子项。时间写入转换 MAP 时，同一组先完成键列、再完成值列，最后按 MAP 检查转换后的键。值越界优先于这一组的重键。行错误撤回父行，宿主失败中止调用。子项布局和来源沿共享写出路径保留。

## 接受的妥协（诚实记录）

同名函数需要分别测试普通和高阶安装。涉及 JSON 比较时，重复输入也可能逐行计算。为保持首错次序，时间写入在单个父行内保留可达子列，宽集合会增加暂存需求。派生的重载身份还会改变封存摘要，部署时仍需核对各角色的实际目录。

## 何时重新评估

当测量显示逐行分派或宽父行暂存构成主要成本时，再评估专用整批实现。比较时应同时核对选行、取消、原始错误次序和来源释放。若 JSON 比较能在准备期排除整次调用失败，再复核复用和广播资格。
