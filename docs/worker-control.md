# 在 Deck 调度共享 Worker

在 `#/fleet/nodes` 查看在线节点、可用名额和在线共享 Worker 上报的任务并发总上限。进入节点详情（如 `#/fleet/nodes?node=worker-east`）可以暂停新分配、恢复调度、设置容量上限或恢复默认容量。管理请求沿用 Fleet 的操作员认证。旧版 Hub 没有返回 `admission` 时，Deck 隐藏调度写操作。

## 容量和并发

- Worker 的 `-capacity` 是可驻留 Agent 数。Hub 的节点限额只能收紧它。可用名额按有效容量减已占用数计算，最低为零。离线或暂停时可用名额为零。
- `-max-runs` 限制每个共享 Worker 同时执行的任务数，Deck 只读。现有 Agent 在暂停调度后仍可执行任务，所以在线共享节点的并发上限仍包括暂停节点。上限不代表模型供应商保证的吞吐量。
- 启动中已经计入已占用。启动失败只统计预留后未能完成启动的请求，超时计入失败。没有匹配节点导致的拒绝不计入节点启动失败。

## 维护一个节点

1. 先暂停调度。固定到此节点的启动也会被拦截，自动调度仍可选其他可用节点。
2. 等待启动中归零，查看实际分配的 Agent。在途请求和已有 Agent 不会自动迁移或停止。必要时勾选本页 Agent 批量停止，这会中断其任务并释放关联沙箱。
3. 节点在线后设置较小容量上限，再恢复调度。进入 `#/fleet/agents` 选择少量 Agent 验证启动。每页最多 20 条，最多同时派发 4 次操作。停止后续派发会保留已发请求。
4. 在节点详情查看启动失败和超时增量，确认正常后恢复默认容量。在 `#/fleet/audit` 查看节点操作及结果。审计按现有机制尽力记录，Hub 重启会清除调度设置和节点计数。

## 管理接口

`GET /api/info` 返回每个节点的 `admission` 快照。`GET /api/agents?assignedNode=worker-east&limit=20` 在分页前精确匹配已分配节点，概览仍为全局汇总。

| POST 路径 | JSON 请求体 | 效果 |
| --- | --- | --- |
| `/api/nodes/{node}/pause` | `{}` | 暂停新分配，保留限额 |
| `/api/nodes/{node}/resume` | `{}` | 恢复新分配，保留限额 |
| `/api/nodes/{node}/limit` | `{"limit":8}` | 要求在线，范围为 1 到注册容量 |
| `/api/nodes/{node}/reset` | `{}` | 移除限额，保留暂停状态 |

`GET /api/metrics` 按节点提供 `fleet_node_available`、`fleet_node_paused`、`fleet_node_starting`、`fleet_node_start_failures_total` 和 `fleet_node_start_timeouts_total`。已上报执行上限的在线共享节点另有 `fleet_node_max_runs`。

## 排查大规模启动

如果启动阶段已报 Worker 轮询超时且模型调用次数为零，先检查 Hub 的调度存储、GC、租约续期和 HTTP/2 连接。若启动全过而任务 P95 很高，再对照执行并发、模型限流和成本逐档调优。README 中的 `TestSharedLoad` 使用模拟模型，`FLEET_LOAD_MAX_RUNS` 为压测全池合计，与单节点参数的含义不同。
