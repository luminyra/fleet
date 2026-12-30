# 在 Deck 调度共享 Worker

在 `#/fleet/nodes` 查看在线节点、可用名额和在线共享 Worker 上报的任务并发总上限。进入节点详情（如 `#/fleet/nodes?node=worker-east`）可以暂停新分配、恢复调度、设置容量上限或恢复默认容量。管理请求沿用 Fleet 的操作员认证。旧版 Hub 没有返回 `admission` 时，Deck 隐藏调度写操作。

## 容量和并发

- Worker 的 `-capacity` 是可驻留 Agent 数。Hub 的节点限额只能收紧它。可用名额按有效容量减已占用数计算，最低为零。离线或暂停时可用名额为零。
- `-max-runs` 限制每个共享 Worker 同时执行的任务数，Deck 只读。现有 Agent 在暂停调度后仍可执行任务，所以在线共享节点的并发上限仍包括暂停节点。上限不代表模型供应商保证的吞吐量。
- 启动中已经计入已占用。启动失败只统计预留后未能完成启动的请求，超时计入失败。没有匹配节点导致的拒绝不计入节点启动失败。

## 维护一个节点

1. 先暂停调度。固定到此节点的启动也会被拦截，自动调度仍可选其他可用节点。
2. 等待启动中归零，查看实际分配的 Agent。在途请求和已有 Agent 不会自动迁移或停止。必要时勾选本页 Agent 或预览该节点跨页匹配的全部可停止 Agent，核对数量后确认停止，这会中断其任务并释放关联沙箱。
3. 节点在线后设置较小容量上限，再恢复调度。进入 `#/fleet/agents` 选择少量 Agent 验证启动。确认批次结果和实际运行状态后再扩大范围。
4. 在节点详情查看启动失败和超时增量，确认正常后恢复默认容量。在 `#/fleet/audit` 查看节点操作及结果。审计按现有机制尽力记录。`admission.persistent=true` 时，暂停状态和限额按节点 ID 写入本地 SQLite 或 PostgreSQL，Hub 重启后恢复。写入失败时原设置继续生效。节点计数随进程重置。复用节点 ID 前请检查已有策略。

## 管理接口

`GET /api/info` 返回每个节点的 `admission` 快照。`GET /api/agents?assignedNode=worker-east&limit=20` 在分页前精确匹配已分配节点，概览仍为全局汇总。

| POST 路径 | JSON 请求体 | 效果 |
| --- | --- | --- |
| `/api/nodes/{node}/pause` | `{}` | 暂停新分配，保留限额 |
| `/api/nodes/{node}/resume` | `{}` | 恢复新分配，保留限额 |
| `/api/nodes/{node}/limit` | `{"limit":8}` | 要求在线，范围为 1 到注册容量 |
| `/api/nodes/{node}/reset` | `{}` | 移除限额，保留暂停状态 |

`GET /api/metrics` 按节点提供 `fleet_node_available`、`fleet_node_paused`、`fleet_node_starting`、`fleet_node_start_failures_total` 和 `fleet_node_start_timeouts_total`。已上报执行上限的在线共享节点另有 `fleet_node_max_runs`。

## 跨页批量启停

`GET /api/info` 返回 `batches: true` 时，Deck 可将本页勾选项或跨页筛选结果交给 Hub 执行。旧版 Fleet 只支持 Deck 在当前页选取，浏览器最多同时发出 4 个请求。以下操作需要 Fleet 管理员权限。

1. 向 `POST /api/batches/preview` 发送 `{"action":"start","all":true,"q":"巡检","status":"stopped"}`。停止操作也包括等待自动恢复的 Agent，执行后不再自动启动。停止指定节点的 Agent 可用 `{"action":"stop","all":true,"assignedNode":"worker-east"}`。也可用 `"ids":["a","b"]` 替代 `"all":true`，显式指定 1 到 100 个 ID。
2. 核对 `total`。预览冻结当前符合条件的目标，单批上限 10,000。数量为零时不能提交。由同一操作员在 60 秒内向 `POST /api/batches` 发送 `{"token":"预览返回的令牌"}`。令牌仅可使用一次，Hub 最多保留 16 次预览。返回 202 后可关闭浏览器。收到 409 时检查队列并重新预览。
3. 用 `GET /api/batches` 查看最近 20 批。Hub 按提交顺序逐批执行，含执行中最多 8 批，每批最多 16 个在途操作。派发前会复核目标，已编辑、重新启动或状态、分配节点已变化的目标可能返回冲突。`completed` 表示启停操作已结束，仍须查看成功和失败数。模型任务结果另见任务历史。
4. 向 `POST /api/batches/{id}/cancel` 发送 `{}` 可停止后续派发。在途操作会继续结束，已经成功的操作不会回滚。
5. 通过 `GET /api/batches/{id}?offset=0&limit=20` 查看失败 ID 和原因。排除故障后，单独用 `{"retryOf":"原批次 ID"}` 重新预览并确认。仅包含原批次已记录失败且当前仍可执行的目标，保留原节点限制。

Hub 接收批次时逐个保存目标，每完成 64 项和结束时保存结果。重启后，Hub 以原操作员身份继续未完成的批次。已达到目标状态的 Agent 直接计为成功，配置在提交后改过的返回 `conflict`。启动目标最多等待 Worker 重新连接 1 分钟。启停不会重放任务。

已取消的批次不再继续，未派发的 Agent 列在批次详情的 `skipped` 中，分页参数与失败项相同。`interrupted` 表示批次无法继续，例如由旧版 Hub 提交。旧版批次没有逐项记录，请核实当前状态和审计记录。`storage_error` 表示最终结果写入失败，重启前应核实并保留现场记录。

## 排查大规模启动

如果启动阶段已报 Worker 轮询超时且模型调用次数为零，先检查 Hub 的调度存储、GC、租约续期和 HTTP/2 连接。若启动全过而任务 P95 很高，再对照执行并发、模型限流和成本逐档调优。README 中的 `TestSharedLoad` 使用模拟模型，`FLEET_LOAD_MAX_RUNS` 为压测全池合计，与单节点参数的含义不同。
