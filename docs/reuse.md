# Fleet 基础库复用审计

审计覆盖二进制入口、HTTP 与命令、凭据、调度、数据持久化、模型、进程、沙箱、控制台和集成测试。按 [go.mod](../go.mod) 的直接依赖计，Fleet 使用 21 个运行期 Luminyra 模块，另有测试专用的 casktest。唯一直接引用的外部 Go 模块为 OpenTelemetry Trace API，用于从请求上下文取得追踪 ID。pgx 经 Cask PostgreSQL 驱动间接引入。标准库、前端 npm 依赖和外部运行服务单独计算。

## 已接入的能力

| 范围 | 组件及实现 | 复用结果 |
| --- | --- | --- |
| 入口和关停 | [srv](../cmd/fleet/main.go) | 信号管理、HTTP 服务、启动、存活和就绪探针。先停止 Agent 再关闭 Crew HTTP，给执行节点留出回报释放结果的时间 |
| 参数和日志 | [conf、sl](../cmd/fleet/config.go) | 兼容现有参数，支持挂载密钥与结构化日志。写请求通过 sl 中间件记录，去除查询串 |
| API | [trans、codec/json、errs](../internal/port/http/agents.go) | 恢复处理、JSON 响应、严格请求解码及错误分类。保留原 HTTP 路径和状态码 |
| 控制面 CQS | [writ](../internal/application/agents/commands.go) | Agent 目录 CRUD、生命周期指令与一次性作业写操作使用带日志与校验中间件的 `writ.Command`；只读查询使用轻量 `Queries` 直接方法，不引入 `writ.Query`。进程外部副作用保持在 SQL 事务外执行 |
| 观测 | [obs/telemetry](../cmd/fleet/main.go) | 统一 HTTP 追踪和 Go 运行时指标。原有 Agent 与容器指标继续使用已有标签和单位，避免破坏抓取规则 |
| 管理员 | [ward/sdk、ward/authz](../internal/api/api.go) | 验证应用和用户角色，可选实时核对账户与权限。机器身份没有管理权 |
| Worker 与沙箱 | [Ward、Seal、Veto](../internal/identity/identity.go) | 机器密钥解析、签发请求、令牌缓存及续期、HTTP 传输和 URL 校验。中台按已验证的机器主体绑定节点。静态令牌兼容模式在节点查找表中仅保存摘要 |
| 输出 | [Veil](../internal/runner/runner.go) | 保留已知配置值精确替换，再对事件文本扫描常见凭据。脱敏无法识别所有任意格式的业务秘密，仍需限制可读工作区 |
| 调度 | [Crew、Tide](../internal/cluster/hub.go) | 投递、租约、会话代次、中断、任务终态。节点选择、交互指令和 Agent 进程的映射由 Fleet 负责 |
| 持久化 | [Cask、cask/postgres](../internal/cluster/postgres.go) | 共用连接池与事务。专用连接持有 PostgreSQL 单活锁，探针经池查询锁归属 |
| 目录和审计 | [Cask、Wake](../internal/adapter/persistence/postgres.go) | 首次导入、版本冲突保护、配置与审计同事务。启动、停止、重启、中止、提示词提交记录命令结果，操作审计不保存输入正文 |
| 机器身份 | [Ward SDK](../internal/identity/berth.go) | 机器登记、节点密钥、签名与短期令牌续期。仅通过专属 Unix socket 将当前机器的访问令牌交给助手 |
| 插件与审批 | [Keel MCP、Loom、Seal](../internal/berth/tools.go) | 统一发现工具，以 Ward 机器身份调用 Berth，按单号读取审批结果。取消或超时不重放工具请求 |
| 模型 | [Keel Model](https://github.com/luminyra/keel/blob/v0.7.0/model/builtin.go) | Keel CLI、嵌入模型、Fleet 沙箱和进程凭据筛选共用提供商定义。显式未知提供商不会继承同名模型推断出的密钥 |
| 沙箱 | [atoll/sdk、atoll/tools](../internal/sandbox/sandbox.go) | 租约、命令、文件操作、资源查询和回收。宿主 Keel 进程与沙箱工具分开授权 |
| 容器采样 | [Isle Docker](https://github.com/luminyra/isle/blob/opensandbox/v0.5.0/opensandbox/docker/stats.go) 和 [Atoll](https://github.com/luminyra/atoll/blob/v0.11.0/stats.go) | Docker 实现可选的 isle.StatsProvider，复用已有引擎连接、名称和所有者校验。Atoll 保留租约与实例的双重验证。其他后端可明确返回不支持 |
| 控制台 | [Deck](https://github.com/luminyra/deck) | Deck 统一承载 Agent 管理页面、登录、主题组件和浏览器测试，Fleet 提供管理接口 |
| 数据库测试 | [cask/casktest](../internal/cluster/postgres_test.go) | 自动创建、隔离、清理测试 schema。单活锁以数据库为范围，涉及同一库的测试串行执行 |

## 保留在 Fleet 的职责

| 候选 | 决定与理由 |
| --- | --- |
| lock、tick、conc、rx | 单活锁随 PostgreSQL 会话结束而释放。租约扫尾与采样计时器分别受 Hub 和进程上下文控制，不要求跨实例定时任务、日历或持久化计划。保留现有取消和等待次序 |
| mark、ordo | Agent ID 已用于目录名、Keel 会话名、API 和数据库键。保留已有随机 Base32 标识与旧目录校验规则 |
| badge、ward/authz | 管理员共享同一实例，当前没有对象级授权关系。管理员可开启在线复核。高频 Worker 交互使用短期 Ward 访问令牌和显式节点绑定 |
| stamp、resil、dove | 进程命令含外部副作用，不能与 SQL 结果原子提交。交互指令不自动重试，重启时不重放中断的 Agent。复用 Crew 已有的租约投递机制 |
| ioc、trans/rpc、trans/rest | 保留显式构造以及被控制台消费的 HTTP 契约。控制面写命令已接入 `writ.Command`，未新增第二套 RPC 协议或 DI 容器 |
| Weir、Toll、Amber、Lore | 网关可通过原模型地址配置。模型协议由 Keel 处理。当前没有收费或长期记忆授权，管理端不额外转发模型输入、计费或索引会话 |
| 进程采集、文件模式 | 宿主进程树由 ps 聚合，容器工作集由 Isle 提供，两者口径不同。纯本地模式保留文件配置和目录独占，运行曲线保持内存限长 |

## 验收与构建

使用方式见 [README](../README.md)。Fleet 的 Makefile 关闭 Go 工作区，使用 Keel v0.7.0 和 Atoll SDK v0.2.0。Keel CLI 作为 Go 工具依赖跟随同一版本，产物只写入 bin 目录。容器观测由 Atoll v0.11.0 经 Isle v0.7.0 和 OpenSandbox v0.5.0 提供。

- `make check` 覆盖 Go vet、竞态测试、Keel 交互、管理接口、双 Worker 和模拟采样故障。
- `make postgres` 在一次性 PostgreSQL 18 上覆盖目录迁移、旧写入拒绝、审计回滚、重启、失锁、独立单机与双 Worker。测试再次启动中台时使用新的空目录。
- [Ward 机器测试](../internal/cluster/identity_test.go) 使用测试密钥和本地 JWKS、令牌端点，检查错误受众、未登记主体、密钥权限和缓存。[管理员测试](../internal/api/api_test.go) 覆盖撤权与授权查询故障。
- 真实沙箱联调需要隔离的 Ward、Atoll、Docker 和测试数据库。模型响应可由测试夹具提供。单机的两个 Worker 验证协议与容量分配，跨物理机网络、证书和故障切换需在目标环境单独验证。

### 迁移前的验收记录

[本机 Agent](console.png)、[双 Worker 调度](cluster.png) 和 [Atoll 容器采样](stats.png) 的截图来自管理页面迁入 Deck 之前的联调。当前界面由 Deck 的 `modules/fleet` 提供。
