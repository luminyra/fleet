<img align="right" src="https://images.luminyra.dev/luminyra/github/fleet/logo-v5.webp" alt="Fleet" width="96" height="96">

# Fleet · Agent 中台

Fleet 管理本机和远程节点上的 Keel Agent。Crew 负责远程任务的投递、租约与中断。未接入 Berth 的普通 Agent 默认运行独立的 `keel rpc` 子进程，接入后使用只读 Keel SDK 子进程。沙箱 Agent 在执行节点启动专用的 Keel SDK 子进程，命令和文件操作通过 Atoll 工具在独立容器内完成。Agent 管理页面由 [Deck](https://github.com/luminyra/deck) 提供。Fleet 只运行 API 和执行节点。

组件选型、复用边界和验证入口见[基础库复用审计](docs/reuse.md)。

[项目文档](https://luminyra.dev/docs/fleet/)

<p align="center"><img src="https://images.luminyra.dev/luminyra/github/fleet/cover.webp" alt="三艘扬起彩帆的船" width="640"></p>

## 安装

使用 Go 1.27 或更新版本、Git 和 Make。运行时需要系统 `ps`。macOS 使用系统沙箱，Linux 需要可运行的 `bubblewrap`。运行端到端测试还需 Node.js 24。

```sh
git clone --branch v0.4.0 --depth 1 https://github.com/luminyra/fleet.git
cd "fleet"
make build
export PATH="$PWD/bin:$PATH"
```

构建使用 `go.mod` 锁定的依赖，在 `bin/` 下生成 `fleet` 和 `keel`，无需同级源码。容器指标需要 Atoll v0.11.0 或更高版本。首次使用可直接跳到[本地启动](#本地启动)，按需配置 Berth 和远程执行节点。

[Go SDK](sdk/README.md) 分别提供实例管理和业务作业客户端。业务后端可按应用和主体提交隔离作业，并附上用户标识，由 Weir 按用户计量。可选接口的配置、状态和恢复约束见[私有沙箱作业](docs/jobs.md)。

## 在 Deck 中管理 Berth 插件

在 Deck 配置 Berth 服务后，进入 `#/berth` 登录并安装插件。在 Fleet 创建或编辑 Agent 时填入对应的 Ward 机器 ID（`berthMachineId`），再从详情页的「插件与工具」查看工具权限、设置该机器的插件开关、处理待审批调用。请核对机器 ID 和当前 Berth 账号。面板从最近 100 条待审批记录中过滤该机器，更早的请求请到 Berth 查看。

### 在执行节点登记 Ward 机器

1. 在 Deck 创建停止状态的 Agent，复制详情中的 Agent ID。设置执行节点的 `FLEET_BERTH_ISSUER`（Ward 签发地址）和 `FLEET_BERTH_URL`（Berth 服务根地址，不含 `/mcp`）。使用 HTTPS，本机测试也接受回环 HTTP。数据目录与运行 Fleet 时的 `-data` 一致，须由服务账号持有，权限 0700。
2. 使用以下两种方式之一，在执行节点以服务账号登记。新建时使用 Berth 所服务的 Ward 应用密钥，指定该应用内拥有插件的用户。已有机器使用 Ward 为该机器签发的一次性注册码。标准输入只接收单个凭据，标准输出只返回公开机器 ID。

```sh
# 为指定用户创建并登记一台新机器
fleet enroll -data "$FLEET_DATA" -agent "$AGENT_ID" -owner "$WARD_USER_ID" < "$WARD_APP_SECRET_FILE"

# 或为已有机器登记该执行节点自己的公钥
fleet enroll -data "$FLEET_DATA" -agent "$AGENT_ID" < "$WARD_ENROLLMENT_FILE"
```

3. 将返回的机器 ID 填入 Deck 的 Agent 编辑表单。远端 Worker 需在登记后重启，向 Crew 声明公开的绑定关系。自动调度和指定节点都会核对 Agent ID 和机器 ID，匹配不到时拒绝调度。可在多台执行节点上用同一机器各自新签发的一次性码登记不同密钥。
4. 在 Berth 安装并授权插件，再启动 Agent。新增工具或改变可见范围后重启 Agent 刷新发现列表，每次调用仍会校验当前权限。

Fleet 目录与 Crew 任务只记录公开机器 ID。同一目录不可重复绑定。私钥仅保存在执行节点的 `<data>/.berth/<agentID>.json`（0600），签发方、机器或 Agent 不匹配时拒绝使用。登记不覆盖旧密钥。解绑、轮换或删除前，先停止 Agent，在 Berth 撤销旧权限、在 Ward 撤销旧公钥，再由节点管理员移走对应的本地密钥文件。修改 Deck 绑定不会代办撤销。

### 运行和审批

本机未配置 Berth 地址或未绑定的 Agent 继续使用原有工具。启用后，普通 Agent 只加载 Read、Glob、Grep 及 `mcp__berth__*`。沙箱 Agent 的命令和文件工具由 Atoll 隔离，MCP 调用由宿主助手完成。工作区无法指定额外的 MCP 服务。执行节点用 Ward SDK 换取并续期短期令牌，助手通过专属 Unix socket 获取该机器令牌。容器不会收到机器密钥、令牌或该通道。模型能读取工具结果，请限制插件和模型的数据访问范围。

遇到审批，Fleet 从 Berth 的 `GET /v1/machine/approvals/{ticket}` 读取状态，最长等待 10 分钟。批准后 Berth 执行原调用，结果回到 Keel 的下一轮模型输入。拒绝、过期、失败、取消等待和超时会生成对应事件。事件中只携带工具名和单号。拿到审批单后，中断、正常停止或等待超时会请求 `POST /v1/machine/approvals/{ticket}:cancel`。只有 Berth 确认取消后才记录 `approval.cancelled`。已进入执行的调用无法撤回，冲突会记录 `approval.cancel_conflict`。取消未确认时请按单号在 Berth 核对。进程被强制终止、断网或未收到单号时可能遗留待审批单。Fleet 不会自动重发工具调用。

## 本地启动

启动前提供选定供应商的模型凭据。管理接口可使用 Ward 或至少 32 字节的随机 FLEET_TOKEN。请勿把密钥写进源码、命令行参数或前端配置。

以下示例假定已从密钥管理器注入 FLEET_TOKEN、ANTHROPIC_API_KEY 和 FLEET_MODEL。FLEET_MODEL 使用 Keel 的模型名，可指定为 anthropic/模型名。多个模型用半角逗号分隔。接 Weir 时将 ANTHROPIC_BASE_URL 或 OPENAI_BASE_URL 指向对应协议的网关地址，并使用网关颁发的密钥。模型列表只决定可选范围，实际可用性由上游决定。

```sh
mkdir -p "$HOME/FleetWork"
./bin/fleet -keel "$PWD/bin/keel" -root "$HOME/FleetWork" \
  -data "$HOME/.fleet" -models "${FLEET_MODEL:?choose a model}"
```

服务启动后可访问 `http://127.0.0.1:8742/readyz` 检查就绪状态。使用管理界面时，按下文配置 Ward 和 Deck，然后在 Deck 的 `#/fleet` 页面新建 Agent，选择已有工作目录，启动并等到“运行中”再发送任务。停止服务使用 Ctrl+C 或 SIGTERM。

- 默认只监听回环地址。ROOT 必须是可信的工作目录，数据目录需独立且仅当前用户可访问，权限为 0700。启动时独占数据目录。服务和子进程以同一系统用户运行，适合单个受信任的运维团队。
- 默认把配置原子写入数据目录的 agents.json，启用 PostgreSQL 时见下文的首次导入说明。进程模式下每个 Agent 单独使用数据目录下以 ID 命名的 HOME。普通 Agent 回到同一节点、同一 ID、模型和工作目录时沿用 Keel 会话。服务重启后恢复配置，并重新启动此前要求运行的 Agent，见[自动恢复](#自动恢复)。未完成的任务不会重放。
- 删除只移除管理配置，磁盘上的 Keel 会话仍然保留，可能包含对话和工具结果。请按敏感数据管理整个数据目录。管理器内存中每个 Agent 保留最近 120 条事件，每条正文约 16 KiB 上限，正文合计最多 64 KiB。该事件列表不从历史文件重新加载。
- 普通 Agent 工作区默认只读，禁用 Bash、WebFetch、写入类工具和任意工作区 MCP 配置，限制每次执行 32 轮。工作区内可能包含模型可读的内容，请勿放入机密。工具策略不能替代独立操作系统用户或容器隔离。
- 本版不接管已有 Codex 或 Claude 进程。操作同一 Agent 时发生冲突会返回 HTTP 409。更新和删除要求进程已退出。

## Crew 多机调度

在 Deck 中跨页批量启停 Agent、暂停调度、调整节点容量或排查启动超时，参见[共享 Worker 调度指南](docs/worker-control.md)。

<p align="center"><a href="https://images.luminyra.dev/luminyra/github/fleet/demo.webp"><img src="https://images.luminyra.dev/luminyra/github/fleet/demo.webp" alt="普通智能体使用 Keel RPC，接入 Berth 后使用只读 SDK，沙箱任务在容器中执行命令。" width="840"></a></p>

`FLEET_TOKEN`、`FLEET_WORKER_TOKEN`、`FLEET_WORKERS` 和 `FLEET_DATABASE_URL` 支持对应的 `_FILE` 文件变量。直接值和文件只能选一种。日志通过 `FLEET_LOG_LEVEL` 与 `FLEET_LOG_FORMAT` 设置。

同一个 Fleet 二进制可作为中台或 Worker。中台默认只启用本机模式。启用远程模式时，向中台注入环境变量 FLEET_WORKERS，内容为节点 ID 映射到专用令牌或 Ward 机器 ID 的 JSON 对象。`machine_` 开头的值保留给机器身份。每个静态令牌至少 32 字节，互不相同，不能复用管理令牌。节点 ID 由字母或数字开头，允许字母、数字、点、下划线和连字符，最长 64 个字符，保留 local 和 auto。

1. 在中台上按上面的方式启动 Fleet。通过受信任的 HTTPS 反代仅向 Worker 转发 `/crew/`，保留路径和 Authorization 请求头。同机测试可直接使用 http://127.0.0.1:8742/crew。
2. 在各执行节点部署相应系统的 fleet 二进制，进程模式还需部署 keel。给每个进程配置独立数据目录、可读取的根目录、其专用的 FLEET_WORKER_TOKEN 或下文的机器身份，以及模型凭据。节点主动连接中台，不要求对外开放管理端口。下例中 FLEET_HUB 为包含 /crew 的完整地址。
3. 登录后在“远程节点”检查在线状态、可用名额、模型与模板。创建 Agent 时可选本机、指定节点或自动调度。普通远程目录为节点根目录下的相对路径，例如 `.` 或 `projects/demo`。节点会再次解析路径并校验符号链接边界。

```sh
./bin/fleet -worker "${FLEET_HUB:?set the Crew endpoint}" \
  -keel "$PWD/bin/keel" -root "$HOME/FleetWork" -data "$HOME/.fleet-worker" \
  -models "${FLEET_MODEL:?choose a model}" -capacity 4
```

**共享 Keel Runtime**

可信只读工作负载可在执行节点启用共享模式。先升级中台和 Worker，再用以下命令替换上面的 Worker 启动命令。

```sh
./bin/fleet -worker "${FLEET_HUB:?set the Crew endpoint}" \
  -runtime shared -capacity 1000 -max-runs 32 \
  -root "$HOME/FleetWork" -data "$HOME/.fleet-worker" \
  -models "${FLEET_MODEL:?choose a model}"
```

普通 Agent 共用进程和同一模型的客户端，只开放 Read、Glob、Grep。每次获得执行名额后才从 `<data>/<id>/shared` 恢复会话，执行结束释放内存引用。会话按 ID、工作目录和模型区分。切回 `-runtime process` 可使用原有 CLI 历史，两种模式的历史不会互相迁移。共享进程没有用户间的操作系统隔离，进程退出会中断全部共享 Agent。请为各用户分配独立的可信工作目录。Berth 和 Atoll 仍使用子进程。

- `-max-runs` 控制同时执行的共享任务数，默认 32，范围 1 至 256。其余已提交的任务等待名额，等待期间可以中断。共享 Agent 的 PID 指向 Worker，内存与 CPU 按 Worker 统计，不提供单个 Agent 的进程采样。
- `-capacity` 默认为 4，范围 1 至 256。未声明模板和 Berth 绑定的共享 Worker 上限为 1024。每个存活的 Agent 占一个名额，空闲也计入。自动调度只在满足模型和模板条件的在线远程节点之间选择，优先使用占用比例最低的节点，相同负载按节点 ID 排序。没有可用名额时启动返回 503，不排队、不回落本机，之后也不会补启动。释放容量后可手动再次启动。
- 每次启动是一条不可重放的 Crew 长任务。启动后对话、事件和采样通过带节点认证的交互接口传递。网络中断、超时、5xx 或中台数据库故障时，Worker 在租约内退避重试，事件和输入不丢失、不重复。中台明确答复任务已失效，或自上次答复起约 12 秒仍联系不上时，Worker 停止本地 Agent。新旧版本混用时不重发，一次失败即停止。自动分配的 Agent 重启时可能换机器，会话和文件不会随之迁移。
- 默认采用单实例中台与 Crew、Tide 内存存储，可按下节启用 PostgreSQL。管理员和 Worker 必须互信，请按工作目录与凭据的实际授权范围分配节点。

### Ward 机器身份

中台可同时接入静态令牌节点和 Ward 节点。使用已在 Ward 登记的机器，配置示例如下。

```sh
export FLEET_WORKERS='{"east":"machine_f74facdb-3d21-479d-b2f3-581d68704d11"}'
export FLEET_WORKER_ISSUER="https://ward.example.com"
export FLEET_WORKER_APP="fleet-workers"
```

在对应 Worker 上单独设置以下变量，不再配置该进程的 `FLEET_WORKER_TOKEN`。

```sh
export FLEET_WORKER_ISSUER="https://ward.example.com"
export FLEET_WORKER_MACHINE_ID="machine_f74facdb-3d21-479d-b2f3-581d68704d11"
export FLEET_WORKER_KEY_FILE="/run/secrets/fleet-worker.pem"
```

将示例替换为实际的签发方、应用和机器 ID。密钥使用 Ward SDK 可解析的私钥文件，绝对路径，权限 0600 或 0400，放在所有 Agent 工作目录之外。机器 ID 只用于绑定节点，Worker 通过 Ward SDK 取回并续期访问令牌。中台验证签名、应用和机器 ID。已有机器令牌按有效期验证，撤销密钥不会使已签发的令牌立即过期。

## PostgreSQL 持久化

启动时，Fleet 通过 Cask 执行[版本迁移](internal/adapter/persistence/migrations)。本地 `history.sqlite` 使用通用迁移，PostgreSQL 还会应用目录等专用迁移。首次升级会保留已有数据，之后启动会核对迁移历史。不要与其他服务共用 `cask_migrations` 表。若迁移历史冲突，先检查目标数据库和 schema。

### 在 Deck 查询任务与审计

在 Fleet 工作台打开「任务历史」或「操作审计」，也可以从 Agent 详情直接查看该 Agent 的记录。两页均沿用 Fleet 管理员授权。查询按需读取，不定时轮询。

- `GET /api/tasks` 支持 `agent`（精确 ID）、`status`、`limit` 和 `cursor`。它记录升级后向受管 Agent 提交的任务，以及任务结束时观察到的结果。意外重启时，未确认终态的任务显示为中断，结束时间留空。删除 Agent 后仍可按原 ID 查询。私有一次性作业仍沿用独立的 jobs API。
- `GET /api/audit` 支持精确的 `agent`、`actor`、`action` 和 `outcome`，以及相同的分页参数。它查询 Fleet 写入的管理操作记录，不涵盖 HTTP 登录拒绝或未进入操作层的校验失败。成功提交任务与任务最终执行成功是两个独立的结果。
- 默认每页 20 条，最多 100 条。返回 `items`；还有下一页时，使用 `nextCursor` 原样请求。读取故障返回 503。历史记录不保存提示词、回复、工具参数或访问令牌。
- 文件模式下，任务、审计、节点调度策略和批次结果共用 Fleet 数据目录内的 `history.sqlite`，无需启动数据库服务。应将它纳入备份并监控磁盘占用。切换存储不会迁移历史。PostgreSQL 模式使用同一协调器数据库，可以读取已有的 Wake 审计事件。文件模式从升级后开始记录；两种模式都不会从旧对话回填任务。
- PostgreSQL 配置变更与审计同事务提交。进程操作和本地文件配置变更在执行后尽力写入审计，写入失败记录到服务日志。

### 配置 PostgreSQL

在中台通过密钥管理器注入 `FLEET_DATABASE_URL` 后启动。单机可独立启用，省略 `FLEET_WORKERS` 时不开放 Crew 调度接口。使用专用 PostgreSQL 数据库，直连或使用会话级连接池。数据库用户需要目标 schema 的建表、索引、函数、触发器和读写权限。Worker 无需数据库凭据。未配置连接串时沿用内存模式，配置后初始化失败会阻止启动。控制台和 `GET /api/info` 的 `storage` 字段显示实际后端。

- Crew 的 `fleet_crew_executor` 和 `fleet_crew_interrupt` 保存节点会话与中断，Tide 的 `fleet_tide_process` 保存远程调度任务和结果。交互输入不写入调度表。运行事件和资源曲线保存在内存。
- **首次导入**。数据库尚无目录记录时，自动读取指定 `-data` 下的 `agents.json` 写入 `fleet_agent_catalog`，不存在文件时初始化空目录。后续以数据库为准，删除所有定义也不会重新导入。原文件不会改写。切回文件模式会读到旧文件，切换前应核对内容。请确保首次启动指向正确的数据目录和数据库。
- Wake 在 `fleet_wake_events` 记录操作者、动作、Agent ID 和结果。配置变更与审计同事务提交，审计失败会回滚配置。进程命令执行后尽力记录结果，无法回滚已经发生的进程操作。审计不存提示词、模型回复和调用凭据。
- 同一数据库只允许一个中台持有会话级 advisory lock。数据库不可用或失锁时 `GET /healthz` 返回 503，正常为 204。锁属于数据库会话，会话断开即失锁。失锁后中台停止本机 Agent，并以状态码 1 退出，请由 systemd 等进程管理器重新拉起。退出前仍可停止和中断 Agent，其他写操作返回 503。没有自动主备切换。`GET /api/info` 的 `controlPlane.epoch` 在每次取得所有权时递增，旧中台的写入会被拒绝。
- 重启时保留终态记录，关闭旧 Worker 会话并取消未完成的交互任务，避免重复执行。中台不接管仍在 Worker 上运行的进程，而是让其停止后重新启动。

### 自动恢复

Fleet 保存操作员最近一次要求的状态，即 Agent 的 `desired`（`running` 或 `stopped`）。单个启停、重启和批量启停都会更新它，启动失败不会。没有记录的 Agent 视为 `stopped`，因此从旧版升级后不会自动启动。

中台重启、Worker 失联或进程意外退出后，Fleet 自动启动 `desired` 为 `running` 的 Agent，同时最多启动 8 个。恢复的只是进程和会话，被打断的任务记为中断，不会重放。

- Agent 的 `recovery` 字段给出 `state`、`reason`、`attempts` 和 `nextAt`。没有可用 Worker 时持续重试，间隔最长约 1 分钟。
- Agent 自身启动失败或很快退出时，间隔从 5 秒起倍增。连续 8 次后 `state` 变为 `suspended`，不再自动启动，由操作员排查后手动启动。稳定运行 1 分钟后重新计数。
- 对已停止或等待恢复的 Agent 执行停止，可取消自动启动。数据库故障时停止立即生效，恢复后补写状态。
- 上一个中台正常退出时立即开始恢复。异常退出或失锁后，先等待旧进程停止：使用 PostgreSQL 或有远程 Agent 时等 25 秒，否则等 3 秒。
- 回退到没有此功能的版本后再次升级，全部 Agent 视为 `stopped`，因为旧版没有记录期间的启停。

## Atoll 沙箱

在需要创建沙箱的 Worker 或本机中台上增加 `-templates shell,python`，并设置 FLEET_ATOLL_URL。静态模式注入 FLEET_ATOLL_TOKEN。URL 为 HTTPS 服务源地址，同机测试允许回环 HTTP。令牌需为具有模板使用权的 Ward 访问令牌，必须覆盖租约和回收窗口。静态令牌不会刷新。需要自动续期时，改用独立的 `FLEET_ATOLL_ISSUER`、`FLEET_ATOLL_MACHINE_ID`、`FLEET_ATOLL_KEY_FILE`，密钥要求与 Worker 相同，机器需在 Atoll 获得相应权限。模板列表为节点配置的白名单，实际能否创建由 Atoll 的授权、配额和后端验证决定。

- 对于沙箱 Agent，workspace 固定为 /work。每次启动申请新租约，初始化空工作目录，不上传、挂载或同步宿主机文件。模型和 Atoll 访问令牌保留在执行节点的控制进程中。沙箱里允许模型调用 Atoll 工具，包括 Bash 和文件写入。只向可信内部任务开放，网络、CPU、内存及磁盘策略由 Atoll 模板约束。
- 中止任务保留当前沙箱。停止或重启 Agent 会请求释放沙箱，重启会获得新环境。使用模板默认 TTL，不自动延长。沙箱到期、失联或被外部终止会结束相应进程。创建失败不会切换为宿主机工具。sandbox.released 表示 Atoll 已受理释放，实际销毁看 Atoll 租约状态。若进程被强杀或断网，需核对租约及到期回收。
- 运行 Atoll 前完成其 `atoll verify`。本机 OrbStack 的默认 DNS 曾返回 198.18.0.0/15 内的合成地址，Isle 会拒绝这个网段。真实容器验收仅给临时测试容器指定了返回公网记录的 DNS，保持验证和隔离策略不变。默认环境的 DNS 未修改。

## Deck 和 Ward

设置 FLEET_WARD_ISSUER 和 FLEET_WARD_APP 后使用 Ward SDK 验证访问令牌，要求目标应用的用户角色 fleet_admin。机器身份、组织角色和其他应用的令牌不能授予此权限。可省略 FLEET_TOKEN 仅使用 Ward，也可同时启用两种认证。所有管理员共享此实例下的 Agent 和对话。

若 Ward 已启用 principal 查询，可设置 `FLEET_WARD_AUTHZ=true`。此模式对每个使用 Ward 管理员令牌的请求额外查询签发方当前用户状态、应用与角色。撤权后返回 403，查询不可用返回 503。独立的本地管理令牌不经过 Ward，需要统一撤权时请关闭本地令牌。

在 Fleet 目录执行 `make build` 构建二进制。升级旧部署时，请从启动命令移除 `-web` 参数。管理页面由 Deck 统一构建、登录和发布。原先仅使用本地令牌的浏览器用户需要在 Ward 中获得 `fleet_admin` 角色。

配置 Deck 的 FLEET_SERVER 指向 Fleet 服务根地址，或在 config.json 的 services 中增加 `"fleet":{"server":"/api/fleet/"}`，由同源反代剥掉 /api/fleet 前缀。若使用单独的 Ward 应用，另设 FLEET_APP 为该应用 ID。代理需能访问 Fleet 的监听地址。跨主机部署需另行安排受保护的代理和传输层。不要在浏览器配置里放管理员令牌。

### Deck 的运行与调度

Agent 目录可组合关键词、状态与分页。新版 `GET /api/agents` 接受可选的 `status`（stopped、starting、running、busy、stopping、failed），筛选后的响应会回显该值。列表 `total` 为匹配数量，`summary` 始终覆盖整个实例。旧版分页接口未回显状态时，Deck 会提示升级，清除状态筛选即可继续搜索。

在 Deck 中按需将 `CREW_SERVER`、`TIDE_SERVER`、`TUG_SERVER` 分别指向 Fleet 服务根地址。三个页面共用 Fleet 管理权限，独立 Ward 应用需分别设置对应的 `CREW_APP`、`TIDE_APP`、`TUG_APP`。未配置远程节点时，Crew 和 Tide 返回 `enabled: false`，页面显示仅本机模式。

启用 Tug 前，在 Fleet 进程中将 `FLEET_TUG_SNAPSHOT` 设为私有目录下的快照绝对路径。用支持 `ps -json` 的 Tug 在项目目录定期执行以下脚本，确保导出进程使用同一路径，且 Fleet 有权读取。Fleet 只读文件，不执行宿主机命令。页面显示的是采集时的进程状态，服务是否就绪仍需查看服务探针。

```sh
umask 077
file=$(mktemp "${FLEET_TUG_SNAPSHOT:?set the snapshot path}.XXXXXX") || exit 1
trap 'rm -f "$file"' EXIT
tug ps -json > "$file" && mv "$file" "$FLEET_TUG_SNAPSHOT"
```

Deck 的 Atoll 和 Isle 页面直接访问 Atoll。它们使用当前登录者的租约权限，无法读取 Fleet 机器身份持有的租约。查看 Agent 所在容器的采样请使用 Fleet 页面。

## API 与观测

启动、存活、就绪探针分别为 `/startz`、`/livez`、`/readyz`，保留 `/healthz`。探针不需要认证。以下接口均要求 Authorization 请求头携带 Bearer 令牌。写操作记录操作者、方法、目标、动作及 HTTP 状态，日志不包含请求正文。

| 方法及路径 | 用途 |
| --- | --- |
| GET /api/info | 查看根目录、模型白名单、本机模板和远程节点能力 |
| GET /api/crew | 执行器会话与最早的 200 条未完成命令，省略命令输入和输出 |
| GET /api/tide | 执行租期、清扫间隔和本次启动以来最近 100 条已提交的状态变更 |
| GET /api/tug | 读取最近一次 Tug 快照，最大 1 MiB。未配置时不注册，文件不可用或无效时返回 503 |
| POST /api/batches/preview | 按本页 ID、跨页筛选或原批次失败项预览启停范围，详见[批量操作](docs/worker-control.md#跨页批量启停) |
| POST /api/batches | 用预览令牌确认，返回 202 和批次信息 |
| GET /api/batches | 最近 20 批启停操作 |
| GET /api/batches/{id} | 批次详情和失败项，支持 offset 和 limit |
| POST /api/batches/{id}/cancel | 发送 `{}`，停止后续派发 |
| GET /api/agents | 无参数保留完整列表。传入 q、offset 或 limit 时返回 items、total（匹配数）和 summary（整个目录的运行概览）。按名称、ID 升序排列，offset 从 0 开始，limit 默认为 20，允许 1–100。q 忽略大小写，匹配名称、ID、模型、工作目录、状态、节点、模板及沙箱 ID。列表项仅含最新样本。 |
| POST /api/agents | 传入 name、workspace、model，可选 node（省略、auto 或节点 ID）和 template |
| GET /api/agents/{id} | 查看状态、PID、会话、事件和采样 |
| PUT /api/agents/{id} | 用完整配置更新已停止的 Agent |
| DELETE /api/agents/{id} | 删除已停止的 Agent 配置 |
| POST /api/agents/{id}/{action} | start、stop、restart、abort，或 prompt 携带 JSON 字段 text |
| GET /api/telemetry | 受管理权限保护的 HTTP 和 Go 运行时指标 |
| GET /api/metrics | Prometheus 文本格式的状态、CPU、RSS、进程数和采样时间 |

指标 fleet_node_online、fleet_node_active、fleet_node_capacity 分别记录节点在线状态、在用名额和容量。fleet_agent_placement 将运行中的 Agent 映射到节点和模板。控制台分别展示执行节点的 Agent 进程树和 Atoll 工作容器。

沙箱运行时，执行节点使用现有租约凭据，通过 Atoll 的 `GET /v1/leases/{id}/stats` 独立采样，间隔 3 秒，单次超时 5 秒。只有 Atoll 后端需要访问 Docker。数据排除网络边车。采样失败时继续运行 Agent。Prometheus 对缺失或超过 15 秒的样本仅输出 `fleet_container_sample_available 0` 作为容器指标，避免重复报告旧值。

| Prometheus 容器指标（均以 `fleet_container_` 开头） | 口径 |
| --- | --- |
| sample_available、sample_timestamp_seconds | 可用性和 Atoll 采样时间 |
| cpu_percent、cpu_limit_cores | 单核为 100%，无可比样本时省略使用率。上限单位为核 |
| memory_working_set_bytes、memory_limit_bytes | 工作集与内存上限，单位为字节 |
| pids | 容器当前 PID 数 |
| read_bytes_total、write_bytes_total | 容器自创建起累计块设备读写字节 |

进程启动后立即采样，此后每 3 秒采一次。最多保留 120 个样本，约 6 分钟，重新启动该进程时清空。停机仍可查看上次运行的曲线。长期趋势可用 Prometheus 带认证抓取指标。按 agent ID 区分进程树，结合 fleet_agent_sample_timestamp_seconds 判断数据新鲜度。

- CPU 为系统 ps 的 %CPU，100% 对应一个逻辑核心，进程树相加允许超过 100%。macOS 使用平滑值，Linux 通常使用进程存活期的平均值。
- RSS 是该 PID 及其后代的常驻内存字节数之和，共享页可能重复计算。独立容器、另行启动的模型服务和采样间隔以内的短命进程可能不计入。
- 任务结束时展示 Keel 报告的输入和输出 Token，输入包含缓存部分。用量不代表实际账单。

## 验证

在 Fleet 目录运行 `make check`。此命令包含 Go vet、竞态检测、真实 Keel RPC 集成测试，以及单机和双 Worker 的 API 验收。单独重跑单机链路可先执行 `make build`，再执行 `node "test/system.mjs"`。该测试使用临时目录和本地模拟模型，验证任务响应、采样、子进程清理和重启恢复。

管理页面的浏览器测试随 Deck 运行。在 Deck 目录安装依赖及 Playwright Chromium 后，执行 `node --test "modules/fleet/test/console.browser.mjs"` 可验证 Agent 生命周期、调度选项和容器指标。

`node "test/cluster.mjs"` 启动同机中台和两个独立 Worker，默认使用本地模拟 Atoll 接口及模型。若显式提供 FLEET_TEST_ATOLL_URL、FLEET_TEST_ATOLL_TOKEN 和可选的 FLEET_TEST_ATOLL_TEMPLATE（默认 shell），测试会创建真实租约，在沙箱中调用 Bash 检查 /work，并请求释放。请仅使用测试环境。

运行 `make postgres` 将创建一次性 PostgreSQL 18 容器，验证失锁、重启恢复、旧会话拒绝及双 Worker 调度，并用模拟 Atoll 测试采样中断。需要 Docker 和 openssl。手动联调可给 `test/cluster.mjs` 设置 `FLEET_TEST_DATABASE_URL`，仅允许指向可丢弃的测试库，启动恢复会关闭旧会话并取消未完成任务。

### 共享 Worker 压测

在 Linux 上从 Fleet 目录运行，需要可用的 CPU 0 至 3、taskset、getconf 及足够的文件描述符。联调本地 Crew 和 Tide 时，先确认当前 Go 工作区包含三个模块，构建和测试使用同一个工作区。使用 systemd 时可给整个测试组设置资源上限。

```sh
GOWORK=off go build -o "bin/shared-fleet" ./cmd/fleet
GOWORK=off FLEET_LOAD_BINARY="$PWD/bin/shared-fleet" FLEET_LOAD_WORKERS=1 systemd-run --scope -q \
  -p CPUQuota=400% -p MemoryMax=16G \
  taskset -c 0-3 go test ./internal/cluster -run '^TestSharedLoad$' -count=1 -v -timeout=20m
```

上述命令使用发布版依赖。联调工作区时请同时去掉两处 `GOWORK=off`。测试使用单个 Hub，Worker 通过 HTTPS 和 HTTP/2 复用连接，仅在测试子进程中信任临时证书。实际部署时需确认 Worker 到入口的 HTTP/2 协商成功。使用 HTTP/1.1 时，每个空闲 Agent 都可能占用一条长轮询连接。

在工作区内复测 2 万和 5 万个 Agent，可先编译，再依次运行两档。两档都固定 100 个模型执行名额，避免自动调整名额影响对比。

```sh
go build -o "bin/shared-fleet" ./cmd/fleet
go test -c -o "bin/shared-load" ./internal/cluster
for workers in 20 50; do
  FLEET_LOAD_BINARY="$PWD/bin/shared-fleet" FLEET_LOAD_WORKERS="$workers" \
    FLEET_LOAD_AGENTS=1000 FLEET_LOAD_MAX_RUNS=100 GOMAXPROCS=4 \
    systemd-run --scope -q -p CPUQuota=400% -p MemoryMax=16G \
    taskset -c 0-3 "bin/shared-load" -test.run '^TestSharedLoad$' -test.v -test.timeout=20m || break
done
```

- `FLEET_LOAD_WORKERS` 为 1 至 50，默认 1。`FLEET_LOAD_AGENTS` 为每个 Worker 的 Agent 数，默认 1000，上限 1024。
- `FLEET_LOAD_MAX_RUNS` 为全局执行名额，至少每个 Worker 一个，最多 256 个。默认 32 个，Worker 超过 32 个时默认 100 个。
- 先以 32 并发启动独立工作目录的 Agent，空闲采样 16 秒。`FLEET_LOAD_PHASES` 默认 `warm,burst`，按顺序以 64 并发和全量并发各发一轮，每个 Agent 每轮一条。可单选 `warm` 或 `burst`，或用 `idle` 跳过消息。测试核对历史长度、回复、模型调用数、并发上限和停止结果。

- `FLEET_LOAD_INFLIGHT` 默认等于 Agent 总数。设为 1000 时，突发阶段仍同时发起所有请求，由压测端排队，最多 1000 条已派发而未完成。延迟包含这段排队时间，生产入口需要自行实施相同的并发限制。

如需拆分 CPU 预算，可将上例的 CPUQuota 改为 800%，将启动测试程序的 taskset 改为 12-15。Worker 子进程仍固定使用 0-3，两个进程组共享 16 GiB 上限。请确认两组 CPU 都可用。

默认使用内存版 Crew、Tide 和直连模拟模型。可独立启用以下两条联测路径。

- 网关联测需要专用的本机 Quay 和 Weir。让 Quay 将 `/v1/` 转发给 Weir，Weir 的 `test` 模型只路由到 Anthropic 兼容的 `http://127.0.0.1:24084`，禁用外部回退。设置 `FLEET_LOAD_GATEWAY_PORT` 为 Quay 监听端口，通过环境注入临时 `FLEET_LOAD_GATEWAY_KEY`。模拟上游由测试程序启动，可用 `FLEET_LOAD_UPSTREAM_PORT` 修改端口。核对 Weir 用量表的成功记录增量与测试调用数。
- 设置 `FLEET_LOAD_POSTGRES=1` 和 `FLEET_TEST_DATABASE_URL`，可让 Hub 通过 Cask 使用 PostgreSQL 存储 Crew 和 Tide 数据。使用可丢弃的独立测试库，测试会创建并清理临时 schema，运行期间持有数据库级 Fleet 协调锁。

模型模拟 100 ms 延迟，输入和输出正文各 1 KiB。延迟从中台提交到收到完成事件，包括排队。Worker 的 PSS、各进程峰值 RSS 之和与 CPU 单独统计，Hub、模拟服务及压测程序共用一个进程，另列 PSS。另起的网关和数据库不计入测试组资源。上述负载未覆盖真实模型、长历史、跨机网络和沙箱执行。
