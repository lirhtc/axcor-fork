# 宿主版本切换与退出判定

本批只添加离线演练与交接说明。沿用 boot → RunAPI.start → RunCoordinator → GraphDriver → RunHost → Orchestrator。输入临时图、工作目录和受控查询，返回 Run，进程退出事件与成员归属在同一个宿主内落账。恢复先核对暂停状态、成员、驱动快照与两类事件，再由同一 RunAPI 恢复、暂停。单次失败停在当前目录，不重投。只在排空、保存游标、关停和进程退出后交接。同一库按旧、新、旧顺序使用，不还原快照。公开入口和持久结构均不变。

## 依赖和职责

箭头为运行时委托。协议由使用方定义，生产适配器由宿主注入，标准库边界为 kernel/core。kernel/bootstrap 依赖宿主事件构造器，不能当成无依赖内核。

```text
HTTP / Headless → boot → Orchestrator.start → 归属恢复 → RunCoordinator.recover_at_boot → create_core_api
Python → CoreAPI → SessionAPI → core/use_cases/session_input → Orchestrator
                 → RunAPI → RunCoordinator ↔ 驱动（通知与动作）
                            ├→ 工作区树 → WorkspaceRepository → Git
                            └→ RunHost → 计时、进程、Orchestrator
PluginRegistry → PluginServices → 宿主回调
Orchestrator → SessionRuntime / SingleLoopEngine → Turn
             → SessionManager → 池、EventBus → EventDelivery → 存储及观察者
SSE → EventSubscription → EventAPI → EventStoreRouter
```

| 责任 | 应用与宿主 | 内核与端口 |
| --- | --- | --- |
| 输入与归属 | 直写守卫、成员检查、错误映射、插件授权、恢复与存储装配 | SessionManager 先注入后留痕，AffiliationIndex 管理归属 |
| 执行 | 池、驱动选择、循环策略、工作流动作和工作区决策 | SessionRuntime 登记和回收，SessionControl 控制状态，Turn 执行单轮，RunTimers 与 ProcessManager 管计时和退出 |
| 观察 | 订阅游标、协议、序列化、断连和导出任务 | EventDelivery 通过端口追加与分发 |

公开入口见 [CoreAPI](../../packages/kernel/src/workflow_controller/api/core_api.py) 的 boot、同步 create_core_api、plugin_by_name 和 session、run、event、config、pipeline、auth、usage、plugin、watchdog 九组。每轮 JSON 的 surface 列方法、签名、同步或异步形态及 [SDK](../../packages/kernel/src/workflow_controller/plugin/sdk.py) 导出。另保留 [订阅与导出任务](kernel-application.md)、[六条输入路径](session-input-run-host.md)、[HTTP 与事件清单](../api-contract.md)、[插件驱动协议](../../packages/kernel/src/workflow_controller/plugin/run_driver.py)。演练比较公开方法和 SDK 名称，不代替属性、异常、权限和传输行为测试。

## 离线验收

在完整历史的仓库根运行，先用 uv sync --locked 准备依赖。临时 HOME 与 Git 仓由演练自行创建。使用同一解释器和依赖，以 -S 排除可编辑安装的路径注入，校验 Session 和 GraphDriver 实际加载位置。从脚本所在仓库固定 HEAD 和基线完整提交，分别归档两包源码，忽略工作树未提交的生产改动。子进程禁用字节码写入，校验所有加载的项目模块，记录提交及实际路径。模型等待暂停取消，Hook 不监听，限定发现 graph。实际启动、查询调度、SQLite、进程、暂停、关停均走宿主。

```sh
PYTHONPATH=packages/kernel/src .venv/bin/python -S packages/kernel/kernel_tests/integration/test_session_lifecycle.py
uv run python scripts/kernel_cutover.py
uv run pytest -q scripts/test_kernel_cutover.py
uv run pytest -q tests/architecture packages/kernel/kernel_tests/contract packages/kernel/kernel_tests/http packages/kernel/kernel_tests/unit/run_plane packages/kernel/kernel_tests/workspace packages/kernel/kernel_tests/integration packages/plugins/graph/tests/test_joint_recovery.py
uv run lint-imports --no-cache
uv run pytest -q
```

1. [最小宿主](../../packages/kernel/kernel_tests/integration/test_session_lifecycle.py) 在内存和真实适配器上复用生命周期断言。分别检查注入、暂停恢复、停止、失败和资源回收。
2. [第二个客户端](../../packages/kernel/kernel_tests/integration/application_client.py) 和 test_application_hosts 用 Python 与 ASGI 调用两套宿主，验证替换、隔离、关闭和插件重载。架构检查覆盖反向导入、受保护成员访问和驱动边界。
3. test_prompt_boundary 覆盖直写、成员、steer 与插件权限差异。结合 contract、http、test_send_during_query、test_run_host_process 和驱动测试核对错误、顺序、取消和单次结算。
4. 0fc47e3 为整个重构前，be3b11a 为上次合入，后者与本批生产源码相同，是同版本重启对照。各自从空目录开跑。阶段 0 只启动一次 seed 和成员，阶段 1、2 分别由候选版和原版恢复同一成员并再次暂停。逐表比较全序列前缀和游标续读，验证每轮各一次查询和激活、仅一次进程退出和文件追加。另用 [双成员演练](../../packages/plugins/graph/tests/test_joint_recovery.py) 验证当前版本真实 Git 工作区建区中断、执行取消、废弃后重启、只重建目标并保留兄弟文件。它不证明跨版本工作区兼容。
5. 当前无足够生产记录支持删除。下表为保留决定。

演练面向有 bash 和 Git 的 POSIX 环境。故障测试需完整历史，独立运行，覆盖优化解释器、历史损坏、重放、空增量、关停异常、混用源码、超时和中断。

每次输出独立现场路径、阶段、源码、墙钟秒数和退出码。比较阶段 1、2 的相同恢复操作，阶段 0 含首次建库和启动进程，单列。记录各版本失败数和尝试数，按机器、依赖、冷启动和缓存分组。独立目录多轮重复，短样本不能推算线上延迟。缺历史对象、Git、解释器或依赖先修环境。同版本也出现的异常单独记录。候选独有差异先暂停扩大范围，核查事件、权限和资源后再判断。

### 交接证据

`original` 是旧进程退出后保存的原始目录，`data` 始终向前写。各阶段 .events 保存暂停后游标及事件，.json 还含关停后驱动快照和交接信息，.log 保存异常。关停后再核对增量并保存最终游标，下一轮先核对完整前缀再恢复，不把暂停返回当成驱动已完成最后一次落盘。

从恢复到 resume 前两表不得变化，执行后须实际追加，关停后再次检查成员、暂停态、事件、进程与驱动。暂停时成员为 idle，关停后为 stopped，均须保留 user_pause。当前两版关停各有两条额外 session_outcome，本场景按整轮检查事件数量与关键顺序，不把重复退出或查询当作正常通知。

子进程只写 .pending，父进程独立限时 60 秒，核对退出和进程清理后才原子发布 .json。

RunHost 启动的独立 bash 进程组经私有描述符登记。超时、取消或异常时只清理本阶段进程组和登记的附属组，保留快照与日志并非零退出。硬超时强制终止时不能保证应用完成关闭，应保留 WAL。强制杀死父进程或外部程序自行脱离进程组不在此演练保证内。禁止将候选文件作为交接依据。不要把失败目录重新用作输入。

## 部署和回退手册

1. 经运维批准后先在副本核实待部署版本、插件、配置、数据库、工作目录、Git 引用与操作日志。先做隔离试运行，再按独立目录分批。一个目录只允许一个写者，禁用自动拉起，核对实例锁、进程及子进程。对比只在独立副本进行。
2. 正向和回退均先停 HTTP、Headless、插件及调度接入，等待处理中的请求、导出线程、模型和进程排空。按 Run 暂停并检查成员无执行、通知和操作已收尾，保存两个事件游标、操作号、回执和日志。关停宿主，确认整个进程退出，再备份含 WAL 的完整数据、工作区及 Git 元数据。保存关停期间新增事件。无法排空或无法确认写者退出就停止切换。
3. 在副本验证目标版本能读最后快照和全部新增写入，核对归属、成员终态、驱动和操作幂等性。仅对验证过的状态由目标版本独占接管原目录。先核对游标续读、六入口权限、成员、进程结算和工作区，再恢复接入。请求结果不明时先查事件、操作号和实际副作用，禁止换版本重投。
4. 本次跨版证据仅限无工作区回滚的普通暂停图。存在下列任一风险均须停写。
   - 0fc47e3 的 SagaOplog 对同号参数完整比较，旧建区三字段与新增 managed、workspace_path、workspace_epoch、previous_workspace_ref 不等。旧 Graph 回放废弃可能另生成 abandon_op_id，无法依赖新版的同号确认。
   - 隔离副本还复现了旧版标记建区已放弃却遗留 axcor-prepare-* 工作树锁和半成品目录。
   - 0fc47e3 在关停时把历史 stop_reason 从 evaluator_complete 改为 user_pause 并丢失 config_json.workspace_attempt。仅启动再关停就可能改变数据。

   存在这些锁、历史完成态、代次绑定、工作区日志、同号重试、挂起操作、代次或引用不明、历史终态可能重新激活、版本不认识的驱动快照时禁止直接退旧。参照 [恢复规则](kernel-run-workspace.md)，在兼容版本的副本上核实每个成员、引用和操作结果。无法证明无损时维持停写，保全切换前后现场，由能解释最新数据的版本修复并重新演练。禁止覆盖新库、手改日志或恢复旧快照冒充回退。
5. 任一重复或遗漏、权限差异、残留任务、重复结算、事件乱序或恢复偏差都应立即停止扩大，隔离故障目录。记录版本、错误率和延迟分布，区分依赖问题和可复现的行为差异。

## 退出清单

| 对象 | 静态调用、动态入口和运行证据 | 决定 |
| --- | --- | --- |
| SessionAPI、RunAPI、Orchestrator.inject_prompt、插件工厂 | 同步构造和 boot 均存在，六入口测试走同一委托，权限不同 | 保留公开和插件入口，未发现第二套写者 |
| SessionPool、SessionRunAffiliationService、EventBus | 启动恢复、历史查询与删除、插件拦截和观察通过宿主接入，重启及双宿主测试覆盖 | 保留存储和事件适配、旧时间格式读取及导入路径 |
| SingleLoopEngine.take_over、_single_loop、_loops、_loop_tasks | 新建循环仍调用 take_over，评审、等待排空、状态查询仍读这些句柄。后两项指向 SessionRuntime 原表，生命周期测试验证回收 | 保留引用与直接构造行为，无第二份任务表 |
| RunHost、RunCoordinator、旧导出入口 | 驱动通知与进程结算、同步调用方等待导出、HTTP 任务领取及取消均有测试 | 保留控制、兼容导出和任务两种调用方式 |
| WorkspaceRepository、旧路径、SagaOplog、Graph 操作恢复 | 低频重启和历史引用由工作区及双成员测试覆盖，降级有限制 | 保留兼容读取与恢复路径 |
| PluginRegistry、set_config_runtime、配置继承、EventAPI 游标 | 入口点发现、独立驱动、旧插件配置、重载和 SSE 重连仍可达。见 test_plugin_entry_points、双宿主及 SSE 测试 | 保留动态发现、默认值和原查询接口 |

未发现重构专用的临时切换开关或可独立移除的旧状态机。本批不删生产代码或测试。目标仓库的发行列表为空不足以判断发布状态。需由发布负责人确认实际版本和消费者，在至少一个完整发布周期按版本记录各入口调用、插件发现和恢复操作，主动覆盖旧配置、导入、重开、回滚、导出取消和重连。对照外部调用方、注册表与静态引用，确认无调用、无兼容承诺、已退出回退窗口且五项均通过后，再逐项提删除变更并复验。
