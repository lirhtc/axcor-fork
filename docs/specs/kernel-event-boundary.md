# 内核事件链的兼容边界

第一次重构只替换内核内部实现。工作流对上的 HTTP 和 Python 入口、工作流向下使用的执行接口，以及应用直接使用的内核 API 都保留原签名、同步或异步形式与生效时机。控制器、插件和客户端无需接入新对象。

## 调用与共享状态

| 调用方 | 真实路径 | 保持的行为 |
| --- | --- | --- |
| 工作流客户端 | `RunAPI.pause/resume` → `RunCoordinator` → `_GroupControlEngine` | 手动暂停先记账和通知，再终止脚本。恢复失败的成员保留暂停标记，重试成功后才清除。保留传给驱动的 payload。 |
| 独立会话 | `SessionAPI.start` → `Orchestrator` → `SessionPool.create` | 归属回调执行时已经能读到同一实例。回调返回真代表会话记录已在同一事务写入，池不重复写入。工作流成员仍由 Run 入口控制。 |
| 状态观察者 | `EventBus.emit` → `EventStoreRouter` → `EventStore`，再执行拦截与观察 | 原事件对象携带归属信息。等待型观察者完成后，普通观察者入队，调用者取得拦截结果。临时事件不写库。 |
| 脚本和驱动 | `RunHost` → `EventStore` 写入进程输出、退出与 Run 事件 | 直接写入的行沿用原路径。不会为了通知而重复追加。 |

启动时仍由原宿主装配事件路由器、类型注册表和总线。重新打开原数据库时沿用会话与 Run 两套持久主键及游标。会话事件以 UUID 去重，Run 事件逐条追加。跟踪退出事件沿用现有数据结构，不引入命令表或新的进程序号恢复协议。

## 验证

在仓库根目录使用 Python 3.12。基线取自主干 `0fc47e3`。固定清单涵盖 107 个选定导出符号和 HTTP/SSE 清单，方法体和私有实现允许变化。每次调整都要运行行为用例，避免只检查签名。

```bash
uv run python tests/compat/axcor/verify_axcor_compat.py .
uv run python tests/compat/axcor/verify_axcor_behavior.py .
uv run pytest -q @tests/compat/axcor/Axcor-行为回归用例.txt
uv run pytest -q packages/kernel/kernel_tests/unit/run_plane/test_kernel_boundary.py
```

清单用例和新增行为测试也随完整 pytest 执行。独立连接应在拦截时就能读到已提交的事件。写入失败不能通知观察者，取消等待中的调用不能撤销已提交的行。重新订阅后仍能通过原有 API 按游标补读。

## 事件写入

`store/event_store.py` 保留原构造函数、四个异步写入口和同步读取接口。`kernel/bootstrap.py` 为每个 EventStore 装配一个 `EventWriter`。该接口只区分会话和 Run 两类批次。单条写入使用长度为一的批次。`asyncio.to_thread` 仍在原异步入口执行，写实现只负责同步操作。

| 位置 | 责任 |
| --- | --- |
| `kernel/core/store/events.py` | 定义两类事件写入的最小协议，不导入 SQLite |
| `kernel/adapters/sqlite/event_writer.py` | 编码事件、按会话 UUID 更新、按 Run 追加。同一批 Run 事件使用锁内取得的同一时间 |
| `kernel/adapters/sqlite/write_connection.py` | 每个库实例使用一把可重入锁和一条延迟打开的写连接。异常时回滚整个批次 |
| `store/event_store.py` | 原有读连接、DDL、会话记录、评测和交接关系继续使用原表。非事件写入也使用同一事务入口 |

运行时写入与控制器直接写入的调用方式不变。重新打开已有库后，用会话和 Run 的原游标分别补读。任一批次的后续记录失败时，独立读连接不能读到该批的前半部分，下一次提交也不能带出失败批次。

## 事件投递

`EventBus(store_router, type_registry)` 保持原有注册、卸载、类型转换和控制拦截。`kernel/core/event/bus.py` 约定投递、启动、停止和读取订阅的方式。`kernel/bootstrap.py` 默认选择 `kernel/adapters/local_bus/bus.py` 里的 `InProcessEventBus`。每个总线实例只装配一次，适配器读取原订阅表，不复制一份可能过期的订阅。

1. `emit` 先等待写入并保留同一个事件对象。持久化失败时不进入控制拦截或投递。`emit_ephemeral` 跳过写入。
2. 兼容入口按优先级等待拦截器，保留第一个非 pass 的结果。执行权限仍由原控制回调决定。投递适配器只通知观察者。
3. 适配器按类型、通配的顺序等待本次订阅快照，随后把事件放入普通队列。取消会中断投递，不会删除已提交的记录。
4. 普通观察者在消费时查找，允许启动前排队。`start` 同步启动后台任务。`stop` 取消并等待原任务退出，未启动时可直接停止。普通回调不阻塞 `emit` 的返回。
