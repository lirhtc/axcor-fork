# 会话输入与 Run 执行原语

## 装配与写入

每个 Orchestrator 创建池和总线后，用原实例装配一个 SessionManager。同步
`create_core_api` 和直接构造 SessionAPI 也可用，构造用例时不读取归属、Run 记录、池或总线。
`boot` 仍依次启动宿主、恢复归属、创建并恢复 RunCoordinator、登记关停步骤、组装 API。
恢复失败或取消时保护关停操作。

例如独立会话的 HTTP inject 经 SessionAPI、InjectPrompt、Orchestrator.inject_prompt
到 SessionManager.send。后两者均接收会话 ID 与文本，成功返回 None。六条路径共用
Orchestrator 的委托，保留原 Python、HTTP 和插件入口。

| 入口 | 调用时的检查与操作 |
| --- | --- |
| 独立 inject | DirectWritePolicy 仅拒绝查得到的 workflow 归属。SessionAPI 将拒绝映射为 WorkflowSessionOperationError，HTTP 返回 409。其他直写也沿用该策略。 |
| 独立 send | SendMessage 先做同一检查，再查池。缺失时在线程池恢复并复查，仍缺失返回 400。持原会话锁，活动查询或 idle 残留任务先暂停排空，失败不写。写后原有活动查询或当前 idle 才恢复并返回 True。运行中等待人工输入只写入，返回 False。异常或取消释放锁。 |
| Run 成员 inject | 先验成员，写入返回后才向在册运行时发 SessionControlApplied。 |
| Run 成员 send | 同上，沿用 Run 恢复与资格检查，不加独立会话锁。禁止恢复、不可恢复或恢复时遇到 MemberResumeDeniedError、ValueError、RunNotFoundError、SessionNotInRunError 返回 False。 |
| steer | workflow 仅通知 STEERED，其他活跃 Run 逐个尽力写 running 成员。 |
| 插件 inject | 原工厂仍可写池中 workflow 成员，不另发成员通知。 |

每次写入先调用一次原池，清程序反馈、入队并唤醒等待者。池正常返回后宿主才构造并等待
一次 LOG_MANUAL，忽略拦截结果。两步不原子，池未命中也可能留痕，等待者也能在留痕完成前
消费。失败或取消原样传播，留痕或恢复失败不重投。

## RunHost

RunCoordinator 保留暂停、停止和批量控制决策。RunHost 保留签名及通知、轨迹和存储适配。
内核按 Run 管理一次性计时器，同键覆盖，取消幂等，到期先移出再回调，允许重入。
进程派发同步返回 proc_id。手动暂停先排入暂停回执，再按原时限等待启动任务完成，再终止进程组。
驱动暂停不终止已派发的进程。组杀仅标记尚未结算的进程，杀进程回执和输出采集共用一次退出通知，
保留 plane_killed。输出先逐行通知，再尽力按批写入，保留截断、尾部和已删除 Run 的处理。
