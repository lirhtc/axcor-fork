# 应用入口与宿主装配

基线 5c55819。HTTP 与 Headless 已经共用 CoreAPI。保留 boot 的启动、归属恢复、Run 恢复、注册关停和返回顺序，失败或取消沿用逆序回收。同步 create_core_api 只装配，不启动服务或注册监听器。各组仍可直接构造，运行时端口在调用时取值。

## 写入与观察

- POST /sessions/{id}/inject 和 Python session.inject_prompt(id, text) 先经 DirectWritePolicy 查归属和 Run。工作流成员抛 WorkflowSessionOperationError，HTTP 映射 409。允许时走宿主入队和事件留痕，完成后返回 None。send 仍在会话锁内排空、注入和按需恢复。
- run 组保留 RunAPI 与 RunCoordinator 成员校验、回执和 steer 分流。成员操作成功才通知驱动。插件工厂经 PluginServices 单独委托宿主注入，不增加成员通知或直写守卫。宿主绑定默认驱动与会话操作，观察与按优先级短路拦截沿用原总线和卸载协议。
- 从 SessionAPI 分出历史会话详情的临时恢复、导入和交接取消，从 OpenCode 导入分出 SQLite 读取。pipeline、config 只取所需会话查询，auth 变更仍检查活跃绑定再持久化清理。
- event 查询保留原同步游标。拆出每次订阅独立的回放与增量读取，HTTP 负责断连、序列化、缓存、节拍与告别。顺序为最近事件、会话增量、Run 增量、会话、流水线、用量、配置、认证、交接、循环。取消向外传播。
- 保留 usage、watchdog 查询，plugin 管理和 plugin_by_name 发现，config 和 auth 配置入口，原异常、数据类型和同步性不变。后台导出任务按实例管理。

## 切换和验证

按宿主绑定插件、按组接入应用用例，再由原工厂统一装配。保留未指定默认值的独立驱动构造。新建及恢复会话继承各自宿主默认值。用临时目录验证两端并存、关闭一端后另一端继续观察和写入、启动中断后重试。以公开 Python 客户端和 ASGI 路由对照允许与拒绝，覆盖注入失败、取消、插件卸载重建及六入口回执。

回退时按能力恢复原插件绑定，按入口组恢复原适配，保留直写和成员检查。整体可回退到基线工厂与对应调用方，不迁移数据库或切换协议。

## 最小客户端与兼容清单

[Python 客户端](../../packages/kernel/kernel_tests/integration/application_client.py) 只导入 CoreAPI 和 EventSubscription。用 `uv run pytest packages/kernel/kernel_tests/integration/test_application_hosts.py` 在临时数据上复现直写读回、工作流拒绝、Run 授权与双宿主隔离。每个订阅先消费 replay，再按需 poll。原 event 游标和 run.fetch_events 仍可独立调用。

原 run.export_run 保持等待完成。新增 run.exports.start 经过相同的形态检查并立即返回任务 ID，progress、cancel 和 take 只操作本实例的任务。HTTP 下载领取后负责清理归档。boot 在 Run 关停前关闭任务表，手工装配并使用后台导出的调用方需在拆除时调用 run.exports.close()。独立驱动工厂仍支持 set_config_runtime，boot 不再改写该进程默认值。环境变量覆盖依然生效。

## 订阅起点与导出回收

同一订阅按顺序消费。首次迭代 replay 或 poll 时分别取得会话和 Run 的当前位置，二者都在读取回放记录和发出首帧之前确定，不承诺跨表原子快照。直接 poll 只看此后的增量。replay 只回放起点以内最近 50 条会话事件，提前退出即放弃未消费的历史。慢消费期间的新会话事件和 Run 事件在后续 poll 中按原顺序送达。会话快照异常时跳过该段，下一次 poll 再取当前位置。Run 快照重试一次仍失败则本次订阅跳过 Run 段。均不从空游标读取历史。增量查询异常保留原游标，取消向上传播。

导出登记前和定时回调都检查过期记录。任务表清空时立即取消定时器，旧回调不得接管新定时器。领取与回收在同一锁内决定归档归属，锁外逐个删除，单个路径失败只记录错误。关闭时拒绝新任务并撤销未领取任务，沿用后台线程协作取消，不等待线程退出。已在执行的导出可能短暂与宿主关停并发，在下次进度回调退出或完成后自行清理未领取的归档。
