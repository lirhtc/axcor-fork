# 按绑定读取和导出会话

依赖 [guixu-labs/axcor#210](https://github.com/guixu-labs/axcor/pull/210) 持久化的驱动绑定。

```python
for message in session_api.read_transcript(session_id):
    for block in message.content:
        if block["type"] == "text":
            print(message.role, block["text"])
```

## 调用与绑定

1. `SessionAPI.read_transcript` 只读会话行，复用恢复逻辑，不回池、不写库。缺少驱动键的旧行只能沿用已存的 runtime。坏绑定或来源不明时拒绝读取。
2. `driver/factory.py` 统一登记执行类和读取器。`get_transcript_reader(driver_id)` 只按绑定惰性加载，不启动执行器。`create_driver` 的选择与执行前检查不变。
3. `TranscriptReader.load(session)` 和 `persist(session, ...)` 复用同一份身份与权限检查。运行时在首次查询确认来源，登记原生 ID 时一起保存，导入保存实际来源。续跑不替换来源，重新开始成功才清除，失败或取消保留旧绑定。Claude 跨用户导入每次复查权限。
4. `RunExportService` 负责 Run 成员、清单、进度、完整性、取消和发布。每个驱动负责定位、解码和持久化主子单元。已调度成员不重复嵌入。缺主件时 location 置空，缺失或身份冲突的子件不写入，记录诊断并标明不完整。写盘失败清理暂存目录。
5. 列表、详情和关联会话名按绑定调用 `reader.summary`。OpenCode 一次查询补齐标题和模型，绑定无效或不支持摘要时沿用本地值。子代理摘要、实时采样与快照也经工厂选择读取器。子代理回调离池后只读查询绑定，复查来源和权限。仅没有会话行也未接入 Run 归属服务的旧独立钩子沿用纯路径调用。
6. `SessionAPI.list_importable_sessions` 和 `import_session` 按指定驱动列出或导入原生会话。原有四个入口保留签名。Claude SDK 和 OpenCode 解码并返回来源与 `ImportData`，应用提供权限、建会话并按序写事件。工具结果不计作用户提示，连续无正文的步骤也逐笔结算。其他已注册驱动默认返回空列表并拒绝导入。

## 统一消息与落盘

Message 以角色、按序内容块和可选时间为基础。按证据携带框架、原生会话和消息 ID、模型和提供商、用量、耗时、停止原因与调用状态。Codex 从输入拆出缓存、从输出拆出推理。OpenCode 的推理是附加统计，总量只加输入、输出和缓存读写。调用 ID 关联真实结果，未完成、失败和缺结果分开表达。父子由原生派发与子身份关联。

Workflow Bundle v1 保留 `sessions/<sid>.native/` 布局。原生事件含消息之外的时序和来源证据，每份正文只写一次。主件 meta 记录真实框架、sid 和生产者 `workflow-controller-run-export`。子件平铺到 `subagents/`，同名 meta 保留直接父 ID 和有证据的发起工具 ID。元数据和 OpenCode 助手扩展同时写入 `x_lake` 和 `x_context_bay`，分别供 Insight 和旧入口识别。

- Claude CLI 与 SDK 严格区分绑定，保留项目 JSONL 与子代理原件。
- Codex 保留 rollout 原件和 ordinal。按 `spawn_agent` 的真实回执找子线程，核对子头。子文件名为 `<child>.native.jsonl`。非头坏行保留原字节，解码时记录警告并跳过。流式终端按会话关联，末块退出码决定终态。
- OpenCode 主子会话共用一个只读事务和版本。输出 Claude 形 JSONL，保留原消息边界、内容顺序、用量、时间与工具状态。无真实结果不补造结果块。
- DSH 支持 v4 明文和多帧 zstd，按 [#208](https://github.com/guixu-labs/axcor/pull/208) 格式输出解压后的原件。头和事件都须以 LF 或 CRLF 提交，序号从整数 0 逐条递增。子头必须指回父会话。

保留旧 transcript-source 定位、插件依赖的中性原语和包级兼容入口。它们的环境回退不作为已绑定会话的读取授权。代理捕获及仅在线事件不参与原生历史重建。


## 消费约定

[Insight de025c9a](https://github.com/guixu-labs/context-insight/tree/de025c9a253b8325fd66ba2badc2b4530f8a46a2) 可用原生适配器读取 Codex 和 DSH。保留原件使 `ordinal`、流式轮询和消息之外的事件不会在转写时丢失。OpenCode 助手扩展 `cc-db-turn` 按调用 ID 单独保存状态，真实结果以 `tool_result` 关联。旧消费端对无 ordinal 的 Codex、OpenCode 的框架归属和未完成工具统计仍需兼容处理。

旧目录保留定位、插件查询、公开类型及两个旧写出接口。未公开的 `transcript.claude_jsonl` 和 `transcript.opencode_db` 已删除。Run 不调用旧的聚合写出函数，仓外直接导入这两个内部模块的代码需迁移。

## 旧 Run 和失败处理

仅 Run 导出可对未存来源及专用路径的旧记录核验默认位置。优先使用旧记录保存的 HOME。若未保存，工作区必须位于同一账户的系统主目录下且当前 HOME 与之相符。还须核对文件属主、真实项目和原生 ID。跨用户、环境冲突、显式坏绑定或证据不足时标记不完整。请在原环境核验身份后通过现有导入入口重新登记，勿手改身份或仅切换 HOME。按会话读取始终要求已保存的可靠来源。

同一父会话续跑同一个代理时只写一份子件。meta 指向首次派发，后续调用保留真实回执。平铺文件按声明的直接父归属。只读来源失败只影响对应单元，目标写入失败或取消则清理暂存并向上传递。
