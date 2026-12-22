# 读取原生会话历史

上层用 `SessionAPI.read_transcript(session_id)` 读取一个本地会话。API 从内存或会话表取出已绑定的 `driver_id`、原生 ID、工作目录与会话环境，调用 `TranscriptReader.read_session(native_id)`。例如，用户请求 Claude、实际绑定 OpenCode 时，即使控制器重启后去掉环境变量，读取器仍只读打开该会话的 OpenCode 数据库。读取不创建执行驱动、不启动进程，也不把已移出内存的会话放回池中。

## 上层拿到什么

`workflow_controller.driver.transcript` 对外提供 `Transcript`。它包含会话摘要 `meta` 和按照来源顺序排列的消息 `interactions`。摘要包含原生 ID、标题、工作目录、模型、父会话、时间和可选的累计用量。路径和环境只参与定位，不随消息返回。

每条消息保留角色、来源 ID、时间、模型、完成状态和有序的 `parts`。正文与思考使用 `Text` 区分，`ToolUse` 与 `ToolResult` 跨消息按 `call_id` 关联，`Child` 记录子会话的派发和结束，`StepFinish` 携带单步结局与用量。调用尚未完成时只产生调用片段。用量的缺失值与零值分开，单步、当前上下文和会话累计值各自保留，禁止重复汇总。

Python 调用方可以直接遍历消息和片段。需要 JSON 时使用 `history.to_dict()`，每个片段的 `kind` 是 `text`、`reasoning`、`tool_use`、`tool_result`、`child` 或 `step_finish`。参数和结果保留 JSON 值。旧导出接口使用的文本拼接和工具摘要不重复写入这个格式。

```python
history = session_api.read_transcript(session_id)
for message in history.interactions:
    for part in message.parts:
        if part.kind == "tool_result":
            print(part.call_id, part.status, part.output)
```

## 各驱动怎样读取

| 来源 | 驱动内部处理 |
| --- | --- |
| Claude CLI 与 SDK | 共享项目目录定位和 JSONL 解析，合并相邻同 ID 助手片段，保留跨消息返回的工具结果。 |
| OpenCode | 只读访问 SQLite，按会话选择 v1 或 v2，解析原生顺序、工具状态、子会话和用量。 |
| Codex | 定位主线程 rollout，核对会话 ID，合并不同通道重复报告的消息和命令结果，保留完整输出。 |
| DSH | 只读取调用方明确给出的 NDJSON 文件，校验原生 ID，避免重复记录终态。 |

读取器按实际文件格式解析代理捕获。原生文件和数据库留在驱动内部。历史列表通过 `list_sessions()` 读取摘要，展示标题和模型只查摘要。现有的文件定位接口继续返回路径。Run 导出通过来源对象写出原有会话单元，原样复制的记录无需经过消息转换。

独立调用方可用 `TranscriptReader(driver_id, cwd=directory).read_session(native_id)`。已有本地文件时可直接指定 `read_session(native_id, path=path)`，其中 `path` 为 `Path` 对象。DSH 要求指定文件，其他驱动也支持此方式，不会在指定文件缺失时改读其他来源。

旧的 `transcript.claude_jsonl.read_session()` 遇到缺失、空白或损坏的文件时继续返回空列表。新入口遇到这些情况会报错，避免把读取失败当成成功导入。Claude 历史文件中以 `#` 起始的注释行可以跳过。

## 读取与执行的边界

新会话在首次执行后取得原生 ID，恢复时沿用绑定，显式重新开始清除旧 ID 后不能再通过该会话读出旧记录。缺失、损坏、会话 ID 不符或不支持的来源应明确报错。历史导入先读完整会话，再由 Session 层把有序片段转换为展示事件，沿用原有本地保存与续跑策略。读取不写数据库、不发送历史输入、不触发执行 Hook。回放写入、上下文监控和离线审计保留各自的入口。
