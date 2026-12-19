# Muse worker 规则（CONTRACT）

**中文** | [English](CONTRACT_EN.md)

前端只负责收和发；**回复只能由 Muse 生成**。这份文件规定 Muse 侧 hook 和 worker 必须遵守的规则。

## 角色

- **前端服务器**：
  - 只做收消息、发消息，从不生成回复，也从不调用任何 LLM。
  - 只持有 QQ 的 AppID/AppSecret（存在 0600 权限的文件里），不保存任何 Muse 凭据。
- **Muse**：唯一的回复者，保留自己的记忆、目标和工具。

## 消息格式（inbox burst）

`$FRONT_HOME/inbox/qq-<key>-<hash>.json`。文件名由 (渠道, 消息 ID) 决定，平台重复投递时会落到同一个文件。

```json
{
  "version": 1, "channel": "qq", "idempotency_key": "<QQ msg_id>",
  "sender": {"id": "<openid>", "scope": "user|group"},
  "reply": {"target": "user|group", "msg_id": "...", "api_path": "/v2/users/<openid>/messages"},
  "texts": ["消息正文", "[语音转写] ……"],
  "media": [{"kind": "image|voice|video|file", "path": "<前端服务器上的路径>", "url": "...", "error": null, "status": "ready|pending|error", "quoted": false}],
  "messages": ["……逐条原始记录……"],
  "first_received_at": "...", "last_received_at": "...", "enqueued_at": "..."
}
```

下载失败的附件 `path` 为 null，`error` 字段写明原因。媒体下载是异步的（2026-12-20 起）：burst 入队时附件可能还是 `status: "pending"`，`path` 是最终落点；前端后台下载完成后写 `<path>.done`，失败写 `<path>.error`（内容为失败原因）。worker 读媒体前用 `muse_side/qq-relay-media-wait.py <burst>` 等待落地。

## worker 流程

1. **拉取**：hook 循环执行 `muse_client/fetch_inbox.py --wait N`。
   - 它在前端服务器上原子认领消息，写到本地，然后释放前端上的副本。
   - 输出里每一行 `FETCHED` 对应一轮用户消息。
2. **只回复主人**：生成回复前先核对 `sender.id`。前端最好同时配置 `QQ_ALLOWED_OPENIDS`。
3. **一条消息只回一次**：
   - 生成期间如果同一发送者又来了新消息，就合并后重新生成，最多 3 轮。
   - 发送前检查本地 inbox 有没有同一发送者的更新消息。
4. **发送**：用 `send_reply.py --qq BURST.json "文本"`，从消息文件构建回复。
   - 路由信息和幂等键直接从消息文件复制，不要手写。
   - 媒体：用 `--image`、`--video` 指定 **Muse 本地**的路径，脚本会先把文件推到前端的 `outbox-media/`。
     - 前端只上传这个目录里的文件。
     - 图片只支持 png/jpg/gif（不支持 webp）。
     - 平台目前不开放普通文件（`--file`）。
   - `--markdown`：以 markdown 气泡发送。前端开启 `QQ_MARKDOWN=1` 时按 markdown 发，否则按纯文本发。
5. **媒体入站**：`media[].path` 指向前端服务器上的文件，需要时再通过 SSH 拉过来读。
   - 回答要基于文件内容，不要只看文件名。

## 硬性规则

- **不重发**：发送失败的回复会进入前端的 `outbox/failed/`，旁边的 `.result.json` 写明原因。是否重发由人决定；重发时必须使用**同一个**幂等键。
- **回复条数上限**：每条用户消息最多 4 条平台消息。拆开的长文本（约 1800 字一条）和每个媒体都算一条。超出时整条回复都不发。
- **被动回复窗口**：私聊 60 分钟，群聊 5 分钟。窗口过期后的回复判定为失败。不要擅自改用主动消息来绕过，主动消息有独立的额度和权限。
- **密钥**：`qq-bot.env`、各种 token、SSH 私钥都不能写进消息、日志、记忆或聊天。消息文件里只有路由 ID。
- **单实例**：同一个 QQ 机器人只能运行一个 `qq-front`。
