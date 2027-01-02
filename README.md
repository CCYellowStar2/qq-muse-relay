# qq-muse-relay

**中文** | [English](README_EN.md)

> QQ 官方机器人 ↔ Muse 中继：前端与 Muse 同机直连，回复由 Muse 本体生成。热状态闲聊约 12 秒、冷启动约 25 秒（端到端实测，见 [docs/latency.md](docs/latency.md)）。
> QQ official bot ↔ Muse relay: front and Muse on the same machine, Muse itself writes every reply — ~12 s warm, ~25 s cold, end to end (see [docs/latency_EN.md](docs/latency_EN.md)).

把 **QQ 官方机器人**接到 **Muse**：一个常驻前端只负责收发消息，回复全部由 Muse 本体生成（大脑），保留它的记忆、目标和工具。前端可以直接跑在 Muse 云电脑上（现行实测部署），也可以放在一台独立服务器上经 SSH 与 Muse 通信。

- 前端只用 Python 标准库，没有第三方依赖。
- 走 QQ 官方开放平台 API v2，不用 OneBot 小号，也不逆向 Muse 协议。
- 消息不丢、不重发、不串号。
- 端到端实测（真实流量）：热状态闲聊约 **12 秒**、冷启动约 **25 秒**、引用动图看图回复约 32 秒（见 [docs/latency.md](docs/latency.md) / [English](docs/latency_EN.md)）。

```
路径 A（自用推荐，现行实测）：前端与 Muse 同机
 ┌──────────────────────────────────────────────────────────────┐
 │ Muse 云电脑                                                  │
 │  front/qq_front.py（常驻）                                    │
 │    QQ 网关 WebSocket：心跳/Resume/重连                        │
 │    收到消息 → inbox/<key>.json（附件后台异步下载）            │
 │  hook 巡检队列 → 唤醒 Muse worker（消息正文随唤醒参数带入）  │
 │  worker 生成回复 → 本地发送脚本 → outbox/ → 被动回复发回 QQ   │
 └──────────────────────────────────────────────────────────────┘
   自用/沙箱免固定 IP 与 IP 白名单；云电脑冻结的数秒空档靠 Resume 补投

路径 B：前端放独立服务器（固定 IP），Muse 经 SSH 拉消息、推回复
        前端服务器（常驻、固定 IP）              Muse VM（大脑）
 ┌──────────────────────────────────────┐        ┌──────────────────────────────┐
 │ front/qq_front.py  (systemd)          │        │  hook：长轮询等新消息 → 唤醒 │
 │   收到消息 → inbox/<key>.json         │◀─ssh──│  muse_client/fetch_inbox.py  │
 │   outbox/ 有回复 → 被动回复发回 QQ    │◀─ssh──│  muse_client/send_reply.py   │
 └──────────────────────────────────────┘        └──────────────────────────────┘
```

## 为什么这样拆

| 关注点 | 做法 |
|---|---|
| QQ 网关需要长连接常驻 | 前端直接跑在 Muse 云电脑上，systemd 或保活巡检托管；自用/沙箱免固定 IP 与 IP 白名单，正式上线再按平台要求补白名单。也可以放固定 IP 服务器（路径 B） |
| 回复质量要靠 Muse 的记忆和工具 | 前端从不调用任何 LLM，只排队、只发送 |
| Muse 无法长期占着一条连接 | 同机部署时 hook 巡检本地队列唤醒 worker；分机部署时 Muse 通过 SSH 拉消息、推回复。前端不开任何入站端口，Muse 也不需要公网地址 |

## 特性

**收消息**
- 支持私聊（C2C）和群里 @机器人 的消息。
- QQ 网关是自己用标准库实现的 WebSocket：
  - 心跳没收到确认就判定连接已死，立即重连。
  - 断线后优先 Resume 续上会话，失败再重新 Identify。
  - 重连采用指数退避。
- 附件下载到前端：
  - 只从 QQ 官方 CDN 下载，只走 https/443，每一跳重定向都重新检查。
  - 限制文件大小。
- 语音消息：
  - 平台自带的识别结果会变成一段「[语音转写] …」文字。
  - 优先下载 WAV 格式。
- 可选发件人白名单（`QQ_ALLOWED_OPENIDS`）。
- 媒体先入队、后台异步下载：消息不等附件下完就入队唤醒 worker，回执不被下载阻塞；下载走直连与备用出口竞速，先到先用。
- 动图自动拆帧：按画面变化动态选帧拼成带时间标签的拼图，worker 一眼看完动作（`muse_side/qq-relay-frames.py`）。
- 干活回执：预计超过约 20 秒的任务（画图、做视频、查资料）worker 先发一句「收到」再开工，纯文字闲聊不打扰；前端 60 秒兜底补发。

**发回复**
- 用被动回复：带原消息的 `msg_id`。
  - `msg_seq` 落盘保存，重启后也不会重复使用。
- 被动回复窗口按场景区分：私聊 60 分钟，群聊 5 分钟。
  - 窗口过期就判定失败，**不会**偷偷改成主动消息。
- 每条用户消息最多回复 4 条（可配置），发送前就检查，超出则整条回复一个字也不发。
- 长文本自动按段落和句子拆分。
- 支持图片和视频：先上传到 `/files`，再以 `msg_type 7` 发出。
  - 所有媒体都上传成功才开始发送。
  - 只上传 `outbox-media/` 和 `media/qq/` 里的文件。
- 支持 markdown（`msg_type 2`，需要平台权限，默认关闭）。
  - 被平台拒绝时自动改发纯文本。

**可靠性**
- 入站文件名由 (渠道, 消息 ID) 决定，平台重复投递时天然去重。消息落盘后才推进网关进度。
- 出站文件先改名认领再发送。
  - 只有 401（token 过期）会刷新 token 后重发一次，其余错误一律不自动重试。
  - 进程中途崩溃时，残留的认领在重启后归入 `failed/`，不会重发。
- 进程级保活：
  - 收消息和发回复各在一个线程里，定时报告进度。
  - 任一线程死掉或卡住，进程主动退出，由 systemd 重启。
  - systemd 看门狗兜底主线程本身卡死的情况。
- 每条回复的结果文件都带分段耗时，`tools/qq_latency_report.py` 可以直接出表。
- 发送层重试：worker 侧发送脚本失败后固定 5 秒重试、最多 12 次（平台按 `msg_id`+`msg_seq` 去重，不会重复发）；webp 图片自动转 PNG。
- 生成交接不断线：图片生成是后台异步任务，启动前先写接力状态文件，生成交回后的新轮先读它续做，等待超过 180 秒无结果自动重下达一次。视频生成在 QQ 事件唤醒路线会被平台限制，worker 只备料（锚点图+剧情+接力状态），生成走双模式（模式文件切换）：默认手动确认——主聊天弹确认、主人点确认后在主聊天单号生成，瞬时生成失败（明确无成片，如服务繁忙）隔几分钟自动再弹确认、最多 2 次；也可切换为全自动——主聊天自动派给主人的另一个已互联 Muse 生成、全程不用主人确认，瞬时失败最多自动重试 2 次。两种模式成片都压缩后发回原场景，其余失败保留接力状态报告主人。
- 热守候：worker 回完后守候 20 分钟，期间再 @ 走热路径（约 12 秒），超时转冷启动（约 25 秒）。

## 目录

```
front/qq_front.py          QQ 前端（与 Muse 同机，或运行在前端服务器）
relay_common.py            队列格式与原子读写（两端共用）
tools/inbox_wait.py        长轮询认领助手（由 Muse 通过 ssh 调用，运行在前端服务器）
tools/qq_latency_report.py 延迟报表
tools/setup-qq-env.sh      交互式写入 AppID/AppSecret（0600）
muse_client/               Muse 侧脚本：fetch_inbox.py / send_reply.py / relay.py
muse_side/                 Muse hook 与指令模板（见该目录 README）
systemd/                   qq-front.service 与 env 示例
tests/                     离线单元测试（225 个，无需网络）
CONTRACT.md                Muse worker 必须遵守的规则（英文版 CONTRACT_EN.md）
docs/latency.md            延迟实测与分段方法（英文版 latency_EN.md）
```

## 部署

### 1. QQ 开放平台

1. 在 [q.qq.com](https://q.qq.com) 创建机器人，拿到 AppID 和 AppSecret。
2. 开发设置 → IP 白名单：自用/沙箱可跳过；正式上线时填前端的**出口 IP**。
3. 未上线前机器人只对沙箱成员可用。先把自己加进沙箱，在私聊里测试。

### 2A. 路径 A：前端与 Muse 同机（自用推荐，现行实测）

把仓库放到 Muse 云电脑上，前端常驻收发，消息落盘后由 hook 唤醒 Muse worker 直接回复，不需要额外服务器、不需要固定 IP：

```bash
git clone https://github.com/<you>/qq-muse-relay.git ~/workspace/qq-muse-relay
FRONT_HOME=~/.qq-relay-data ~/workspace/qq-muse-relay/tools/setup-qq-env.sh   # 写 qq-bot.env（0600）
# 前端常驻（或用保活巡检托管：健康文件超 90 秒未刷新即重启前端）
FRONT_HOME=~/.qq-relay-data python3 ~/workspace/qq-muse-relay/front/qq_front.py
```

hook 与 worker 指令模板见 [`muse_side/`](muse_side/)：巡检脚本发现新 burst 就唤醒 worker，消息正文随唤醒参数带入；worker 用 `muse_side/qq-relay-send.py` 本地发送。每个私聊、每个群聊有独立场景对话记录，长期记忆跨场景共享。

### 2B. 路径 B：前端服务器（Linux，Python 3.9+）

```bash
sudo useradd -m qqfront && sudo -iu qqfront
git clone https://github.com/<you>/qq-muse-relay.git ~/qq-muse-relay
chmod +x ~/qq-muse-relay/tools/*.sh ~/qq-muse-relay/muse_side/*.sh   # 若克隆后脚本无执行权限，补一下
FRONT_HOME=~/messaging-front ~/qq-muse-relay/tools/setup-qq-env.sh   # 写 qq-bot.env（0600）
exit
sudo cp ~qqfront/qq-muse-relay/systemd/qq-front.service /etc/systemd/system/
# 按需修改 unit 里的用户、路径；强烈建议加上 Environment=QQ_ALLOWED_OPENIDS=<你的 openid>
sudo systemctl daemon-reload && sudo systemctl enable --now qq-front
journalctl -u qq-front -f       # 应看到 "gateway session ready"
```

你的 openid 可以这样获取：先不开白名单，给机器人发一条消息并让 Muse 回复，然后在 `~/messaging-front/outbox/sent/` 里那条回复的 `reply.user_openid` 字段中就能看到。Muse 拉到的消息文件里，`sender.id` 也是同一个值。

### 3. Muse 侧（路径 B；路径 A 见 muse_side/ 模板）

1. 在 Muse VM 上生成一把**专用** SSH key，把公钥加到前端服务器 `qqfront` 用户的 `authorized_keys`。
   - 建议加上 `restrict` 等限制。
2. 把本仓库放到 Muse VM 上，设置环境变量：
   ```bash
   export RELAY_HOST=<前端服务器地址>  RELAY_PORT=22  RELAY_USER=qqfront
   export RELAY_KEY=~/.ssh/id_ed25519_qqfront
   python3 muse_client/fetch_inbox.py --wait 25     # 有消息立即返回，否则最多等 25 秒
   ```
3. 回复：
   ```bash
   python3 muse_client/send_reply.py --qq BURST.json "回复内容" [--image 本地图片] [--video 本地视频] [--markdown]
   ```
4. 配置 Muse hook，让它循环调用 `fetch_inbox.py --wait`，有新消息就唤醒 worker。示例见 [`muse_side/`](muse_side/)。
   - worker 必须遵守的规则见 [CONTRACT.md](CONTRACT.md)。

## 配置项

**前端**（systemd `Environment=`）

| 变量 | 默认 | 说明 |
|---|---|---|
| `FRONT_HOME` | `~/messaging-front` | 运行目录：inbox / outbox / media / state |
| `QQ_BOT_ENV_FILE` | `$FRONT_HOME/qq-bot.env` | AppID/AppSecret 文件，必须是 0600 |
| `QQ_ALLOWED_OPENIDS` | 空（不过滤） | 发件人白名单，逗号分隔 |
| `QQ_REPLY_WINDOW_C2C_SECS` / `_GROUP_SECS` | 3600 / 300 | 被动回复窗口 |
| `QQ_MAX_REPLIES_PER_MSG` | 4 | 每条消息最多回复几条 |
| `QQ_TEXT_CHUNK_CHARS` | 1800 | 长文本拆分长度 |
| `QQ_MARKDOWN` | 0 | 1 = 用原生 markdown 发送（需平台开通） |
| `QQ_MEDIA_HOSTS` | `qq.com,qq.com.cn,qpic.cn,qlogo.cn,gtimg.cn` | 入站附件允许的域名 |
| `QQ_MEDIA_MAX_BYTES` / `QQ_UPLOAD_MAX_BYTES` | 20 MiB / 10 MiB | 下载和上传的大小上限 |
| `QQ_OUTBOX_POLL_SECS` | 0.5 | 扫描 outbox 的间隔 |
| `QQ_GATEWAY_STALL_SECS` / `QQ_OUTBOX_STALL_SECS` | 180 / 900 | 线程多久没进展算卡死 |

**Muse 侧**：`RELAY_HOST`（必填）、`RELAY_USER`、`RELAY_PORT`、`RELAY_KEY`、`RELAY_REMOTE_DIR`、`RELAY_WAIT_HELPER`、`RELAY_SSH_KNOWN_HOSTS`、`RELAY_SSH_CONTROL`。详见 `muse_client/relay.py` 开头的说明。

## 测试

```bash
python3 -m unittest discover -s tests -t .
```

测试完全离线：网络层用假对象替换，SSH 用内存中的假远端。

## 已知限制

- 平台目前不开放普通文件发送（`file_type 4`），`--file` 会被拒。图片只支持 png/jpg/gif。
- 原生 markdown 需要向平台申请。
- 单前端实例设计：同一个 QQ 机器人只能跑一个 `qq-front`。
- 延迟主要取决于 Muse 侧：hook 能否长轮询、唤醒时是否直接带上消息正文、worker 是否保持热状态。
- Muse 空闲时会杀 VM，而 hook 只在 VM 唤醒期间生效。解决方法是在 Muse 里建一个 5 分钟一次的 cron，检查 QQ 中继队列/hook，没消息就静默：每 5 分钟把 VM 叫醒一次，唤醒窗口约 6 分钟，完美衔接，实现 hook 连续轮询。

## 社区支持

- [LINUX DO](https://linux.do)：交流使用经验、反馈问题与建议。

## 许可证

[MIT](LICENSE)
