# muse_side：Muse hook 与 worker 模板

**中文** | [English](README_EN.md)

延迟能做到几秒，靠的就是这部分（见 [../docs/latency.md](../docs/latency.md)）。下面的文件是实际运行版本的通用化模板。

| 文件 | 作用 |
|---|---|
| `qq-relay-watch.sh` | Muse hook 脚本，每 5 秒运行一次。用 `fetch_inbox.py --wait 4` 长轮询拉消息，先认领到 `processing/`，再**带着正文**唤醒 worker。热 worker 在等待时它保持沉默；没人处理的认领会被放回 inbox 重新唤醒（无 worker 存活时 90 秒回收，热标记新鲜时 6 分钟升级唤醒；热守候另会接管认领超过 150 秒的无主 burst） |
| `qq-relay-burst-summary.py` | 把认领到的 burst 整理成唤醒内容：`texts`（每条最多约 2000 字）、`sender_id`、`media_paths`、burst 文件路径 |
| `qq-relay-send.py` | worker 唯一需要调用的发送命令。先检查同一发送者有没有新消息，有就输出 `NEWER` 让 worker 合并；没有就调用 `send_reply.py`，再用一次 SSH 等前端回报 sent 或 failed，然后删 burst、更新热守候标记、记录 `timing.log` |
| `qq-relay-warm-wait.sh` | 热守候：回复发出后继续长轮询，最多等 600 秒（2026-12-19 应用户要求由 180 秒延长，单次热守候总时长上限约 60 分钟）。等到新消息就直接输出带正文的 `NEW_MESSAGES`，下一条消息不用冷启动；每轮同时扫描 processing，认领超过 150 秒的无主 burst 直接接管 |
| `qq-relay-prompt.txt` | worker 的 hook 指令：十条规则加流程，冷启动目标是 1–2 轮工具调用内发出回复 |
| `qq-relay-hook.json` | hook 注册配置示例 |

## 安装

1. 把仓库放到 Muse VM 的 `~/qq-muse-relay`。放在别处的话，设置环境变量 `QQ_MUSE_RELAY_DIR`，并改掉指令和 JSON 里的路径。
2. 在 hook 的运行环境里设置 `RELAY_HOST`、`RELAY_USER`、`RELAY_PORT`、`RELAY_KEY` 等，见 `muse_client/relay.py`。先手动跑一次确认能连上前端：
   ```bash
   python3 ~/qq-muse-relay/muse_client/fetch_inbox.py --wait 1
   ```
3. 编辑 `qq-relay-prompt.txt`：
   - 把 `<OWNER_OPENID>` 换成你的 openid。
   - 按需填写第 10 条（回复风格）和收尾的记忆写回步骤。
4. 把 `qq-relay-prompt.txt` 的内容填进 `qq-relay-hook.json` 的 `prompt` 字段，再把 `delivery.to` 换成你的 side chat ID，然后在 Muse 里注册这个 hook。
5. 给机器人发一条私聊，再查看 `~/messaging-relay/timing.log`。应该能依次看到 `wake`、`gen_start`、`send_call`、`pushed`、`sent` 几行。

`qq-relay-watch.sh` 依赖 Muse hook 运行时（`$HATCH_HOOK_RUNTIME` 提供的 `silent`、`log`、`wake` 三个函数）。

## 不要放进仓库的东西

Muse 的记忆、人设、主聊天内容、SSH 私钥、`known_hosts`、任何 token，以及本机的账号和绝对路径。
