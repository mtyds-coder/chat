# 聊天室机器人（GitHub Actions 定时接力版）

聊天室默认**不需要服务器**：两个客户端各自连公共 MQTT broker，消息由 broker 转发。
这个机器人是**可选**增强件，补上 broker 本身不提供的两件事：

1. **频道历史**：broker 只转发现有消息，新人进频道看不到之前的聊天。机器人缓存每个频道最近 N 条，一有 `hist/req` 就把最近 10 条单播回去。
2. **名册清理**：客户端用 retained 存在消息上报在线状态，进程被硬杀会留下僵尸条目。机器人每 15 秒扫一次，超过 90 秒没心跳的就清掉。

它**只做出站连接**，不需要公网 IP、不需要端口映射、不需要域名。

## 为什么用 GitHub Actions

要让机器人 7×24 在线，要么自己有台一直开机的机器，要么用云。本方案白嫖 GitHub Actions：

- 仓库是 **Public** → Actions 分钟数**不计量**（Private 仓库才扣额度）；
- 每 30 分钟起一次 job，每次跑 **38 分钟**（`timeout-minutes: 45`，远低于 6 小时硬上限），重叠 8 分钟接力；
- 历史缓冲存在 **Actions cache** 里，每次换一台新 runner 也不会清空。

代价（提前说清楚）：

- **空档**：GitHub 的 schedule 最短 5 分钟间隔，实际触发常延后 5~15 分钟，偶尔会跳过整次。所以重叠留了 8 分钟余量，把「延后」压在外面；真被跳过时会有几十秒到几分钟的缺席。
- **重叠期会有两个机器人**同时在线（每 30 分钟里约 8 分钟）。代价是这段时间里新人进频道，历史会被**回放两遍**（同一条消息出现两次）。这是有意的取舍：比起空档丢历史，重复更无害。嫌重复可以在客户端按「时间戳 + 昵称 + 正文」去重，两处都只改几行。
- **60 天保活**：仓库连续 60 天无活动会停用定时任务，`keepalive.yml` 每月提交一次时间戳解决。

## 文件

```
bot/chat_bot.py                 机器人本体（单文件，含 MQTT 传输层）
.github/workflows/bot.yml       定时接力
.github/workflows/keepalive.yml 60 天保活
bot/README.md                   本文
```

## 部署 / 更新

把这三个目录/文件提交到仓库主分支即可，Actions 会在下一个整点（或半点）自动开始。
第一次可以先手动跑一次确认：仓库 → **Actions** → 左侧 `chat-bot` → **Run workflow**。

## 本地也能跑

同一份文件，不需要 Actions：

```bash
pip install websockets
python bot/chat_bot.py                 # 一直跑，Ctrl+C 停
python bot/chat_bot.py --minutes 35    # 跑 35 分钟后优雅退出
```

Windows 上如果终端里中文是乱码，先设 `set PYTHONIOENCODING=utf-8` 再跑（只是终端编码，不影响功能）。

## 参数与环境变量

| 参数 | 环境变量 | 默认 | 说明 |
|---|---|---|---|
| `--prefix` | `CHAT_PREFIX` | `mtyds/chat/v22` | 主题前缀，**必须和客户端一致** |
| `--max-history` | `CHAT_MAX_HISTORY` | `50` | 每个频道内存里最多留多少条 |
| `--minutes` | `CHAT_MINUTES` | `0`（不限） | 跑够多少分钟就优雅退出 |
| `--state` | `CHAT_STATE` | 无 | 历史缓冲存档路径；不填就不持久化 |
| 位置参数 `broker` | — | 无（自动挑） | 指定单个 broker 时用，不带 `://` 会自动补 `wss://` |

「优雅退出」= 先把自己从名册里摘掉（清 retained）、再把历史写进 `--state`，然后才结束进程。
这样下一次接力启动时不会有僵尸名册，历史也能接上。

## 排错

| 现象 | 原因 / 处理 |
|---|---|
| 日志一直「正在连接 …」然后「所有 broker 都连不上」 | 网络问题；Actions 里偶发，重跑一次即可。也可能是该 broker 限流，会自动换下一个 |
| `CONNACK 失败，返回码 x` | broker 拒绝连接，通常是 client id 冲突或 broker 侧限流 |
| 名册里出现多个「🤖 历史机器人」 | 重叠期的正常现象，会在 90 秒 TTL 后自动清掉 |
| 频道历史偶尔少几条 | 空档期内发的消息没被缓存，属已知限制 |
| Actions 里 workflow 变灰不再触发 | 超过 60 天没活动被 GitHub 停用，点 **Enable workflow**，并确认 `keepalive.yml` 还在跑 |
| cache 找不到（`bot_state.json` 没恢复） | 超过 7 天没用会自动清理；机器人每小时都在写，正常不会发生 |

## 想停掉

仓库 → Actions → `chat-bot` → 右上角 **Disable workflow**。
也可以直接删掉 `.github/workflows/bot.yml`（提交后生效）。

## 隐私说明

机器人拿到的是**密文原文**：频道 1/2/3 是明文 JSON，频道 4 的 `{e,n,d,m}` 信封它解不开、也不需要解，
密码始终只存在于两个客户端里。它只做「原样缓存 + 回放」，会把频道 1/2/3 的消息写进 Actions cache（仓库私有存储，不公开）。
