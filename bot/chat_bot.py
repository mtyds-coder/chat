#!/usr/bin/env python3
# chat_bot_v1.0.0.py —— 聊天室历史/名册机器人（单文件版，为「常驻接力」改写）
#
# 由 chat_server_12345_2.2.py（业务）+ chat_bus_2.2.py（MQTT 传输）合并而来，
# 只改动「怎么跑」这一层，协议行为与原版完全一致：
#
#   * 协议：MQTT 3.1.1 over WebSocket，同一批公共 broker 候选，同样的报文；
#   * 主题前缀 mtyds/chat/v22，频道 1/2/3/4（与网页版 / Python 客户端一致）；
#   * 拿到的是密文原文，频道 4 它也解不开、也不需要解；
#   * 名册上报沿用 retained 存在消息，TTL 90 秒，与客户端一致。
#
# 相比原版新增的三件事（都是为了能在 GitHub Actions 里「定时接力」地 24 小时跑）：
#
#   1. --minutes N：跑够 N 分钟后**优雅退出**（先清掉自己的 retained 名册、再存状态），
#      好让下一次 Actions 运行无缝接上；不带这个参数就是一直跑（本地用）。
#   2. --state PATH：把每个频道的历史缓冲存成 JSON，下次启动先读回来，
#      这样 Actions 每次换一台新机器也不会把历史清空。
#   3. 环境变量 CHAT_PREFIX / CHAT_MINUTES / CHAT_STATE / CHAT_MAX_HISTORY，
#      省得在 workflow 里拼命令行。
#
# 用法：
#   python chat_bot_v1.0.0.py                        # 一直跑（Ctrl+C 停）
#   python chat_bot_v1.0.0.py --minutes 35           # 跑 35 分钟后退出
#   python chat_bot_v1.0.0.py --prefix 我的前缀 --max-history 100
#   python chat_bot_v1.0.0.py --state bot_state.json
#
# 依赖：websockets（`pip install websockets`）。只做出站连接，不需要公网 IP。

import argparse
import asyncio
import json
import logging
import os
import random
import string
import sys
import time
from collections import deque
from datetime import datetime

# ---------------------------------------------------------------------------
# 配置（与客户端保持一致，改这里要同步改客户端）
# ---------------------------------------------------------------------------
DEFAULT_PREFIX = "mtyds/chat/v22"
CHANNELS = ["1", "2", "3", "4"]

PRESENCE_TTL = 90.0          # 超过 90 秒没心跳算离线（与客户端一致）
PRESENCE_SWEEP = 15.0        # 清理僵尸名册的间隔
OWN_BEAT = 30.0              # 机器人自己的心跳间隔
HISTORY_REPLY_COUNT = 10     # 新人进频道时回放多少条
DEFAULT_MAX_HISTORY = 50     # 每个频道内存里最多留多少条

# 公共 broker 候选：顺序与 chat_bus_2.2.py 一致
MQTT_BROKERS = [
    "wss://broker.emqx.io:8084/mqtt",
    "wss://broker-cn.emqx.io:8084/mqtt",
    "wss://test.mosquitto.org:8081/mqtt",
    "wss://broker.hivemq.com:8884/mqtt",
]
CONNECT_TIMEOUT = 8.0
RETRY_DELAYS = [1, 2, 4, 8, 15, 30]

log = logging.getLogger("chat-bot")


def stamp():
    return datetime.now().strftime("%H:%M:%S")


def say(msg):
    """统一输出：Actions 日志里带时间戳更好定位断线时间"""
    print("[%s] %s" % (stamp(), msg), flush=True)


# ---------------------------------------------------------------------------
# 主题
# ---------------------------------------------------------------------------
def t_channel(prefix, channel):
    return "%s/ch/%s" % (prefix, channel)


def t_channel_all(prefix):
    return "%s/ch/+" % prefix


def t_presence(prefix, cid):
    return "%s/presence/%s" % (prefix, cid)


def t_presence_all(prefix):
    return "%s/presence/+" % prefix


def t_hist_req(prefix):
    return "%s/hist/req" % prefix


def t_hist_inbox(prefix, cid):
    return "%s/hist/%s" % (prefix, cid)


# ---------------------------------------------------------------------------
# MQTT 3.1.1 编解码（照抄 chat_bus_2.2.py，只保留用得到的几种报文）
# ---------------------------------------------------------------------------
def _varint(n):
    out = bytearray()
    while True:
        b = n % 128
        n //= 128
        if n > 0:
            b |= 0x80
        out.append(b)
        if n == 0:
            return bytes(out)


def _utf8(s):
    b = s.encode("utf-8")
    return len(b).to_bytes(2, "big") + b


def _packet(ptype, flags, body):
    return bytes([(ptype << 4) | flags]) + _varint(len(body)) + body


def _connect_packet(client_id, keepalive=60):
    body = (_utf8("MQTT") + bytes([4]) + bytes([0x02])
            + keepalive.to_bytes(2, "big") + _utf8(client_id))
    return _packet(1, 0, body)


def _subscribe_packet(pid, topic, qos=0):
    return _packet(8, 2, pid.to_bytes(2, "big") + _utf8(topic) + bytes([qos]))


def _unsubscribe_packet(pid, topic):
    return _packet(10, 2, pid.to_bytes(2, "big") + _utf8(topic))


def _publish_packet(topic, payload, retain=False):
    return _packet(3, 1 if retain else 0, _utf8(topic) + payload.encode("utf-8"))


def _ping_packet():
    return _packet(12, 0, b"")


def _parse_packets(buf):
    out = []
    while len(buf) >= 2:
        ptype = buf[0] >> 4
        flags = buf[0] & 0x0F
        mult, length, i = 1, 0, 1
        while True:
            if i >= len(buf):
                return out, buf
            b = buf[i]
            i += 1
            length += (b & 127) * mult
            mult *= 128
            if not (b & 0x80):
                break
        if len(buf) < i + length:
            return out, buf
        out.append((ptype, flags, buf[i:i + length]))
        buf = buf[i + length:]
    return out, buf


def _decode_publish(flags, body):
    if len(body) < 2:
        return None
    tlen = (body[0] << 8) | body[1]
    if len(body) < 2 + tlen:
        return None
    topic = body[2:2 + tlen].decode("utf-8", "replace")
    payload = body[2 + tlen:].decode("utf-8", "replace")
    return topic, payload, bool(flags & 1)


# ---------------------------------------------------------------------------
# 总线（照抄 chat_bus_2.2.py，回调改成同步排队，避免在收包循环里 await）
# ---------------------------------------------------------------------------
class MqttBus:
    def __init__(self, client_id, brokers=None, on_message=None,
                 on_ready=None, on_close=None, keepalive=25):
        self.brokers = list(brokers or MQTT_BROKERS)
        self.client_id = client_id
        self.on_message = on_message
        self.on_ready = on_ready
        self.on_close = on_close
        self.keepalive = keepalive

        self.ws = None
        self.url = ""
        self.ready = False
        self.last_broker = ""
        self._subs = []
        self._pid = 0
        self._buf = b""
        self._keep_task = None
        self._task = None
        self._stop = False

    async def start(self):
        self._stop = False
        self._task = asyncio.create_task(self._run(), name="mqtt-bus")

    async def stop(self):
        self._stop = True
        self._stop_keepalive()
        ws = self.ws
        if ws is not None:
            try:
                await ws.close()
            except Exception:
                pass
        task = self._task
        if task is not None:
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass
        self._task = None

    def subscribe(self, topic):
        topic = topic.strip()
        if not topic:
            return False
        if topic not in self._subs:
            self._subs.append(topic)
        return self._send(_subscribe_packet(self._next_pid(), topic), "SUBSCRIBE " + topic)

    def unsubscribe(self, topic):
        if topic in self._subs:
            self._subs.remove(topic)
        return self._send(_unsubscribe_packet(self._next_pid(), topic), "UNSUBSCRIBE " + topic)

    def publish(self, topic, payload, retain=False):
        return self._send(_publish_packet(topic, payload, retain), "PUBLISH " + topic)

    def _next_pid(self):
        self._pid = (self._pid + 1) % 65535
        return self._pid or 1

    def _send(self, data, what=""):
        if not self.ready or self.ws is None:
            return False
        try:
            asyncio.get_running_loop().create_task(self._safe_send(data))
            return True
        except RuntimeError:
            return False

    async def _safe_send(self, data):
        try:
            await self.ws.send(data)
        except Exception as e:
            log.debug("发送失败: %s", e)

    async def _run(self):
        attempt = 0
        while not self._stop:
            url = await self._connect_any()
            if url is None:
                delay = RETRY_DELAYS[min(attempt, len(RETRY_DELAYS) - 1)]
                attempt += 1
                say("所有 broker 都连不上，%d 秒后重试（第 %d 次）" % (delay, attempt))
                await asyncio.sleep(delay)
                continue
            attempt = 0
            if self.on_ready:
                try:
                    self.on_ready(url)
                except Exception as e:
                    log.error("on_ready 回调出错: %s", e)
            try:
                await self._serve()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                say("连接中断：%s" % e)
            finally:
                self.ready = False
                self._stop_keepalive()
                if self.on_close:
                    try:
                        self.on_close(self.url)
                    except Exception:
                        pass
            if self._stop:
                break
            await asyncio.sleep(1.5)

    async def _connect_any(self):
        order = []
        if self.last_broker:
            order.append(self.last_broker)
        for b in self.brokers:
            if b not in order:
                order.append(b)
        for url in order:
            if self._stop:
                return None
            say("正在连接 %s" % url)
            if await self._connect(url):
                return url
        return None

    async def _connect(self, url):
        import websockets
        ws = None
        try:
            ws = await asyncio.wait_for(
                websockets.connect(url, subprotocols=["mqtt"], ping_interval=None,
                                   max_size=None, open_timeout=CONNECT_TIMEOUT),
                CONNECT_TIMEOUT + 4)
            await ws.send(_connect_packet(self.client_id, keepalive=60))
            loop = asyncio.get_running_loop()
            deadline = loop.time() + CONNECT_TIMEOUT
            buf = b""
            while True:
                left = deadline - loop.time()
                if left <= 0:
                    raise asyncio.TimeoutError("等 CONNACK 超时")
                frame = await asyncio.wait_for(ws.recv(), left)
                if isinstance(frame, str):
                    frame = frame.encode()
                buf += frame
                packets, buf = _parse_packets(buf)
                for ptype, flags, body in packets:
                    if ptype == 2:
                        if len(body) < 2 or body[1] != 0:
                            raise RuntimeError("CONNACK 失败，返回码 %s"
                                               % (body[1] if len(body) > 1 else "?"))
                        self.ws = ws
                        self.url = url
                        self.ready = True
                        self.last_broker = url
                        self._buf = buf
                        self._start_keepalive()
                        for topic in list(self._subs):
                            await ws.send(_subscribe_packet(self._next_pid(), topic))
                        say("已连上 %s" % url.split("//")[-1].split("/")[0])
                        return True
        except Exception as e:
            say("%s 连接失败：%s" % (url, e))
            if ws is not None:
                try:
                    await ws.close()
                except Exception:
                    pass
            return False
        return False

    async def _serve(self):
        ws = self.ws
        while not self._stop:
            frame = await ws.recv()
            if isinstance(frame, str):
                frame = frame.encode()
            self._buf += frame
            packets, self._buf = _parse_packets(self._buf)
            for ptype, flags, body in packets:
                if ptype == 3:
                    got = _decode_publish(flags, body)
                    if got and self.on_message:
                        try:
                            self.on_message(got[0], got[1], got[2])
                        except Exception as e:
                            log.error("on_message 回调出错: %s", e)

    def _start_keepalive(self):
        self._stop_keepalive()

        async def beat():
            while self.ready and not self._stop:
                await asyncio.sleep(self.keepalive)
                if not self.ready:
                    return
                try:
                    await self.ws.send(_ping_packet())
                except Exception:
                    return

        self._keep_task = asyncio.create_task(beat(), name="mqtt-keepalive")

    def _stop_keepalive(self):
        task = self._keep_task
        self._keep_task = None
        if task is not None:
            task.cancel()


# ---------------------------------------------------------------------------
# 机器人业务（照抄 chat_server_12345_2.2.py 的 HistoryBot，加上状态存取）
# ---------------------------------------------------------------------------
class HistoryBot:
    def __init__(self, prefix=DEFAULT_PREFIX, brokers=None,
                 max_history=DEFAULT_MAX_HISTORY, state_path=None):
        self.prefix = prefix
        self.broker_list = brokers
        self.max_history = max(1, max_history)
        self.buf = {c: deque(maxlen=self.max_history) for c in CHANNELS}
        self.presence = {}
        self.client_id = "bot_" + "".join(
            random.choices(string.ascii_lowercase + string.digits, k=8))
        self.state_path = state_path
        self.bus = None
        self.stats = {"stored": 0, "served": 0, "swept": 0}
        self.started = time.time()
        self._next_beat = time.time() + OWN_BEAT
        self._load_state()

    # ---------------- 状态持久化 ----------------
    def _load_state(self):
        if not self.state_path or not os.path.isfile(self.state_path):
            return
        try:
            with open(self.state_path, "r", encoding="utf-8") as f:
                data = json.load(f)
            restored = 0
            for c, items in (data.get("buf") or {}).items():
                if c not in self.buf or not isinstance(items, list):
                    continue
                for raw in items[-self.max_history:]:
                    if isinstance(raw, str) and raw:
                        self.buf[c].append(raw)
                        restored += 1
            if restored:
                say("从 %s 恢复了 %d 条历史" % (self.state_path, restored))
        except Exception as e:
            say("状态文件读取失败（忽略）：%s" % e)

    def _save_state(self):
        if not self.state_path:
            return
        try:
            payload = {
                "saved_at": time.time(),
                "prefix": self.prefix,
                "buf": {c: list(d) for c, d in self.buf.items()},
            }
            tmp = self.state_path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(payload, f, ensure_ascii=False)
            os.replace(tmp, self.state_path)
            total = sum(len(d) for d in self.buf.values())
            say("历史状态已保存到 %s（%d 条）" % (self.state_path, total))
        except Exception as e:
            say("状态保存失败：%s" % e)

    # ---------------- 总线回调 ----------------
    def on_ready(self, url):
        broker = url.split("//")[-1].split("/")[0]
        say("已连接 %s" % broker)
        self.bus.subscribe(t_channel_all(self.prefix))
        self.bus.subscribe(t_hist_req(self.prefix))
        self.bus.subscribe(t_presence_all(self.prefix))
        self._publish_own_presence()
        say("已订阅 %s/ch/+ ，开始记录频道历史（每频道上限 %d 条）"
            % (self.prefix, self.max_history))

    def on_close(self, url):
        say("连接断开，等待总线自动重连…")

    def on_message(self, topic, payload, retained):
        if topic.startswith(self.prefix + "/ch/"):
            self._on_channel(topic, payload, retained)
        elif topic == t_hist_req(self.prefix):
            self._on_hist_req(payload)
        elif topic.startswith(self.prefix + "/presence/"):
            self._on_presence(topic, payload)

    # ---------------- 历史 ----------------
    def _on_channel(self, topic, payload, retained):
        channel = topic.rsplit("/", 1)[-1]
        if channel not in self.buf or not payload:
            return
        if retained:
            return
        try:
            obj = json.loads(payload)
        except ValueError:
            return
        if not isinstance(obj, dict):
            return
        # 密文信封也是 JSON，机器人不尝试解密，原样存
        self.buf[channel].append(payload)
        self.stats["stored"] += 1
        kind = obj.get("k") or ("密文" if obj.get("e") == 1 else "?")
        say("频道 %s 缓存 %d 条（本条: %s, %d 字节）"
            % (channel, len(self.buf[channel]), kind, len(payload)))

    def _on_hist_req(self, payload):
        try:
            req = json.loads(payload)
        except ValueError:
            return
        if not isinstance(req, dict):
            return
        channel = str(req.get("c") or "")
        to = req.get("id")
        if channel not in self.buf or not to:
            return
        items = [x for x in list(self.buf[channel])[-HISTORY_REPLY_COUNT:]]
        inbox = t_hist_inbox(self.prefix, to)
        self.bus.publish(inbox, json.dumps({"c": channel, "n": len(items)}))
        for raw in items:
            self.bus.publish(inbox, json.dumps({"c": channel, "p": raw}, ensure_ascii=False))
        self.stats["served"] += 1
        say("给 %s 回放频道 %s 的 %d 条历史" % (to, channel, len(items)))

    # ---------------- 名册 ----------------
    def _on_presence(self, topic, payload):
        cid = topic.rsplit("/", 1)[-1]
        if cid == self.client_id:
            return
        if not payload:
            if self.presence.pop(cid, None):
                say("名册移除 %s" % cid)
            return
        try:
            data = json.loads(payload)
        except ValueError:
            return
        if not isinstance(data, dict):
            return
        known = cid in self.presence
        self.presence[cid] = {"u": data.get("u") or cid,
                              "c": str(data.get("c") or "?"),
                              "t": float(data.get("t") or time.time())}
        if not known:
            say("名册新增 %s（频道 %s）" % (self.presence[cid]["u"], self.presence[cid]["c"]))

    def _publish_own_presence(self):
        self.bus.publish(t_presence(self.prefix, self.client_id),
                         json.dumps({"u": "🤖 历史机器人", "c": "-",
                                     "t": time.time(), "v": "chat2.2-bot"}),
                         retain=True)

    def _sweep(self):
        now = time.time()
        for cid, p in list(self.presence.items()):
            if now - p["t"] > PRESENCE_TTL:
                self.bus.publish(t_presence(self.prefix, cid), "", retain=True)
                self.presence.pop(cid, None)
                self.stats["swept"] += 1
                say("清理僵尸名册：%s（%d 秒无心跳）" % (p["u"], int(now - p["t"])))

    # ---------------- 主循环 ----------------
    async def run(self, minutes=None):
        self.bus = MqttBus(client_id=self.client_id, brokers=self.broker_list,
                           on_message=self.on_message, on_ready=self.on_ready,
                           on_close=self.on_close)
        say("=== 聊天室 2.2 · 历史/名册机器人 ===")
        say("主题前缀 %s · 每频道上限 %d 条 · 客户端 %s"
            % (self.prefix, self.max_history, self.client_id))
        if minutes:
            say("本次运行时长上限：%.1f 分钟，到点优雅退出（清名册 + 存状态）" % minutes)
        else:
            say("不设时长上限，Ctrl+C 停止")

        await self.bus.start()
        deadline = time.time() + minutes * 60 if minutes else None
        try:
            while True:
                await asyncio.sleep(PRESENCE_SWEEP)
                self._sweep()
                if time.time() >= self._next_beat:
                    self._next_beat = time.time() + OWN_BEAT
                    self._publish_own_presence()
                if deadline and time.time() >= deadline:
                    say("到达本次时长上限，准备退出，交接给下一次运行")
                    break
        except asyncio.CancelledError:
            pass
        finally:
            # 先把自己从名册里摘掉，别留 retained 僵尸
            try:
                self.bus.publish(t_presence(self.prefix, self.client_id), "", retain=True)
                await asyncio.sleep(0.3)
                await self.bus.stop()
            except Exception:
                pass
            self._save_state()
            elapsed = int(time.time() - self.started)
            say("已停止。本次跑了 %d 秒：缓存 %d 条 / 回放 %d 次 / 清理名册 %d 条"
                % (elapsed, self.stats["stored"], self.stats["served"], self.stats["swept"]))


# ---------------------------------------------------------------------------
# 入口
# ---------------------------------------------------------------------------
def env(name, default=None):
    v = os.environ.get(name)
    return v if v not in (None, "") else default


def main():
    ap = argparse.ArgumentParser(
        description="聊天室 2.2 历史/名册机器人（单文件版，适合 GitHub Actions 定时接力）")
    ap.add_argument("broker", nargs="?", default=None, help="MQTT WebSocket 地址，留空自动挑")
    ap.add_argument("--prefix", default=env("CHAT_PREFIX", DEFAULT_PREFIX),
                    help="主题前缀（必须和客户端一致）")
    ap.add_argument("--max-history", type=int,
                    default=int(env("CHAT_MAX_HISTORY", DEFAULT_MAX_HISTORY)),
                    help="每个频道缓存多少条（默认 50）")
    ap.add_argument("--minutes", type=float, default=float(env("CHAT_MINUTES", 0) or 0),
                    help="跑够多少分钟后优雅退出；0 = 一直跑")
    ap.add_argument("--state", default=env("CHAT_STATE"), help="历史缓冲的存档文件路径")
    args = ap.parse_args()

    logging.basicConfig(level=logging.WARNING,
                        format="%(asctime)s %(levelname)s %(message)s")

    broker = args.broker
    if broker and "://" not in broker:
        broker = "wss://" + broker

    bot = HistoryBot(prefix=args.prefix,
                     brokers=[broker] if broker else None,
                     max_history=args.max_history,
                     state_path=args.state)
    try:
        asyncio.run(bot.run(minutes=args.minutes or None))
    except KeyboardInterrupt:
        say("机器人已退出（Ctrl+C）")


if __name__ == "__main__":
    main()
