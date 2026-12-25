"""MQTT access through Home Assistant's own MQTT integration (v1.0.2).

The add-on does NOT include an MQTT client or connect to any MQTT broker any
more.  Instead it uses the Home Assistant Core WebSocket API (via the
Supervisor proxy) to subscribe to the ET2200 topics, and the Home Assistant
`mqtt.publish` service (Core REST API) to publish discovery/state.

Connection:  ws://supervisor/core/websocket   (auth: SUPERVISOR_TOKEN)
Subscribe:   {"id": n, "type": "mqtt/subscribe", "topic": topic, "qos": 0}
Events:      {"id": n, "type": "event", "event": {"topic": ..., "payload": ...}}
Publish:     POST http://supervisor/core/api/services/mqtt/publish
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
from typing import Any, Callable

_LOGGER = logging.getLogger(__name__)


class HAMqttBridge:
    """Small async bridge that uses Home Assistant's MQTT integration."""

    def __init__(self, on_frame: Callable[[str, bytes], None],
                 on_status: Callable[[bool], None],
                 availability_topic: str = "et2200_for_ha/status") -> None:
        self.on_frame = on_frame
        self.on_status = on_status
        self.availability_topic = availability_topic
        self.connected = False
        self.topics: list[str] = []
        self.last_error: str | None = None
        self._task: asyncio.Task | None = None
        self._ws: Any = None
        self._sess: Any = None
        self._stopped = False
        self._msg_id = 0
        self.events = 0
        self.last_event_topic: str | None = None
        self.last_result: Any = None
        self.stage = "idle"

    # ------------------------------------------------------------------
    def start(self, *_args: Any, **_kwargs: Any) -> None:
        """Start the HA MQTT subscription task (must be called in an event loop)."""
        self.stop()
        self._stopped = False
        self._task = asyncio.get_running_loop().create_task(self._run())

    def stop(self) -> None:
        self._stopped = True
        task = self._task
        self._task = None
        if task is not None and not task.done():
            task.cancel()
        self._ws = None
        self._sess = None
        self.connected = False

    def set_topics(self, topics: list[str]) -> None:
        self.topics = list(topics)
        if self.connected:
            try:
                self._task_loop().create_task(self._subscribe_all(self._ws))
            except Exception:  # noqa: BLE001
                pass

    def connected_now(self) -> bool:
        return self.connected

    @staticmethod
    def _task_loop() -> asyncio.AbstractEventLoop:
        return asyncio.get_running_loop()

    # ------------------------------------------------------------------
    async def _run(self) -> None:
        import aiohttp
        token = os.environ.get("SUPERVISOR_TOKEN") or ""
        while not self._stopped:
            try:
                if not token:
                    self.last_error = "SUPERVISOR_TOKEN not available"
                    self.connected = False
                    await asyncio.sleep(5)
                    continue
                self.stage = "connecting"
                async with aiohttp.ClientSession() as sess:
                    self._sess = sess
                    async with sess.ws_connect("ws://supervisor/core/websocket", heartbeat=30) as ws:
                        self._ws = ws
                        hello = await ws.receive(timeout=15)
                        if hello.type != aiohttp.WSMsgType.TEXT:
                            raise RuntimeError("HA websocket: unexpected greeting")
                        data = json.loads(hello.data)
                        if data.get("type") == "auth_required":
                            await ws.send_json({"type": "auth", "access_token": token})
                            reply = await ws.receive(timeout=15)
                            data = json.loads(reply.data) if reply.type == aiohttp.WSMsgType.TEXT else {}
                            if data.get("type") != "auth_ok":
                                raise RuntimeError("HA websocket authentication failed: %s" % data.get("type"))
                        elif data.get("type") != "auth_ok":
                            raise RuntimeError("HA websocket: unexpected message %s" % data.get("type"))
                        self.connected = True
                        self.stage = "auth_ok"
                        self.last_error = None
                        await ws.send_json({"id": 900, "type": "get_config"})
                        self._msg_id = 900
                        await self._subscribe_all(ws)
                        self._msg_id = 999
                        await ws.send_json({"id": 999, "type": "get_config"})
                        self.stage = "subscribed"
                        try:
                            self.on_status(True)
                        except Exception:  # noqa: BLE001
                            pass
                        self.publish(self.availability_topic, "online", retain=True)
                        self.stage = "loop"
                        while True:
                            msg = await ws.receive()
                            if msg.type in (aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSING, aiohttp.WSMsgType.CLOSED):
                                break
                            self.stage = "msg:" + str(msg.type)
                            if msg.type == aiohttp.WSMsgType.TEXT:
                                try:
                                    data = json.loads(msg.data)
                                except Exception:  # noqa: BLE001
                                    continue
                                self.stage = "json:" + str(data.get("type"))
                                if data.get("type") == "event":
                                    ev = data.get("event") or {}
                                    topic = ev.get("topic")
                                    if topic is None:
                                        continue
                                    self.events += 1
                                    self.last_event_topic = str(topic)
                                    payload = ev.get("payload")
                                    if isinstance(payload, str):
                                        raw = payload.encode("utf-8")
                                    elif isinstance(payload, (bytes, bytearray)):
                                        raw = bytes(payload)
                                    else:
                                        raw = b""
                                    try:
                                        self.on_frame(topic, raw)
                                    except Exception as err:  # noqa: BLE001
                                        _LOGGER.warning("on_frame failed: %s", err)
                                elif data.get("type") == "result":
                                    self.last_result = {k: data.get(k) for k in ("id", "success", "error", "code")}
                                    if data.get("id") == 999:
                                        await self._subscribe_all(ws)
                                    if not data.get("success", True):
                                        self.last_error = str(data.get("error") or data.get("code") or "subscribe failed")
                            elif msg.type == aiohttp.WSMsgType.ERROR:
                                break
            except asyncio.CancelledError:
                raise
            except Exception as err:  # noqa: BLE001
                self.last_error = str(err)
                self.stage = "error: " + str(err)
                _LOGGER.warning("HA MQTT link unavailable: %s", err)
            finally:
                self.connected = False
                self._ws = None
            try:
                self.on_status(False)
            except Exception:  # noqa: BLE001
                pass
            if self._stopped:
                break
            await asyncio.sleep(5)

    async def _subscribe_all(self, ws: Any) -> None:
        if ws is None:
            return
        for topic in self.topics:
            self._msg_id += 1
            try:
                await ws.send_json({"id": self._msg_id, "type": "mqtt/subscribe",
                                    "topic": topic, "qos": 0})
            except Exception as err:  # noqa: BLE001
                self.last_error = str(err)
                _LOGGER.warning("HA MQTT subscribe %s failed: %s", topic, err)

    # ------------------------------------------------------------------
    def publish(self, topic: str, payload: Any, retain: bool = False, qos: int = 0) -> bool:
        """Queue a publish through Home Assistant's mqtt.publish service."""
        if not self.connected:
            return False
        if isinstance(payload, (dict, list)):
            payload = json.dumps(payload, ensure_ascii=False)
        elif isinstance(payload, (bytes, bytearray)):
            payload = bytes(payload).hex().upper()
        try:
            asyncio.get_running_loop().create_task(self._publish(str(topic), payload, bool(retain)))
            return True
        except Exception as err:  # noqa: BLE001
            self.last_error = str(err)
            _LOGGER.warning("HA MQTT publish %s failed: %s", topic, err)
            return False

    async def _publish(self, topic: str, payload: Any, retain: bool) -> None:
        sess = self._sess
        token = os.environ.get("SUPERVISOR_TOKEN") or ""
        if sess is None or token == "":
            return
        try:
            async with sess.post("http://supervisor/core/api/services/mqtt/publish",
                                 headers={"Authorization": "Bearer " + token},
                                 json={"topic": topic, "payload": payload, "qos": 0,
                                       "retain": retain}) as resp:
                if resp.status >= 400:
                    self.last_error = "mqtt.publish HTTP %s" % resp.status
                    _LOGGER.warning("HA mqtt.publish %s failed: HTTP %s", topic, resp.status)
        except Exception as err:  # noqa: BLE001
            self.last_error = str(err)
            _LOGGER.warning("HA mqtt.publish %s failed: %s", topic, err)
