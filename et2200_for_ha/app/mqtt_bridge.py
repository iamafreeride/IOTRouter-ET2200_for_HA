"""Thin paho-mqtt wrapper running in its own thread."""
from __future__ import annotations

import logging
import threading
import time
from typing import Any, Callable

import paho.mqtt.client as mqtt

_LOGGER = logging.getLogger(__name__)


class MQTTBridge:
    def __init__(self, on_frame: Callable[[str, bytes], None],
                 on_status: Callable[[bool], None],
                 availability_topic: str = "et2200_for_ha/status",
                 client_id: str | None = None) -> None:
        self.on_frame = on_frame
        self.on_status = on_status
        self.availability_topic = availability_topic
        self.client_id = client_id
        self._client: mqtt.Client | None = None
        self._thread: threading.Thread | None = None
        self.connected = False
        self.topics: list[str] = []
        self.last_error: str | None = None
        self.host = ""
        self.port = 1883
        self._lock = threading.Lock()

    # ------------------------------------------------------------------
    def set_topics(self, topics: list[str]) -> None:
        self.topics = list(topics)
        client = self._client
        if client is not None and self.connected:
            for t in self.topics:
                try:
                    client.subscribe(t, qos=0)
                except Exception as err:  # noqa: BLE001
                    _LOGGER.warning("subscribe %s failed: %s", t, err)

    def connected_now(self) -> bool:
        return self.connected

    # ------------------------------------------------------------------
    def start(self, host: str, port: int = 1883, username: str = "", password: str = "",
              topics: list[str] | None = None) -> None:
        self.stop()
        self.host = host
        self.port = int(port or 1883)
        if topics is not None:
            self.topics = list(topics)
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                             client_id=self.client_id or "et2200_for_ha_%d_%d" % (int(time.time()), id(self) % 100000))
        if username:
            client.username_pw_set(username, password or "")
        client.on_connect = self._on_connect
        client.on_disconnect = self._on_disconnect
        client.on_message = self._on_message
        client.will_set(self.availability_topic, payload="offline", retain=True, qos=0)
        self._client = client
        self._thread = threading.Thread(target=self._run_forever, args=(host, self.port),
                                        daemon=True, name="mqtt-bridge")
        self._thread.start()

    def _run_forever(self, host: str, port: int) -> None:
        client = self._client
        assert client is not None
        while client is self._client:
            try:
                client.connect(host, port, keepalive=60)
                client.loop_forever(retry_first_connection=False)
            except Exception as err:  # noqa: BLE001
                self.last_error = str(err)
                _LOGGER.warning("MQTT connect to %s:%s failed: %s", host, port, err)
                time.sleep(5)
            if client is not self._client:
                break
            time.sleep(3)

    def stop(self) -> None:
        client = self._client
        self._client = None
        if client is not None:
            try:
                client.disconnect()
                client.loop_stop()
            except Exception:  # noqa: BLE001
                pass
        self.connected = False

    # ------------------------------------------------------------------
    def _on_connect(self, client, userdata, flags, reason_code, properties=None) -> None:  # noqa: ANN001
        ok = (getattr(reason_code, "value", reason_code) == 0)
        self.connected = bool(ok)
        if ok:
            self.last_error = None
            for t in self.topics:
                try:
                    client.subscribe(t, qos=0)
                except Exception as err:  # noqa: BLE001
                    _LOGGER.warning("subscribe %s failed: %s", t, err)
            try:
                client.publish(self.availability_topic, payload="online", retain=True, qos=0)
            except Exception:  # noqa: BLE001
                pass
            _LOGGER.info("MQTT connected to %s:%s", self.host, self.port)
        else:
            self.last_error = str(reason_code)
            _LOGGER.warning("MQTT connect refused: %s", reason_code)
        try:
            self.on_status(bool(ok))
        except Exception:  # noqa: BLE001
            pass

    def _on_disconnect(self, client, userdata, *args) -> None:  # noqa: ANN001
        self.connected = False
        _LOGGER.info("MQTT disconnected")
        try:
            self.on_status(False)
        except Exception:  # noqa: BLE001
            pass

    def _on_message(self, client, userdata, msg) -> None:  # noqa: ANN001
        try:
            self.on_frame(msg.topic, bytes(msg.payload))
        except Exception as err:  # noqa: BLE001
            _LOGGER.warning("on_frame failed: %s", err)

    # ------------------------------------------------------------------
    def publish(self, topic: str, payload: Any, retain: bool = False, qos: int = 0) -> bool:
        client = self._client
        if client is None or not self.connected:
            return False
        if isinstance(payload, (dict, list)):
            import json
            payload = json.dumps(payload, ensure_ascii=False)
        try:
            client.publish(topic, payload=payload, retain=retain, qos=qos)
            return True
        except Exception as err:  # noqa: BLE001
            _LOGGER.warning("publish %s failed: %s", topic, err)
            return False
