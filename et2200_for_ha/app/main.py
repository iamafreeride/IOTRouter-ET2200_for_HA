"""IOTRouter ET2200 for HA - add-on backend.

A small aiohttp web application which:
  * shows / talks to the IOTRouter ET2200 gateway (device info, UART heartbeat,
    sockets ...),
  * receives RS485 Modbus RTU response frames from the ET2200 (MQTT uplink or
    the HTTP ingest test endpoint),
  * lets the user define RS485 devices and custom register maps,
  * publishes Home Assistant MQTT Discovery configs + state values for every
    enabled register (one sensor entity per register).
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import time
from collections import deque
from pathlib import Path
from typing import Any

from aiohttp import web

from et2200 import ET2200Client, ET2200Error, SECRET_MASK, mask_secrets, restore_secrets
from mqtt_bridge import MQTTBridge
from receivers import Receivers
from rtu import (
    TYPE_WORDS,
    SUPPORTED_TYPES,
    decode_bits,
    decode_register,
    parse_request,
    parse_response,
    build_read_request,
    build_write_single,
    build_write_registers,
    add_crc,
    crc_ok,
)

VERSION = "1.0.1"
LOG = logging.getLogger("et2200_for_ha")

SUPPORTED_FUNCTIONS = (1, 2, 3, 4)
DEVICE_CLASSES = [
    "", "temperature", "humidity", "pressure", "dew_point", "moisture", "illuminance",
    "co2", "voltage", "current", "power", "energy", "apparent_power", "frequency",
    "battery", "pm10", "pm25", "aqi", "distance", "speed", "weight", "ph", "tvoc",
]
STATE_CLASSES = ["", "measurement", "total", "total_increasing"]
TYPE_CHOICES = list(SUPPORTED_TYPES)


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------


def slugify(text: str) -> str:
    s = re.sub(r"[^a-z0-9]+", "_", (text or "").lower()).strip("_")
    return s[:32]


def parse_hex_payload(payload: bytes) -> bytes:
    """Turn a MQTT payload into raw RTU bytes.

    ET2200 publishes the raw RTU reply frame (e.g. b'\\x02\\x04\\x04...').
    Some firmwares / test tools may publish an ASCII hex string instead.
    """
    if not payload:
        return b""
    text = payload.decode("utf-8", errors="ignore").strip()
    if text.startswith("{"):
        try:
            obj = json.loads(text)
            for key in ("hex", "data", "payload", "raw", "frame"):
                v = obj.get(key)
                if isinstance(v, str) and v:
                    return parse_hex_payload(v.encode())
        except Exception:  # noqa: BLE001
            pass
    text = text.strip()
    if text.lower().startswith("0x"):
        text = text[2:]
    if len(text) >= 8 and len(text) % 2 == 0 and re.fullmatch(r"[0-9a-fA-F]+", text):
        try:
            return bytes.fromhex(text)
        except ValueError:
            pass
    return payload


def build_discovery(device: dict[str, Any], reg: dict[str, Any], settings: dict[str, Any]) -> tuple[str, dict[str, Any]]:
    prefix = settings.get("discovery_prefix") or "homeassistant"
    node = settings.get("node_prefix") or "et2200_for_ha"
    did = device["id"]
    key = reg["key"]
    uid = "%s_%s_%s" % (node, did, key)
    state_topic = "%s/%s/state" % (node, did)
    avail = {"topic": "%s/status" % node, "payload_available": "online", "payload_not_available": "offline"}
    config: dict[str, Any] = {
        # HA prepends the device name automatically for entities with a device;
        # keep only the register's own display name here to avoid duplication.
        "name": reg.get("name") or key,
        "has_entity_name": True,
        "unique_id": uid,
        "state_topic": state_topic,
        "value_template": "{{ value_json.%s }}" % key,
        "availability": [avail],
        "device": {
            "identifiers": ["%s_%s" % (node, did)],
            "name": device.get("name", did),
            "manufacturer": device.get("manufacturer") or "IOTRouter ET2200",
            "model": device.get("model") or "RS485 device",
        },
    }
    unit = (reg.get("unit") or "").strip()
    if unit:
        config["unit_of_measurement"] = unit
    if reg.get("device_class"):
        config["device_class"] = reg["device_class"].strip()
    if reg.get("state_class"):
        config["state_class"] = reg["state_class"].strip()
    if reg.get("precision") not in (None, ""):
        try:
            config["suggested_display_precision"] = int(reg["precision"])
        except (TypeError, ValueError):
            pass
    if reg.get("device_class") == "enum" and reg.get("options"):
        config["options"] = [o.strip() for o in str(reg["options"]).split(",") if o.strip()]
    topic = "%s/sensor/%s/%s/config" % (prefix, did, key)
    return topic, config


def validate_device(device: dict[str, Any]) -> tuple[bool, str | None]:
    if not isinstance(device, dict):
        return False, "device must be an object"
    if not re.fullmatch(r"[a-z0-9_]{2,32}", device.get("id", "")):
        return False, "id must match [a-z0-9_]{2,32} (lowercase ascii / digits / underscore)"
    if not (device.get("name") or "").strip():
        return False, "name is required"
    try:
        slave = int(device.get("slave_id", 1))
    except (TypeError, ValueError):
        return False, "slave_id must be a number"
    if not 1 <= slave <= 247:
        return False, "slave_id must be 1..247"
    for reg in device.get("registers", []):
        if not re.fullmatch(r"[a-z][a-z0-9_]{0,31}", reg.get("key", "")):
            return False, "register key '%s' invalid: use lowercase ascii letters, digits, underscore (start with letter)" % reg.get("key")
        try:
            addr = int(reg.get("address"))
        except (TypeError, ValueError):
            return False, "register %s: address must be a number" % reg.get("key")
        if not 0 <= addr <= 65535:
            return False, "register %s: address out of range" % reg.get("key")
        try:
            fn = int(reg.get("function", 4))
        except (TypeError, ValueError):
            return False, "register %s: function must be a number" % reg.get("key")
        if fn not in SUPPORTED_FUNCTIONS:
            return False, "register %s: function must be 1..4" % reg.get("key")
        if (reg.get("type") or "uint16").lower() not in TYPE_WORDS:
            return False, "register %s: unsupported type %s" % (reg.get("key"), reg.get("type"))
        for fld in ("scale", "offset"):
            if reg.get(fld) not in (None, ""):
                try:
                    float(reg[fld])
                except (TypeError, ValueError):
                    return False, "register %s: %s must be numeric" % (reg.get("key"), fld)
    if device.get("poll_interval") not in (None, ""):
        try:
            piv = float(device["poll_interval"])
        except (TypeError, ValueError):
            return False, "poll_interval must be a number"
        if not 1 <= piv <= 3600:
            return False, "poll_interval must be 1..3600 seconds"
    return True, None


# ---------------------------------------------------------------------------
# add-on core
# ---------------------------------------------------------------------------


class Addon:
    def __init__(self, options: dict[str, Any], data_dir: str) -> None:
        self.options = options
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.config_path = self.data_dir / "config.json"
        self.published_path = self.data_dir / "published.json"
        self.config: dict[str, Any] = self._load_config()
        try:
            self.published: dict[str, list[str]] = json.loads(self.published_path.read_text("utf-8"))
        except Exception:  # noqa: BLE001
            self.published = {}
        self.started = time.time()
        self.loop: asyncio.AbstractEventLoop | None = None
        self.mqtt: MQTTBridge | None = None
        self.extra_mqtt: MQTTBridge | None = None
        self.extra_mqtt_status: dict[str, Any] = {"connected": False, "last_error": None}
        self.socket_bridges: dict[tuple, MQTTBridge] = {}
        self._socket_brokers: list[tuple] = []
        self.receivers = Receivers(self)
        self.poll_stats: dict[str, Any] = {"last_ts": 0.0, "sent": 0, "requests": 0, "topics": []}
        self._poll_task: asyncio.Task | None = None
        self._last_poll_by_dev: dict[str, float] = {}
        self.et2200 = ET2200Client(
            options.get("et2200_host") or "",
            options.get("et2200_username") or "admin",
            options.get("et2200_password") or "",
        )
        self.et2200_cache: dict[str, Any] = {"ok": False, "error": "not fetched yet"}
        self.et2200_cache_ts = 0.0
        self.start_map: dict[str, int] = {}  # "slave/function" -> start address learned from ET2200 heartbeat
        self.heartbeat: list[dict[str, Any]] = []
        self.stats = {"frames_total": 0, "frames_decoded": 0, "frames_invalid": 0,
                      "states_published": 0, "discovery_published": 0}
        self.last_values: dict[str, dict[str, Any]] = {}
        self._last_ingest: tuple[str, str] | None = None
        self._last_ingest_ts = 0.0
        self.frames_log: deque[dict[str, Any]] = deque(maxlen=120)
        self.device_log: dict[str, deque] = {}
        self.mqtt_status: dict[str, Any] = {"connected": False, "host": "", "port": 1883, "topics": [], "last_error": None}
        self._refresh_task: asyncio.Task | None = None

    # ------------------------------------------------------------------ config
    def _load_config(self) -> dict[str, Any]:
        defaults = {
            "settings": {
                "discovery_prefix": self.options.get("discovery_prefix") or "homeassistant",
                "node_prefix": self.options.get("node_prefix") or "et2200_for_ha",
                "mqtt_topics": "ET2200/+/+/pub/#, ET2200/+/+/pub/+",
                # optional extra MQTT *client* (configured on the MQTT page of the Web UI)
                "mqtt_client_host": "",
                "mqtt_client_port": 1883,
                "mqtt_client_username": "",
                "mqtt_client_password": "",
                "mqtt_client_client_id": "",
                # add-on-side Modbus polling via ET2200 MQTT sub topics (no heartbeat needed)
                "local_poll_enabled": True,
                "local_poll_interval": 3,
                "tcp_listen_enabled": True,
                "tcp_listen_port": 19000,
                "udp_listen_enabled": True,
                "udp_listen_port": 19001,
            },
            "devices": [],
        }
        if self.config_path.exists():
            try:
                cfg = json.loads(self.config_path.read_text("utf-8-sig"))
                base = cfg.setdefault("settings", {})
                for k in list(base.keys()):
                    if k.startswith("builtin_mqtt_"):
                        base.pop(k, None)
                base.pop("mqtt_client_enabled", None)
                for k, v in defaults["settings"].items():
                    base.setdefault(k, v)
                devs = cfg.setdefault("devices", [])
                for d in devs:
                    d.setdefault("local_poll", True)
                    d.setdefault("poll_interval", 3)
                    d.setdefault("poll_registers", [])
                return cfg
            except Exception as err:  # noqa: BLE001
                LOG.warning("config.json unreadable, using defaults: %s", err)
        return defaults

    def save_config(self) -> None:
        tmp = self.config_path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.config, ensure_ascii=False, indent=2), "utf-8")
        tmp.replace(self.config_path)

    def save_published(self) -> None:
        try:
            self.published_path.write_text(json.dumps(self.published, ensure_ascii=False, indent=1), "utf-8")
        except Exception:  # noqa: BLE001
            pass

    def settings(self) -> dict[str, Any]:
        return self.config.setdefault("settings", {})

    def devices(self) -> list[dict[str, Any]]:
        return self.config.setdefault("devices", [])

    def device(self, device_id: str) -> dict[str, Any] | None:
        for d in self.devices():
            if d.get("id") == device_id:
                return d
        return None

    def mqtt_topics(self) -> list[str]:
        raw = self.settings().get("mqtt_topics") or "ET2200/+/+/pub/#"
        return [t.strip() for t in raw.split(",") if t.strip()]

    # ------------------------------------------------------------------ startup
    async def start(self) -> None:
        self.loop = asyncio.get_running_loop()
        # MQTT is used ONLY when explicitly enabled on the MQTT page.
        # There is no automatic Supervisor/local-HA broker fallback any more.
        await self.apply_services()
        self._refresh_task = asyncio.create_task(self._refresh_loop())
        self._poll_task = asyncio.create_task(self._local_poll_loop())

    async def apply_services(self) -> None:
        """(Re)start the automatic MQTT connection + TCP/UDP listeners.

        There is no local MQTT enable switch any more (v1.0.1): the add-on
        always connects to MQTT.  Broker resolution order: the saved Web MQTT
        settings (kept from the old MQTT page), then Supervisor service
        discovery, then the legacy add-on options.
        """
        s = self.settings()
        if self.extra_mqtt is not None:
            self.extra_mqtt.stop()
            self.extra_mqtt = None
        self.extra_mqtt_status = {"connected": False, "last_error": None}
        host, port, username, password = await self.resolve_mqtt()
        self.mqtt_status.update({"connected": False, "host": host, "port": port,
                                 "username": username, "topics": self.mqtt_topics(),
                                 "last_error": None})
        if host:
            bridge = MQTTBridge(self._on_mqtt_frame, self._on_extra_mqtt_status,
                                client_id=(str(s.get("mqtt_client_client_id") or "").strip() or None))
            self.extra_mqtt = bridge
            bridge.start(host, port, username, password, self.mqtt_topics())
        for b in self.socket_bridges.values():
            b.set_topics(self.mqtt_topics())
        self.apply_socket_bridges()
        await self.receivers.apply(bool(s.get("tcp_listen_enabled", True)),
                                    int(s.get("tcp_listen_port") or 19000),
                                    bool(s.get("udp_listen_enabled", True)),
                                    int(s.get("udp_listen_port") or 19001))

    @staticmethod
    def _poll_interval(dev: dict[str, Any]) -> float:
        try:
            iv = float(dev.get("poll_interval") or 3)
        except (TypeError, ValueError):
            iv = 3.0
        return max(1.0, min(3600.0, iv))

    async def _local_poll_loop(self) -> None:
        """Per-device RS485 polling through the ET2200 MQTT sub topics.

        Each device has its own 本機輪詢 switch, interval (seconds) and list of
        registers to poll.  The add-on sends the Modbus RTU read requests
        itself as MQTT client -> ET2200 sub topic -> RS485 -> pub reply ->
        decode.  No ET2200 串口心跳 is required.
        """
        while True:
            try:
                self.poll_tick()
            except asyncio.CancelledError:
                raise
            except Exception as err:  # noqa: BLE001
                LOG.warning("local poll failed: %s", err)
            await asyncio.sleep(1.0)

    def poll_tick(self) -> int:
        """Send requests for the devices whose own interval has elapsed."""
        if not self._bridges():
            return 0
        now = time.time()
        due: list[dict[str, Any]] = []
        for dev in self.devices():
            if not dev.get("enabled", True) or dev.get("local_poll") is False:
                continue
            last = self._last_poll_by_dev.get(str(dev.get("id")), 0.0)
            if now - last >= self._poll_interval(dev):
                due.append(dev)
        if not due:
            return 0
        sent = self.poll_once(due)
        for dev in due:
            self._last_poll_by_dev[str(dev.get("id"))] = now
        return sent

    def poll_topics(self) -> list[str]:
        """ET2200 MQTT sub topics to send our Modbus requests to."""
        out: list[str] = []
        for s in self.et2200_cache.get("sockets") or []:
            try:
                if int(s.get("type", 0)) != 3:
                    continue
            except (TypeError, ValueError):
                continue
            m = s.get("mqtt") or {}
            t = (m.get("sub0") or "").strip() or (m.get("sub1") or "").strip()
            if t and t not in out:
                out.append(t)
        return out

    def poll_requests(self, devices: list[dict[str, Any]] | None = None) -> list[bytes]:
        """Build Modbus RTU read requests for the selected devices/registers."""
        from rtu import build_read_request
        out: list[bytes] = []
        devs = self.devices() if devices is None else devices
        for dev in devs:
            if not dev.get("enabled", True):
                continue
            if dev.get("local_poll") is False:
                continue
            try:
                slave = int(dev.get("slave_id", -1))
            except (TypeError, ValueError):
                continue
            if slave < 1 or slave > 247:
                continue
            chosen_raw = dev.get("poll_registers") or []
            if isinstance(chosen_raw, str):
                chosen_raw = [x.strip() for x in chosen_raw.split(",") if x.strip()]
            chosen = set(str(x) for x in chosen_raw)
            by_fn: dict[int, list[dict[str, Any]]] = {}
            for reg in dev.get("registers", []):
                if not reg.get("enabled", True):
                    continue
                if chosen and str(reg.get("key")) not in chosen:
                    continue
                try:
                    by_fn.setdefault(int(reg.get("function", 4)), []).append(reg)
                except (TypeError, ValueError):
                    pass
            for fn, regs in by_fn.items():
                try:
                    pairs = [(int(r.get("address", 0)), r) for r in regs]
                    start = min(a for a, _r in pairs)
                    if fn in (3, 4):
                        end = max(a + int(TYPE_WORDS.get(str(r.get("type", "uint16")).lower(), 1))
                                  for a, r in pairs)
                        count = end - start
                    elif fn in (1, 2):
                        count = max(a for a, _r in pairs) - start + 1
                    else:
                        continue
                    if count < 1 or count > 125:
                        continue
                    out.append(build_read_request(slave, fn, start, count))
                except Exception as err:  # noqa: BLE001
                    LOG.warning("build poll request failed: %s", err)
        return out

    def poll_once(self, devices: list[dict[str, Any]] | None = None) -> int:
        """Send one round of Modbus read requests over all connected MQTT clients."""
        topics = self.poll_topics()
        devs = self.devices() if devices is None else devices
        requests = self.poll_requests(devs)
        sent = 0
        if topics and requests:
            for b in self._bridges():
                if not b.connected:
                    continue
                for t in topics:
                    for req in requests:
                        try:
                            if b.publish(t, req, retain=False):
                                sent += 1
                        except Exception:  # noqa: BLE001
                            pass
        self.poll_stats = {"last_ts": time.time(), "sent": sent,
                           "requests": len(requests), "topics": topics,
                           "devices": [d.get("id") for d in devs]}
        return sent

    async def resolve_mqtt(self) -> tuple[str, int, str, str]:
        """Automatic MQTT broker resolution (no UI enable switch).

        Order: saved Web MQTT settings -> Supervisor `services/mqtt` ->
        legacy add-on options (`mqtt_host` ...).  Returns an empty host when no
        broker is available.
        """
        self.discovery_debug: dict[str, Any] = {}
        s = self.settings()
        host = str(s.get("mqtt_client_host") or "").strip()
        if host:
            self.discovery_debug = {"source": "saved"}
            return (host, int(s.get("mqtt_client_port") or 1883),
                    s.get("mqtt_client_username") or "", s.get("mqtt_client_password") or "")
        token = os.environ.get("SUPERVISOR_TOKEN") or ""
        self.discovery_debug = {"source": "supervisor", "token_present": bool(token)}
        if token:
            try:
                import aiohttp
                timeout = aiohttp.ClientTimeout(total=8)
                async with aiohttp.ClientSession(timeout=timeout) as sess:
                    async with sess.get("http://supervisor/services/mqtt",
                                        headers={"Authorization": "Bearer " + token}) as resp:
                        self.discovery_debug["status"] = resp.status
                        try:
                            js = await resp.json(content_type=None)
                        except Exception:  # noqa: BLE001
                            js = {"raw": (await resp.text())[:200]}
                if isinstance(js, dict) and js.get("host"):
                    data = js
                elif isinstance(js, dict):
                    data = js.get("data") or {}
                else:
                    data = {}
                if data.get("host"):
                    self.discovery_debug["host"] = data["host"]
                    return (data["host"], int(data.get("port", 1883)),
                            data.get("username") or "", data.get("password") or "")
            except Exception as err:  # noqa: BLE001
                self.discovery_debug["error"] = str(err)
                LOG.warning("supervisor mqtt service discovery failed: %s", err)
        host = (self.options.get("mqtt_host") or "").strip()
        if host:
            self.discovery_debug = {"source": "options"}
            return (host, int(self.options.get("mqtt_port") or 1883),
                    self.options.get("mqtt_username") or "", self.options.get("mqtt_password") or "")
        LOG.warning("no MQTT broker available; mqtt discovery debug=%s", self.discovery_debug)
        return "", 1883, "", ""

    async def _refresh_loop(self) -> None:
        while True:
            try:
                await self.refresh_et2200()
            except asyncio.CancelledError:
                raise
            except Exception as err:  # noqa: BLE001
                LOG.warning("et2200 refresh failed: %s", err)
            await asyncio.sleep(30)

    async def refresh_et2200(self) -> None:
        if not self.options.get("et2200_host"):
            self.et2200_cache = {"ok": False, "error": "et2200_host not configured"}
            return
        snap = await self.et2200.snapshot()
        brokers: list[tuple] = []
        for sock in snap.get("sockets") or []:
            try:
                if int(sock.get("type") or 0) != 3:
                    continue
                m = sock.get("mqtt") or {}
                host = str(sock.get("addr") or "").strip()
                if not host:
                    continue
                brokers.append((host, int(sock.get("port") or 1883),
                                str(m.get("user") or ""), str(m.get("passwd") or "")))
            except (TypeError, ValueError):
                continue
        self._socket_brokers = brokers
        self.apply_socket_bridges()
        # never keep / serve plaintext passwords (WiFi, MQTT ...) in the cache
        self.et2200_cache = mask_secrets(snap)
        self.et2200_cache_ts = time.time()
        hb = snap.get("heartbeat") or []
        self.heartbeat = hb
        mapping: dict[str, int] = {}
        for entry in hb:
            if not isinstance(entry, dict) or not entry.get("enable"):
                continue
            pkg = (entry.get("pkg") or "").strip()
            if not pkg:
                continue
            try:
                req = parse_request(bytes.fromhex(pkg))
            except Exception:  # noqa: BLE001
                req = None
            if req:
                mapping["%d/%d" % (req["slave"], req["function"])] = req["start"]
        if mapping:
            self.start_map.update(mapping)

    # ------------------------------------------------------------------ MQTT callbacks (paho thread)
    def _on_mqtt_frame(self, topic: str, payload: bytes) -> None:
        if self.loop is not None:
            self.loop.call_soon_threadsafe(self.handle_frame, payload, "mqtt", topic)

    def _on_mqtt_status(self, connected: bool) -> None:
        self.mqtt_status["connected"] = bool(connected)
        if self.mqtt is not None:
            self.mqtt_status["last_error"] = self.mqtt.last_error
        if connected and self.loop is not None:
            # republish retained discovery + current state after every (re)connect
            try:
                self.loop.call_soon_threadsafe(self.publish_all_discovery)
            except Exception:  # noqa: BLE001
                pass

    def _on_extra_mqtt_status(self, connected: bool) -> None:
        self.extra_mqtt_status["connected"] = bool(connected)
        if self.extra_mqtt is not None:
            self.extra_mqtt_status["last_error"] = self.extra_mqtt.last_error
        if connected and self.loop is not None:
            try:
                self.loop.call_soon_threadsafe(self.publish_all_discovery)
            except Exception:  # noqa: BLE001
                pass

    def _bridges(self) -> list[MQTTBridge]:
        """All automatic MQTT clients (HA broker + brokers used by ET2200 sockets)."""
        out: list[MQTTBridge] = []
        if self.extra_mqtt is not None:
            out.append(self.extra_mqtt)
        out.extend(self.socket_bridges.values())
        return out

    def apply_socket_bridges(self) -> None:
        """Keep one automatic MQTT client per broker used by an enabled ET2200 socket.

        This needs no user configuration: the broker address and credentials are
        read from the ET2200 Socket settings.  Therefore merely enabling a socket
        (MQTT) is enough for the add-on to receive the RS485 frames and decode them.
        """
        main = (str(self.mqtt_status.get("host") or "").strip().lower(),
                int(self.mqtt_status.get("port") or 0), str(self.mqtt_status.get("username") or ""))
        wanted: dict[tuple, bool] = {}
        for key in self._socket_brokers:
            try:
                host, port, username, _password = key
                if (str(host).strip().lower(), int(port), str(username)) == main:
                    continue
                wanted[key] = True
            except (TypeError, ValueError):
                continue
        for key, br in list(self.socket_bridges.items()):
            if key not in wanted:
                try:
                    br.stop()
                except Exception:  # noqa: BLE001
                    pass
                self.socket_bridges.pop(key, None)
        for key in wanted:
            if key in self.socket_bridges:
                continue
            host, port, username, password = key
            bridge = MQTTBridge(self._on_mqtt_frame, lambda _connected: None)
            self.socket_bridges[key] = bridge
            bridge.start(str(host), int(port), str(username), str(password), self.mqtt_topics())
            LOG.info("auto MQTT client for ET2200 socket broker %s:%s", host, port)

    # ------------------------------------------------------------------ frame handling
    def handle_frame(self, payload: bytes, via: str = "mqtt", topic: str = "") -> dict[str, Any]:
        raw = parse_hex_payload(payload)
        hexstr = raw.hex().upper()
        # Some transport paths deliver the very same frame twice within a few
        # milliseconds (e.g. UDP via a Docker port proxy, or the same ET2200
        # publish arriving through two brokers).  Count/decode it only once.
        now_mono = time.monotonic()
        if (getattr(self, "_last_ingest", None) == (hexstr, via)
                and now_mono - getattr(self, "_last_ingest_ts", 0.0) < 0.05):
            return {"ts": time.time(), "via": via, "topic": topic, "hex": hexstr,
                    "ok": True, "duplicate": True}
        self._last_ingest = (hexstr, via)
        self._last_ingest_ts = now_mono
        self.stats["frames_total"] += 1
        rec: dict[str, Any] = {"ts": time.time(), "via": via, "topic": topic, "hex": hexstr}
        parsed = parse_response(raw)
        if not parsed.get("ok"):
            self.stats["frames_invalid"] += 1
            rec["ok"] = False
            rec["error"] = parsed.get("error")
            self.frames_log.appendleft(rec)
            return rec
        slave, function = parsed["slave"], parsed["function"]
        start_default = self.start_map.get("%d/%d" % (slave, function), 0)
        results: list[dict[str, Any]] = []
        for dev in self.devices():
            if not dev.get("enabled", True):
                continue
            try:
                if int(dev.get("slave_id", -1)) != slave:
                    continue
            except (TypeError, ValueError):
                continue
            regs = [r for r in dev.get("registers", []) if r.get("enabled", True)
                    and int(r.get("function", 4)) == function]
            if not regs:
                continue
            # Start-address candidates.  The old code relied on the ET2200
            # heartbeat (polling) list to learn a start address, so devices
            # that push their data unsolicited (heartbeat OFF) could not be
            # decoded unless start_address happened to be right.  Try every
            # sensible candidate and keep the best match.
            candidates: list[int] = []
            if dev.get("start_address") not in (None, ""):
                try:
                    candidates.append(int(dev["start_address"]))
                except (TypeError, ValueError):
                    pass
            candidates.append(start_default)  # learned from heartbeat (0 if unknown)
            try:
                candidates.append(min(int(r.get("address", 0)) for r in regs))
            except (TypeError, ValueError):
                pass
            candidates.append(0)
            starts: list[int] = []
            for c in candidates:
                if c not in starts:
                    starts.append(c)
            best_values: dict[str, Any] | None = None
            for start in starts:
                values: dict[str, Any] = {}
                for reg in regs:
                    try:
                        if function in (3, 4):
                            val = decode_register(reg, parsed.get("words", []), start)
                        else:
                            val = decode_bits(reg, parsed.get("bits", []), start)
                    except Exception as err:  # noqa: BLE001
                        LOG.warning("decode %s/%s failed: %s", dev.get("id"), reg.get("key"), err)
                        val = None
                    if val is not None:
                        values[reg["key"]] = val
                if values and (best_values is None or len(values) > len(best_values)):
                    best_values = values
                if len(values) == len(regs):
                    break
            values = best_values or {}
            if not values:
                continue
            self.last_values[dev["id"]] = {"values": values, "ts": time.time(), "frame": hexstr}
            _dl = self.device_log.get(dev["id"])
            if _dl is None:
                _dl = deque(maxlen=40)
                self.device_log[dev["id"]] = _dl
            _dl.appendleft({"ts": time.time(), "values": values, "frame": hexstr, "via": via})
            self._publish_state(dev, values)
            self.stats["frames_decoded"] += 1
            self.stats["states_published"] += 1
            results.append({"device_id": dev["id"], "values": values})
        rec["ok"] = True
        rec["slave"] = slave
        rec["function"] = function
        rec["word_count"] = len(parsed.get("words", []))
        rec["decoded"] = results
        self.frames_log.appendleft(rec)
        return rec

    # ------------------------------------------------------------------ discovery / state
    def _publish_state(self, dev: dict[str, Any], values: dict[str, Any]) -> None:
        bridges = self._bridges()
        if not bridges:
            return
        node = self.settings().get("node_prefix") or "et2200_for_ha"
        for b in bridges:
            b.publish("%s/%s/state" % (node, dev["id"]), values, retain=False)

    def publish_discovery(self, dev: dict[str, Any]) -> list[str]:
        bridges = self._bridges()
        if not bridges:
            return []
        topics: list[str] = []
        for reg in dev.get("registers", []):
            if not reg.get("enabled", True):
                continue
            topic, cfg = build_discovery(dev, reg, self.settings())
            for b in bridges:
                b.publish(topic, cfg, retain=True)
            topics.append(topic)
            self.stats["discovery_published"] += 1
        # remove discovery configs that disappeared for this device
        old = self.published.get(dev["id"], [])
        for t in old:
            if t not in topics:
                for b in bridges:
                    b.publish(t, "", retain=True)
        self.published[dev["id"]] = topics
        self.save_published()
        # keep the state fresh so newly created entities do not stay unknown
        lv = self.last_values.get(dev["id"])
        if lv:
            self._publish_state(dev, lv.get("values") or {})
        return topics

    def publish_all_discovery(self) -> None:
        for dev in self.devices():
            if dev.get("enabled", True):
                self.publish_discovery(dev)

    def remove_discovery(self, device_id: str) -> None:
        bridges = self._bridges()
        if not bridges:
            return
        for t in self.published.get(device_id, []):
            for b in bridges:
                b.publish(t, "", retain=True)
        self.published.pop(device_id, None)
        self.save_published()
        node = self.settings().get("node_prefix") or "et2200_for_ha"
        for b in bridges:
            b.publish("%s/%s/state" % (node, device_id), "", retain=True)

    # ------------------------------------------------------------------ status
    def status(self) -> dict[str, Any]:
        devices = self.devices()
        regs = sum(len([r for r in d.get("registers", []) if r.get("enabled", True)]) for d in devices if d.get("enabled", True))
        settings_out = {k: v for k, v in self.settings().items()}
        if settings_out.get("mqtt_client_password"):
            settings_out["mqtt_client_password"] = SECRET_MASK
        s = self.settings()
        ex = self.extra_mqtt
        extra = {"enabled": ex is not None,
                 "connected": bool(ex.connected) if ex is not None else False,
                 "host": str(self.mqtt_status.get("host") or ""),
                 "port": int(self.mqtt_status.get("port") or 1883),
                 "username": str(self.mqtt_status.get("username") or ""),
                 "topics": self.mqtt_topics() if ex is not None else [],
                 "last_error": (ex.last_error if ex is not None
                                else self.extra_mqtt_status.get("last_error"))}
        m = dict(extra)
        return {
            "version": VERSION,
            "uptime": int(time.time() - self.started),
            "mqtt": m,
            "mqtt_discovery": {},
            "extra_mqtt": extra,
            "socket_mqtt": [{"host": k[0], "port": k[1], "connected": bool(b.connected),
                             "last_error": b.last_error}
                            for k, b in self.socket_bridges.items()],
            "local_poll": {"enabled": bool([d for d in devices if d.get("enabled", True) and d.get("local_poll") is not False]),
                           "count": len([d for d in devices if d.get("enabled", True) and d.get("local_poll") is not False]),
                           "devices": {str(d.get("id")): {"enabled": d.get("local_poll") is not False,
                                                          "interval": self._poll_interval(d),
                                                          "registers": d.get("poll_registers") or []}
                                       for d in devices},
                           "topics": self.poll_topics(),
                           "stats": self.poll_stats},
            "receivers": self.receivers.status(),
            "et2200": self.et2200_cache,
            "et2200_ts": self.et2200_cache_ts,
            "stats": self.stats,
            "device_count": len(devices),
            "register_count": regs,
            "start_map": self.start_map,
            "heartbeat": self.heartbeat,
            "last_values": self.last_values,
            "device_log": {k: list(v)[:30] for k, v in self.device_log.items()},
            "frames": list(self.frames_log)[:25],
            "settings": settings_out,
        }

# ---------------------------------------------------------------------------
# HTTP API
# ---------------------------------------------------------------------------


def create_app(addon: Addon) -> web.Application:
    app = web.Application()
    app["addon"] = addon
    static_dir = Path(__file__).parent / "static"

    async def index(request: web.Request) -> web.StreamResponse:
        # Home Assistant ingress may deliver paths such as "////" (the stripped
        # ingress prefix). Serve the SPA for any non-API GET path.
        if request.path.startswith("/api/"):
            raise web.HTTPNotFound()
        return web.FileResponse(static_dir / "index.html",
                                headers={"Cache-Control": "no-store, max-age=0"})

    async def api_status(_request: web.Request) -> web.Response:
        return web.json_response(addon.status(), headers={"Cache-Control": "no-store"})

    async def api_devices(_request: web.Request) -> web.Response:
        return web.json_response({"devices": addon.devices(), "last_values": addon.last_values, "device_log": {k: list(v)[:30] for k, v in addon.device_log.items()}})

    async def api_meta(_request: web.Request) -> web.Response:
        return web.json_response({"types": TYPE_CHOICES,
                                  "device_classes": DEVICE_CLASSES, "state_classes": STATE_CLASSES})

    async def api_device_create(request: web.Request) -> web.Response:
        try:
            body = await request.json()
        except Exception:  # noqa: BLE001
            return web.json_response({"ok": False, "error": "invalid JSON"}, status=400)
        ok, err = validate_device(body)
        if not ok:
            return web.json_response({"ok": False, "error": err}, status=400)
        if addon.device(body["id"]) is not None:
            return web.json_response({"ok": False, "error": "device id already exists"}, status=409)
        body.setdefault("enabled", True)
        body.setdefault("local_poll", True)
        body.setdefault("poll_interval", 3)
        body.setdefault("poll_registers", [])
        body.setdefault("registers", [])
        for reg in body["registers"]:
            reg.setdefault("enabled", True)
            reg.setdefault("function", 4)
            reg.setdefault("type", "uint16")
        addon.devices().append(body)
        addon.save_config()
        topics = addon.publish_discovery(body)
        return web.json_response({"ok": True, "device": body, "discovery_topics": topics})

    async def api_device_update(request: web.Request) -> web.Response:
        device_id = request.match_info["device_id"]
        dev = addon.device(device_id)
        if dev is None:
            return web.json_response({"ok": False, "error": "not found"}, status=404)
        try:
            body = await request.json()
        except Exception:  # noqa: BLE001
            return web.json_response({"ok": False, "error": "invalid JSON"}, status=400)
        body["id"] = device_id
        ok, err = validate_device(body)
        if not ok:
            return web.json_response({"ok": False, "error": err}, status=400)
        dev.clear()
        dev.update(body)
        addon.save_config()
        topics = addon.publish_discovery(dev)
        return web.json_response({"ok": True, "device": dev, "discovery_topics": topics})

    async def api_device_delete(request: web.Request) -> web.Response:
        device_id = request.match_info["device_id"]
        dev = addon.device(device_id)
        if dev is None:
            return web.json_response({"ok": False, "error": "not found"}, status=404)
        addon.remove_discovery(device_id)
        addon.devices().remove(dev)
        addon.last_values.pop(device_id, None)
        addon.device_log.pop(device_id, None)
        addon.save_config()
        return web.json_response({"ok": True})

    async def api_device_discover(request: web.Request) -> web.Response:
        device_id = request.match_info["device_id"]
        dev = addon.device(device_id)
        if dev is None:
            return web.json_response({"ok": False, "error": "not found"}, status=404)
        topics = addon.publish_discovery(dev)
        return web.json_response({"ok": True, "discovery_topics": topics})

    async def api_ingest(request: web.Request) -> web.Response:
        try:
            body = await request.json()
        except Exception:  # noqa: BLE001
            body = {"hex": await request.text()}
        raw = (body.get("hex") or body.get("frame") or "").strip() if isinstance(body, dict) else str(body)
        if " " in raw or ":" in raw:
            raw = re.sub(r"[\s:]", "", raw)
        try:
            frame = bytes.fromhex(raw)
        except ValueError:
            return web.json_response({"ok": False, "error": "invalid hex string"}, status=400)
        rec = addon.handle_frame(frame, "http", "ingest")
        return web.json_response({"ok": rec.get("ok", False), "result": rec}, status=200)

    async def api_frames(_request: web.Request) -> web.Response:
        return web.json_response({"frames": list(addon.frames_log)})

    async def api_et2200(request: web.Request) -> web.Response:
        if request.query.get("refresh") or not addon.et2200_cache.get("ok"):
            await addon.refresh_et2200()
        return web.json_response(addon.et2200_cache)

    # ---------------- full ET2200 web configuration port ----------------
    SET_PATH_RE = re.compile(
        r"^/(ethInfo|wifiInfo|netInfo|uartInfo/(base|hbt)|"
        r"(di|do|ai|ao)Info/(base|object/\d+)|logicInfo|socketInfo/[0-3]|devInfo/(cmd|passwd))$"
    )

    async def api_et2200_config(_request: web.Request) -> web.Response:
        try:
            res = await addon.et2200.full_config()
            # mask all password fields before the data leaves the add-on
            if isinstance(res.get("data"), dict):
                res["data"] = mask_secrets(res["data"])
            return web.json_response(res)
        except Exception as err:  # noqa: BLE001
            return web.json_response({"ok": False, "error": str(err)}, status=502)

    async def api_et2200_set(request: web.Request) -> web.Response:
        try:
            body = await request.json()
        except Exception:  # noqa: BLE001
            return web.json_response({"ok": False, "error": "invalid JSON"}, status=400)
        path = body.get("path")
        data = body.get("data")
        if not isinstance(path, str) or not SET_PATH_RE.match(path):
            return web.json_response({"ok": False, "error": "path not allowed"}, status=400)
        try:
            # Secrets are masked in everything sent to the browser.  If the UI
            # sends the mask back for a password field, restore the real
            # current value from the gateway; a newly typed password is used
            # as-is.
            if path == "/wifiInfo" or path.startswith("/socketInfo/"):
                current = await addon.et2200.data(path)
                data = restore_secrets(data, current)
            await addon.et2200.set(path, data)
        except Exception as err:  # noqa: BLE001
            return web.json_response({"ok": False, "error": str(err)}, status=400)
        if path == "/devInfo/passwd" and isinstance(data, str) and data:
            # keep using the new password for subsequent requests
            addon.et2200.password = data
        if path == "/devInfo/cmd":
            addon.et2200._token = None  # noqa: SLF001 - device may reboot
        try:
            await addon.refresh_et2200()
        except Exception:  # noqa: BLE001
            pass
        return web.json_response({"ok": True})

    async def api_et2200_ping(request: web.Request) -> web.Response:
        try:
            body = await request.json()
        except Exception:  # noqa: BLE001
            return web.json_response({"ok": False, "error": "invalid JSON"}, status=400)
        addr = str(body.get("addr") or "").strip()
        ip_re = r"^((25[0-5]|2[0-4]\d|[01]?\d\d?)\.){3}(25[0-5]|2[0-4]\d|[01]?\d\d?)$"
        dom_re = r"^[a-zA-Z0-9][a-zA-Z0-9-]{0,61}[a-zA-Z0-9](\.[a-zA-Z]{2,})+$"
        if not (re.match(ip_re, addr) or re.match(dom_re, addr)):
            return web.json_response({"ok": False, "error": "無效的 IP 或網域"}, status=400)
        try:
            result = await addon.et2200.ping(addr)
        except Exception as err:  # noqa: BLE001
            return web.json_response({"ok": False, "error": str(err)}, status=502)
        return web.json_response({"ok": True, "result": result})

    async def api_et2200_upgrade(request: web.Request) -> web.Response:
        try:
            post = await request.post()
        except Exception as err:  # noqa: BLE001
            return web.json_response({"ok": False, "error": "invalid upload: %s" % err}, status=400)
        field = post.get("file")
        if field is None or not hasattr(field, "file"):
            return web.json_response({"ok": False, "error": "缺少韌體檔案 (file)"}, status=400)
        fname = getattr(field, "filename", "") or ""
        content = field.file.read()
        if not fname.lower().endswith(".bin"):
            return web.json_response({"ok": False, "error": "只接受 .bin 韌體檔案"}, status=400)
        if len(content) > 4 * 1024 * 1024:
            return web.json_response({"ok": False, "error": "韌體檔案超過 4 MB"}, status=400)
        try:
            text = await addon.et2200.upgrade(content)
        except Exception as err:  # noqa: BLE001
            return web.json_response({"ok": False, "error": str(err)}, status=502)
        return web.json_response({"ok": True, "message": (text or "")[:500]})

    async def api_et2200_cmd(request: web.Request) -> web.Response:
        try:
            body = await request.json()
        except Exception:  # noqa: BLE001
            return web.json_response({"ok": False, "error": "invalid JSON"}, status=400)
        try:
            cmd = int(body.get("cmd"))
        except (TypeError, ValueError):
            cmd = 0
        if cmd not in (1, 2):
            return web.json_response({"ok": False, "error": "cmd must be 1 (reboot) or 2 (factory reset)"}, status=400)
        try:
            await addon.et2200.set("/devInfo/cmd", cmd)
        except Exception as err:  # noqa: BLE001
            return web.json_response({"ok": False, "error": str(err)}, status=400)
        addon.et2200._token = None  # noqa: SLF001
        return web.json_response({"ok": True})

    async def api_settings(request: web.Request) -> web.Response:
        try:
            body = await request.json()
        except Exception:  # noqa: BLE001
            return web.json_response({"ok": False, "error": "invalid JSON"}, status=400)
        s = addon.settings()
        for key in ("discovery_prefix", "node_prefix", "mqtt_topics"):
            if key in body and str(body[key]).strip():
                s[key] = str(body[key]).strip()
        service_keys = ("mqtt_client_host", "mqtt_client_port",
                        "mqtt_client_username", "mqtt_client_password", "mqtt_client_client_id",
                        "local_poll_enabled", "local_poll_interval",
                        "tcp_listen_enabled", "tcp_listen_port", "udp_listen_enabled", "udp_listen_port")
        before = {k: s.get(k) for k in service_keys}
        before_topics = s.get("mqtt_topics")

        def as_bool(v: Any) -> bool:
            if isinstance(v, bool):
                return v
            return str(v).strip().lower() in ("1", "true", "yes", "on")

        for key in ("local_poll_enabled", "tcp_listen_enabled", "udp_listen_enabled"):
            if key in body:
                s[key] = as_bool(body[key])
        for key in ("mqtt_client_port", "tcp_listen_port", "udp_listen_port"):
            if key in body:
                try:
                    port = int(body[key])
                except (TypeError, ValueError):
                    return web.json_response({"ok": False, "error": "%s 必須是數字" % key}, status=400)
                if not 1 <= port <= 65535:
                    return web.json_response({"ok": False, "error": "%s 需在 1~65535" % key}, status=400)
                s[key] = port
        if "local_poll_interval" in body:
            try:
                iv = float(body["local_poll_interval"])
            except (TypeError, ValueError):
                return web.json_response({"ok": False, "error": "local_poll_interval 必須是數字"}, status=400)
            if iv < 1 or iv > 3600:
                return web.json_response({"ok": False, "error": "local_poll_interval 需在 1~3600 秒"}, status=400)
            s["local_poll_interval"] = iv
        if "mqtt_client_host" in body:
            s["mqtt_client_host"] = str(body["mqtt_client_host"] or "").strip()
        if "mqtt_client_username" in body:
            s["mqtt_client_username"] = str(body["mqtt_client_username"] or "").strip()
        if "mqtt_client_client_id" in body:
            s["mqtt_client_client_id"] = str(body["mqtt_client_client_id"] or "").strip()
        if "mqtt_client_password" in body:
            v = body["mqtt_client_password"]
            if v != SECRET_MASK:  # unchanged mask -> keep the existing secret
                s["mqtt_client_password"] = str(v or "")
        addon.save_config()
        await addon.apply_services()
        out = dict(s)
        if out.get("mqtt_client_password"):
            out["mqtt_client_password"] = SECRET_MASK
        return web.json_response({"ok": True, "settings": out})

    async def api_clear(_request: web.Request) -> web.Response:
        """Clear all received-frame counters and decoded register data."""
        for k in ("frames_total", "frames_decoded", "frames_invalid", "states_published"):
            addon.stats[k] = 0
        addon.frames_log.clear()
        addon.last_values.clear()
        addon.device_log.clear()
        addon.poll_stats.update({"last_ts": 0.0, "sent": 0})
        addon._last_poll_by_dev.clear()
        addon._last_ingest = None
        addon._last_ingest_ts = 0.0
        return web.json_response({"ok": True, "stats": addon.stats})

    async def api_restart_addon(_request: web.Request) -> web.Response:
        """Restart this add-on through Supervisor (fallback: terminate self)."""
        async def _later() -> None:
            await asyncio.sleep(0.8)
            token = os.environ.get("SUPERVISOR_TOKEN") or ""
            if token:
                try:
                    import aiohttp
                    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as sess:
                        async with sess.post("http://supervisor/addons/self/restart",
                                             headers={"Authorization": "Bearer " + token}) as resp:
                            if resp.status < 400:
                                return
                except Exception:  # noqa: BLE001
                    pass
            try:
                os.kill(os.getpid(), 15)
            except Exception:  # noqa: BLE001
                pass
        asyncio.create_task(_later())
        return web.json_response({"ok": True})

    async def api_debug_modbus(request: web.Request) -> web.Response:
        """Send one raw Modbus RTU request through the ET2200 MQTT sub topics."""
        try:
            body = await request.json()
        except Exception:  # noqa: BLE001
            return web.json_response({"ok": False, "error": "invalid JSON"}, status=400)
        if "hex" in body:
            # Raw HEX input from the 調適 page: validate HEX, add/remove the
            # station byte, and append CRC when it is missing.
            txt = re.sub(r"[\s,:-]", "", str(body.get("hex") or ""))
            if not txt or not re.fullmatch(r"[0-9A-Fa-f]+", txt):
                return web.json_response({"ok": False, "error": "HEX 格式錯誤：只能輸入 0-9 A-F 與空白"}, status=400)
            if len(txt) % 2:
                return web.json_response({"ok": False, "error": "HEX 位元數需為偶數（每 byte 兩位）"}, status=400)
            data = bytes.fromhex(txt)
            if body.get("slave") not in (None, ""):
                try:
                    sl = int(body["slave"])
                except (TypeError, ValueError):
                    return web.json_response({"ok": False, "error": "slave 必須是數字"}, status=400)
                if not 1 <= sl <= 247:
                    return web.json_response({"ok": False, "error": "slave 需 1..247"}, status=400)
                if data and data[0] != sl:
                    data = bytes([sl]) + data            # auto-prepend station
                elif (len(data) > 2 and data[1] == sl and not crc_ok(data)
                      and crc_ok(data[1:])):
                    data = data[1:]                     # remove duplicated station
            if len(data) < 3:
                return web.json_response({"ok": False, "error": "HEX 長度不足（至少要有站號、功能碼與資料）"}, status=400)
            if not crc_ok(data):
                data = add_crc(data)                    # CRC missing/invalid -> append it
            req = data
        else:
            try:
                slave = int(body.get("slave"))
                fn = int(body.get("function"))
                address = int(body.get("address"))
            except (TypeError, ValueError):
                return web.json_response({"ok": False, "error": "slave / function / address 必須是數字"}, status=400)
            if not 1 <= slave <= 247 or not 0 <= address <= 65535:
                return web.json_response({"ok": False, "error": "slave 需 1..247、address 需 0..65535"}, status=400)
            req = None
        if req is None:
            try:
                if fn in (3, 4):
                    count = int(body.get("count") or body.get("value") or 1)
                    if not 1 <= count <= 125:
                        raise ValueError("讀取數量需 1..125")
                    req = build_read_request(slave, fn, address, count)
                elif fn == 6:
                    req = build_write_single(slave, address, int(body.get("value")) & 0xFFFF)
                elif fn == 16:
                    vals = body.get("values")
                    if isinstance(vals, str):
                        vals = [int(x.strip(), 0) for x in vals.split(",") if x.strip() != ""]
                    vals = [int(x) & 0xFFFF for x in (vals or [])]
                    if not 1 <= len(vals) <= 123:
                        raise ValueError("寫入值需 1..123 筆")
                    req = build_write_registers(slave, address, vals)
                else:
                    raise ValueError("僅支援功能碼 03 / 04 / 06 / 16")
            except Exception as err:  # noqa: BLE001
                return web.json_response({"ok": False, "error": str(err)}, status=400)
        topics = addon.poll_topics()
        started = time.time()
        sent = 0
        for b in addon._bridges():
            if not b.connected:
                continue
            for top in topics:
                try:
                    if b.publish(top, req, retain=False):
                        sent += 1
                except Exception:  # noqa: BLE001
                    pass
        if not sent:
            return web.json_response({"ok": False, "sent": 0, "request": req.hex().upper(),
                                      "error": "尚未送出：沒有已連線的 MQTT client，或 ET2200 沒有可用的 MQTT sub 主題（Socket 可能停用）"})
        response = None
        deadline = time.time() + 2.0
        while time.time() < deadline:
            for rec in list(addon.frames_log):
                if rec.get("ts", 0) >= started - 0.05 and rec.get("hex") != req.hex().upper():
                    response = rec
                    break
            if response:
                break
            await asyncio.sleep(0.1)
        return web.json_response({"ok": True, "request": req.hex().upper(), "sent_hex": req.hex().upper(),
                                  "sent": sent, "topics": topics, "response": response})

    async def api_device_export(_request: web.Request) -> web.Response:
        return web.json_response(addon.config)

    # Home Assistant ingress delivers paths with extra slashes
    # (e.g. ``////api/status``).  Prefix every API pattern with a regex group
    # that swallows any number of slashes, so "////api/status", "/api/status"
    # and "/api/status" all resolve to the same handler.
    def add_route(method: str, path: str, handler) -> None:
        if path == "/":
            app.router.add_route(method, "/", handler)
        else:
            app.router.add_route(method, r"/{slashes:/*}" + path.lstrip("/"), handler)

    add_route("GET", "/", index)
    add_route("GET", "/api/status", api_status)
    add_route("GET", "/api/devices", api_devices)
    add_route("GET", "/api/meta", api_meta)
    add_route("GET", "/api/frames", api_frames)
    add_route("GET", "/api/et2200", api_et2200)
    add_route("GET", "/api/config/export", api_device_export)
    add_route("POST", "/api/devices", api_device_create)
    add_route("PUT", "/api/devices/{device_id}", api_device_update)
    add_route("DELETE", "/api/devices/{device_id}", api_device_delete)
    add_route("POST", "/api/devices/{device_id}/discover", api_device_discover)
    add_route("POST", "/api/ingest", api_ingest)
    add_route("POST", "/api/settings", api_settings)
    add_route("GET", "/api/et2200/config", api_et2200_config)
    add_route("POST", "/api/et2200/set", api_et2200_set)
    add_route("POST", "/api/et2200/ping", api_et2200_ping)
    add_route("POST", "/api/et2200/upgrade", api_et2200_upgrade)
    add_route("POST", "/api/et2200/cmd", api_et2200_cmd)
    add_route("POST", "/api/debug/modbus", api_debug_modbus)
    add_route("POST", "/api/clear", api_clear)
    add_route("POST", "/api/restart", api_restart_addon)
    add_route("GET", "/{tail:.*}", index)
    return app


def load_options() -> dict[str, Any]:
    data_dir = os.environ.get("DATA_DIR", "/data")
    p = Path(data_dir) / "options.json"
    if p.exists():
        try:
            return json.loads(p.read_text("utf-8-sig"))
        except Exception as err:  # noqa: BLE001
            LOG.warning("options.json unreadable: %s", err)
    return {}


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    options = load_options()
    data_dir = os.environ.get("DATA_DIR", "/data")
    addon = Addon(options, data_dir)

    async def on_startup(a: web.Application) -> None:
        await addon.start()
        addon.loop = asyncio.get_running_loop()
        await asyncio.sleep(1.0)
        if addon._bridges():
            addon.publish_all_discovery()
        await addon.refresh_et2200()

    async def on_shutdown(a: web.Application) -> None:
        for b in list(addon._bridges()):
            try:
                b.publish(b.availability_topic, "offline", retain=True)
                b.stop()
            except Exception:  # noqa: BLE001
                pass
        if addon._refresh_task is not None:
            addon._refresh_task.cancel()
        if addon._poll_task is not None:
            addon._poll_task.cancel()
        try:
            await addon.receivers.stop()
        except Exception:  # noqa: BLE001
            pass

    app = create_app(addon)
    app.on_startup.append(on_startup)
    app.on_shutdown.append(on_shutdown)
    port = int(os.environ.get("PORT", "8099"))
    web.run_app(app, host="0.0.0.0", port=port, print=None)


if __name__ == "__main__":
    main()
