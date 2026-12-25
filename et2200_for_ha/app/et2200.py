"""Minimal async client for the IOTRouter ET2200 web API.

The ET2200 web UI authenticates with ``POST /api/login {"user","passwd"}`` and
returns a token which is sent as the ``x-token`` header on every
``POST /api/data`` request.
"""
from __future__ import annotations

import logging
import time
from typing import Any

import aiohttp

_LOGGER = logging.getLogger(__name__)

#: Sentinel returned instead of a secret (any key named ``passwd``).  The web
#: UI only ever receives this mask, never the real password.  When a save sends
#: the mask back unchanged the server restores the real (current) value.
SECRET_MASK = "********"


def mask_secrets(obj: Any) -> Any:
    """Deep-copy ``obj`` replacing every non-empty ``passwd`` value with a mask."""
    if isinstance(obj, dict):
        out: dict[str, Any] = {}
        for k, v in obj.items():
            if k == "passwd":
                out[k] = SECRET_MASK if v else ""
            else:
                out[k] = mask_secrets(v)
        return out
    if isinstance(obj, list):
        return [mask_secrets(x) for x in obj]
    return obj


def restore_secrets(data: Any, current: Any) -> Any:
    """Inverse of :func:`mask_secrets` for a set payload.

    A ``passwd`` field still equal to the mask means "unchanged" -> take the
    current value from the gateway.  Any other value (including empty string)
    is used as supplied by the user.
    """
    if isinstance(data, dict):
        cur = current if isinstance(current, dict) else {}
        out: dict[str, Any] = {}
        for k, v in data.items():
            if k == "passwd":
                out[k] = cur.get(k, "") if v == SECRET_MASK else v
            elif isinstance(v, (dict, list)) and isinstance(cur.get(k), (dict, list)):
                out[k] = restore_secrets(v, cur.get(k))
            else:
                out[k] = v
        return out
    if isinstance(data, list) and isinstance(current, list):
        return [restore_secrets(v, current[i]) if i < len(current) else v for i, v in enumerate(data)]
    return data


class ET2200Error(Exception):
    pass


class ET2200Client:
    def __init__(self, host: str, username: str = "admin", password: str = "",
                 timeout: float = 8.0) -> None:
        host = (host or "").strip()
        if host and not host.startswith("http"):
            host = "http://" + host
        self.base = host.rstrip("/")
        self.username = username
        self.password = password
        self.timeout = timeout
        self._token: str | None = None

    async def _post(self, path: str, payload: dict[str, Any], token_header: str | None) -> dict[str, Any]:
        headers = {"Content-Type": "application/json"}
        if token_header is not None:
            headers["x-token"] = token_header
        url = self.base + path
        timeout = aiohttp.ClientTimeout(total=self.timeout)
        async with aiohttp.ClientSession(timeout=timeout) as sess:
            async with sess.post(url, json=payload, headers=headers) as resp:
                if resp.status != 200:
                    raise ET2200Error("HTTP %s from %s" % (resp.status, path))
                try:
                    return await resp.json(content_type=None)
                except Exception as err:  # noqa: BLE001
                    raise ET2200Error("invalid JSON from %s: %s" % (path, err)) from err

    async def login(self) -> str:
        res = await self._post("/api/login", {"user": self.username, "passwd": self.password}, "xxxxxxxxxx")
        if res.get("code") != 200:
            raise ET2200Error("login failed: %s" % res.get("message", res.get("code")))
        token = (res.get("data") or {}).get("token")
        if not token:
            raise ET2200Error("login response without token")
        self._token = token
        return token

    async def data(self, path: str) -> Any:
        """Return the inner ``data`` payload of a get_req message."""
        if not self.base:
            raise ET2200Error("ET2200 host is not configured")
        if not self._token:
            await self.login()
        payload = {
            "msgType": "get_req",
            "msgId": str(time.time_ns() // 1000),
            "msgPath": path,
        }
        res = await self._post("/api/data", payload, self._token)
        if res.get("code") in (401, 402, 403):
            await self.login()
            res = await self._post("/api/data", payload, self._token)
        if res.get("code") != 200:
            raise ET2200Error("data %s failed: %s" % (path, res.get("message", res.get("code"))))
        body = res.get("data") or {}
        return body.get("data")

    # ------------------------------------------------------------------
    async def device_info(self) -> dict[str, Any]:
        return await self.data("/devInfo") or {}

    async def uart_base(self) -> dict[str, Any]:
        return await self.data("/uartInfo/base") or {}

    async def uart_heartbeat(self) -> list[dict[str, Any]]:
        data = await self.data("/uartInfo/hbt") or []
        return data if isinstance(data, list) else []

    async def wifi(self) -> dict[str, Any]:
        return await self.data("/wifiInfo") or {}

    async def eth(self) -> dict[str, Any]:
        return await self.data("/ethInfo") or {}

    async def net(self) -> dict[str, Any]:
        return await self.data("/netInfo") or {}

    async def sockets(self) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for i in range(4):
            try:
                d = await self.data("/socketInfo/%d" % i)
                d = dict(d or {})
                d["index"] = i
                out.append(d)
            except Exception:  # noqa: BLE001 - optional outlet
                continue
        return out

    async def io_counts(self) -> dict[str, int]:
        counts: dict[str, int] = {}
        for key, path in (("di", "/diInfo/base"), ("do", "/doInfo/base"),
                          ("ai", "/aiInfo/base"), ("ao", "/aoInfo/base")):
            try:
                d = await self.data(path) or {}
                counts[key] = int(d.get("num", 0))
            except Exception:  # noqa: BLE001
                counts[key] = 0
        return counts

    # ------------------------------------------------------------------
    # Full configuration (all ET2200 web pages) - used by the config UI
    # ------------------------------------------------------------------
    async def set(self, path: str, data: Any) -> Any:
        """Send a set_req for one ET2200 config path."""
        if not self._token:
            await self.login()
        payload = {
            "msgType": "set_req",
            "msgId": str(time.time_ns() // 1000),
            "msgPath": path,
            "data": data,
        }
        res = await self._post("/api/data", payload, self._token)
        if res.get("code") in (401, 402, 403):
            await self.login()
            res = await self._post("/api/data", payload, self._token)
        if res.get("code") != 200:
            raise ET2200Error("set %s failed: %s" % (path, res.get("message", res.get("code"))))
        return res.get("data")

    async def ping(self, addr: str) -> str:
        res = await self.data("/pingInfo/" + addr)
        if isinstance(res, dict):
            return str(res.get("result", ""))
        return str(res)

    async def upgrade(self, content: bytes) -> str:
        """Upload a firmware .bin to the ET2200 (/api/upgrade, octet-stream)."""
        if not self._token:
            await self.login()
        url = self.base + "/api/upgrade"
        timeout = aiohttp.ClientTimeout(total=120)
        headers = {"Content-Type": "application/octet-stream", "x-token": self._token}
        async with aiohttp.ClientSession(timeout=timeout) as sess:
            async with sess.post(url, data=content, headers=headers) as resp:
                text = await resp.text()
                if resp.status != 200:
                    raise ET2200Error("upgrade failed: HTTP %s %s" % (resp.status, text[:200]))
                return text

    @staticmethod
    def _as_list(value: Any) -> list[Any]:
        """Object endpoints return {"0": {...}, "1": {...}} - turn into a list."""
        if isinstance(value, list):
            return value
        if isinstance(value, dict):
            def keyfn(k: str):
                try:
                    return int(k)
                except (TypeError, ValueError):
                    return 9999
            return [value[k] for k in sorted(value.keys(), key=keyfn)]
        return []

    async def full_config(self) -> dict[str, Any]:
        """Collect every configurable page from the ET2200 web API."""
        out: dict[str, Any] = {"ok": True, "data": {}, "errors": []}

        async def get(path: str, default: Any = None) -> Any:
            try:
                return await self.data(path)
            except Exception as err:  # noqa: BLE001
                out["errors"].append("%s: %s" % (path, err))
                return default

        d = out["data"]
        d["dev"] = await get("/devInfo", {})
        d["eth"] = await get("/ethInfo", {})
        d["wifi"] = await get("/wifiInfo", {})
        d["net"] = await get("/netInfo", {})
        d["uart"] = await get("/uartInfo/base", {})
        d["hbt"] = self._as_list(await get("/uartInfo/hbt", []))
        for key, path in (("di", "/diInfo/base"), ("do", "/doInfo/base"),
                          ("ai", "/aiInfo/base"), ("ao", "/aoInfo/base")):
            d[key] = await get(path, {})
            d[key + "_objects"] = self._as_list(await get("/%sInfo/object" % key, []))
        d["logic"] = self._as_list(await get("/logicInfo", []))
        sockets = []
        groups = []
        for i in range(4):
            s = await get("/socketInfo/%d" % i)
            if isinstance(s, dict):
                s = dict(s)
                s["index"] = i
                sockets.append(s)
            g = await get("/socketGroupInfo/%d" % i)
            if isinstance(g, dict) and g:
                g = dict(g)
                g["index"] = i
                groups.append(g)
        d["sockets"] = sockets
        d["groups"] = groups
        out["ok"] = len(out["errors"]) == 0
        return out

    async def snapshot(self) -> dict[str, Any]:
        """One call to collect the gateway dashboard data."""
        info: dict[str, Any] = {"ok": False, "error": None}
        try:
            info["device"] = await self.device_info()
            info["uart"] = await self.uart_base()
            info["heartbeat"] = await self.uart_heartbeat()
            info["sockets"] = await self.sockets()
            info["wifi"] = await self.wifi()
            info["eth"] = await self.eth()
            info["net"] = await self.net()
            info["io"] = await self.io_counts()
            info["ok"] = True
        except Exception as err:  # noqa: BLE001
            _LOGGER.warning("ET2200 snapshot failed: %s", err)
            info["error"] = str(err)
        info["host"] = self.base
        return info
