"""TCP / UDP raw RTU frame receivers for the ET2200 network sockets.

The ET2200 「網路連線」 socket outlets can be configured as TCP or UDP and
pointed at one of the add-on's listener ports.  The data arrives as a raw
Modbus RTU byte stream (binary, CRC included) - sometimes split or coalesced -
so complete frames have to be extracted from the stream first.
"""
from __future__ import annotations

import asyncio
import logging
from typing import Any

from rtu import crc_ok

LOG = logging.getLogger("et2200_for_ha.receivers")


def extract_frames(buf: bytearray) -> list[bytes]:
    """Take complete, CRC-valid RTU response frames off the front of *buf*.

    ``buf`` is modified in place (consumed).  Garbage bytes or a bad CRC cause
    a one-byte resynchronisation step.  Supported response functions: 01, 02,
    03, 04 and the Modbus exception form (function | 0x80).
    """
    frames: list[bytes] = []
    while len(buf) >= 2:
        need = None
        fn = buf[1]
        if fn & 0x80:
            need = 5
        elif fn in (1, 2, 3, 4) and len(buf) >= 3:
            need = 5 + buf[2]
        if need is not None and len(buf) >= need and crc_ok(bytes(buf[:need])):
            frames.append(bytes(buf[:need]))
            del buf[:need]
            continue
        # Invalid or incomplete at offset 0: look for the next complete,
        # CRC-valid frame further in the buffer (resynchronise after garbage).
        found = None
        for i in range(1, len(buf) - 1):
            f = buf[i + 1]
            if f & 0x80:
                nd = 5
            elif f in (1, 2, 3, 4) and i + 2 < len(buf):
                nd = 5 + buf[i + 2]
            else:
                continue
            if len(buf) - i >= nd and crc_ok(bytes(buf[i:i + nd])):
                found = i
                break
        if found is not None:
            del buf[:found]
            continue
        # No complete frame found - keep only a possible partial frame suffix
        # (earliest offset whose remaining bytes could be a frame prefix).
        keep_from = len(buf)
        for i in range(len(buf) - 2, -1, -1):
            f = buf[i + 1]
            if f & 0x80:
                nd = 5
            elif f in (1, 2, 3, 4):
                nd = 5 + buf[i + 2] if i + 2 < len(buf) else 10 ** 6
            else:
                continue
            if len(buf) - i < nd:
                keep_from = i
        del buf[:keep_from]
        break
    return frames


class _UdpProtocol(asyncio.DatagramProtocol):
    def __init__(self, owner: "Receivers") -> None:
        self.owner = owner

    def connection_made(self, transport) -> None:  # noqa: ANN001
        self.transport = transport

    def datagram_received(self, data: bytes, addr) -> None:  # noqa: ANN001
        self.owner._udp_data(data, addr)

    def error_received(self, exc) -> None:  # noqa: ANN001
        self.owner.udp["last_error"] = str(exc)


class Receivers:
    """Owns the optional built-in TCP and UDP RTU listeners."""

    def __init__(self, addon) -> None:  # noqa: ANN001
        self.addon = addon
        self.tcp: dict[str, Any] = {"enabled": False, "port": 0, "running": False,
                                    "connections": 0, "frames": 0, "last_error": None}
        self.udp: dict[str, Any] = {"enabled": False, "port": 0, "running": False,
                                    "frames": 0, "last_error": None}
        self._server: asyncio.AbstractServer | None = None
        self._writers: set = set()
        self._udp_transport = None

    # ------------------------------------------------------------------
    async def apply(self, tcp_enabled: bool, tcp_port: int,
                    udp_enabled: bool, udp_port: int) -> None:
        await self.stop()
        self.tcp.update({"enabled": bool(tcp_enabled), "port": int(tcp_port), "running": False,
                         "connections": 0, "frames": 0, "last_error": None})
        self.udp.update({"enabled": bool(udp_enabled), "port": int(udp_port), "running": False,
                         "frames": 0, "last_error": None})
        if tcp_enabled:
            try:
                self._server = await asyncio.start_server(self._tcp_client, "0.0.0.0", int(tcp_port))
                self.tcp["running"] = True
                LOG.info("TCP RTU receiver listening on 0.0.0.0:%s", tcp_port)
            except Exception as err:  # noqa: BLE001
                self.tcp["last_error"] = str(err)
                LOG.error("TCP receiver could not listen on %s: %s", tcp_port, err)
        if udp_enabled:
            try:
                loop = asyncio.get_running_loop()
                transport, _proto = await loop.create_datagram_endpoint(
                    lambda: _UdpProtocol(self), local_addr=("0.0.0.0", int(udp_port)))
                self._udp_transport = transport
                self.udp["running"] = True
                LOG.info("UDP RTU receiver listening on 0.0.0.0:%s", udp_port)
            except Exception as err:  # noqa: BLE001
                self.udp["last_error"] = str(err)
                LOG.error("UDP receiver could not listen on %s: %s", udp_port, err)

    async def stop(self) -> None:
        server = self._server
        self._server = None
        if server is not None:
            try:
                server.close()
                await server.wait_closed()
            except Exception:  # noqa: BLE001
                pass
        for w in list(self._writers):
            try:
                w.close()
            except Exception:  # noqa: BLE001
                pass
        self._writers.clear()
        if self._udp_transport is not None:
            try:
                self._udp_transport.close()
            except Exception:  # noqa: BLE001
                pass
            self._udp_transport = None
        self.tcp["running"] = False
        self.udp["running"] = False

    def status(self) -> dict[str, Any]:
        return {"tcp": dict(self.tcp), "udp": dict(self.udp)}

    # ------------------------------------------------------------------
    async def _tcp_client(self, reader: asyncio.StreamReader,
                          writer: asyncio.StreamWriter) -> None:
        peer = writer.get_extra_info("peername")
        ip = peer[0] if isinstance(peer, (tuple, list)) and peer else "?"
        self.tcp["connections"] += 1
        self._writers.add(writer)
        buf = bytearray()
        try:
            while True:
                data = await reader.read(4096)
                if not data:
                    break
                buf.extend(data)
                for frame in extract_frames(buf):
                    self.tcp["frames"] += 1
                    self.addon.handle_frame(frame, "tcp", "tcp:%s" % ip)
        except asyncio.CancelledError:
            raise
        except (ConnectionError, OSError):
            # normal client disconnect (e.g. Windows WinError 64 on peer close)
            pass
        except Exception as err:  # noqa: BLE001
            self.tcp["last_error"] = str(err)
            LOG.warning("TCP receiver connection %s error: %s", ip, err)
        finally:
            self._writers.discard(writer)
            try:
                writer.close()
            except Exception:  # noqa: BLE001
                pass

    def _udp_data(self, data: bytes, addr) -> None:  # noqa: ANN001
        ip = addr[0] if isinstance(addr, (tuple, list)) and addr else "?"
        buf = bytearray(data)
        frames = extract_frames(buf)
        if not frames:
            # ASCII-hex payload or malformed frame -> let handle_frame report it
            self.udp["frames"] += 1
            self.addon.handle_frame(data, "udp", "udp:%s" % ip)
            return
        for fr in frames:
            self.udp["frames"] += 1
            self.addon.handle_frame(fr, "udp", "udp:%s" % ip)
