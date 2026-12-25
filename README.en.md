# IOTRouter ET2200 for Home Assistant — V1.0.2 (V1.02) (English)

[繁體中文](README.zh-TW.md) ｜ [Language index](README.md)

This add-on manages the **IOTRouter ET2200** RS485 / Modbus gateway, decodes RS485 device
registers, and creates / updates Home Assistant sensor entities through **MQTT Discovery**.

---

## Features

### ET2200 gateway configuration

- **Network**: base (route priority, DNS), Ethernet, Wi-Fi AP / client, advanced Ping.
- **UART**: baud rate, data bits, stop bits, parity, inter-frame gap; 8 serial heartbeat
  (polling command) slots.
- **IO**: DI / DO / AI / AO settings.
- **Sockets (outlets 0–3)**: TCP / UDP / MQTT settings.
- **IO logic** (8 rules) and **System** (info, firmware update, device password, system commands).
- **Restart add-on** button on the System page restarts this add-on.
- The add-on **never changes the ET2200 socket configuration automatically**; it only reads it
  (to learn pub / sub topics).

### RS485 devices and register maps

- Multiple RS485 devices identified by **slave address** (1–247), each with its own register map.
- Per-register settings: address, function code (01–04), data type
  (uint16 / int16 / uint32 / int32 / float32 / float64 / bool), scale, offset, precision,
  unit, device_class, state_class, word order, sign mode.
- SHT30 negative-temperature rule (register ≥10000 → `−(v−10000)×scale`).
- Decoding tries start-address candidates in order: device start address → learned from
  heartbeat → smallest register address → 0, keeping the candidate that decodes the most
  values. Unsolicited data and heartbeat-off setups still decode.

### Receive paths

1. **Through Home Assistant's MQTT integration (no MQTT client in the add-on)**
   - The add-on **contains no MQTT client** and does not connect to any MQTT broker directly.
   - It subscribes to the ET2200 pub topics (default `ET2200/+/+/pub/#`, editable in
     **Settings → Discovery settings**) via the Home Assistant WebSocket API, and publishes
     Discovery / state through the HA `mqtt.publish` service. HA's MQTT integration owns the
     broker connection (the MQTT integration must be configured in HA).
   - Therefore the ET2200 MQTT socket must point to the **same broker that HA's MQTT integration uses**.
2. **Built-in TCP / UDP receiver** (optional)
   - Toggle on the Settings tab; defaults: TCP `19000/tcp`, UDP `19001/udp`.
   - Handles fragmented / coalesced TCP, CRC resync and ASCII-HEX datagrams as fallback.
3. **Per-device local polling**
   - In **RS485 devices → Edit / registers**:
     - **Local polling**: Yes / No
     - **Poll interval (s)**: 1–3600
     - **Registers to poll**: manually enter register keys or addresses (e.g. `temperature` or `0,1`), comma-separated; blank = all enabled registers
   - The add-on builds Modbus RTU read requests and publishes them to the ET2200's **sub**
     topic through HA's `mqtt.publish`. ET2200 forwards them to RS485 and replies on the
     **pub** topic, which is decoded here.
   - **No ET2200 serial heartbeat configuration is required.**

> **Important limitation**: RS485 is wired to the ET2200 UART only. The ET2200 must have
> **at least one enabled Socket (MQTT recommended)** to send RS485 data anywhere. With all
> sockets disabled, no external program (including this add-on) can obtain RS485 data.
> The overview shows a red warning when every socket is off.

### Overview and device views

- **Recent raw frames** can be expanded / collapsed and stay that way across the 4-second refresh.
- Each RS485 device card has a **“Latest register data (auto-scroll)”** window beside it:
  time, register values, raw HEX and source; the last 30 entries are kept and
  **the newest entry is at the bottom**. It scrolls to the bottom on every refresh.
- **Clear** button at the far right of the tab bar resets received-frame counters, decode
  counters, recent frames, live values and every device's register history (HA entities and
  discovery are not removed).

### Commissioning (調適)

- Choosing an existing RS485 device fills the input with the **current slave ID (2-digit HEX)
  followed by a space**. Type the register bytes as HEX (e.g. `04 00 00 00 02`).
- On **Send** the add-on validates HEX, adds the slave ID when missing, removes a duplicated
  slave ID, and appends the CRC when it is missing / invalid. The normalized HEX actually sent
  is shown.
- The **Send / response window below only shows replies received after pressing Send**
  (time, HEX, source).
- Also available: change a device's slave ID in the local definition, and a quick editor for
  ET2200 UART settings (baud rate, data bits, stop bits, parity, inter-frame gap).

### Theme and language

- Top-right **🌙 / ☀️** button toggles **light / dark** theme.
- Top-right language selector: **繁體中文, 简体中文, English**.
- Preferences are stored in browser `localStorage`.
- Translation covers the main interface strings; some longer help paragraphs or dynamic
  messages may still appear in Chinese.

---

## Installation

1. Home Assistant → **Settings → Apps → App store**.
2. Top-right **⋮ → Repositories**, add the URL of this GitHub repository.
3. Find **IOTRouter ET2200 for HA** → Install → Start → open the “ET2200” sidebar panel.

### Add-on options (Configuration)

| Option | Meaning |
|---|---|
| `et2200_host` | ET2200 IP (e.g. `192.168.11.106`) |
| `et2200_username` | ET2200 web login user |
| `et2200_password` | ET2200 web login password |
| `discovery_prefix` | Home Assistant MQTT Discovery prefix, default `homeassistant` |
| `node_prefix` | State topic prefix, default `et2200_for_ha` |

TCP/UDP receivers and per-device polling are configured in the add-on web UI; the add-on has no
MQTT client and uses HA's own MQTT integration. No site-specific credentials are stored in the repository.

### Network ports

| Port | Purpose |
|---|---|
| `8099/tcp` | add-on web UI (ingress; optional host mapping `18099`) |
| `19000/tcp` | optional TCP RTU receiver |
| `19001/udp` | optional UDP RTU receiver |

---

## Data flow concept

```
SHT30 (RS485) ── ET2200 UART ── ET2200 Socket (MQTT / TCP / UDP)
                                        │
                 add-on: receive → decode → MQTT Discovery + state → Home Assistant
                 add-on local poll: MQTT client → ET2200 sub topic → RS485 → reply → pub topic
```

- The add-on's MQTT connection (automatic) and the ET2200 socket MQTT connection are two different clients;
  point them at the **same broker**.
- If ET2200 uses an MQTT outlet: set its broker address to the same MQTT broker that HA uses.
- To use the built-in TCP/UDP receivers: set an ET2200 socket to TCP/UDP pointing at the HA host
  and the matching port (TCP 19000, UDP 19001).

---

## Development and tests

```bash
python -m unittest discover -s tests
```

Dependencies: see `et2200_for_ha/app/requirements.txt`.

## UI controls

- Right end of the tab bar: **Refresh** re-reads the ET2200 and all connection states; **Clear** clears received-frame/decode counters and register history.
- Discovery prefix / Node prefix are synchronised with the add-on Configuration (YAML options): loaded from YAML at start-up and written back to add-on options when saved in the web UI.

## License and icon

MIT License, see [LICENSE](LICENSE).

Icon / logo: official IOTRouter logo, from the [official IOTRouter Yuque organisation page](https://iotrouter.yuque.com/r/organizations/homepage).
