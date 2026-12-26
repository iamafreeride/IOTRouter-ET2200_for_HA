# Changelog

## 1.0.5 — 2026-12-27
- MQTT availability topic now follows the configured Node prefix (`<node_prefix>/status`) instead of
  the hard-coded `et2200_for_ha/status`.
- When a non-default Node prefix is used, the old retained `et2200_for_ha/status` message is
  actively cleared (empty retained payload) after connecting.
- Ignore ET2200 sub-topic echoes (outgoing polling requests) so they are no longer counted as
  invalid received frames.

## 1.0.4 — 2026-12-25
- Restored the v1.0-style **MQTT web settings page**: choose **Auto-search Supervisor MQTT** or
  **Manual broker settings**; exactly one connection is started.
- Overview "MQTT / Home Assistant Discovery": shows only the active MQTT Broker connection data
  (no version label, no duplicate broker rows).
- Removed from add-on Configuration (YAML): mqtt_host, mqtt_port, mqtt_username, mqtt_password,
  discovery_prefix, node_prefix, and the built-in TCP/UDP receiver port entries. All are
  configured in the web UI only.

## 1.0.3 — 2026-12-25
- **Reverted entity publishing to the v0.4.0 method**: restored the paho MQTT bridge and the
  automatic Supervisor MQTT discovery (`services/mqtt`, then add-on options fallback) that
  publishes Home Assistant Discovery/state and receives ET2200 frames.
- Removed the v1.0.2 HA WebSocket MQTT bridge.
- No local MQTT settings UI: the broker is automatic, as in v0.4.0.

## 1.0.2 — 2026-12-25
- **Removed the add-on's MQTT client completely**: no paho-mqtt, no broker connections, no MQTT summary rows.
  The add-on now uses Home Assistant's own MQTT integration through the HA WebSocket API
  (`mqtt/subscribe`) and the `mqtt.publish` service.
- Discovery prefix / Node prefix are synced with add-on YAML options (loaded from YAML at start,
  written back to add-on options when saved on the web).
- Added a **Refresh** button next to Clear that reloads the ET2200 snapshot and connection state.
- New-device editor: removed placeholder suggestions and preset values.
- Device polling register field now accepts manually entered register keys **or addresses**.
- Version 1.0.2 (V1.02).

## 1.0.1 — 2026-12-25
- Removed the local-MQTT settings page and its enable/disable switch. The add-on now connects to
  the MQTT broker automatically again (saved connection settings → Supervisor MQTT service →
  add-on options), so decoded RS485 data and HA Discovery/state are always published without a UI switch.
- Added the official IOTRouter add-on icon (`icon.png`, `logo.png`).
- Added automatic MQTT clients for the brokers used by enabled ET2200 MQTT sockets (address + credentials read from the socket configuration). Enabling a socket is enough to receive/decode RS485 data again — no local MQTT UI setting is involved.
- Documentation: local-MQTT page/switch description removed; automatic MQTT behaviour documented.

## 1.0.0 — 2026-12-25

First public **V1.0** release. (New repository, new history.)

### ET2200 web configuration port
- Network / Ethernet / Wi-Fi / UART / serial heartbeat / IO / Sockets / IO logic / System pages.
- Firmware upload, device password change, reboot ET2200, factory reset and **Restart add-on**.
- The add-on reads the ET2200 socket configuration for pub / sub topics but never modifies it.

### RS485 registers and MQTT
- Multiple RS485 devices with custom register maps: function codes 01–04, all supported data
  types, scale / offset / precision / unit / device_class / state_class / word order / sign mode.
- Start-address candidates (device start address → heartbeat-learned → smallest register
  address → 0), so unsolicited data and heartbeat-off setups decode.
- One configurable **MQTT client** (enable Yes/No, host, port, username, password, Client ID,
  subscribe topics). **No means no MQTT connection**; automatic Supervisor/local HA MQTT
  discovery was removed.
- Publishes Home Assistant MQTT Discovery and sensor state values through that client.
- Optional built-in TCP (19000/tcp) and UDP (19001/udp) RTU receivers with CRC resync.

### Per-device local polling
- Local polling switch, poll interval (1–3600 s) and polled register keys are configured
  **inside each RS485 device**.
- The add-on builds Modbus RTU read requests and publishes them to the ET2200 MQTT **sub**
  topic; replies on the pub topics are decoded. No ET2200 serial heartbeat is needed.
- Requires at least one enabled ET2200 Socket as the physical RS485 data outlet.

### Device views and data tools
- Scrolling **Latest register data (auto-scroll)** window beside each device; newest data is
  placed **at the bottom** (last 30 entries).
- Expand/collapse button for recent raw frames; state persists over the 4 s refresh.
- Expand/collapse state of the register table persists over the 4 s refresh.
- **Clear** button at the far right of the tab bar clears received-frame counters, decode
  counters, recent frames, live values and per-device register history.
- **Commissioning** page: selecting a device fills its slave ID (HEX) plus a space; HEX is
  validated, station added/deduplicated and CRC appended automatically; the send/response
  window only shows replies received after pressing Send.

### UI
- Dark / light theme toggle and language selector (繁體中文 / 简体中文 / English) at the top right.
