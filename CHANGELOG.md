# Changelog

## 2.3.0 — 2027-01-01
- RS485 and MQTT local settings: Export / Import as text (JSON) through a text modal (copy, download, file picker; validation and confirm on import).
- Polling: per-device poll interval removed. Device editors only toggle local polling; the RS485 page now holds global poll enable + timeout (seconds) beside "Add RS485 device". Polling is sequential by slave ID; replies advance to the next device, timeouts skip to the next device.
- Device images: upload an image file (stored as data URL) or supply an HTTP(S) image URL; preview in editor and show on device cards.
- RS485 page: manual order (↑/↓, remembered) and auto sorting by slave ID / ID / name / manufacturer / model with direction toggle; filter by polling enabled/disabled; Detailed / Simple view (Simple = image, entity values, Edit only).
- Device ID is editable in the editor; duplicate IDs are rejected on both client and server for create/update, and renaming migrates discovery topics and local values/logs.
- Test / live data: recent frames result filter adds "Unable to parse" (plus All / Parsed).

## 2.2.0 — 2027-01-01
- Beautified the top navigation Refresh / Clear buttons (pill gradient buttons with icons and hover states).
- RS485 device "latest register data" is a live view again and is always updated regardless of frame-record settings; only the recent-frame log is filtered.
- Recent frames: record filter is now a left-side panel with collapsible device area and search by device name / slave ID; checkboxes support filtered lists without losing hidden selections.
- Added a "日誌" (System log) page: records add-on start, ET2200 / MQTT / network connect and disconnect events with timestamps, persisted in `system_log.json` (latest 500 entries; clearable).
- Sockets: removed the read-only "群組配置" block; each socket form now has a "預設" button (with confirmation) that loads the hardware default MQTT / connection settings from the ET2200 socket group config.

## 2.1.0 — 2026-12-31
- Overview: "自訂排列" edit mode with drag-and-drop and up/down buttons; order saved in browser localStorage.
- Overview: heartbeat, sockets and recent raw frames are collapsible; collapse state saved.
- RS485 devices: latest-register-data panel gets a collapse toggle (state saved); removed "(自動捲動)" wording.
- Commissioning/Test pages: removed examples and default/placeholder HEX values; inputs start blank.
- Test page: removed live-values card.
- Recent frames: collapsible (state saved), record settings list with enable switch and per-RS485-device recording checkboxes; unknown slaves seen in frames are listed as "(未設定)". Backend filters frame/device logs accordingly.

## 2.0.0 — 2026-12-31
- Full Rust rewrite of the add-on backend: axum + tokio HTTP server, reqwest ET2200 client,
  rumqttc MQTT bridge, RTU/CRC decoding, TCP/UDP receivers, per-device local polling.
- Web UI preserved (embedded static HTML) with the same HTTP API and HA ingress support.
- Same add-on options and data paths as v1.0.5; existing config/devices were verified on the test HA.




