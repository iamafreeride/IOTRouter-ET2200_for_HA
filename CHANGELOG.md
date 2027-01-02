# Changelog

## 2.7.1 — 2027-01-03
- Converted requested controls to sliding switches: device view mode (detailed/simple), global polling and per-device polling on each device card, MQTT client connection mode, MQTT server enable, TCP server enable, UDP server enable.
- Add-on device: MQTT 伺服器 啟用狀態 is now a switch (was select); added MQTT 客戶端 select (手動/自動) controlling mqtt_mode. Manufacturer is sent as blank. Device name has a Rename button in the add-on card (persisted via addon_device_name and republished through MQTT Discovery).
- Logs page: record level all/error/off, category + level filters and visible filtered count. add_log respects record level (warn/error for "error").
- Removed overview blocks: ET2200 serial heartbeat, ET2200 sockets, recent raw frames. Overview Socket row still shows 尚未連線 while ET2200 Web is offline.
- TCP and UDP cards now use consistent structure/instructions (enable slider, listening port, host, default mapping, reset); MQTT server/MQTT client/commissioning/device helper texts cleaned up. Stale settings-page wording removed.
- Log control category added and MQTT control log messages recorded in English-friendly format.

## 2.7.0 — 2027-01-03
- Removed the configurable Discovery settings UI and the Settings page. Identity is fixed to discovery prefix `homeassistant` / node prefix `ET2200`; ET2200 Web device state topics are now exactly `ET2200/<device_id>` (retained, no `/state` suffix). Legacy `et2200_for_ha` availability is cleared; old `/state` topics are cleared on device removal.
- Added a non-deletable built-in `ET2200 Add-on` device (shown read-only in RS485 devices, also created in HA via MQTT Discovery) with:
  - sensors: ET2200 狀態, 已接收 RTU 幀, 成功解碼次數, MQTT 客戶端 主機, MQTT 客戶端 端口, MQTT 客戶端 Client ID, MQTT 伺服器 端口, TCP 伺服器 端口, UDP 伺服器 端口;
  - controls: TCP/UDP伺服器啟用狀態 switches (ON/OFF) and MQTT伺服器啟用狀態 select (手動=off / 自動=on).
  State is published as retained JSON on `ET2200/addon/state`; commands go to `ET2200/addon/tcp_enabled/set`, `ET2200/addon/udp_enabled/set`, `ET2200/addon/mqtt_server_mode/set`. MQTT client Client ID configuration is now actually honored by the client and reported to the sensor.
- Overview: ET2200 資料出口（Socket） shows 尚未連線 whenever ET2200 Web/cache is offline.
- Commissioning page: removed ET2200 串口參數 editor (the native UART page remains the only place to change serial settings).

## 2.6.7 — 2027-01-02
- Polling and commissioning requests now go only to the built-in MQTT server client that matched. They are no longer mirrored to the HA MQTT broker when an ET2200 is connected locally; this removes the 8-byte binary Modbus requests that MQTT Explorer showed as garbled messages on ET2200/.../sub/0. Broker publishing remains only as a fallback when no local MQTT-server client is subscribed.
- Built-in MQTT server default/host/container port changed to 18889 (old defaults 1884/11884 migrate automatically). Web UI direct host port remains 18099.
- Add-on config now publishes ports in the order Web UI (8099→18099) → TCP (19000) → UDP (19001/udp) → MQTT (18889), with matching descriptions and internal defaults. UDP was added to the add-on network port mapping.
- Verified Discovery settings are effective (node_prefix=ET2200 produces ET2200/.../state topics and matching Discovery configs under homeassistant), so the Settings page is kept.
- While any client is connected to the built-in MQTT server, polling never falls back to the HA broker even before that client has sent SUBSCRIBE; this closes the short reconnect window where raw requests could leak to MQTT Explorer.
- When the built-in MQTT server is enabled (`mqtt_server_enabled`), raw poll/commission requests are never published to the HA broker at all, including temporary zero-client windows during receiver restarts.

## 2.6.4 — 2027-01-02
- Action buttons "Connect ET2200", "Refresh" and "Clear" moved to a toolbar directly below the navigation row. The ET2200 button is now state-aware: it shows "ET2200連線" when disconnected and "ET2200斷開連線" when connected; clicking while connected manually disconnects the ET2200 Web session (clears the token and cached snapshot, logs it).
- Built-in MQTT server default port changed from 1884 to high port 11884; add-on port mapping is now host 11884→container 11884 (TCP 19000 remains). Existing saved old default 1884 is migrated to 11884 on startup.
- UDP receiver controls moved from Settings to the MQTT/TCP page (with their own Save button and status); Settings now only holds Discovery prefix / Node prefix / MQTT topic. Removed the SHT30 negative-temperature sign-mode note from Settings.
- Polling now prefers live subscriptions from clients connected to the built-in MQTT server; stale topics from a previous ET2200 Web snapshot are no longer also polled.

## 2.6.3 — 2027-01-02
- ET2200 Web is now manually connected from the add-on Web UI (top navigation "Connect ET2200"); all background HTTP login/refresh/retry loops were removed. The old auto-reconnect interval setting was retired to stop disturbing ET2200's short-lived Web session. Configuration tabs show a manual-connect placeholder until connected.
- Renamed the MQTT page to MQTT/TCP and added two independent built-in listeners:
  - MQTT server (MQTT 3.1.1; default port 1884, optional username/password, client subscriptions kept in memory). ET2200 can publish raw Modbus RTU bytes directly; add-on decodes them and forwards HA Discovery/state using the existing MQTT client.
  - TCP server (default port 19000; existing raw RTU receiver, now exposed and managed on the MQTT/TCP page with active-connection counts).
  - Add-on config maps host 1884→container 1884 and host 19000→container 19000.
- Local polling/debug commands now also route to ET2200 clients subscribed on the built-in MQTT server (in addition to the existing broker path). TCP server accepts raw RTU frames; built-in UDP receiver remains under Settings.
- English translations cover the new MQTT/TCP UI, server status and server log messages.
- Polling with a local MQTT-server client chooses one poll subscription per ET2200 (prefer /sub/0), preventing duplicate requests from both sub0/sub1 subscriptions.
- Duplicate-frame suppression now remembers a short history of raw hex frames per source. ET2200 replies published to both pub0 and pub1 (sometimes delayed by ~0.8 s) are decoded/logged/published to HA only once; the window scales with poll interval (0.5–2 s).

## 2.5.0 — 2027-01-01
- Device manual ordering now requires pressing "Edit arrangement" first, like the overview: cards/handles are not draggable in normal mode, editing is only enabled in manual sort mode, and "Done arranging" ends edit mode. Manual order still persists.
- Settings: added "ET2200 auto-reconnect interval while disconnected" (seconds, decimal allowed; default 30 s). The ET2200 refresh loop now retries at this interval after a failed/disconnected check, while a healthy connection keeps the normal 30 s refresh. The setting is validated and saved via Settings.
- English language: expanded UI translations to cover page headings, help text, table headers, status labels and dynamic counts across all tabs; fixed translated text-node caching when dynamic text changes; dynamic log/status lines and mixed text translations added. Top navigation remains fully translated.

## 2.4.0 — 2027-01-01
- RS485 simple view is now a square-card grid with a selectable 2/3/4 cards per row (persisted); cards show only image, device name, and enabled entity values.
- Manual device sorting is drag-and-drop (same interaction model as the overview), including in the simple grid; arrow buttons removed, previous manual order still remembered.
- Recent frames now has a rolling buffer configurable from 30 to 1000 records (default 120), plus a "record unparsed frames only" option; stored frames display in a scrollable window. The result filter for unparsed frames is retained.
- Polling settings now include a round interval (default 10 s): after the last slave in a round, the next round starts after this interval; per-slave timeout remains in place. Fewer decimal seconds allowed for timeout/interval.
- All second-based inputs throughout the UI (poll timeout/interval, heartbeat cycles, IO reporting cycle, DO hold/turn, Logic outTime, MQTT KeepAlive) accept decimal steps.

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




