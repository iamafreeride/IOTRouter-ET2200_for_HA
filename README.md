# IOTRouter ET2200 for Home Assistant — V1.03

**Languages / 語言**

- [繁體中文](README.zh-TW.md)
- [English](README.en.md)

This Home Assistant add-on talks to the IOTRouter ET2200 gateway, maps RS485 Modbus RTU
registers to Home Assistant sensor entities via MQTT Discovery, and includes a full web
configuration port for the ET2200, per-device local polling, a commissioning (HEX) page,
a data-clearing button and a dark/light theme with language selection.

---

## 快速總覽（繁體中文）

- ET2200 閘道設定：網路介面、WiFi、串口、心跳、IO、Socket、IO 邏輯、系統。
- RS485 裝置與寄存器對應；透過 MQTT Discovery 自動產生 HA 實體。
- 發送實體資料回退為 **v0.4.0 的方式**：add-on 自動向 Supervisor 取得 HA Mosquitto broker，訂閱 ET2200 並發佈 Discovery／狀態（不需在網頁設定本機 MQTT）。
- 每台裝置可選擇本機輪詢、輪詢秒數與要輪詢的寄存器；不需 ET2200 串口心跳。
- 另有選用的 TCP (19000) / UDP (19001) 接收。
- 最近寄存器資料自動捲動視窗（最新在下）、調適頁 HEX 指令送出與回報視窗。
- 右上角：深／淺色主題切換；繁體中文／简体中文／English。
- 完整說明：[README.zh-TW.md](README.zh-TW.md)

## Quick overview (English)

- Full ET2200 web configuration port: network, Wi-Fi, UART, heartbeat, IO, sockets,
  IO logic and system tools.
- RS485 device and register mapping that publishes Home Assistant entities through MQTT Discovery.
- Entity publishing is reverted to the **v0.4.0 method**: the add-on automatically obtains the HA Mosquitto broker from the Supervisor and publishes Discovery/state (no local MQTT settings needed).
- Per-device local polling: enable, interval in seconds and the registers to poll.
  No ET2200 serial heartbeat needed.
- Optional built-in TCP (19000) / UDP (19001) RTU receivers.
- Scrolling “latest register data” window per device (newest at the bottom), a commissioning
  page for raw HEX Modbus requests, and a clear-data button.
- Top-right dark/light theme toggle and language selector (繁體中文 / 简体中文 / English).
- Full documentation: [README.en.md](README.en.md)

---

**Important / 重要**：RS485 is physically connected to the ET2200 only. The ET2200 must have at
least one enabled Socket (MQTT recommended) for its data to leave the device; the add-on does
not change the ET2200 socket configuration. / RS485 只接在 ET2200 上，ET2200 至少要有一條
啟用的 Socket（建議 MQTT）資料才出得來；add-on 不會更改 ET2200 的 Socket 設定。

Add-on icon/logo: official IOTRouter logo from the official IOTRouter Yuque organisation page.
