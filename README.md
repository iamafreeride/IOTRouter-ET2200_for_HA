# IOTRouter ET2200 for Home Assistant — Rust backend v2.6.7

[繁體中文 / English below]

This Home Assistant add-on talks to the IOTRouter ET2200 RS485/Modbus gateway,
decodes Modbus RTU replies and publishes Home Assistant MQTT Discovery entities.

**v2.6.7 is a full Rust rewrite of the backend** (the web UI is unchanged):

- Rust + `axum` + `tokio` web server (single static binary; UI embedded)
- `reqwest` client for the ET2200 HTTP configuration API
- `rumqttc` MQTT client (auto Supervisor MQTT or manual broker, one active)
- Modbus RTU CRC / request / decode ported from the Python version
- TCP/UDP RTU receivers, per-device local polling, Discovery/state publishing

The add-on slug is `et2200_for_ha`; configuration options: `et2200_host`,
`et2200_username`, `et2200_password`. All other settings (MQTT mode, prefixes,
TCP/UDP receivers) are in the web UI.

---

## 繁體中文

本 add-on 連線 IOTRouter ET2200 RS485/Modbus 閘道，解碼 Modbus RTU 回覆並透過
Home Assistant MQTT Discovery 建立感測器實體。

**v2.6.7 為後端完整 Rust 重寫**（網頁 UI 不變）：`axum`/`tokio` 網頁伺服器、
`reqwest` ET2200 API client、`rumqttc` MQTT client，以及移植自 Python 版本的
Modbus RTU 編解碼。支援 MQTT 自動搜尋／手動設定、每台裝置本機輪詢、TCP/UDP 接收。

Add-on 設定僅保留 `et2200_host`、`et2200_username`、`et2200_password`；MQTT、
Discovery prefix、Node prefix、TCP/UDP 接收都只在網頁設定。



