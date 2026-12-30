# Changelog

## 2.0.0 — 2026-12-31
- Full Rust rewrite of the add-on backend: axum + tokio HTTP server, reqwest ET2200 client,
  rumqttc MQTT bridge, RTU/CRC decoding, TCP/UDP receivers, per-device local polling.
- Web UI preserved (embedded static HTML) with the same HTTP API and HA ingress support.
- Same add-on options and data paths as v1.0.5; existing config/devices were verified on the test HA.

