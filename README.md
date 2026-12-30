# IOTRouter ET2200 for HA — Rust rewrite (v2.0.0) — TEST

This is the **test repository** for the Rust rewrite of the IOTRouter ET2200 for Home
Assistant add-on. It targets the same Home Assistant test server and the same add-on slug
(`et2200_for_ha`) as the Python v1.0.5 add-on.

- Backend: Rust (axum + tokio + reqwest + rumqttc)
- Frontend: original `static/index.html` embedded into the binary
- Version: 2.0.0

Once this test repository is verified working, the old repository is renamed to an archive
name and this repository is renamed to `IOTRouter-ET2200_for_HA`.
