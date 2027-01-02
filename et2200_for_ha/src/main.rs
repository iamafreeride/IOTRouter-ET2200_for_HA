//! IOTRouter ET2200 for Home Assistant - Rust backend (v2.0.0).
mod et2200;
mod rtu;

use axum::extract::{Multipart, Path as AxPath, Query, State as AxState};
use axum::http::{StatusCode, Uri};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post, put};
use axum::{Json, Router};
use et2200::{mask_secrets, restore_secrets, ET2200Client, SECRET_MASK};
use regex::Regex;
use axum::ServiceExt as AxumServiceExt;
use rumqttc::{AsyncClient, Event, LastWill, MqttOptions, Packet, QoS};
use serde_json::{json, Map, Value};
use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::task::AbortHandle;

const VERSION: &str = "2.7.1";
const TYPE_CHOICES: [&str; 7] = ["uint16", "int16", "uint32", "int32", "float32", "float64", "bool"];
const DEVICE_CLASSES: [&str; 23] = ["", "temperature", "humidity", "pressure", "dew_point", "moisture", "illuminance",
    "co2", "voltage", "current", "power", "energy", "apparent_power", "frequency", "battery", "pm10", "pm25",
    "aqi", "distance", "speed", "weight", "ph", "tvoc"];
const STATE_CLASSES: [&str; 4] = ["", "measurement", "total", "total_increasing"];

fn now_ts() -> f64 { SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs_f64()).unwrap_or(0.0) }

fn jstr(v: Option<&Value>) -> String {
    match v { Some(Value::String(s)) => s.clone(), Some(Value::Null) | None => String::new(), Some(o) => o.to_string() }
}
fn jint(v: Option<&Value>) -> Option<i64> {
    match v {
        Some(Value::Number(n)) => n.as_i64().or_else(|| n.as_f64().map(|f| f as i64)),
        Some(Value::String(s)) => s.trim().parse::<i64>().ok().or_else(|| s.trim().parse::<f64>().ok().map(|f| f as i64)),
        _ => None,
    }
}
fn jf(v: Option<&Value>) -> Option<f64> {
    match v { Some(Value::Number(n)) => n.as_f64(), Some(Value::String(s)) => s.trim().parse::<f64>().ok(), _ => None }
}
fn jbool(v: Option<&Value>, default: bool) -> bool {
    match v { Some(Value::Bool(b)) => *b, Some(Value::String(s)) => matches!(s.to_lowercase().as_str(), "1"|"true"|"yes"|"on"), Some(Value::Number(n)) => n.as_i64().unwrap_or(0) != 0, None | Some(Value::Null) => default, _ => default }
}
fn is_enabled(v: &Value) -> bool { v.get("enabled").map(|x| x.as_bool().unwrap_or(true)).unwrap_or(true) }
fn ensure_obj(v: &mut Value) -> &mut Map<String, Value> {
    if !v.is_object() { *v = json!({}); }
    v.as_object_mut().unwrap()
}
fn json_i(v: &Value, key: &str) -> i64 { jint(v.get(key)).unwrap_or(0) }

fn decode_hex(s: &str) -> Option<Vec<u8>> {
    let t = s.trim();
    if t.len() % 2 != 0 || t.is_empty() { return None; }
    if !t.chars().all(|c| c.is_ascii_hexdigit()) { return None; }
    let mut out = Vec::with_capacity(t.len() / 2);
    let bytes = t.as_bytes();
    for i in (0..t.len()).step_by(2) {
        let hi = (bytes[i] as char).to_digit(16)?; let lo = (bytes[i + 1] as char).to_digit(16)?;
        out.push(((hi << 4) | lo) as u8);
    }
    Some(out)
}
fn hex_upper(b: &[u8]) -> String { b.iter().map(|x| format!("{:02X}", x)).collect() }

fn parse_hex_payload(payload: &[u8]) -> Vec<u8> {
    if payload.is_empty() { return vec![]; }
    let text = String::from_utf8_lossy(payload).trim().to_string();
    if text.starts_with('{') {
        if let Ok(Value::Object(m)) = serde_json::from_str::<Value>(&text) {
            for k in ["hex", "data", "payload", "raw", "frame"] {
                if let Some(Value::String(s)) = m.get(k) { if !s.is_empty() { return parse_hex_payload(s.as_bytes()); } }
            }
        }
    }
    let mut t = text.clone();
    if t.to_lowercase().starts_with("0x") { t = t[2..].to_string(); }
    if t.len() >= 8 && t.len() % 2 == 0 && t.chars().all(|c| c.is_ascii_hexdigit()) {
        if let Some(b) = decode_hex(&t) { return b; }
    }
    payload.to_vec()
}


// ---- Minimal built-in MQTT 3.1.1 broker helpers (for ET2200 local server) ----
fn mqtt_encode_remaining(mut n: usize, out: &mut Vec<u8>) {
    loop {
        let mut b = (n % 128) as u8;
        n /= 128;
        if n > 0 { b |= 0x80; }
        out.push(b);
        if n == 0 { break; }
    }
}
fn mqtt_packet(first: u8, body: &[u8]) -> Vec<u8> {
    let mut p = vec![first];
    mqtt_encode_remaining(body.len(), &mut p);
    p.extend_from_slice(body);
    p
}
fn mqtt_write_str(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as u16).to_be_bytes());
    out.extend_from_slice(s.as_bytes());
}
fn mqtt_publish_packet(topic: &str, payload: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    mqtt_write_str(&mut body, topic);
    body.extend_from_slice(payload);
    mqtt_packet(0x30, &body)
}
fn mqtt_take_packet(buf: &mut Vec<u8>) -> Option<(u8, Vec<u8>)> {
    if buf.len() < 2 { return None; }
    let first = buf[0];
    let mut mult: usize = 1;
    let mut rem: usize = 0;
    let mut idx = 1usize;
    loop {
        if idx >= buf.len() { return None; }
        let b = buf[idx];
        rem += ((b & 0x7F) as usize) * mult;
        idx += 1;
        if b & 0x80 == 0 { break; }
        mult *= 128;
        if idx > 5 || rem > 4_000_000 { return None; }
    }
    let total = idx + rem;
    if buf.len() < total { return None; }
    let body = buf[idx..total].to_vec();
    buf.drain(..total);
    Some((first, body))
}
fn mqtt_read_str(body: &[u8], pos: &mut usize) -> Option<String> {
    if *pos + 2 > body.len() { return None; }
    let n = u16::from_be_bytes([body[*pos], body[*pos + 1]]) as usize;
    *pos += 2;
    if *pos + n > body.len() { return None; }
    let s = String::from_utf8_lossy(&body[*pos..*pos + n]).to_string();
    *pos += n;
    Some(s)
}
fn parse_mqtt_connect(body: &[u8]) -> Option<(String, String, String)> {
    let mut pos = 0usize;
    let _proto = mqtt_read_str(body, &mut pos)?;
    let _level = *body.get(pos)?; pos += 1;
    let flags = *body.get(pos)?; pos += 1;
    if pos + 2 > body.len() { return None; }
    pos += 2;
    let client_id = mqtt_read_str(body, &mut pos)?;
    if flags & 0x04 != 0 { let _ = mqtt_read_str(body, &mut pos)?; let _ = mqtt_read_str(body, &mut pos)?; }
    let mut username = String::new();
    let mut password = String::new();
    if flags & 0x80 != 0 { username = mqtt_read_str(body, &mut pos)?; }
    if flags & 0x40 != 0 { password = mqtt_read_str(body, &mut pos)?; }
    Some((client_id, username, password))
}
fn mqtt_topic_matches(filter: &str, topic: &str) -> bool {
    let fs: Vec<&str> = filter.split('/').collect();
    let ts: Vec<&str> = topic.split('/').collect();
    for i in 0..fs.len() {
        if fs[i] == "#" { return true; }
        if i >= ts.len() { return false; }
        if fs[i] != "+" && fs[i] != ts[i] { return false; }
    }
    fs.len() == ts.len()
}

fn build_discovery(device: &Value, reg: &Value, settings: &Value) -> (String, Value) {
    let prefix = { let s = jstr(settings.get("discovery_prefix")); if s.is_empty() { "homeassistant".into() } else { s } };
    let node = { let s = jstr(settings.get("node_prefix")); if s.is_empty() { "et2200_for_ha".into() } else { s } };
    let did = jstr(device.get("id"));
    let key = jstr(reg.get("key"));
    let uid = format!("{}_{}_{}", node, did, key);
    let state_topic = format!("{}/{}", node, did);
    let avail = format!("{}/status", node);
    let mut config = Map::new();
    let name = { let s = jstr(reg.get("name")); if s.is_empty() { key.clone() } else { s } };
    config.insert("name".into(), json!(name));
    config.insert("has_entity_name".into(), json!(true));
    config.insert("unique_id".into(), json!(uid));
    config.insert("state_topic".into(), json!(state_topic));
    config.insert("value_template".into(), json!(format!("{{{{ value_json.{} }}}}", key)));
    config.insert("availability".into(), json!([{"topic": avail, "payload_available": "online", "payload_not_available": "offline"}]));
    let manuf = { let s = jstr(device.get("manufacturer")); if s.is_empty() { "IOTRouter ET2200".into() } else { s } };
    let model = { let s = jstr(device.get("model")); if s.is_empty() { "RS485 device".into() } else { s } };
    let dname = jstr(device.get("name")); let dname = if dname.is_empty() { did.clone() } else { dname };
    config.insert("device".into(), json!({
        "identifiers": [format!("{}_{}", node, did)], "name": dname, "manufacturer": manuf, "model": model
    }));
    let unit = jstr(reg.get("unit")); if !unit.trim().is_empty() { config.insert("unit_of_measurement".into(), json!(unit.trim())); }
    let dc = jstr(reg.get("device_class")); if !dc.trim().is_empty() { config.insert("device_class".into(), json!(dc.trim())); }
    let sc = jstr(reg.get("state_class")); if !sc.trim().is_empty() { config.insert("state_class".into(), json!(sc.trim())); }
    if let Some(p) = reg.get("precision") { if !p.is_null() && p.as_str() != Some("") {
        if let Some(pv) = jint(Some(p)) { config.insert("suggested_display_precision".into(), json!(pv)); }
    }}
    if dc == "enum" {
        let opts = jstr(reg.get("options"));
        if !opts.is_empty() {
            let arr: Vec<Value> = opts.split(',').map(|x| x.trim()).filter(|x| !x.is_empty()).map(|x| json!(x)).collect();
            if !arr.is_empty() { config.insert("options".into(), Value::Array(arr)); }
        }
    }
    (format!("{}/sensor/{}/{}/config", prefix, did, key), Value::Object(config))
}

fn validate_device(device: &Value) -> Result<(), String> {
    if !device.is_object() { return Err("device must be an object".into()); }
    let id = jstr(device.get("id"));
    let re_id = Regex::new(r"^[a-z0-9_]{2,32}$").unwrap();
    if !re_id.is_match(&id) { return Err("id must match [a-z0-9_]{2,32} (lowercase ascii / digits / underscore)".into()); }
    let name = jstr(device.get("name"));
    if name.trim().is_empty() { return Err("name is required".into()); }
    let slave = match device.get("slave_id") { None => 1, Some(v) => jint(Some(v)).ok_or("slave_id must be a number")? };
    if !(1..=247).contains(&slave) { return Err("slave_id must be 1..247".into()); }
    if let Some(Value::Array(regs)) = device.get("registers") {
        let re_key = Regex::new(r"^[a-z][a-z0-9_]{0,31}$").unwrap();
        for reg in regs {
            let key = jstr(reg.get("key"));
            if !re_key.is_match(&key) { return Err(format!("register key '{}' invalid: use lowercase ascii letters, digits, underscore (start with letter)", key)); }
            let addr = jint(reg.get("address")).ok_or_else(|| format!("register {}: address must be a number", key))?;
            if !(0..=65535).contains(&addr) { return Err(format!("register {}: address out of range", key)); }
            let f = jint(reg.get("function")).or_else(|| if reg.get("function").is_none() { Some(4) } else { None }).ok_or_else(|| format!("register {}: function must be a number", key))?;
            if !(1..=4).contains(&f) { return Err(format!("register {}: function must be 1..4", key)); }
            let dt = { let s = jstr(reg.get("type")).to_lowercase(); if s.is_empty() { "uint16".into() } else { s } };
            if rtu::type_words(&dt).is_none() { return Err(format!("register {}: unsupported type {}", key, dt)); }
            for fld in ["scale", "offset"] {
                if let Some(v) = reg.get(fld) { if !v.is_null() && v.as_str() != Some("") {
                    if jf(Some(v)).is_none() { return Err(format!("register {}: {} must be numeric", key, fld)); }
                }}
            }
        }
    }
    if let Some(img) = device.get("image") {
        if !img.is_null() {
            let s = img.as_str().ok_or("image must be a text URL or data URL")?;
            if s.len() > 2_000_000 { return Err("image is too large (max 2 MB encoded)".into()); }
            if !s.is_empty() && !(s.starts_with("data:image/") || s.starts_with("http://") || s.starts_with("https://")) {
                return Err("image must be a data:image/... URL, http(s) URL, or empty".into());
            }
        }
    }
    Ok(())
}

fn parse_bool_body(v: &Value) -> bool {
    match v { Value::Bool(b) => *b, Value::Number(n) => n.as_i64().unwrap_or(0) != 0, Value::String(s) => matches!(s.trim().to_lowercase().as_str(), "1"|"true"|"yes"|"on"), _ => false }
}

fn default_settings() -> Value {
    json!({
        "discovery_prefix": "homeassistant", "node_prefix": "ET2200",
        "mqtt_mode": "auto", "mqtt_client_host": "", "mqtt_client_port": 1883,
        "mqtt_client_username": "", "mqtt_client_password": "", "mqtt_client_client_id": "",
        "mqtt_topics": "ET2200/+/+/pub/#, ET2200/+/+/pub/+",
        "tcp_listen_enabled": false, "tcp_listen_port": 19000,
        "udp_listen_enabled": true, "udp_listen_port": 19001,
        "mqtt_server_enabled": false, "mqtt_server_port": 18889,
        "mqtt_server_username": "", "mqtt_server_password": "",
        "frame_record_enabled": true, "frame_record_exclude_slaves": [],
        "frame_log_limit": 120, "frame_record_only_unparsed": false,
        "poll_enabled": true, "poll_timeout": 3, "poll_interval": 10,
        "addon_device_name": "ET2200 Add-on", "log_record_level": "all"
    })
}

fn read_json_file(path: &PathBuf) -> Option<Value> {
    let t = std::fs::read_to_string(path).ok()?;
    let t = t.trim_start_matches('\u{feff}');
    serde_json::from_str::<Value>(t).ok()
}

struct State {
    config: Value,
    published: Value,
    et_cache: Value,
    et_cache_ts: f64,
    start_map: HashMap<String, i64>,
    heartbeat: Value,
    stats: Stats,
    last_values: Value,
    frames_log: VecDeque<Value>,
    device_log: HashMap<String, VecDeque<Value>>,
    poll_stats: Value,
    last_poll: HashMap<String, f64>,
    recent_ingest: VecDeque<(String, String, Instant)>,
    system_log: VecDeque<Value>,
    et_last_ok: Option<bool>,
    net_online: Option<bool>,
    poll_cursor: Option<String>,
    poll_pending: Option<Value>,
    poll_next_round: f64,
}

#[derive(Clone, serde::Serialize)]
struct Stats { frames_total: u64, frames_decoded: u64, frames_invalid: u64, states_published: u64, discovery_published: u64 }
impl Default for Stats { fn default() -> Self { Self { frames_total: 0, frames_decoded: 0, frames_invalid: 0, states_published: 0, discovery_published: 0 } } }

fn addon_state_values(stats: &Stats, s: &Value, info: &Value, mh: &str, mp: u16) -> Value {
    let host = if mh.is_empty() { jstr(s.get("mqtt_client_host")) } else { mh.to_string() };
    let port = if mp == 0 { jint(s.get("mqtt_client_port")).unwrap_or(1883) as u16 } else { mp };
    let addon_name = { let n = jstr(s.get("addon_device_name")); if n.trim().is_empty() { "ET2200 Add-on".to_string() } else { n } };
    let client_mode = if jstr(s.get("mqtt_mode")) == "manual" { "manual" } else { "auto" };
    json!({
        "rtu_frames_total": stats.frames_total,
        "decoded_frames": stats.frames_decoded,
        "addon_device_name": addon_name,
        "mqtt_client_host": host,
        "mqtt_client_port": port,
        "mqtt_client_client_id": jstr(info.get("client_id")),
        "mqtt_client_mode": client_mode,
        "mqtt_server_port": jint(s.get("mqtt_server_port")).unwrap_or(18889),
        "tcp_server_port": jint(s.get("tcp_listen_port")).unwrap_or(19000),
        "udp_server_port": jint(s.get("udp_listen_port")).unwrap_or(19001),
        "tcp_enabled": jbool(s.get("tcp_listen_enabled"), false),
        "udp_enabled": jbool(s.get("udp_listen_enabled"), true),
        "mqtt_server_enabled": jbool(s.get("mqtt_server_enabled"), false)
    })
}

#[derive(Clone)]
struct RecvInfo { enabled: bool, port: u16, running: bool, connections: u64, active: u64, frames: u64, last_error: Option<String> }
impl Default for RecvInfo { fn default() -> Self { Self { enabled: false, port: 0, running: false, connections: 0, active: 0, frames: 0, last_error: None } } }
#[derive(Default)]
struct Receivers { tcp: RecvInfo, udp: RecvInfo, mqtt: RecvInfo, tasks: Vec<AbortHandle> }

struct LocalMqttClient {
    tx: tokio::sync::mpsc::UnboundedSender<Vec<u8>>,
    subscriptions: Vec<String>,
    client_id: String,
    username: String,
    remote: String,
    connected_at: f64,
}
#[derive(Default)]
struct LocalMqttState { next_id: u64, clients: HashMap<u64, LocalMqttClient> }


async fn handle_local_mqtt_connection(app: Arc<App>, sock: tokio::net::TcpStream, peer: std::net::SocketAddr) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (mut reader, mut writer) = sock.into_split();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();
    let writer_task = tokio::spawn(async move {
        while let Some(data) = rx.recv().await {
            if writer.write_all(&data).await.is_err() { break; }
        }
    });
    let uid = { let mut lm = app.local_mqtt.lock().unwrap(); lm.next_id += 1; lm.next_id };
    let auth_user = jstr(app.settings().get("mqtt_server_username"));
    let auth_pass = jstr(app.settings().get("mqtt_server_password"));
    let mut buf: Vec<u8> = Vec::new();
    let mut tmp = [0u8; 4096];
    let mut registered = false;
    let mut client_label = String::new();
    let mut close = false;
    while !close {
        let n = match reader.read(&mut tmp).await { Ok(0) | Err(_) => break, Ok(n) => n };
        buf.extend_from_slice(&tmp[..n]);
        while let Some((first, body)) = mqtt_take_packet(&mut buf) {
            let ptype = first >> 4;
            match ptype {
                1 => {
                    let Some((client_id, username, password)) = parse_mqtt_connect(&body) else { close = true; break; };
                    let ok = (auth_user.is_empty() || username == auth_user) && (auth_pass.is_empty() || password == auth_pass);
                    if !ok {
                        let _ = tx.send(vec![0x20, 0x02, 0x00, 0x05]);
                        app.add_log("mqtt", "warn", &format!("MQTT 伺服器拒絕用戶端 {}（帳號或密碼錯誤，來自 {}）", client_id, peer.ip()));
                        tokio::time::sleep(Duration::from_millis(150)).await;
                        close = true; break;
                    }
                    let cid = if client_id.trim().is_empty() { format!("client-{}", uid) } else { client_id.clone() };
                    { let mut lm = app.local_mqtt.lock().unwrap(); lm.clients.insert(uid, LocalMqttClient { tx: tx.clone(), subscriptions: Vec::new(), client_id: cid.clone(), username: username.clone(), remote: peer.ip().to_string(), connected_at: now_ts() }); }
                    let active = app.local_mqtt.lock().unwrap().clients.len() as u64;
                    { let mut r = app.receivers.lock().unwrap(); r.mqtt.connections += 1; r.mqtt.active = active; }
                    registered = true; client_label = cid;
                    let _ = tx.send(vec![0x20, 0x02, 0x00, 0x00]);
                    app.add_log("mqtt", "info", &format!("MQTT 伺服器：用戶端 {} 已連線（{}）", client_label, peer.ip()));
                }
                3 => {
                    if !registered { close = true; break; }
                    let qos = (first >> 1) & 0x03;
                    let mut pos = 0usize;
                    let Some(topic) = mqtt_read_str(&body, &mut pos) else { continue; };
                    if qos > 0 {
                        if pos + 2 > body.len() { continue; }
                        let pid = u16::from_be_bytes([body[pos], body[pos+1]]); pos += 2;
                        if qos == 1 { let _ = tx.send(mqtt_packet(0x40, &pid.to_be_bytes())); }
                        else { let _ = tx.send(mqtt_packet(0x50, &pid.to_be_bytes())); }
                    }
                    let payload = &body[pos..];
                    { let mut r = app.receivers.lock().unwrap(); r.mqtt.frames += 1; }
                    app.ingest_payload(payload, "mqtt-srv", &topic);
                }
                8 => {
                    if !registered || body.len() < 2 { close = true; break; }
                    let pid = u16::from_be_bytes([body[0], body[1]]);
                    let mut pos = 2usize;
                    let mut subs: Vec<String> = Vec::new();
                    let mut granted: Vec<u8> = Vec::new();
                    while pos < body.len() {
                        let Some(f) = mqtt_read_str(&body, &mut pos) else { break; };
                        if pos >= body.len() { break; }
                        let q = body[pos]; pos += 1;
                        granted.push(if q > 0 { 1 } else { 0 });
                        if !subs.contains(&f) { subs.push(f); }
                    }
                    { let mut lm = app.local_mqtt.lock().unwrap(); if let Some(c) = lm.clients.get_mut(&uid) { for s in &subs { if !c.subscriptions.contains(s) { c.subscriptions.push(s.clone()); } } } }
                    let mut b = pid.to_be_bytes().to_vec(); b.extend_from_slice(&granted);
                    let _ = tx.send(mqtt_packet(0x90, &b));
                }
                10 => {
                    if !registered || body.len() < 2 { close = true; break; }
                    let pid = u16::from_be_bytes([body[0], body[1]]);
                    let mut pos = 2usize; let mut subs: Vec<String> = Vec::new();
                    while pos < body.len() { let Some(f) = mqtt_read_str(&body, &mut pos) else { break; }; subs.push(f); }
                    { let mut lm = app.local_mqtt.lock().unwrap(); if let Some(c) = lm.clients.get_mut(&uid) { c.subscriptions.retain(|s| !subs.contains(s)); } }
                    let _ = tx.send(mqtt_packet(0xB0, &pid.to_be_bytes()));
                }
                12 => { let _ = tx.send(vec![0xD0, 0x00]); }
                14 => { close = true; break; }
                _ => {}
            }
        }
    }
    if registered {
        { let mut lm = app.local_mqtt.lock().unwrap(); lm.clients.remove(&uid); }
        let active = app.local_mqtt.lock().unwrap().clients.len() as u64;
        { let mut r = app.receivers.lock().unwrap(); r.mqtt.active = active; }
        app.add_log("mqtt", "info", &format!("MQTT 伺服器：用戶端 {} 已斷線", client_label));
    }
    drop(tx);
    writer_task.abort();
    let _ = writer_task.await;
}


#[derive(Clone)]
struct MqttHandle {
    client: AsyncClient,
    connected: Arc<AtomicBool>,
    last_error: Arc<Mutex<Option<String>>>,
    availability: String,
    host: String, port: u16, username: String,
    abort: AbortHandle,
}

struct App {
    options: Value,
    data_dir: PathBuf,
    state: Mutex<State>,
    mqtt: Mutex<Option<MqttHandle>>,
    mqtt_info: Mutex<Value>,
    addon_last_state: Mutex<String>,
    discovery_debug: Mutex<Value>,
    receivers: Mutex<Receivers>,
    local_mqtt: Mutex<LocalMqttState>,
    et2200: ET2200Client,
    started: f64,
}

fn sorted_keys_obj(m: &Map<String, Value>) -> Vec<(String, Value)> {
    let mut v: Vec<(String, Value)> = m.iter().map(|(k, x)| (k.clone(), x.clone())).collect();
    v.sort_by(|a, b| a.0.cmp(&b.0)); v
}

impl App {
    fn new(options: Value, data_dir: PathBuf) -> Arc<Self> {
        let _ = std::fs::create_dir_all(&data_dir);
        let config_path = data_dir.join("config.json");
        let mut config = read_json_file(&config_path).unwrap_or_else(|| json!({}));
        if !config.is_object() { config = json!({}); }
        {
            let cfg = config.as_object_mut().unwrap();
            let s = cfg.entry("settings").or_insert_with(|| json!({}));
            if !s.is_object() { *s = json!({}); }
            if let Some(m) = s.as_object_mut() {
                for k in m.keys().filter(|k| k.starts_with("builtin_mqtt_")).cloned().collect::<Vec<_>>() { m.remove(&k); }
                for k in ["mqtt_client_enabled", "local_poll_enabled", "local_poll_interval", "et_reconnect_interval"] { m.remove(k); }
            }
            let defs = default_settings();
            for (k, v) in defs.as_object().unwrap() {
                if !s.as_object().unwrap().contains_key(k) { s[k] = v.clone(); }
            }
            if !matches!(s.get("mqtt_mode").and_then(|v| v.as_str()), Some("auto") | Some("manual")) { s["mqtt_mode"] = json!("auto"); }
            // v2.7.0: fixed identity / discovery prefix. The configurable
            // Discovery settings UI is removed; every state topic is ET2200/...
            s["discovery_prefix"] = json!("homeassistant");
            s["node_prefix"] = json!("ET2200");
            // v2.6.5 moves the built-in MQTT server default to high port 18889.
            // Migrate the old defaults only; keep a user's custom port.
            if matches!(jint(s.get("mqtt_server_port")), Some(1884) | Some(11884)) { s["mqtt_server_port"] = json!(18889); }
            let d = cfg.entry("devices").or_insert_with(|| json!([]));
            if !d.is_array() { *d = json!([]); }
            if let Some(arr) = d.as_array_mut() {
                for dev in arr.iter_mut() {
                    let dm = ensure_obj(dev);
                    if !dm.contains_key("local_poll") { dm.insert("local_poll".into(), json!(true)); }
                    dm.remove("poll_interval");
                    if !dm.contains_key("poll_registers") { dm.insert("poll_registers".into(), json!([])); }
                }
            }
        }
        let published = read_json_file(&data_dir.join("published.json")).unwrap_or_else(|| json!({}));
        let host = jstr(options.get("et2200_host"));
        let username = { let u = jstr(options.get("et2200_username")); if u.is_empty() { "admin".into() } else { u } };
        let password = jstr(options.get("et2200_password"));
        let et2200 = ET2200Client::new(&host, &username, &password);
        let saved_logs = read_json_file(&data_dir.join("system_log.json")).unwrap_or_else(|| json!([]));
        let mut system_log: VecDeque<Value> = saved_logs.as_array().map(|a| a.iter().cloned().collect()).unwrap_or_default();
        if system_log.len() > 500 { system_log.truncate(500); }
        let app = Arc::new(App {
            options, data_dir, et2200, started: now_ts(),
            state: Mutex::new(State {
                config, published, et_cache: json!({"ok": false, "error": "not fetched yet"}), et_cache_ts: 0.0,
                start_map: HashMap::new(), heartbeat: json!([]), stats: Stats::default(), last_values: json!({}),
                frames_log: VecDeque::new(), device_log: HashMap::new(),
                poll_stats: json!({"last_ts": 0.0, "sent": 0, "requests": 0, "topics": []}),
                last_poll: HashMap::new(), recent_ingest: VecDeque::new(),
                system_log, et_last_ok: None, net_online: None,
                poll_cursor: None, poll_pending: None, poll_next_round: 0.0,
            }),
            mqtt: Mutex::new(None), mqtt_info: Mutex::new(json!({"host": "", "port": 1883, "username": "", "topics": [], "last_error": null})),
            addon_last_state: Mutex::new(String::new()),
            discovery_debug: Mutex::new(json!({})), receivers: Mutex::new(Receivers::default()), local_mqtt: Mutex::new(LocalMqttState::default()),
        });
        app.add_log("system", "info", &format!("add-on 已啟動（v{}）", VERSION));
        app
    }

    fn add_log(&self, category: &str, level: &str, message: &str) {
        let entry = json!({"ts": now_ts(), "category": category, "level": level, "message": message});
        let logs: Vec<Value>;
        {
            let mut st = self.state.lock().unwrap();
            let mode = st.config.get("settings").and_then(|s| s.get("log_record_level")).and_then(|v| v.as_str()).unwrap_or("all").to_string();
            let record = match mode.as_str() {
                "off" => false,
                "error" => matches!(level, "warn" | "error"),
                _ => true,
            };
            if !record { return; }
            st.system_log.push_front(entry);
            while st.system_log.len() > 500 { st.system_log.pop_back(); }
            logs = st.system_log.iter().cloned().collect();
        }
        if let Ok(s) = serde_json::to_string(&logs) { let _ = std::fs::write(self.data_dir.join("system_log.json"), s); }
    }

    fn save_config(&self) {
        let cfg = { self.state.lock().unwrap().config.clone() };
        let tmp = self.data_dir.join("config.tmp");
        if let Ok(s) = serde_json::to_string_pretty(&cfg) { let _ = std::fs::write(&tmp, s); let _ = std::fs::rename(&tmp, self.data_dir.join("config.json")); }
    }
    fn save_published(&self) {
        let pubv = { self.state.lock().unwrap().published.clone() };
        if let Ok(s) = serde_json::to_string(&pubv) { let _ = std::fs::write(self.data_dir.join("published.json"), s); }
    }
    fn settings(&self) -> Value { self.state.lock().unwrap().config.get("settings").cloned().unwrap_or_else(|| json!({})) }
    fn setting_str(&self, k: &str) -> String { jstr(self.settings().get(k)) }
    fn mqtt_topics(&self) -> Vec<String> {
        let raw = { let v = self.setting_str("mqtt_topics"); if v.is_empty() { "ET2200/+/+/pub/#".into() } else { v } };
        raw.split(',').map(|x| x.trim().to_string()).filter(|x| !x.is_empty()).collect()
    }

    // ---------------------------------------------------------------- MQTT publishing
    fn mqtt_connected(&self) -> bool { self.mqtt.lock().unwrap().as_ref().map(|h| h.connected.load(Ordering::Relaxed)).unwrap_or(false) }
    fn mqtt_handle(&self) -> Option<MqttHandle> { self.mqtt.lock().unwrap().clone() }
    fn mqtt_publish_bytes(&self, topic: &str, payload: Vec<u8>, retain: bool) -> bool {
        let h = self.mqtt_handle();
        match h { Some(h) if h.connected.load(Ordering::Relaxed) => h.client.try_publish(topic.to_string(), QoS::AtMostOnce, retain, payload).is_ok(), _ => false }
    }
    fn mqtt_publish_json(&self, topic: &str, value: &Value, retain: bool) -> bool {
        let s = match value { Value::String(x) => x.clone(), other => serde_json::to_string(other).unwrap_or_default() };
        self.mqtt_publish_bytes(topic, s.into_bytes(), retain)
    }
    fn local_mqtt_topics(&self) -> Vec<String> {
        let g = self.local_mqtt.lock().unwrap();
        let mut out = Vec::new();
        for c in g.clients.values() {
            let specific: Vec<&String> = c.subscriptions.iter().filter(|s| !s.is_empty() && !s.contains('+') && !s.contains('#')).collect();
            let pick = specific.iter().find(|s| s.contains("/sub/0")).or_else(|| specific.first());
            if let Some(s) = pick { if !out.contains(*s) { out.push((*s).clone()); } }
        }
        out
    }
    fn local_mqtt_publish(&self, topic: &str, payload: &[u8]) -> bool {
        let g = self.local_mqtt.lock().unwrap();
        let mut delivered = false;
        for c in g.clients.values() {
            if c.subscriptions.iter().any(|f| mqtt_topic_matches(f, topic)) {
                if c.tx.send(mqtt_publish_packet(topic, payload)).is_ok() { delivered = true; }
            }
        }
        delivered
    }
    fn combined_poll_topics(&self, st: &State) -> Vec<String> {
        // When an ET2200 is connected to the built-in MQTT server, its live
        // subscription is authoritative. Do not also publish polls to stale
        // cached socket topics from the last manual ET2200 Web snapshot.
        let local = self.local_mqtt_topics();
        if !local.is_empty() { return local; }
        Self::poll_topics_locked(st)
    }
    fn poll_publish_bytes(&self, topic: &str, payload: Vec<u8>) -> bool {
        // If an ET2200 is attached to the built-in MQTT server, deliver the raw
        // RTU request there only. Do NOT mirror it to the HA MQTT broker: MQTT
        // Explorer would otherwise show those 8-byte Modbus requests as garbage
        // on the ET2200/.../sub/0 topic. Fall back to the broker only when no
        // local MQTT-server client matched.
        let has_local_clients = !self.local_mqtt.lock().unwrap().clients.is_empty();
        if self.local_mqtt_publish(topic, &payload) { return true; }
        // A local client may be connected and about to send SUBSCRIBE (e.g.
        // right after an add-on restart). While it is present, never mirror a
        // raw Modbus request to the HA broker; wait for its subscription.
        let server_enabled = jbool(self.settings().get("mqtt_server_enabled"), false);
        if has_local_clients || server_enabled { return false; }
        self.mqtt_publish_bytes(topic, payload, false)
    }
    fn ingest_payload(&self, payload: &[u8], via: &str, topic: &str) {
        let raw = parse_hex_payload(payload);
        let mut buf = raw.clone();
        let frames = rtu::extract_frames(&mut buf);
        if frames.len() > 1 {
            for fr in frames { self.handle_frame(&fr, via, topic); }
        } else if frames.len() == 1 && frames[0].len() != raw.len() {
            self.handle_frame(&frames[0], via, topic);
        } else {
            self.handle_frame(payload, via, topic);
        }
    }

    fn publish_state_node(&self, node: &str, dev_id: &str, values: &Value) {
        self.mqtt_publish_json(&format!("{}/{}", node, dev_id), values, true);
    }

    fn publish_discovery(&self, dev: &Value) -> Vec<String> {
        let settings = self.settings();
        let node_prefix = { let n = jstr(settings.get("node_prefix")); if n.is_empty() { "et2200_for_ha".to_string() } else { n } };
        let did = jstr(dev.get("id"));
        let mut topics: Vec<String> = Vec::new();
        if let Some(regs) = dev.get("registers").and_then(|v| v.as_array()) {
            for reg in regs {
                if !is_enabled(reg) { continue; }
                let (topic, cfg) = build_discovery(dev, reg, &settings);
                self.mqtt_publish_json(&topic, &cfg, true);
                topics.push(topic);
                self.state.lock().unwrap().stats.discovery_published += 1;
            }
        }
        let old: Vec<String> = { let st = self.state.lock().unwrap(); st.published.get(&did).and_then(|v| v.as_array()).map(|a| a.iter().filter_map(|x| x.as_str().map(|s| s.to_string())).collect()).unwrap_or_default() };
        for t in &old { if !topics.contains(t) { self.mqtt_publish_bytes(t, vec![], true); } }
        { let mut st = self.state.lock().unwrap(); st.published[&did] = json!(topics); }
        self.save_published();
        let lv = { self.state.lock().unwrap().last_values.get(&did).cloned() };
        if let Some(lv) = lv { if let Some(vals) = lv.get("values") { self.publish_state_node(&node_prefix, &did, vals); } }
        topics
    }
    fn publish_addon_state(&self) -> bool {
        let info = self.mqtt_info.lock().unwrap().clone();
        let (stats, s) = { let st = self.state.lock().unwrap(); (st.stats.clone(), st.config.get("settings").cloned().unwrap_or_else(|| json!({}))) };
        let mh = info.get("host").and_then(|v| v.as_str()).unwrap_or("");
        let mp = jint(info.get("port")).unwrap_or(0) as u16;
        let vals = addon_state_values(&stats, &s, &info, mh, mp);
        let payload = serde_json::to_string(&vals).unwrap_or_default();
        if self.addon_last_state.lock().unwrap().as_str() == payload { return false; }
        let ok = self.mqtt_publish_bytes("ET2200/addon/state", payload.clone().into_bytes(), true);
        if ok { *self.addon_last_state.lock().unwrap() = payload; }
        ok
    }

    fn publish_addon_discovery(&self) {
        let addon_name = { let n = self.setting_str("addon_device_name"); if n.trim().is_empty() { "ET2200 Add-on".to_string() } else { n.trim().to_string() } };
        let dev = json!({
            "identifiers": ["et2200_addon"], "name": addon_name,
            "manufacturer": "", "model": "ET2200 Add-on", "sw_version": VERSION
        });
        let avail = json!([{"topic": "ET2200/status", "payload_available": "online", "payload_not_available": "offline"}]);
        let mut configs: Vec<(String, Value)> = Vec::new();
        let sensor_defs: [(&str, &str, &str, bool); 8] = [
            ("rtu_frames_total", "已接收 RTU 幀", "{{ value_json.rtu_frames_total }}", true),
            ("decoded_frames", "成功解碼次數", "{{ value_json.decoded_frames }}", true),
            ("mqtt_client_host", "MQTT 客戶端 主機", "{{ value_json.mqtt_client_host }}", false),
            ("mqtt_client_port", "MQTT 客戶端 端口", "{{ value_json.mqtt_client_port }}", false),
            ("mqtt_client_client_id", "MQTT 客戶端 Client ID", "{{ value_json.mqtt_client_client_id }}", false),
            ("mqtt_server_port", "MQTT 伺服器 端口", "{{ value_json.mqtt_server_port }}", false),
            ("tcp_server_port", "TCP 伺服器 端口", "{{ value_json.tcp_server_port }}", false),
            ("udp_server_port", "UDP 伺服器 端口", "{{ value_json.udp_server_port }}", false),
        ];
        for (key, name, tpl, counter) in sensor_defs {
            let mut m = Map::new();
            m.insert("name".into(), json!(name));
            m.insert("unique_id".into(), json!(format!("et2200_addon_{}", key)));
            m.insert("state_topic".into(), json!("ET2200/addon/state"));
            m.insert("value_template".into(), json!(tpl));
            if counter { m.insert("state_class".into(), json!("total_increasing")); }
            m.insert("availability".into(), avail.clone());
            m.insert("device".into(), dev.clone());
            configs.push((format!("homeassistant/sensor/et2200_addon/{}/config", key), Value::Object(m)));
        }
        // The status sensor itself must remain readable (online/offline), so it
        // intentionally has no availability gate on the same topic.
        {
            let mut m = Map::new();
            m.insert("name".into(), json!("ET2200 狀態"));
            m.insert("unique_id".into(), json!("et2200_addon_et2200_status"));
            m.insert("state_topic".into(), json!("ET2200/status"));
            m.insert("icon".into(), json!("mdi:lan-connect"));
            m.insert("device".into(), dev.clone());
            configs.push(("homeassistant/sensor/et2200_addon/status/config".into(), Value::Object(m)));
        }
        for (key, name, command, field, icon) in [
            ("tcp_server_enabled", "TCP 伺服器 啟用狀態", "ET2200/addon/tcp_enabled/set", "tcp_enabled", "mdi:lan"),
            ("udp_server_enabled", "UDP 伺服器 啟用狀態", "ET2200/addon/udp_enabled/set", "udp_enabled", "mdi:lan-connect"),
        ] {
            let mut m = Map::new();
            m.insert("name".into(), json!(name));
            m.insert("unique_id".into(), json!(format!("et2200_addon_{}", key)));
            m.insert("state_topic".into(), json!("ET2200/addon/state"));
            m.insert("value_template".into(), json!(format!("{{{{ 'ON' if value_json.{} else 'OFF' }}}}", field)));
            m.insert("command_topic".into(), json!(command));
            m.insert("payload_on".into(), json!("ON"));
            m.insert("payload_off".into(), json!("OFF"));
            m.insert("state_on".into(), json!("ON"));
            m.insert("state_off".into(), json!("OFF"));
            m.insert("optimistic".into(), json!(false));
            m.insert("icon".into(), json!(icon));
            m.insert("availability".into(), avail.clone());
            m.insert("device".into(), dev.clone());
            configs.push((format!("homeassistant/switch/et2200_addon/{}/config", key), Value::Object(m)));
        }
        {
            let mut m = Map::new();
            m.insert("name".into(), json!("MQTT 伺服器 啟用狀態"));
            m.insert("unique_id".into(), json!("et2200_addon_mqtt_server_enabled"));
            m.insert("state_topic".into(), json!("ET2200/addon/state"));
            m.insert("value_template".into(), json!("{{ 'ON' if value_json.mqtt_server_enabled else 'OFF' }}"));
            m.insert("command_topic".into(), json!("ET2200/addon/mqtt_server_enabled/set"));
            m.insert("payload_on".into(), json!("ON"));
            m.insert("payload_off".into(), json!("OFF"));
            m.insert("state_on".into(), json!("ON"));
            m.insert("state_off".into(), json!("OFF"));
            m.insert("optimistic".into(), json!(false));
            m.insert("icon".into(), json!("mdi:server-network"));
            m.insert("availability".into(), avail.clone());
            m.insert("device".into(), dev.clone());
            configs.push(("homeassistant/switch/et2200_addon/mqtt_server_enabled/config".into(), Value::Object(m)));
        }
        {
            let mut m = Map::new();
            m.insert("name".into(), json!("MQTT 客戶端"));
            m.insert("unique_id".into(), json!("et2200_addon_mqtt_client_mode"));
            m.insert("state_topic".into(), json!("ET2200/addon/state"));
            m.insert("value_template".into(), json!("{{ '手動' if value_json.mqtt_client_mode == 'manual' else '自動' }}"));
            m.insert("command_topic".into(), json!("ET2200/addon/mqtt_client_mode/set"));
            m.insert("options".into(), json!(["手動", "自動"]));
            m.insert("optimistic".into(), json!(false));
            m.insert("icon".into(), json!("mdi:connection"));
            m.insert("availability".into(), avail.clone());
            m.insert("device".into(), dev.clone());
            configs.push(("homeassistant/select/et2200_addon/mqtt_client_mode/config".into(), Value::Object(m)));
        }
        // remove the old v2.7.0 select entity; it is now a switch
        self.mqtt_publish_bytes("homeassistant/select/et2200_addon/mqtt_server_mode/config", vec![], true);
        for (topic, cfg) in configs { self.mqtt_publish_json(&topic, &cfg, true); }
    }

    async fn handle_addon_command(self: &Arc<Self>, topic: &str, payload: &[u8]) {
        let val = String::from_utf8_lossy(payload).trim().to_string();
        let mut s = self.settings();
        let changed = if topic == "ET2200/addon/mqtt_client_mode/set" {
            let mode = match val.as_str() {
                "手動" | "manual" | "MANUAL" | "M" => "manual",
                "自動" | "auto" | "AUTO" | "A" => "auto",
                _ => return,
            };
            if jstr(s.get("mqtt_mode")) == mode { self.publish_addon_state(); return; }
            s["mqtt_mode"] = json!(mode);
            format!("mqtt_mode → {}", mode)
        } else {
            let key = match topic {
                "ET2200/addon/tcp_enabled/set" => "tcp_listen_enabled",
                "ET2200/addon/udp_enabled/set" => "udp_listen_enabled",
                "ET2200/addon/mqtt_server_enabled/set" | "ET2200/addon/mqtt_server_mode/set" => "mqtt_server_enabled",
                _ => return,
            };
            let enabled = match val.as_str() {
                "ON" | "on" | "ON " | "true" | "1" | "自動" | "auto" | "AUTO" | "啟用" => true,
                "OFF" | "off" | "false" | "0" | "手動" | "manual" | "MANUAL" | "停用" => false,
                _ => return,
            };
            if jbool(s.get(key), false) == enabled { self.publish_addon_state(); return; }
            s[key] = json!(enabled);
            format!("{} → {}", key, enabled)
        };
        { let mut st = self.state.lock().unwrap(); st.config["settings"] = s.clone(); }
        self.save_config();
        self.add_log("addon", "info", &format!("MQTT 控制：{}", changed));
        self.apply_services().await;
        self.publish_addon_state();
        self.publish_addon_discovery();
    }

    fn publish_all_discovery(&self) {
        let devs: Vec<Value> = { self.state.lock().unwrap().config.get("devices").and_then(|v| v.as_array()).cloned().unwrap_or_default() };
        for dev in devs { if jbool(dev.get("enabled"), true) { self.publish_discovery(&dev); } }
    }
    fn remove_discovery(&self, device_id: &str) {
        let old: Vec<String> = { let st = self.state.lock().unwrap(); st.published.get(device_id).and_then(|v| v.as_array()).map(|a| a.iter().filter_map(|x| x.as_str().map(|s| s.to_string())).collect()).unwrap_or_default() };
        for t in &old { self.mqtt_publish_bytes(t, vec![], true); }
        { let mut st = self.state.lock().unwrap(); if let Some(m) = st.published.as_object_mut() { m.remove(device_id); } }
        self.save_published();
        let node = { let s = self.setting_str("node_prefix"); if s.is_empty() { "ET2200".into() } else { s } };
        self.mqtt_publish_bytes(&format!("{}/{}", node, device_id), vec![], true);
        // clear the pre-v2.7.0 /state suffix as well
        self.mqtt_publish_bytes(&format!("{}/{}/state", node, device_id), vec![], true);
    }
    fn clear_legacy_availability(&self) {
        let node = self.setting_str("node_prefix");
        if node == "et2200_for_ha" || node.is_empty() { return; }
        self.mqtt_publish_bytes("et2200_for_ha/status", vec![], true);
    }

    // ---------------------------------------------------------------- state lookups
    fn get_devices(&self) -> Vec<Value> { self.state.lock().unwrap().config.get("devices").and_then(|v| v.as_array()).cloned().unwrap_or_default() }
    fn get_device(&self, id: &str) -> Option<Value> { self.get_devices().into_iter().find(|d| jstr(d.get("id")) == id) }

    // ---------------------------------------------------------------- ET2200
    async fn refresh_et2200(&self) {
        if jstr(self.options.get("et2200_host")).is_empty() { self.state.lock().unwrap().et_cache = json!({"ok": false, "error": "et2200_host not configured"}); return; }
        let snap = self.et2200.snapshot().await;
        let masked = mask_secrets(&snap);
        let ts = now_ts();
        let hb = snap.get("heartbeat").cloned().unwrap_or_else(|| json!([]));
        let mut mapping: HashMap<String, i64> = HashMap::new();
        if let Some(arr) = hb.as_array() {
            for entry in arr {
                if !jbool(entry.get("enable"), false) { continue; }
                let pkg = jstr(entry.get("pkg")); let pkg = pkg.trim();
                if pkg.is_empty() { continue; }
                if let Some(b) = decode_hex(pkg) {
                    if let Some(req) = rtu::parse_request(&b) {
                        let key = format!("{}/{}", json_i(&req, "slave"), json_i(&req, "function"));
                        mapping.insert(key, json_i(&req, "start"));
                    }
                }
            }
        }
        let ok = jbool(snap.get("ok"), false);
        let err = jstr(snap.get("error"));
        let host_disp = jstr(snap.get("host"));
        let prev_ok;
        {
            let mut st = self.state.lock().unwrap();
            st.et_cache = masked; st.et_cache_ts = ts; st.heartbeat = hb;
            for (k, v) in mapping { st.start_map.insert(k, v); }
            prev_ok = st.et_last_ok;
            st.et_last_ok = Some(ok);
        }
        if prev_ok != Some(ok) {
            if ok {
                self.add_log("et2200", "info", &format!("ET2200 已連線（{}）", host_disp));
            } else if prev_ok == Some(true) {
                self.add_log("et2200", "warn", &format!("ET2200 已斷線：{}", if err.is_empty() { "無法連線" } else { &err }));
            } else {
                self.add_log("et2200", "warn", &format!("ET2200 連線失敗：{}", if err.is_empty() { "無法連線" } else { &err }));
            }
        }
    }

    fn poll_topics_locked(st: &State) -> Vec<String> {
        let mut out = Vec::new();
        if let Some(socks) = st.et_cache.get("sockets").and_then(|v| v.as_array()) {
            for s in socks {
                if json_i(s, "type") != 3 { continue; }
                let m = s.get("mqtt");
                let mut t = jstr(m.and_then(|x| x.get("sub0"))); if t.trim().is_empty() { t = jstr(m.and_then(|x| x.get("sub1"))); }
                let t = t.trim().to_string();
                if !t.is_empty() && !out.contains(&t) { out.push(t); }
            }
        }
        out
    }
    fn poll_topics(&self) -> Vec<String> { Self::poll_topics_locked(&self.state.lock().unwrap()) }
    fn poll_topics_from_cache(cache: &Value) -> Vec<String> {
        let mut out = Vec::new();
        if let Some(socks) = cache.get("sockets").and_then(|v| v.as_array()) {
            for s in socks { if json_i(s, "type") == 3 {
                let m = s.get("mqtt"); let mut t = jstr(m.and_then(|x| x.get("sub0"))); if t.trim().is_empty() { t = jstr(m.and_then(|x| x.get("sub1"))); } let t = t.trim().to_string();
                if !t.is_empty() && !out.contains(&t) { out.push(t); }
            }}
        }
        out
    }

    fn poll_requests(&self, devs: &[Value]) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        for dev in devs {
            if !jbool(dev.get("enabled"), true) || dev.get("local_poll").and_then(|x| x.as_bool()) == Some(false) { continue; }
            let slave = match jint(dev.get("slave_id")) { Some(v) if (1..=247).contains(&v) => v, _ => continue };
            let chosen_raw: Vec<String> = match dev.get("poll_registers") {
                Some(Value::String(s)) => s.split(',').map(|x| x.trim().to_string()).filter(|x| !x.is_empty()).collect(),
                Some(Value::Array(a)) => a.iter().map(|x| jstr(Some(x)).trim().to_string()).filter(|x| !x.is_empty()).collect(),
                _ => vec![],
            };
            let mut chosen: std::collections::HashSet<String> = chosen_raw.iter().cloned().collect();
            chosen.remove("");
            let mut chosen_addrs: std::collections::HashSet<i64> = std::collections::HashSet::new();
            for t in &chosen { if let Ok(n) = parse_int_auto(t) { chosen_addrs.insert(n); } }
            let mut byfn: std::collections::BTreeMap<i64, Vec<Value>> = std::collections::BTreeMap::new();
            if let Some(regs) = dev.get("registers").and_then(|v| v.as_array()) {
                for reg in regs {
                    if !is_enabled(reg) { continue; }
                    if !chosen.is_empty() && !chosen.contains(&jstr(reg.get("key"))) {
                        let addr_ok = jint(reg.get("address")).map(|a| chosen_addrs.contains(&a)).unwrap_or(false);
                        if !addr_ok { continue; }
                    }
                    let f = jint(reg.get("function")).unwrap_or(4);
                    byfn.entry(f).or_default().push(reg.clone());
                }
            }
            for (fn_, regs) in byfn {
                let pairs: Vec<(i64, Value)> = regs.iter().filter_map(|r| jint(r.get("address")).map(|a| (a, r.clone()))).collect();
                if pairs.is_empty() { continue; }
                let start = pairs.iter().map(|(a, _)| *a).min().unwrap();
                let count: i64;
                if fn_ == 3 || fn_ == 4 {
                    let end = pairs.iter().map(|(a, r)| { let t = jstr(r.get("type")).to_lowercase(); let tw = rtu::type_words(&t).unwrap_or(1) as i64; *a + tw }).max().unwrap();
                    count = end - start;
                } else if fn_ == 1 || fn_ == 2 { count = pairs.iter().map(|(a, _)| *a).max().unwrap() - start + 1; }
                else { continue; }
                if !(1..=125).contains(&count) { continue; }
                out.push(rtu::build_read_request(slave as u8, fn_ as u8, start as u16, count as u16));
            }
        }
        out
    }

    fn poll_tick(&self) {
        let mut st = self.state.lock().unwrap();
        let settings = st.config.get("settings").cloned().unwrap_or_else(|| json!({}));
        let global_enabled = jbool(settings.get("poll_enabled"), true);
        let timeout = jf(settings.get("poll_timeout")).unwrap_or(3.0).clamp(0.1, 3600.0);
        let poll_interval = jf(settings.get("poll_interval")).unwrap_or(10.0).clamp(0.1, 3600.0);
        if !global_enabled { st.poll_pending = None; return; }
        if !self.mqtt_connected() && self.local_mqtt_topics().is_empty() { st.poll_pending = None; return; }
        let topics = self.combined_poll_topics(&st);
        if topics.is_empty() { st.poll_pending = None; return; }
        let mut pollable: Vec<Value> = st.config.get("devices").and_then(|v| v.as_array())
            .map(|a| a.iter().filter(|d| jbool(d.get("enabled"), true) && d.get("local_poll").and_then(|x| x.as_bool()) != Some(false)).cloned().collect())
            .unwrap_or_default();
        pollable.sort_by_key(|d| jint(d.get("slave_id")).unwrap_or(9999));
        if pollable.is_empty() { st.poll_pending = None; st.poll_cursor = None; st.poll_next_round = 0.0; return; }
        let now = now_ts();
        if let Some(p) = st.poll_pending.clone() {
            let cur = jstr(p.get("device_id"));
            if !pollable.iter().any(|d| jstr(d.get("id")) == cur) {
                st.poll_pending = None; st.poll_cursor = Some(jstr(pollable[0].get("id"))); st.poll_next_round = 0.0;
            } else {
                let replies = jint(p.get("replies")).unwrap_or(0);
                let expected = jint(p.get("expected")).unwrap_or(1).max(1);
                let started = jf(p.get("started")).unwrap_or(now);
                let done = replies >= expected;
                if done || now - started >= timeout {
                    if !done {
                        let timeouts = jint(st.poll_stats.get("timeouts")).unwrap_or(0) + 1;
                        st.poll_stats["timeouts"] = json!(timeouts);
                    }
                    let pos = pollable.iter().position(|d| jstr(d.get("id")) == cur).unwrap_or(usize::MAX);
                    st.poll_pending = None;
                    if pos == usize::MAX || pos + 1 >= pollable.len() {
                        st.poll_cursor = Some(jstr(pollable[0].get("id")));
                        st.poll_next_round = now + poll_interval;
                    } else {
                        st.poll_cursor = Some(jstr(pollable[pos + 1].get("id")));
                    }
                } else { return; }
            }
        }
        if now < st.poll_next_round { return; }
        let n = pollable.len();
        let start_idx = st.poll_cursor.as_deref().and_then(|sid| pollable.iter().position(|d| jstr(d.get("id")) == sid)).unwrap_or(0);
        let mut chosen_idx: Option<usize> = None;
        let mut reqs: Vec<Vec<u8>> = Vec::new();
        for off in 0..n {
            let idx = (start_idx + off) % n;
            let r = self.poll_requests(std::slice::from_ref(&pollable[idx]));
            if !r.is_empty() { chosen_idx = Some(idx); reqs = r; break; }
        }
        let Some(idx) = chosen_idx else { st.poll_pending = None; st.poll_cursor = None; return; };
        let dev = &pollable[idx];
        let did = jstr(dev.get("id"));
        let slave = jint(dev.get("slave_id")).unwrap_or(0);
        let mut sent = 0u64;
        for tp in &topics { for req in &reqs { if self.poll_publish_bytes(tp, req.clone()) { sent += 1; } } }
        let ts = now_ts();
        let timeouts = jint(st.poll_stats.get("timeouts")).unwrap_or(0);
        st.poll_pending = Some(json!({"device_id": did, "slave": slave, "started": ts, "expected": reqs.len(), "replies": 0}));
        st.poll_cursor = Some(did.clone());
        st.last_poll.insert(did.clone(), ts);
        let dids = vec![did];
        st.poll_stats = json!({"last_ts": ts, "sent": sent, "requests": reqs.len(), "topics": topics, "devices": dids, "timeouts": timeouts});
    }

    fn handle_frame(&self, payload: &[u8], via: &str, topic: &str) -> Value {
        let raw = parse_hex_payload(payload);
        let hexstr = hex_upper(&raw);
        let node_prefix = { let n = self.setting_str("node_prefix"); if n.is_empty() { "et2200_for_ha".to_string() } else { n } };
        let mut st = self.state.lock().unwrap();
        // ET2200 with both pub0/pub1 configured can report the same reply twice,
        // interleaved with other replies. Suppress any identical raw frame seen
        // in the last 400 ms, not just an immediately consecutive duplicate.
        let dedupe_win = (jf(st.config.get("settings").and_then(|s| s.get("poll_interval"))).unwrap_or(10.0) * 0.8).clamp(0.5, 2.0);
        if st.recent_ingest.iter().any(|(lh, lv, t0)| lh == &hexstr && lv == via && t0.elapsed().as_secs_f64() < dedupe_win) {
            return json!({"ts": now_ts(), "via": via, "topic": topic, "hex": hexstr, "ok": true, "duplicate": true});
        }
        st.recent_ingest.retain(|(_, _, t0)| t0.elapsed().as_secs_f64() < dedupe_win + 0.1);
        st.recent_ingest.push_back((hexstr.clone(), via.to_string(), Instant::now()));
        while st.recent_ingest.len() > 64 { st.recent_ingest.pop_front(); }
        st.stats.frames_total += 1;
        let frame_limit = jint(st.config.get("settings").and_then(|s| s.get("frame_log_limit"))).unwrap_or(120).clamp(30, 1000) as usize;
        let parsed = rtu::parse_response(&raw);
        let mut rec = json!({"ts": now_ts(), "via": via, "topic": topic, "hex": hexstr});
        if !jbool(parsed.get("ok"), false) {
            st.stats.frames_invalid += 1;
            rec["ok"] = json!(false); rec["error"] = parsed.get("error").cloned().unwrap_or(Value::Null);
            if jbool(st.config.get("settings").and_then(|s| s.get("frame_record_enabled")), true) {
                st.frames_log.push_front(rec.clone());
                while st.frames_log.len() > frame_limit { st.frames_log.pop_back(); }
            }
            return rec;
        }
        let slave = json_i(&parsed, "slave");
        let function = json_i(&parsed, "function");
        if let Some(p) = st.poll_pending.as_mut() {
            if jint(p.get("slave")) == Some(slave) {
                let r = jint(p.get("replies")).unwrap_or(0) + 1;
                p["replies"] = json!(r);
            }
        }
        let allow_log = {
            let s = st.config.get("settings");
            let enabled = jbool(s.and_then(|x| x.get("frame_record_enabled")), true);
            let excluded = s.and_then(|x| x.get("frame_record_exclude_slaves")).and_then(|v| v.as_array())
                .map(|a| a.iter().any(|x| jint(Some(x)) == Some(slave))).unwrap_or(false);
            let only_unparsed = jbool(s.and_then(|x| x.get("frame_record_only_unparsed")), false);
            enabled && !excluded && !only_unparsed
        };
        let start_default = *st.start_map.get(&format!("{}/{}", slave, function)).unwrap_or(&0);
        let words: Vec<u16> = parsed.get("words").and_then(|v| v.as_array()).map(|a| a.iter().filter_map(|x| x.as_u64().map(|n| n as u16)).collect()).unwrap_or_default();
        let bits: Vec<u8> = parsed.get("bits").and_then(|v| v.as_array()).map(|a| a.iter().filter_map(|x| x.as_u64().map(|n| n as u8)).collect()).unwrap_or_default();
        let devices = st.config.get("devices").and_then(|v| v.as_array()).cloned().unwrap_or_default();
        let mut results: Vec<Value> = Vec::new();
        for dev in &devices {
            if !jbool(dev.get("enabled"), true) { continue; }
            if jint(dev.get("slave_id")).unwrap_or(-1) != slave { continue; }
            let regs: Vec<Value> = dev.get("registers").and_then(|v| v.as_array()).map(|a| a.iter().filter(|r| is_enabled(r) && jint(r.get("function")).unwrap_or(4) == function).cloned().collect()).unwrap_or_default();
            if regs.is_empty() { continue; }
            let mut candidates: Vec<i64> = Vec::new();
            if let Some(v) = dev.get("start_address") { if let Some(n) = jint(Some(v)) { candidates.push(n); } }
            candidates.push(start_default);
            if let Some(mina) = regs.iter().filter_map(|r| jint(r.get("address"))).min() { candidates.push(mina); }
            candidates.push(0);
            let mut starts: Vec<i64> = Vec::new(); for c in candidates { if !starts.contains(&c) { starts.push(c); } }
            let mut best_values: Option<Map<String, Value>> = None;
            for start in starts {
                let mut values = Map::new();
                for reg in &regs {
                    let val = if function == 3 || function == 4 { rtu::decode_register(reg, &words, start) } else { rtu::decode_bits(reg, &bits, start) };
                    if let Some(v) = val { if !v.is_null() { values.insert(jstr(reg.get("key")), v); } }
                }
                if !values.is_empty() && best_values.as_ref().map(|b| values.len() > b.len()).unwrap_or(true) { best_values = Some(values); }
                if let Some(ref bv) = best_values { if bv.len() == regs.len() { break; } }
            }
            let values = match best_values { Some(v) if !v.is_empty() => v, _ => continue };
            let vals = Value::Object(values);
            let dev_id = jstr(dev.get("id"));
            let ts = now_ts();
            st.last_values[&dev_id] = json!({"values": vals, "ts": ts, "frame": hexstr});
            // The latest-register-data panel is a live view, not a recorded
            // history: always keep it updated regardless of frame record settings.
            let dl = st.device_log.entry(dev_id.clone()).or_default();
            dl.push_front(json!({"ts": ts, "values": vals, "frame": hexstr, "via": via}));
            while dl.len() > 40 { dl.pop_back(); }
            let dev_id_for_pub = dev_id.clone();
            drop(st);
            self.publish_state_node(&node_prefix, &dev_id_for_pub, &vals);
            st = self.state.lock().unwrap();
            st.stats.frames_decoded += 1;
            st.stats.states_published += 1;
            results.push(json!({"device_id": dev_id, "values": vals}));
        }
        rec["ok"] = json!(true); rec["slave"] = json!(slave); rec["function"] = json!(function);
        rec["word_count"] = json!(words.len()); rec["decoded"] = Value::Array(results);
        if allow_log {
            st.frames_log.push_front(rec.clone());
            while st.frames_log.len() > frame_limit { st.frames_log.pop_back(); }
        }
        rec
    }

    // ---------------------------------------------------------------- services
    async fn resolve_mqtt(&self) -> (String, u16, String, String) {
        let s = self.settings();
        let mode = if jstr(s.get("mqtt_mode")) == "manual" { "manual" } else { "auto" };
        let mut debug = json!({"mode": mode});
        if mode == "manual" {
            let host = jstr(s.get("mqtt_client_host")).trim().to_string();
            let port = jint(s.get("mqtt_client_port")).unwrap_or(1883) as u16;
            debug["source"] = json!("manual"); debug["host"] = json!(host);
            *self.discovery_debug.lock().unwrap() = debug;
            return (host, port, jstr(s.get("mqtt_client_username")), jstr(s.get("mqtt_client_password")));
        }
        let token = std::env::var("SUPERVISOR_TOKEN").unwrap_or_default();
        debug["source"] = json!("supervisor"); debug["token_present"] = json!(!token.is_empty());
        if !token.is_empty() {
            let res = async {
                let client = reqwest::Client::builder().timeout(Duration::from_secs(8)).build().map_err(|e| e.to_string())?;
                let resp = client.get("http://supervisor/services/mqtt").header("Authorization", format!("Bearer {}", token)).send().await.map_err(|e| e.to_string())?;
                let status = resp.status().as_u16();
                let js: Value = resp.json().await.unwrap_or(json!({}));
                Ok::<(u16, Value), String>((status, js))
            }.await;
            match res {
                Ok((status, js)) => {
                    debug["status"] = json!(status);
                    let data = if js.get("host").is_some() { js.clone() } else { js.get("data").cloned().unwrap_or_else(|| json!({})) };
                    let h = jstr(data.get("host"));
                    if !h.is_empty() {
                        let port = jint(data.get("port")).unwrap_or(1883) as u16;
                        debug["host"] = json!(h); debug["port"] = json!(port);
                        *self.discovery_debug.lock().unwrap() = debug;
                        return (h, port, jstr(data.get("username")), jstr(data.get("password")));
                    }
                }
                Err(e) => { debug["error"] = json!(e); }
            }
        }
        *self.discovery_debug.lock().unwrap() = debug;
        (String::new(), 1883, String::new(), String::new())
    }

    fn start_mqtt(self: &Arc<Self>, host: String, port: u16, username: String, password: String, topics: Vec<String>, availability: String) {
        let configured_cid = self.setting_str("mqtt_client_client_id").trim().to_string();
        let client_id = if configured_cid.is_empty() { format!("et2200_for_ha_{}", SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis()).unwrap_or(0)) } else { configured_cid };
        { let mut mi = self.mqtt_info.lock().unwrap(); if let Some(m) = mi.as_object_mut() { m.insert("client_id".into(), json!(client_id)); } }
        let mut opts = MqttOptions::new(client_id, host.clone(), port);
        opts.set_keep_alive(Duration::from_secs(60));
        if !username.is_empty() { opts.set_credentials(username.clone(), password.clone()); }
        opts.set_last_will(LastWill::new(availability.clone(), "offline", QoS::AtMostOnce, true));
        let (client, mut eventloop) = AsyncClient::new(opts, 200);
        let client_for_task = client.clone();
        let connected = Arc::new(AtomicBool::new(false));
        let last_error: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let app = self.clone();
        let conn2 = connected.clone(); let err2 = last_error.clone();
        let topic_list = topics.clone();
        let avail2 = availability.clone();
        let log_host = host.clone(); let log_port = port;
        let handle = tokio::spawn(async move {
            let mut was_connected = false;
            let mut last_failure: Option<String> = None;
            loop {
                match eventloop.poll().await {
                    Ok(Event::Incoming(Packet::ConnAck(_))) => {
                        if !was_connected { app.add_log("mqtt", "info", &format!("MQTT 已連線（{}:{}）", log_host, log_port)); }
                        was_connected = true; last_failure = None;
                        conn2.store(true, Ordering::Relaxed);
                        *err2.lock().unwrap() = None;
                        for t in &topic_list { let _ = client_for_task.subscribe(t.clone(), QoS::AtMostOnce).await; }
                        for t in ["ET2200/addon/tcp_enabled/set", "ET2200/addon/udp_enabled/set", "ET2200/addon/mqtt_server_enabled/set", "ET2200/addon/mqtt_server_mode/set", "ET2200/addon/mqtt_client_mode/set"] {
                            let _ = client_for_task.subscribe(t.to_string(), QoS::AtMostOnce).await;
                        }
                        let _ = client_for_task.publish(avail2.clone(), QoS::AtMostOnce, true, b"online".to_vec()).await;
                        app.publish_all_discovery();
                        app.publish_addon_discovery();
                        *app.addon_last_state.lock().unwrap() = String::new();
                        app.publish_addon_state();
                        app.clear_legacy_availability();
                    }
                    Ok(Event::Incoming(Packet::Publish(p))) => {
                        let t = p.topic.clone();
                        if t.starts_with("ET2200/addon/") {
                            if t.ends_with("/set") {
                                let appc = app.clone(); let tt = t.clone(); let pp = p.payload.clone();
                                tokio::spawn(async move { appc.handle_addon_command(&tt, &pp).await; });
                            }
                            continue;
                        }
                        if t == "ET2200/status" { continue; }
                        if t.contains("/sub/") || t.ends_with("/sub") { continue; }
                        app.ingest_payload(&p.payload, "mqtt", &t);
                    }
                    Ok(Event::Incoming(Packet::Disconnect)) => {
                        conn2.store(false, Ordering::Relaxed);
                        if was_connected { app.add_log("mqtt", "warn", "MQTT 已斷線"); }
                        was_connected = false;
                    }
                    Ok(_) => {}
                    Err(e) => {
                        let es = e.to_string();
                        conn2.store(false, Ordering::Relaxed);
                        *err2.lock().unwrap() = Some(es.clone());
                        if was_connected {
                            app.add_log("mqtt", "warn", &format!("MQTT 已斷線：{}", es));
                            was_connected = false; last_failure = Some(es);
                        } else if last_failure.as_deref() != Some(es.as_str()) {
                            app.add_log("mqtt", "warn", &format!("MQTT 連線失敗：{}", es));
                            last_failure = Some(es);
                        }
                        tokio::time::sleep(Duration::from_secs(3)).await;
                    }
                }
            }
        });
        let mh = MqttHandle { client, connected, last_error, availability, host, port, username, abort: handle.abort_handle() };
        *self.mqtt.lock().unwrap() = Some(mh);
    }

    async fn apply_services(self: &Arc<Self>) {
        let old = { let mut g = self.mqtt.lock().unwrap(); g.take() };
        if let Some(h) = old { h.abort.abort(); let _ = h.client.disconnect().await; }
        let (host, port, username, password) = self.resolve_mqtt().await;
        let topics = self.mqtt_topics();
        let node = { let n = self.setting_str("node_prefix"); if n.is_empty() { "et2200_for_ha".into() } else { n } };
        let mode = { let s = self.settings(); if jstr(s.get("mqtt_mode")) == "manual" { "manual" } else { "auto" } };
        let err = if host.is_empty() { Some(if mode == "manual" { "請在 MQTT 頁填寫 Broker 主機" } else { "找不到 Supervisor MQTT 服務" }) } else { None };
        *self.mqtt_info.lock().unwrap() = json!({"host": host, "port": port, "username": username, "topics": topics, "last_error": err, "mode": mode});
        if !host.is_empty() { self.start_mqtt(host, port, username, password, topics, format!("{}/status", node)); }
        let s = self.settings();
        let tcp_en = jbool(s.get("tcp_listen_enabled"), false);
        let tcp_port = jint(s.get("tcp_listen_port")).unwrap_or(19000) as u16;
        let udp_en = jbool(s.get("udp_listen_enabled"), true);
        let udp_port = jint(s.get("udp_listen_port")).unwrap_or(19001) as u16;
        let mqtt_en = jbool(s.get("mqtt_server_enabled"), false);
        let mqtt_port = jint(s.get("mqtt_server_port")).unwrap_or(18889) as u16;
        self.apply_receivers(tcp_en, tcp_port, udp_en, udp_port, mqtt_en, mqtt_port).await;
    }

    async fn apply_receivers(self: &Arc<Self>, tcp_en: bool, tcp_port: u16, udp_en: bool, udp_port: u16, mqtt_en: bool, mqtt_port: u16) {
        { self.local_mqtt.lock().unwrap().clients.clear(); }
        {
            let mut r = self.receivers.lock().unwrap();
            for h in r.tasks.drain(..) { h.abort(); }
            r.tcp = RecvInfo { enabled: tcp_en, port: tcp_port, running: false, connections: 0, active: 0, frames: 0, last_error: None };
            r.udp = RecvInfo { enabled: udp_en, port: udp_port, running: false, connections: 0, active: 0, frames: 0, last_error: None };
            r.mqtt = RecvInfo { enabled: mqtt_en, port: mqtt_port, running: false, connections: 0, active: 0, frames: 0, last_error: None };
        }
        if tcp_en {
            let app = self.clone();
            let bindaddr = format!("0.0.0.0:{}", tcp_port);
            let h = tokio::spawn(async move {
                match tokio::net::TcpListener::bind(&bindaddr).await {
                    Ok(listener) => {
                        { let mut r = app.receivers.lock().unwrap(); r.tcp.running = true; }
                        loop {
                            match listener.accept().await {
                                Ok((mut sock, peer)) => {
                                    { let mut r = app.receivers.lock().unwrap(); r.tcp.connections += 1; r.tcp.active += 1; }
                                    let app_conn = app.clone(); let ip = peer.ip().to_string();
                                    let hconn = tokio::spawn(async move {
                                        let mut buf: Vec<u8> = Vec::new(); let mut tmp = [0u8; 4096];
                                        loop {
                                            match tokio::io::AsyncReadExt::read(&mut sock, &mut tmp).await {
                                                Ok(0) | Err(_) => break,
                                                Ok(n) => {
                                                    buf.extend_from_slice(&tmp[..n]);
                                                    let frames = rtu::extract_frames(&mut buf);
                                                    for fr in frames {
                                                        { let mut r = app_conn.receivers.lock().unwrap(); r.tcp.frames += 1; }
                                                        app_conn.handle_frame(&fr, "tcp", &format!("tcp:{}", ip));
                                                    }
                                                }
                                            }
                                        }
                                        { let mut r = app_conn.receivers.lock().unwrap(); r.tcp.active = r.tcp.active.saturating_sub(1); }
                                    });
                                    app.receivers.lock().unwrap().tasks.push(hconn.abort_handle());
                                }
                                Err(e) => { { let mut r = app.receivers.lock().unwrap(); r.tcp.last_error = Some(e.to_string()); } tokio::time::sleep(Duration::from_millis(100)).await; }
                            }
                        }
                    }
                    Err(e) => { let mut r = app.receivers.lock().unwrap(); r.tcp.last_error = Some(e.to_string()); }
                }
            });
            self.receivers.lock().unwrap().tasks.push(h.abort_handle());
        }
        if udp_en {
            let app = self.clone();
            let bindaddr = format!("0.0.0.0:{}", udp_port);
            let h = tokio::spawn(async move {
                match tokio::net::UdpSocket::bind(&bindaddr).await {
                    Ok(sock) => {
                        { let mut r = app.receivers.lock().unwrap(); r.udp.running = true; }
                        let mut buf = [0u8; 65535];
                        loop {
                            match sock.recv_from(&mut buf).await {
                                Ok((n, peer)) => {
                                    let ip = peer.ip().to_string(); let mut b = buf[..n].to_vec();
                                    let frames = rtu::extract_frames(&mut b);
                                    if frames.is_empty() {
                                        { let mut r = app.receivers.lock().unwrap(); r.udp.frames += 1; }
                                        app.handle_frame(&buf[..n], "udp", &format!("udp:{}", ip));
                                    } else {
                                        for fr in frames { { let mut r = app.receivers.lock().unwrap(); r.udp.frames += 1; } app.handle_frame(&fr, "udp", &format!("udp:{}", ip)); }
                                    }
                                }
                                Err(e) => { { let mut r = app.receivers.lock().unwrap(); r.udp.last_error = Some(e.to_string()); } tokio::time::sleep(Duration::from_millis(100)).await; }
                            }
                        }
                    }
                    Err(e) => { let mut r = app.receivers.lock().unwrap(); r.udp.last_error = Some(e.to_string()); }
                }
            });
            self.receivers.lock().unwrap().tasks.push(h.abort_handle());
        }
        if mqtt_en {
            let app = self.clone();
            let bindaddr = format!("0.0.0.0:{}", mqtt_port);
            let h = tokio::spawn(async move {
                match tokio::net::TcpListener::bind(&bindaddr).await {
                    Ok(listener) => {
                        { let mut r = app.receivers.lock().unwrap(); r.mqtt.running = true; }
                        app.add_log("mqtt", "info", &format!("MQTT 伺服器已監聽 :{}", mqtt_port));
                        loop {
                            match listener.accept().await {
                                Ok((sock, peer)) => {
                                    let a = app.clone();
                                    let hconn = tokio::spawn(async move { handle_local_mqtt_connection(a, sock, peer).await; });
                                    app.receivers.lock().unwrap().tasks.push(hconn.abort_handle());
                                }
                                Err(e) => { { let mut r = app.receivers.lock().unwrap(); r.mqtt.last_error = Some(e.to_string()); } tokio::time::sleep(Duration::from_millis(100)).await; }
                            }
                        }
                    }
                    Err(e) => {
                        { let mut r = app.receivers.lock().unwrap(); r.mqtt.last_error = Some(e.to_string()); }
                        app.add_log("mqtt", "warn", &format!("MQTT 伺服器無法監聽 :{}：{}", mqtt_port, e));
                    }
                }
            });
            self.receivers.lock().unwrap().tasks.push(h.abort_handle());
        }
    }

    async fn start_background(self: &Arc<Self>) {
        let app = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            app.apply_services().await;
            // ET2200 Web connection is deliberately manual-only. The old
            // background HTTP poll forced a login every 30s and kept dropping
            // the device's short-lived Web session; no automatic requests here.
            let app3 = app.clone();
            tokio::spawn(async move { loop { app3.poll_tick(); tokio::time::sleep(Duration::from_millis(200)).await; } });
            let app5 = app.clone();
            tokio::spawn(async move { loop { tokio::time::sleep(Duration::from_millis(1000)).await; app5.publish_addon_state(); } });
            let app4 = app.clone();
            tokio::spawn(async move {
                loop {
                    let online = check_network_online().await;
                    let prev = { let mut st = app4.state.lock().unwrap(); let p = st.net_online; st.net_online = Some(online); p };
                    if prev != Some(online) {
                        if online { app4.add_log("network", "info", "網路已連線"); }
                        else { app4.add_log("network", "warn", "網路已斷線（無法連到外部網路）"); }
                    }
                    tokio::time::sleep(Duration::from_secs(30)).await;
                }
            });
            tokio::time::sleep(Duration::from_secs(1)).await;
            if app.mqtt_connected() { app.publish_all_discovery(); app.publish_addon_discovery(); *app.addon_last_state.lock().unwrap() = String::new(); app.publish_addon_state(); }
        });
    }

    async fn shutdown(&self) {
        let h = self.mqtt_handle();
        if let Some(h) = h { let _ = h.client.publish(h.availability.clone(), QoS::AtMostOnce, true, b"offline".to_vec()).await; tokio::time::sleep(Duration::from_millis(150)).await; h.abort.abort(); }
        for h in self.receivers.lock().unwrap().tasks.drain(..) { h.abort(); }
    }

    // ---------------------------------------------------------------- status
    fn status(&self) -> Value {
        let h = self.mqtt_handle();
        let info = self.mqtt_info.lock().unwrap().clone();
        let topics: Vec<String> = if h.is_some() { self.mqtt_topics() } else { vec![] };
        let st = self.state.lock().unwrap();
        let s = st.config.get("settings").cloned().unwrap_or_else(|| json!({}));
        let devices = st.config.get("devices").and_then(|v| v.as_array()).cloned().unwrap_or_default();
        let regs: usize = devices.iter().filter(|d| jbool(d.get("enabled"), true)).map(|d| d.get("registers").and_then(|v| v.as_array()).map(|a| a.iter().filter(|r| is_enabled(r)).count()).unwrap_or(0)).sum();
        let mh = h.as_ref().map(|x| x.host.clone()).unwrap_or_else(|| jstr(info.get("host")));
        let mp = h.as_ref().map(|x| x.port).unwrap_or_else(|| jint(info.get("port")).unwrap_or(1883) as u16);
        let mu = h.as_ref().map(|x| x.username.clone()).unwrap_or_else(|| jstr(info.get("username")));
        let connected = h.as_ref().map(|x| x.connected.load(Ordering::Relaxed)).unwrap_or(false);
        let last_error = h.as_ref().and_then(|x| x.last_error.lock().unwrap().clone()).or_else(|| info.get("last_error").and_then(|v| v.as_str()).map(|s| s.to_string()));
        let mode = if jstr(s.get("mqtt_mode")) == "manual" { "manual" } else { "auto" };
        let addon_vals = addon_state_values(&st.stats, &s, &info, &mh, mp);
        let enabled_devs: Vec<&Value> = devices.iter().filter(|d| jbool(d.get("enabled"), true) && d.get("local_poll").and_then(|x| x.as_bool()) != Some(false)).collect();
        let global_poll_enabled = jbool(s.get("poll_enabled"), true);
        let poll_timeout = jf(s.get("poll_timeout")).unwrap_or(3.0);
        let poll_interval = jf(s.get("poll_interval")).unwrap_or(10.0);
        let mut poll_devs = Map::new();
        for d in &devices { poll_devs.insert(jstr(d.get("id")), json!({"enabled": d.get("local_poll").and_then(|x| x.as_bool()) != Some(false), "slave_id": d.get("slave_id"), "registers": d.get("poll_registers").cloned().unwrap_or_else(|| json!([]))})); }
        let dl: Map<String, Value> = st.device_log.iter().map(|(k, v)| (k.clone(), json!(v.iter().take(30).cloned().collect::<Vec<_>>()))).collect();
        let rec = self.receivers.lock().unwrap();
        let mut frame_slaves: Vec<i64> = st.frames_log.iter().filter_map(|r| jint(r.get("slave"))).collect();
        frame_slaves.sort_unstable(); frame_slaves.dedup();
        let tojson = |r: &RecvInfo| json!({"enabled": r.enabled, "port": r.port, "running": r.running, "connections": r.connections, "active": r.active, "frames": r.frames, "last_error": r.last_error});
        let mut udpj = tojson(&rec.udp); if let Some(m) = udpj.as_object_mut() { m.remove("connections"); m.remove("active"); }
        json!({
            "version": VERSION, "uptime": (now_ts() - self.started) as i64,
            "mqtt": {"connected": connected, "mode": mode, "host": mh, "port": mp, "username": mu, "client_id": info.get("client_id").cloned().unwrap_or(json!("")), "topics": topics, "last_error": last_error},
            "mqtt_discovery": self.discovery_debug.lock().unwrap().clone(),
            "local_poll": {"enabled": global_poll_enabled && !enabled_devs.is_empty(), "global_enabled": global_poll_enabled, "timeout": poll_timeout, "interval": poll_interval, "count": enabled_devs.len(), "devices": poll_devs, "topics": self.combined_poll_topics(&st), "stats": st.poll_stats},
            "receivers": {"tcp": tojson(&rec.tcp), "udp": udpj, "mqtt": tojson(&rec.mqtt)},
            "et2200": st.et_cache, "et2200_ts": st.et_cache_ts, "stats": st.stats,
            "device_count": devices.len(), "register_count": regs,
            "start_map": st.start_map, "heartbeat": st.heartbeat, "last_values": st.last_values,
            "device_log": dl, "frames": st.frames_log.iter().cloned().collect::<Vec<_>>(),
            "frame_slaves": frame_slaves,
            "addon_values": addon_vals,
            "settings": s
        })
    }
}

async fn check_network_online() -> bool {
    for addr in ["1.1.1.1:53", "8.8.8.8:53", "223.5.5.5:53"] {
        if tokio::time::timeout(Duration::from_secs(2), tokio::net::TcpStream::connect(addr)).await.map(|r| r.is_ok()).unwrap_or(false) { return true; }
    }
    tokio::time::timeout(Duration::from_secs(3), tokio::net::lookup_host(("github.com", 443))).await.map(|r| r.is_ok()).unwrap_or(false)
}

fn parse_int_auto(s: &str) -> Result<i64, String> {
    let t = s.trim();
    if let Some(h) = t.strip_prefix("0x").or_else(|| t.strip_prefix("0X")) { i64::from_str_radix(h, 16).map_err(|e| e.to_string()) }
    else if let Some(h) = t.strip_prefix("-0x") { i64::from_str_radix(h, 16).map(|v| -v).map_err(|e| e.to_string()) }
    else { t.parse::<i64>().map_err(|e| e.to_string()) }
}

// ---------------------------------------------------------------------------
// HTTP handlers
// ---------------------------------------------------------------------------
fn resp(v: Value) -> Response { Json(v).into_response() }
fn err_resp(status: StatusCode, msg: &str) -> Response { (status, Json(json!({"ok": false, "error": msg}))).into_response() }
type AppState = Arc<App>;

async fn index() -> Response {
    let html = include_str!("../static/index.html");
    ([(axum::http::header::CACHE_CONTROL, "no-store, max-age=0"), (axum::http::header::CONTENT_TYPE, "text/html; charset=utf-8")], axum::body::Body::from(html)).into_response()
}

async fn normalize_path(mut req: axum::extract::Request, next: Next) -> Response {
    let path = req.uri().path().to_string();
    // HA ingress delivers e.g. /api/hassio_ingress/<token>//api/status.
    // The Python version matched any leading slashes; reproduce that by
    // stripping everything before the last "/api/" occurrence.
    let mut newp = path.clone();
    if let Some(i) = path.rfind("/api/") { if i > 0 { newp = path[i..].to_string(); } }
    if newp.starts_with("//") { newp = format!("/{}", newp.trim_start_matches('/')); }
    if newp != path || req.uri().query().is_some() {
        let full = match req.uri().query() { Some(q) => format!("{}?{}", newp, q), None => newp };
        if let Ok(pq) = full.parse::<axum::http::uri::PathAndQuery>() {
            let mut parts = req.uri().clone().into_parts();
            parts.path_and_query = Some(pq);
            if let Ok(uri) = Uri::from_parts(parts) { *req.uri_mut() = uri; }
        }
    }
    next.run(req).await
}

async fn api_status(AxState(app): AxState<AppState>) -> Response { resp(app.status()) }
async fn api_devices(AxState(app): AxState<AppState>) -> Response {
    let st = app.state.lock().unwrap();
    let dl: Map<String, Value> = st.device_log.iter().map(|(k, v)| (k.clone(), json!(v.iter().take(30).cloned().collect::<Vec<_>>()))).collect();
    resp(json!({"devices": st.config.get("devices").cloned().unwrap_or_else(|| json!([])), "last_values": st.last_values, "device_log": dl}))
}
async fn api_meta() -> Response { resp(json!({"types": TYPE_CHOICES, "device_classes": DEVICE_CLASSES, "state_classes": STATE_CLASSES})) }
async fn api_frames(AxState(app): AxState<AppState>) -> Response { resp(json!({"frames": app.state.lock().unwrap().frames_log.iter().cloned().collect::<Vec<_>>()})) }
async fn api_config_export(AxState(app): AxState<AppState>) -> Response { resp(app.state.lock().unwrap().config.clone()) }

async fn api_device_create(AxState(app): AxState<AppState>, Json(mut body): Json<Value>) -> Response {
    if let Err(e) = validate_device(&body) { return err_resp(StatusCode::BAD_REQUEST, &e); }
    let id = jstr(body.get("id"));
    if app.get_device(&id).is_some() { return err_resp(StatusCode::CONFLICT, "device id already exists"); }
    if let Some(m) = body.as_object_mut() {
        m.entry("enabled").or_insert(json!(true));
        m.entry("local_poll").or_insert(json!(true));
        m.entry("poll_registers").or_insert(json!([]));
        m.entry("registers").or_insert(json!([]));
    }
    if let Some(regs) = body.get_mut("registers").and_then(|v| v.as_array_mut()) {
        for reg in regs { if let Some(m) = reg.as_object_mut() { m.entry("enabled").or_insert(json!(true)); m.entry("function").or_insert(json!(4)); m.entry("type").or_insert(json!("uint16")); } }
    }
    if let Some(m) = body.as_object_mut() { m.remove("poll_interval"); }
    { let mut st = app.state.lock().unwrap(); if let Some(a) = st.config.get_mut("devices").and_then(|v| v.as_array_mut()) { a.push(body.clone()); } st.poll_pending = None; st.poll_cursor = None; }
    app.save_config();
    let topics = app.publish_discovery(&body);
    resp(json!({"ok": true, "device": body, "discovery_topics": topics}))
}

async fn api_device_update(AxState(app): AxState<AppState>, AxPath(id): AxPath<String>, Json(mut body): Json<Value>) -> Response {
    if app.get_device(&id).is_none() { return err_resp(StatusCode::NOT_FOUND, "not found"); }
    let new_id = { let v = jstr(body.get("id")).trim().to_lowercase(); if v.is_empty() { id.clone() } else { v } };
    if let Some(m) = body.as_object_mut() { m.insert("id".into(), json!(new_id)); m.remove("poll_interval"); }
    if let Err(e) = validate_device(&body) { return err_resp(StatusCode::BAD_REQUEST, &e); }
    if new_id != id && app.get_device(&new_id).is_some() { return err_resp(StatusCode::CONFLICT, "device id already exists"); }
    let renamed = new_id != id;
    if renamed { app.remove_discovery(&id); }
    {
        let mut st = app.state.lock().unwrap();
        if renamed {
            if let Some(m) = st.last_values.as_object_mut() { if let Some(v) = m.remove(&id) { m.insert(new_id.clone(), v); } }
            if let Some(old_log) = st.device_log.remove(&id) { st.device_log.insert(new_id.clone(), old_log); }
        }
        if let Some(arr) = st.config.get_mut("devices").and_then(|v| v.as_array_mut()) {
            if let Some(pos) = arr.iter().position(|d| jstr(d.get("id")) == id) { arr[pos] = body.clone(); }
        }
        st.poll_pending = None; st.poll_cursor = None;
    }
    app.save_config();
    let topics = app.publish_discovery(&body);
    resp(json!({"ok": true, "device": body, "discovery_topics": topics}))
}

async fn api_device_delete(AxState(app): AxState<AppState>, AxPath(id): AxPath<String>) -> Response {
    if app.get_device(&id).is_none() { return err_resp(StatusCode::NOT_FOUND, "not found"); }
    app.remove_discovery(&id);
    { let mut st = app.state.lock().unwrap(); if let Some(arr) = st.config.get_mut("devices").and_then(|v| v.as_array_mut()) { arr.retain(|d| jstr(d.get("id")) != id); } if let Some(m) = st.last_values.as_object_mut() { m.remove(&id); } st.device_log.remove(&id); st.poll_pending = None; st.poll_cursor = None; }
    app.save_config();
    resp(json!({"ok": true}))
}

async fn api_devices_import(AxState(app): AxState<AppState>, Json(body): Json<Value>) -> Response {
    let raw = if let Some(a) = body.as_array() { a.clone() } else { body.get("devices").and_then(|v| v.as_array()).cloned().unwrap_or_default() };
    if raw.len() > 200 { return err_resp(StatusCode::BAD_REQUEST, "too many devices (max 200)"); }
    let mut devs: Vec<Value> = Vec::new();
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
    for mut dev in raw {
        if let Some(m) = dev.as_object_mut() {
            m.entry("enabled").or_insert(json!(true));
            m.entry("local_poll").or_insert(json!(true));
            m.entry("poll_registers").or_insert(json!([]));
            m.entry("registers").or_insert(json!([]));
            m.remove("poll_interval");
        }
        if let Some(regs) = dev.get_mut("registers").and_then(|v| v.as_array_mut()) {
            for reg in regs { if let Some(m) = reg.as_object_mut() { m.entry("enabled").or_insert(json!(true)); m.entry("function").or_insert(json!(4)); m.entry("type").or_insert(json!("uint16")); } }
        }
        if let Err(e) = validate_device(&dev) { return err_resp(StatusCode::BAD_REQUEST, &e); }
        let id = jstr(dev.get("id"));
        if !seen.insert(id.clone()) { return err_resp(StatusCode::CONFLICT, &format!("裝置 ID 重複：{}", id)); }
        devs.push(dev);
    }
    let old_ids: Vec<String> = app.get_devices().iter().map(|d| jstr(d.get("id"))).collect();
    for oid in &old_ids { app.remove_discovery(oid); }
    {
        let mut st = app.state.lock().unwrap();
        st.config["devices"] = Value::Array(devs.clone());
        st.last_values = json!({}); st.device_log.clear();
        st.poll_pending = None; st.poll_cursor = None;
    }
    app.save_config();
    let mut topics = Vec::new();
    for dev in &devs { topics.extend(app.publish_discovery(dev)); }
    resp(json!({"ok": true, "device_count": devs.len(), "devices": devs, "discovery_topics": topics}))
}

async fn api_device_discover(AxState(app): AxState<AppState>, AxPath(id): AxPath<String>) -> Response {
    match app.get_device(&id) { Some(dev) => { let topics = app.publish_discovery(&dev); resp(json!({"ok": true, "discovery_topics": topics})) }, None => err_resp(StatusCode::NOT_FOUND, "not found") }
}

async fn api_ingest(AxState(app): AxState<AppState>, body: axum::body::Bytes) -> Response {
    let v: Value = serde_json::from_slice(&body).unwrap_or_else(|_| json!({"hex": String::from_utf8_lossy(&body).to_string()}));
    let raw = { let t = if v.is_object() { let a = jstr(v.get("hex")); if a.is_empty() { jstr(v.get("frame")) } else { a } } else { jstr(Some(&v)) }; t.trim().to_string() };
    let cleaned: String = raw.chars().filter(|c| !c.is_whitespace() && *c != ':').collect();
    let frame = match decode_hex(&cleaned) { Some(f) => f, None => return err_resp(StatusCode::BAD_REQUEST, "invalid hex string") };
    let rec = app.handle_frame(&frame, "http", "ingest");
    resp(json!({"ok": jbool(rec.get("ok"), false), "result": rec}))
}

async fn api_et2200(AxState(app): AxState<AppState>, Query(q): Query<HashMap<String, String>>) -> Response {
    let need = q.contains_key("refresh");
    if need { app.refresh_et2200().await; }
    resp(app.state.lock().unwrap().et_cache.clone())
}

async fn api_et2200_disconnect(AxState(app): AxState<AppState>) -> Response {
    app.et2200.clear_token();
    {
        let mut st = app.state.lock().unwrap();
        st.et_cache = json!({"ok": false, "manual": true, "error": "手動斷開連線"});
        st.et_cache_ts = 0.0;
        st.et_last_ok = Some(false);
    }
    app.add_log("et2200", "info", "ET2200 Web 已手動斷開");
    resp(json!({"ok": true}))
}

async fn api_et2200_config(AxState(app): AxState<AppState>) -> Response {
    let mut res = app.et2200.full_config().await;
    let defaults = res.get("data").and_then(|d| d.get("groups")).cloned().unwrap_or_else(|| json!([]));
    if let Some(d) = res.get_mut("data") { *d = mask_secrets(d); }
    res["default_mqtt"] = defaults;
    resp(res)
}

async fn api_logs(AxState(app): AxState<AppState>) -> Response {
    let st = app.state.lock().unwrap();
    resp(json!({"logs": st.system_log.iter().cloned().collect::<Vec<_>>()}))
}

async fn api_logs_clear(AxState(app): AxState<AppState>) -> Response {
    { let mut st = app.state.lock().unwrap(); st.system_log.clear(); }
    let _ = std::fs::write(app.data_dir.join("system_log.json"), "[]");
    resp(json!({"ok": true}))
}

async fn api_et2200_set(AxState(app): AxState<AppState>, Json(body): Json<Value>) -> Response {
    let path = jstr(body.get("path"));
    let mut data = body.get("data").cloned().unwrap_or(Value::Null);
    let re = Regex::new(r"^/(ethInfo|wifiInfo|netInfo|uartInfo/(base|hbt)|(di|do|ai|ao)Info/(base|object/\d+)|logicInfo|socketInfo/[0-3]|devInfo/(cmd|passwd))$").unwrap();
    if !re.is_match(&path) { return err_resp(StatusCode::BAD_REQUEST, "path not allowed"); }
    if path == "/wifiInfo" || path.starts_with("/socketInfo/") {
        match app.et2200.data(&path).await { Ok(cur) => { data = restore_secrets(&data, &cur); }, Err(e) => return err_resp(StatusCode::BAD_REQUEST, &e) }
    }
    if let Err(e) = app.et2200.set(&path, &data).await { return err_resp(StatusCode::BAD_REQUEST, &e); }
    if path == "/devInfo/passwd" { if let Some(s) = data.as_str() { if !s.is_empty() { app.et2200.set_password(s); } } }
    if path == "/devInfo/cmd" { app.et2200.clear_token(); }
    app.refresh_et2200().await;
    resp(json!({"ok": true}))
}

async fn api_et2200_ping(AxState(app): AxState<AppState>, Json(body): Json<Value>) -> Response {
    let addr = jstr(body.get("addr")).trim().to_string();
    let ip_re = Regex::new(r"^((25[0-5]|2[0-4]\d|[01]?\d\d?)\.){3}(25[0-5]|2[0-4]\d|[01]?\d\d?)$").unwrap();
    let dom_re = Regex::new(r"^[a-zA-Z0-9][a-zA-Z0-9-]{0,61}[a-zA-Z0-9](\.[a-zA-Z]{2,})+$").unwrap();
    if !(ip_re.is_match(&addr) || dom_re.is_match(&addr)) { return err_resp(StatusCode::BAD_REQUEST, "無效的 IP 或網域"); }
    match app.et2200.ping(&addr).await { Ok(r) => resp(json!({"ok": true, "result": r})), Err(e) => (StatusCode::BAD_GATEWAY, Json(json!({"ok": false, "error": e}))).into_response() }
}

async fn api_et2200_upgrade(AxState(app): AxState<AppState>, mut multipart: Multipart) -> Response {
    let mut found: Option<(String, Vec<u8>)> = None;
    loop {
        match multipart.next_field().await {
            Ok(Some(field)) => {
                let name = field.name().unwrap_or("").to_string();
                let fname = field.file_name().unwrap_or("").to_string();
                if name == "file" { let data = match field.bytes().await { Ok(b) => b.to_vec(), Err(_) => vec![] }; found = Some((fname, data)); }
            }
            _ => break,
        }
    }
    let (fname, content) = match found { Some(x) => x, None => return err_resp(StatusCode::BAD_REQUEST, "缺少韌體檔案 (file)") };
    if !fname.to_lowercase().ends_with(".bin") { return err_resp(StatusCode::BAD_REQUEST, "只接受 .bin 韌體檔案"); }
    if content.len() > 4 * 1024 * 1024 { return err_resp(StatusCode::BAD_REQUEST, "韌體檔案超過 4 MB"); }
    match app.et2200.upgrade(content).await {
        Ok(t) => resp(json!({"ok": true, "message": t.chars().take(500).collect::<String>()})),
        Err(e) => (StatusCode::BAD_GATEWAY, Json(json!({"ok": false, "error": e}))).into_response(),
    }
}

async fn api_et2200_cmd(AxState(app): AxState<AppState>, Json(body): Json<Value>) -> Response {
    let cmd = jint(body.get("cmd")).unwrap_or(0);
    if cmd != 1 && cmd != 2 { return err_resp(StatusCode::BAD_REQUEST, "cmd must be 1 (reboot) or 2 (factory reset)"); }
    if let Err(e) = app.et2200.set("/devInfo/cmd", &json!(cmd)).await { return err_resp(StatusCode::BAD_REQUEST, &e); }
    app.et2200.clear_token();
    resp(json!({"ok": true}))
}

async fn api_frame_record(AxState(app): AxState<AppState>, Json(body): Json<Value>) -> Response {
    let mut s = app.settings();
    if let Some(v) = body.get("enabled") { s["frame_record_enabled"] = json!(parse_bool_body(v)); }
    if let Some(v) = body.get("exclude_slaves") {
        let mut arr: Vec<i64> = Vec::new();
        if let Some(a) = v.as_array() { for x in a { if let Some(n) = jint(Some(x)) { if !arr.contains(&n) { arr.push(n); } } } }
        s["frame_record_exclude_slaves"] = json!(arr);
    }
    if let Some(v) = body.get("limit") {
        match jint(Some(v)) { Some(n) if (30..=1000).contains(&n) => s["frame_log_limit"] = json!(n), _ => return err_resp(StatusCode::BAD_REQUEST, "保留筆數必須是 30~1000 的整數") }
    }
    if let Some(v) = body.get("only_unparsed") { s["frame_record_only_unparsed"] = json!(parse_bool_body(v)); }
    let new_limit = jint(s.get("frame_log_limit")).unwrap_or(120).clamp(30, 1000) as usize;
    { let mut st = app.state.lock().unwrap(); st.frames_log.truncate(new_limit); st.config["settings"] = s.clone(); }
    app.save_config();
    resp(json!({"ok": true, "frame_record_enabled": s.get("frame_record_enabled").cloned().unwrap_or(json!(true)), "frame_record_exclude_slaves": s.get("frame_record_exclude_slaves").cloned().unwrap_or(json!([])), "frame_log_limit": s.get("frame_log_limit").cloned().unwrap_or(json!(120)), "frame_record_only_unparsed": s.get("frame_record_only_unparsed").cloned().unwrap_or(json!(false))}))
}

async fn api_poll_settings(AxState(app): AxState<AppState>, Json(body): Json<Value>) -> Response {
    let mut s = app.settings();
    if let Some(v) = body.get("enabled") { s["poll_enabled"] = json!(parse_bool_body(v)); }
    if let Some(v) = body.get("timeout") {
        match jf(Some(v)) {
            Some(t) if t.is_finite() && (0.1..=3600.0).contains(&t) => { s["poll_timeout"] = json!(t); }
            _ => return err_resp(StatusCode::BAD_REQUEST, "超時秒數必須是 0.1~3600 的數字"),
        }
    }
    if let Some(v) = body.get("interval") {
        match jf(Some(v)) {
            Some(t) if t.is_finite() && (0.1..=3600.0).contains(&t) => { s["poll_interval"] = json!(t); }
            _ => return err_resp(StatusCode::BAD_REQUEST, "輪詢間隔必須是 0.1~3600 的數字"),
        }
    }
    { let mut st = app.state.lock().unwrap(); st.config["settings"] = s.clone(); st.poll_pending = None; st.poll_cursor = None; st.poll_next_round = 0.0; }
    app.save_config();
    resp(json!({"ok": true, "poll_enabled": s.get("poll_enabled").cloned().unwrap_or(json!(true)), "poll_timeout": s.get("poll_timeout").cloned().unwrap_or(json!(3)), "poll_interval": s.get("poll_interval").cloned().unwrap_or(json!(10))}))
}

async fn api_settings(AxState(app): AxState<AppState>, Json(body): Json<Value>) -> Response {
    let mut s = app.settings();
    let bm = match body.as_object() { Some(m) => m, None => return err_resp(StatusCode::BAD_REQUEST, "invalid JSON") };
    for key in ["discovery_prefix", "node_prefix", "mqtt_topics"] {
        if let Some(v) = bm.get(key) { let sv = jstr(Some(v)).trim().to_string(); if !sv.is_empty() { s[key] = json!(sv); } }
    }
    if let Some(v) = bm.get("mqtt_mode") {
        let mode = jstr(Some(v)).to_lowercase();
        if mode != "auto" && mode != "manual" { return err_resp(StatusCode::BAD_REQUEST, "mqtt_mode 只能是 auto 或 manual"); }
        s["mqtt_mode"] = json!(mode);
    }
    for key in ["mqtt_client_host", "mqtt_client_username", "mqtt_client_client_id"] {
        if let Some(v) = bm.get(key) { let sv = match v { Value::Null => "".into(), Value::String(x) => x.trim().to_string(), other => other.to_string() }; s[key] = json!(sv); }
    }
    if let Some(v) = bm.get("mqtt_client_password") {
        if let Some(p) = v.as_str() { if p != SECRET_MASK { s["mqtt_client_password"] = json!(p); } }
        else if v.is_null() { s["mqtt_client_password"] = json!(""); }
    }
    if let Some(v) = bm.get("mqtt_client_port") {
        let p = if v.is_null() { Some(1883) } else { jint(Some(v)) };
        match p { Some(p) if (1..=65535).contains(&p) => { s["mqtt_client_port"] = json!(p); }, _ => return err_resp(StatusCode::BAD_REQUEST, "mqtt_client_port 必須是數字 / 需在 1~65535") }
    }
    for key in ["tcp_listen_enabled", "udp_listen_enabled", "mqtt_server_enabled"] { if let Some(v) = bm.get(key) { s[key] = json!(parse_bool_body(v)); } }
    for key in ["mqtt_server_username"] {
        if let Some(v) = bm.get(key) { let sv = match v { Value::Null => "".into(), Value::String(x) => x.trim().to_string(), other => other.to_string() }; s[key] = json!(sv); }
    }
    if let Some(v) = bm.get("mqtt_server_password") {
        let sv = match v { Value::Null => "".to_string(), Value::String(x) => x.clone(), other => other.to_string() };
        s["mqtt_server_password"] = json!(sv);
    }
    for key in ["tcp_listen_port", "udp_listen_port", "mqtt_server_port"] {
        if let Some(v) = bm.get(key) {
            match jint(Some(v)) { Some(p) if (1..=65535).contains(&p) => { s[key] = json!(p); }, _ => return err_resp(StatusCode::BAD_REQUEST, &format!("{} 必須是數字 / 需在 1~65535", key)) }
        }
    }
    if let Some(v) = bm.get("addon_device_name") {
        let sv = jstr(Some(v)).trim().to_string();
        let len = sv.chars().count();
        if len == 0 || len > 80 { return err_resp(StatusCode::BAD_REQUEST, "裝置名稱需為 1~80 個字元"); }
        s["addon_device_name"] = json!(sv);
    }
    if let Some(v) = bm.get("log_record_level") {
        let lv = jstr(Some(v)).to_lowercase();
        if !matches!(lv.as_str(), "all" | "error" | "off") { return err_resp(StatusCode::BAD_REQUEST, "log_record_level 只能是 all / error / off"); }
        s["log_record_level"] = json!(lv);
    }
    { let mut st = app.state.lock().unwrap(); st.config["settings"] = s.clone(); }
    app.save_config();
    app.apply_services().await;
    resp(json!({"ok": true, "settings": s}))
}

async fn api_refresh(AxState(app): AxState<AppState>) -> Response { app.refresh_et2200().await; app.apply_services().await; resp(json!({"ok": true})) }

async fn api_clear(AxState(app): AxState<AppState>) -> Response {
    let mut st = app.state.lock().unwrap();
    st.stats.frames_total = 0; st.stats.frames_decoded = 0; st.stats.frames_invalid = 0; st.stats.states_published = 0;
    st.frames_log.clear(); st.last_values = json!({}); st.device_log.clear();
    st.poll_stats["last_ts"] = json!(0.0); st.poll_stats["sent"] = json!(0);
    st.last_poll.clear(); st.recent_ingest.clear();
    resp(json!({"ok": true, "stats": st.stats}))
}

async fn api_restart_addon(AxState(_app): AxState<AppState>) -> Response {
    tokio::spawn(async {
        tokio::time::sleep(Duration::from_millis(800)).await;
        if let Ok(token) = std::env::var("SUPERVISOR_TOKEN") {
            let client = reqwest::Client::new();
            if let Ok(r) = client.post("http://supervisor/addons/self/restart").header("Authorization", format!("Bearer {}", token)).timeout(Duration::from_secs(10)).send().await {
                if r.status().as_u16() < 400 { return; }
            }
        }
        std::process::exit(0);
    });
    resp(json!({"ok": true}))
}

async fn api_debug_modbus(AxState(app): AxState<AppState>, Json(body): Json<Value>) -> Response {
    let mut req: Option<Vec<u8>> = None;
    if let Some(hexv) = body.get("hex") {
        let s = if hexv.is_string() { jstr(Some(hexv)) } else { hexv.to_string() };
        let txt: String = s.chars().filter(|c| !c.is_whitespace() && *c != ',' && *c != ':' && *c != '-').collect();
        if txt.is_empty() || !txt.chars().all(|c| c.is_ascii_hexdigit()) { return err_resp(StatusCode::BAD_REQUEST, "HEX 格式錯誤：只能輸入 0-9 A-F 與空白"); }
        if txt.len() % 2 != 0 { return err_resp(StatusCode::BAD_REQUEST, "HEX 位元數需為偶數（每 byte 兩位）"); }
        let mut data = decode_hex(&txt).unwrap_or_default();
        if let Some(sl) = body.get("slave") { if !sl.is_null() && sl.as_str() != Some("") {
            let slv = match jint(Some(sl)) { Some(v) if (1..=247).contains(&v) => v, _ => return err_resp(StatusCode::BAD_REQUEST, "slave 需 1..247 / slave 必須是數字") };
            if !data.is_empty() && data[0] as i64 != slv { let mut nd = vec![slv as u8]; nd.extend_from_slice(&data); data = nd; }
            else if data.len() > 2 && data[1] as i64 == slv && !rtu::crc_ok(&data) && rtu::crc_ok(&data[1..]) { data = data[1..].to_vec(); }
        }}
        if data.len() < 3 { return err_resp(StatusCode::BAD_REQUEST, "HEX 長度不足（至少要有站號、功能碼與資料）"); }
        if !rtu::crc_ok(&data) { data = rtu::add_crc(&data); }
        req = Some(data);
    } else {
        let slave = jint(body.get("slave")); let fn_ = jint(body.get("function")); let address = jint(body.get("address"));
        if slave.is_none() || fn_.is_none() || address.is_none() { return err_resp(StatusCode::BAD_REQUEST, "slave / function / address 必須是數字"); }
        let slave = slave.unwrap(); let fn_ = fn_.unwrap(); let address = address.unwrap();
        if !(1..=247).contains(&slave) || !(0..=65535).contains(&address) { return err_resp(StatusCode::BAD_REQUEST, "slave 需 1..247、address 需 0..65535"); }
        if fn_ == 3 || fn_ == 4 {
            let count = jint(body.get("count")).or_else(|| jint(body.get("value"))).unwrap_or(1);
            if !(1..=125).contains(&count) { return err_resp(StatusCode::BAD_REQUEST, "讀取數量需 1..125"); }
            req = Some(rtu::build_read_request(slave as u8, fn_ as u8, address as u16, count as u16));
        } else if fn_ == 6 {
            req = Some(rtu::build_write_single(slave as u8, address as u16, jint(body.get("value")).unwrap_or(0) as u16));
        } else if fn_ == 16 {
            let vals: Vec<u16> = match body.get("values") {
                Some(Value::String(s)) => s.split(',').filter(|x| !x.trim().is_empty()).map(|x| parse_int_auto(x).unwrap_or(0) as u16).collect(),
                Some(Value::Array(a)) => a.iter().map(|x| jint(Some(x)).unwrap_or(0) as u16).collect(),
                _ => vec![],
            };
            if vals.is_empty() || vals.len() > 123 { return err_resp(StatusCode::BAD_REQUEST, "寫入值需 1..123 筆"); }
            req = Some(rtu::build_write_registers(slave as u8, address as u16, &vals).unwrap_or_default());
        } else { return err_resp(StatusCode::BAD_REQUEST, "僅支援功能碼 03 / 04 / 06 / 16"); }
    }
    let req = req.unwrap_or_default();
    let req_hex = hex_upper(&req);
    let topics = { let st = app.state.lock().unwrap(); app.combined_poll_topics(&st) };
    let started = now_ts();
    let mut sent = 0u32;
    { for t in &topics { if app.poll_publish_bytes(t, req.clone()) { sent += 1; } } }
    if sent == 0 {
        return resp(json!({"ok": false, "sent": 0, "request": req_hex, "error": "尚未送出：沒有已連線的 MQTT client，或 ET2200 沒有可用的 MQTT sub 主題（Socket 可能停用）"}));
    }
    let mut response: Option<Value> = None;
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        { let st = app.state.lock().unwrap();
            for rec in st.frames_log.iter() {
                let ts = jf(rec.get("ts")).unwrap_or(0.0);
                if ts >= started - 0.05 && jstr(rec.get("hex")) != req_hex { response = Some(rec.clone()); break; }
            }
        }
        if response.is_some() { break; }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    resp(json!({"ok": true, "request": req_hex, "sent_hex": req_hex, "sent": sent, "topics": topics, "response": response}))
}

async fn shutdown_signal() {
    let ctrl_c = async { let _ = tokio::signal::ctrl_c().await; };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) { sig.recv().await; }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! { _ = ctrl_c => {}, _ = terminate => {} }
}

fn router(app: Arc<App>) -> Router {
    Router::new()
        .route("/", get(index))
        .route("/api/status", get(api_status))
        .route("/api/devices", get(api_devices).post(api_device_create))
        .route("/api/meta", get(api_meta))
        .route("/api/frames", get(api_frames))
        .route("/api/et2200", get(api_et2200))
        .route("/api/et2200/disconnect", post(api_et2200_disconnect))
        .route("/api/et2200/config", get(api_et2200_config))
        .route("/api/et2200/set", post(api_et2200_set))
        .route("/api/et2200/ping", post(api_et2200_ping))
        .route("/api/et2200/upgrade", post(api_et2200_upgrade))
        .route("/api/et2200/cmd", post(api_et2200_cmd))
        .route("/api/config/export", get(api_config_export))
        .route("/api/devices/import", post(api_devices_import))
        .route("/api/devices/{device_id}", put(api_device_update).delete(api_device_delete))
        .route("/api/devices/{device_id}/discover", post(api_device_discover))
        .route("/api/ingest", post(api_ingest))
        .route("/api/settings", post(api_settings))
        .route("/api/frame-record", post(api_frame_record))
        .route("/api/logs", get(api_logs))
        .route("/api/logs/clear", post(api_logs_clear))
        .route("/api/poll-settings", post(api_poll_settings))
        .route("/api/debug/modbus", post(api_debug_modbus))
        .route("/api/clear", post(api_clear))
        .route("/api/refresh", post(api_refresh))
        .route("/api/restart", post(api_restart_addon))
        .fallback(get(index))
        .with_state(app)
}

#[tokio::main]
async fn main() {
    let data_dir_env = std::env::var("DATA_DIR").unwrap_or_else(|_| "/data".into());
    let data_dir = PathBuf::from(&data_dir_env);
    let options = read_json_file(&data_dir.join("options.json")).unwrap_or_else(|| json!({}));
    let app = App::new(options, data_dir);
    app.start_background().await;
    let port = std::env::var("PORT").ok().and_then(|p| p.parse::<u16>().ok()).unwrap_or(8099);
    let listener = tokio::net::TcpListener::bind(("0.0.0.0", port)).await.expect("bind failed");
    let app2 = app.clone();
    let router = router(app);
    // Wrap the whole Router as an outer Service so the path-normalisation
    // middleware runs BEFORE axum's routing (Router::layer would run after).
    let app = tower::Layer::layer(&middleware::from_fn(normalize_path), router);
    let _ = axum::serve(listener, AxumServiceExt::<axum::extract::Request>::into_make_service(app)).with_graceful_shutdown(shutdown_signal()).await;
    app2.shutdown().await;
}
