//! Async client for the IOTRouter ET2200 web API.
use serde_json::{json, Value};
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub const SECRET_MASK: &str = "********";

pub fn mask_secrets(obj: &Value) -> Value {
    match obj {
        Value::Object(map) => {
            let mut out = serde_json::Map::new();
            for (k, v) in map {
                if k == "passwd" {
                    let empty = v.is_null() || v.as_str().map(|s| s.is_empty()).unwrap_or(false);
                    out.insert(k.clone(), Value::String(if empty { "".into() } else { SECRET_MASK.into() }));
                } else {
                    out.insert(k.clone(), mask_secrets(v));
                }
            }
            Value::Object(out)
        }
        Value::Array(a) => Value::Array(a.iter().map(mask_secrets).collect()),
        _ => obj.clone(),
    }
}

pub fn restore_secrets(data: &Value, current: &Value) -> Value {
    match data {
        Value::Object(map) => {
            let empty = serde_json::Map::new();
            let cur = current.as_object().unwrap_or(&empty);
            let mut out = serde_json::Map::new();
            for (k, v) in map {
                if k == "passwd" {
                    let unchanged = v.as_str() == Some(SECRET_MASK);
                    let cv = cur.get(k).cloned().unwrap_or(Value::String("".into()));
                    out.insert(k.clone(), if unchanged { cv } else { v.clone() });
                } else if (v.is_object() || v.is_array()) && cur.get(k).map(|c| c.is_object() || c.is_array()).unwrap_or(false) {
                    out.insert(k.clone(), restore_secrets(v, &cur[k]));
                } else {
                    out.insert(k.clone(), v.clone());
                }
            }
            Value::Object(out)
        }
        Value::Array(arr) => {
            let cur = current.as_array();
            Value::Array(arr.iter().enumerate().map(|(i, v)| {
                match cur.and_then(|c| c.get(i)) {
                    Some(cv) if v.is_object() || v.is_array() => restore_secrets(v, cv),
                    _ => v.clone(),
                }
            }).collect())
        }
        _ => data.clone(),
    }
}

#[derive(Clone)]
pub struct ET2200Client {
    pub http: reqwest::Client,
    pub base: String,
    pub username: String,
    password: std::sync::Arc<Mutex<String>>,
    token: std::sync::Arc<Mutex<Option<String>>>,
    pub timeout: Duration,
}

fn now_us() -> String {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_micros().to_string()).unwrap_or_else(|_| "0".into())
}

fn code_ok(v: &Value) -> bool {
    v.get("code").map(|c| c.as_i64() == Some(200) || c.as_str() == Some("200")).unwrap_or(false)
}

impl ET2200Client {
    pub fn new(host: &str, username: &str, password: &str) -> Self {
        let mut h = host.trim().to_string();
        if !h.is_empty() && !h.starts_with("http") { h = format!("http://{}", h); }
        let base = h.trim_end_matches('/').to_string();
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(120))
            .danger_accept_invalid_certs(true)
            .build().unwrap_or_else(|_| reqwest::Client::new());
        Self {
            http, base,
            username: if username.is_empty() { "admin".into() } else { username.to_string() },
            password: std::sync::Arc::new(Mutex::new(password.to_string())),
            token: std::sync::Arc::new(Mutex::new(None)),
            timeout: Duration::from_secs(8),
        }
    }

    pub fn set_password(&self, p: &str) { *self.password.lock().unwrap() = p.to_string(); }
    pub fn clear_token(&self) { *self.token.lock().unwrap() = None; }

    async fn post(&self, path: &str, payload: &Value, token: Option<&str>) -> Result<Value, String> {
        if self.base.is_empty() { return Err("ET2200 host is not configured".into()); }
        let url = format!("{}{}", self.base, path);
        let mut req = self.http.post(url).timeout(self.timeout).json(payload);
        if let Some(t) = token { req = req.header("x-token", t); }
        let resp = req.send().await.map_err(|e| e.to_string())?;
        let status = resp.status();
        if status != reqwest::StatusCode::OK { return Err(format!("HTTP {} from {}", status.as_u16(), path)); }
        resp.json::<Value>().await.map_err(|e| format!("invalid JSON from {}: {}", path, e))
    }

    pub async fn login(&self) -> Result<String, String> {
        let password = self.password.lock().unwrap().clone();
        let res = self.post("/api/login", &json!({"user": self.username, "passwd": password}), Some("xxxxxxxxxx")).await?;
        if !code_ok(&res) {
            return Err(format!("login failed: {}", res.get("message").and_then(|m| m.as_str()).unwrap_or("?")));
        }
        let token = res.get("data").and_then(|d| d.get("token")).and_then(|t| t.as_str()).unwrap_or("").to_string();
        if token.is_empty() { return Err("login response without token".into()); }
        *self.token.lock().unwrap() = Some(token.clone());
        Ok(token)
    }

    pub async fn data(&self, path: &str) -> Result<Value, String> {
        if self.base.is_empty() { return Err("ET2200 host is not configured".into()); }
        let mut token = { self.token.lock().unwrap().clone() };
        if token.is_none() { self.login().await?; token = self.token.lock().unwrap().clone(); }
        let payload = json!({"msgType": "get_req", "msgId": now_us(), "msgPath": path});
        let mut res = self.post("/api/data", &payload, token.as_deref()).await?;
        let c = res.get("code").and_then(|x| x.as_i64()).unwrap_or(0);
        if c == 401 || c == 402 || c == 403 {
            self.login().await?;
            let nt = self.token.lock().unwrap().clone();
            res = self.post("/api/data", &payload, nt.as_deref()).await?;
        }
        if !code_ok(&res) {
            return Err(format!("data {} failed: {}", path, res.get("message").and_then(|m| m.as_str()).unwrap_or("?")));
        }
        // Python: res["data"] or {} -> body.get("data") (missing => None)
        Ok(res.get("data").and_then(|b| b.get("data")).cloned().unwrap_or(Value::Null))
    }

    pub async fn set(&self, path: &str, data: &Value) -> Result<Value, String> {
        let mut token = { self.token.lock().unwrap().clone() };
        if token.is_none() { self.login().await?; token = self.token.lock().unwrap().clone(); }
        let payload = json!({"msgType": "set_req", "msgId": now_us(), "msgPath": path, "data": data});
        let mut res = self.post("/api/data", &payload, token.as_deref()).await?;
        let c = res.get("code").and_then(|x| x.as_i64()).unwrap_or(0);
        if c == 401 || c == 402 || c == 403 {
            self.login().await?;
            let nt = self.token.lock().unwrap().clone();
            res = self.post("/api/data", &payload, nt.as_deref()).await?;
        }
        if !code_ok(&res) {
            return Err(format!("set {} failed: {}", path, res.get("message").and_then(|m| m.as_str()).unwrap_or("?")));
        }
        Ok(res.get("data").cloned().unwrap_or(Value::Null))
    }

    pub async fn ping(&self, addr: &str) -> Result<String, String> {
        let res = self.data(&format!("/pingInfo/{}", addr)).await?;
        Ok(match res {
            Value::Object(ref m) => m.get("result").map(|v| v.as_str().map(|s| s.to_string()).unwrap_or(v.to_string())).unwrap_or_default(),
            Value::String(s) => s,
            other => other.to_string(),
        })
    }

    pub async fn upgrade(&self, content: Vec<u8>) -> Result<String, String> {
        let mut token = { self.token.lock().unwrap().clone() };
        if token.is_none() { self.login().await?; token = self.token.lock().unwrap().clone(); }
        let url = format!("{}/api/upgrade", self.base);
        let resp = self.http.post(url).timeout(Duration::from_secs(120))
            .header("Content-Type", "application/octet-stream")
            .header("x-token", token.unwrap_or_default())
            .body(content).send().await.map_err(|e| e.to_string())?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if status != reqwest::StatusCode::OK {
            let t: String = text.chars().take(200).collect();
            return Err(format!("upgrade failed: HTTP {} {}", status.as_u16(), t));
        }
        Ok(text)
    }

    fn as_list(value: &Value) -> Vec<Value> {
        match value {
            Value::Array(a) => a.clone(),
            Value::Object(m) => {
                let mut keys: Vec<&String> = m.keys().collect();
                keys.sort_by_key(|k| k.parse::<i64>().unwrap_or(9999));
                keys.iter().map(|k| m[*k].clone()).collect()
            }
            _ => vec![],
        }
    }

    pub async fn device_info(&self) -> Result<Value, String> {
        let v = self.data("/devInfo").await?;
        Ok(if v.is_null() { json!({}) } else { v })
    }
    pub async fn uart_heartbeat(&self) -> Result<Value, String> {
        let v = self.data("/uartInfo/hbt").await?;
        Ok(if v.is_array() { v } else { json!([]) })
    }
    pub async fn sockets(&self) -> Vec<Value> {
        let mut out = Vec::new();
        for i in 0..4 {
            if let Ok(d) = self.data(&format!("/socketInfo/{}", i)).await {
                let mut obj = if d.is_object() { d } else { json!({}) };
                if let Some(m) = obj.as_object_mut() { m.insert("index".into(), json!(i)); }
                out.push(obj);
            }
        }
        out
    }
    pub async fn io_counts(&self) -> Value {
        let mut out = json!({});
        for (key, path) in [("di", "/diInfo/base"), ("do", "/doInfo/base"), ("ai", "/aiInfo/base"), ("ao", "/aoInfo/base")] {
            let n = match self.data(path).await {
                Ok(Value::Object(m)) => m.get("num").and_then(|v| v.as_i64()).or_else(|| v_as_i64(m.get("num"))).unwrap_or(0),
                _ => 0,
            };
            out[key] = json!(n);
        }
        out
    }

    pub async fn full_config(&self) -> Value {
        let mut data = serde_json::Map::new();
        let mut errors: Vec<String> = Vec::new();
        macro_rules! get {
            ($path:expr) => {{
                match self.data($path).await {
                    Ok(v) => v,
                    Err(e) => { errors.push(format!("{}: {}", $path, e)); Value::Null }
                }
            }};
        }
        data.insert("dev".into(), non_null(get!("/devInfo"), json!({})));
        data.insert("eth".into(), non_null(get!("/ethInfo"), json!({})));
        data.insert("wifi".into(), non_null(get!("/wifiInfo"), json!({})));
        data.insert("net".into(), non_null(get!("/netInfo"), json!({})));
        data.insert("uart".into(), non_null(get!("/uartInfo/base"), json!({})));
        data.insert("hbt".into(), Value::Array(Self::as_list(&non_null(get!("/uartInfo/hbt"), json!([])))));
        for (key, path) in [("di", "/diInfo/base"), ("do", "/doInfo/base"), ("ai", "/aiInfo/base"), ("ao", "/aoInfo/base")] {
            data.insert(key.into(), non_null(get!(path), json!({})));
            let obj_path = format!("/{}Info/object", key);
            let v = non_null(get!(&obj_path), json!([]));
            data.insert(format!("{}_objects", key), Value::Array(Self::as_list(&v)));
        }
        let logic = non_null(get!("/logicInfo"), json!([]));
        data.insert("logic".into(), Value::Array(Self::as_list(&logic)));
        let mut sockets = Vec::new();
        let mut groups = Vec::new();
        for i in 0..4 {
            let sp = format!("/socketInfo/{}", i);
            let s = get!(&sp);
            if s.is_object() {
                let mut o = s.clone();
                o["index"] = json!(i);
                sockets.push(o);
            }
            let gp = format!("/socketGroupInfo/{}", i);
            let g = get!(&gp);
            if g.is_object() && g.as_object().map(|m| !m.is_empty()).unwrap_or(false) {
                let mut o = g.clone();
                o["index"] = json!(i);
                groups.push(o);
            }
        }
        data.insert("sockets".into(), Value::Array(sockets));
        data.insert("groups".into(), Value::Array(groups));
        json!({"ok": errors.is_empty(), "data": Value::Object(data), "errors": errors})
    }

    pub async fn snapshot(&self) -> Value {
        let mut info = json!({"ok": false, "error": null});
        let r: Result<(), String> = async {
            info["device"] = self.device_info().await?;
            info["uart"] = non_null(self.data("/uartInfo/base").await?, json!({}));
            info["heartbeat"] = self.uart_heartbeat().await?;
            info["sockets"] = Value::Array(self.sockets().await);
            info["wifi"] = non_null(self.data("/wifiInfo").await?, json!({}));
            info["eth"] = non_null(self.data("/ethInfo").await?, json!({}));
            info["net"] = non_null(self.data("/netInfo").await?, json!({}));
            info["io"] = self.io_counts().await;
            Ok(())
        }.await;
        match r {
            Ok(_) => { info["ok"] = json!(true); }
            Err(e) => { info["error"] = json!(e); }
        }
        info["host"] = json!(self.base);
        info
    }
}

fn v_as_i64(v: Option<&Value>) -> Option<i64> {
    match v {
        Some(Value::String(s)) => s.parse().ok(),
        Some(Value::Number(n)) => n.as_i64(),
        _ => None,
    }
}

fn non_null(v: Value, default: Value) -> Value { if v.is_null() { default } else { v } }
