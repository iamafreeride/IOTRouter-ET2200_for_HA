//! Modbus RTU helpers: CRC-16, request builders, response parser, register decoding.
use serde_json::{json, Value};

pub fn crc16(data: &[u8]) -> u16 {
    let mut crc: u16 = 0xFFFF;
    for &b in data {
        crc ^= b as u16;
        for _ in 0..8 {
            if crc & 1 != 0 { crc = (crc >> 1) ^ 0xA001; } else { crc >>= 1; }
        }
    }
    crc
}

pub fn add_crc(frame: &[u8]) -> Vec<u8> {
    let c = crc16(frame);
    let mut out = frame.to_vec();
    out.push((c & 0xFF) as u8);
    out.push((c >> 8) as u8);
    out
}

pub fn crc_ok(frame: &[u8]) -> bool {
    if frame.len() < 4 { return false; }
    let got = (frame[frame.len() - 2] as u16) | ((frame[frame.len() - 1] as u16) << 8);
    crc16(&frame[..frame.len() - 2]) == got
}

pub fn build_read_request(slave: u8, function: u8, start: u16, count: u16) -> Vec<u8> {
    let mut body = vec![slave, function];
    body.extend_from_slice(&start.to_be_bytes());
    body.extend_from_slice(&count.to_be_bytes());
    add_crc(&body)
}

pub fn build_write_single(slave: u8, address: u16, value: u16) -> Vec<u8> {
    let mut b = vec![slave, 6];
    b.extend_from_slice(&address.to_be_bytes());
    b.extend_from_slice(&value.to_be_bytes());
    add_crc(&b)
}

pub fn build_write_registers(slave: u8, address: u16, values: &[u16]) -> Result<Vec<u8>, String> {
    if values.is_empty() || values.len() > 123 {
        return Err("values must contain 1..123 registers".into());
    }
    let mut b = vec![slave, 0x10];
    b.extend_from_slice(&address.to_be_bytes());
    b.extend_from_slice(&(values.len() as u16).to_be_bytes());
    b.push((values.len() * 2) as u8);
    for v in values { b.extend_from_slice(&v.to_be_bytes()); }
    Ok(add_crc(&b))
}

pub fn parse_request(frame: &[u8]) -> Option<Value> {
    if frame.len() < 8 || !crc_ok(frame) { return None; }
    let f = frame[1];
    if !(1..=4).contains(&f) { return None; }
    Some(json!({
        "slave": frame[0], "function": f,
        "start": u16::from_be_bytes([frame[2], frame[3]]),
        "count": u16::from_be_bytes([frame[4], frame[5]])
    }))
}

/// Parse a Modbus RTU response. Returns a JSON object with ok/error/... fields.
pub fn parse_response(frame: &[u8]) -> Value {
    if frame.len() < 5 { return json!({"ok": false, "error": "frame_too_short"}); }
    if !crc_ok(frame) { return json!({"ok": false, "error": "bad_crc"}); }
    let slave = frame[0];
    let function = frame[1];
    if function & 0x80 != 0 {
        return json!({"ok": false, "slave": slave, "function": function & 0x7F,
                      "error": format!("exception_{}", frame[2])});
    }
    match function {
        3 | 4 => {
            let bc = frame[2] as usize;
            if frame.len() != 5 + bc {
                return json!({"ok": false, "slave": slave, "function": function, "error": "length_mismatch"});
            }
            if bc % 2 == 1 {
                return json!({"ok": false, "slave": slave, "function": function, "error": "odd_byte_count"});
            }
            let data = &frame[3..3 + bc];
            let mut words: Vec<u16> = Vec::new();
            for i in (0..bc).step_by(2) { words.push(u16::from_be_bytes([data[i], data[i + 1]])); }
            let hex: String = data.iter().map(|b| format!("{:02X}", b)).collect();
            json!({"ok": true, "slave": slave, "function": function, "byte_count": bc,
                   "words": words, "data_hex": hex})
        }
        1 | 2 => {
            let bc = frame[2] as usize;
            if frame.len() != 5 + bc {
                return json!({"ok": false, "slave": slave, "function": function, "error": "length_mismatch"});
            }
            let data = &frame[3..3 + bc];
            let mut bits: Vec<u8> = Vec::with_capacity(bc * 8);
            for i in 0..bc * 8 { bits.push((data[i / 8] >> (i % 8)) & 1); }
            json!({"ok": true, "slave": slave, "function": function, "byte_count": bc, "bits": bits})
        }
        5 | 6 => {
            if frame.len() != 8 {
                return json!({"ok": false, "slave": slave, "function": function, "error": "length_mismatch"});
            }
            let addr = u16::from_be_bytes([frame[2], frame[3]]);
            let val = u16::from_be_bytes([frame[4], frame[5]]);
            json!({"ok": true, "slave": slave, "function": function, "address": addr, "value": val})
        }
        16 => {
            if frame.len() != 8 {
                return json!({"ok": false, "slave": slave, "function": function, "error": "length_mismatch"});
            }
            let addr = u16::from_be_bytes([frame[2], frame[3]]);
            let cnt = u16::from_be_bytes([frame[4], frame[5]]);
            json!({"ok": true, "slave": slave, "function": function, "address": addr, "count": cnt})
        }
        _ => json!({"ok": false, "slave": slave, "function": function, "error": "unsupported_function"}),
    }
}

pub fn type_words(dtype: &str) -> Option<usize> {
    match dtype.to_lowercase().as_str() {
        "uint16" | "int16" | "bool" => Some(1),
        "uint32" | "int32" | "float32" => Some(2),
        "float64" => Some(4),
        _ => None,
    }
}

fn as_i64(v: Option<&Value>) -> Option<i64> {
    v.and_then(|x| {
        if let Some(i) = x.as_i64() { Some(i) }
        else if let Some(f) = x.as_f64() { Some(f as i64) }
        else if let Some(s) = x.as_str() {
            if let Ok(i) = s.trim().parse::<i64>() { Some(i) }
            else if let Ok(f) = s.trim().parse::<f64>() { Some(f as i64) }
            else { None }
        } else { None }
    })
}

/// Decode one numeric value from 16-bit words at index.
pub fn decode_value(words: &[u16], index: usize, dtype: &str, word_order: &str) -> Option<Value> {
    let dt_lower = dtype.to_lowercase();
    let dt: &str = if dt_lower.is_empty() { "uint16" } else { dt_lower.as_str() };
    let n = type_words(dt)?;
    if index + n > words.len() { return None; }
    let mut chunk: Vec<u16> = words[index..index + n].to_vec();
    if word_order == "little" && n > 1 { chunk.reverse(); }
    match dt {
        "uint16" => Some(json!(chunk[0])),
        "int16" => Some(json!(chunk[0] as i16)),
        "bool" => Some(json!(chunk[0] != 0)),
        "uint32" => Some(json!(((chunk[0] as u32) << 16) | chunk[1] as u32)),
        "int32" => Some(json!((((chunk[0] as u32) << 16) | chunk[1] as u32) as i32)),
        "float32" => {
            let bits = ((chunk[0] as u32) << 16) | chunk[1] as u32;
            Some(json!(f32::from_bits(bits) as f64))
        }
        "float64" => {
            let bits = ((chunk[0] as u64) << 48) | ((chunk[1] as u64) << 32)
                | ((chunk[2] as u64) << 16) | chunk[3] as u64;
            Some(json!(f64::from_bits(bits)))
        }
        _ => None,
    }
}

fn round_to(v: f64, digits: i32) -> f64 {
    let f = 10f64.powi(digits);
    (v * f).round() / f
}

/// Decode a configured register against response words whose first word is `start`.
pub fn decode_register(reg: &Value, words: &[u16], start: i64) -> Option<Value> {
    let addr = as_i64(reg.get("address")).unwrap_or(0);
    let dtype = reg.get("type").and_then(|x| x.as_str()).unwrap_or("uint16").to_lowercase();
    let n = type_words(&dtype).unwrap_or(1) as i64;
    let idx = addr - start;
    if idx < 0 || idx + n > words.len() as i64 { return None; }
    let raw = decode_value(words, idx as usize, &dtype,
                           reg.get("word_order").and_then(|x| x.as_str()).unwrap_or("big"))?;
    if dtype == "bool" { return Some(raw); }
    let mut raw_i: i64 = raw.as_i64().or_else(|| raw.as_f64().map(|f| f as i64)).unwrap_or(0);
    if reg.get("sign_mode").and_then(|x| x.as_str()) == Some("offset10000") && raw_i >= 10000 {
        raw_i = -(raw_i - 10000);
    }
    let mut scale = reg.get("scale").and_then(|x| x.as_f64()).unwrap_or(1.0);
    if scale == 0.0 { scale = 1.0; }
    let offset = reg.get("offset").and_then(|x| x.as_f64()).unwrap_or(0.0);
    // bool and integer types are converted through f64 exactly like the Python code
    let mut value = raw_i as f64 * scale + offset;
    let precision = reg.get("precision");
    let prec = match precision {
        Some(Value::Number(n)) => n.as_i64().map(|x| x as i32),
        Some(Value::String(s)) if !s.is_empty() => s.parse::<i32>().ok(),
        _ => None,
    };
    value = round_to(value, prec.unwrap_or(3));
    if value == 0.0 { value = 0.0; }
    serde_json::Number::from_f64(value).map(Value::Number)
}

pub fn decode_bits(reg: &Value, bits: &[u8], start: i64) -> Option<Value> {
    let addr = as_i64(reg.get("address")).unwrap_or(0);
    let idx = addr - start;
    if idx < 0 || idx >= bits.len() as i64 { return None; }
    Some(json!(bits[idx as usize] == 1))
}

/// Extract as many valid RTU frames as possible from the front of `buf`.
pub fn extract_frames(buf: &mut Vec<u8>) -> Vec<Vec<u8>> {
    let mut frames = Vec::new();
    while buf.len() >= 2 {
        let mut need: Option<usize> = None;
        let f = buf[1];
        if f & 0x80 != 0 {
            need = Some(5);
        } else if (1..=4).contains(&f) && buf.len() >= 3 {
            need = Some(5 + buf[2] as usize);
        }
        if let Some(n) = need {
            if buf.len() >= n && crc_ok(&buf[..n]) {
                frames.push(buf[..n].to_vec());
                buf.drain(..n);
                continue;
            }
        }
        let mut found: Option<usize> = None;
        for i in 1..buf.len().saturating_sub(1) {
            let f2 = buf[i + 1];
            let nd: usize;
            if f2 & 0x80 != 0 { nd = 5; }
            else if (1..=4).contains(&f2) && i + 2 < buf.len() { nd = 5 + buf[i + 2] as usize; }
            else { continue; }
            if buf.len() - i >= nd && crc_ok(&buf[i..i + nd]) { found = Some(i); break; }
        }
        if let Some(i) = found { buf.drain(..i); continue; }
        let mut keep_from = buf.len();
        if buf.len() >= 2 {
            for i in (0..buf.len() - 1).rev() {
                let f2 = buf[i + 1];
                let nd: usize;
                if f2 & 0x80 != 0 { nd = 5; }
                else if (1..=4).contains(&f2) {
                    nd = if i + 2 < buf.len() { 5 + buf[i + 2] as usize } else { 1_000_000 };
                } else { continue; }
                if buf.len() - i < nd { keep_from = i; }
            }
        }
        buf.drain(..keep_from);
        break;
    }
    frames
}
