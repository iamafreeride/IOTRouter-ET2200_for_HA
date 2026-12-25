# IOTRouter ET2200 for Home Assistant — V1.0.2（V1.02）（繁體中文）

[English](README.en.md) ｜ [語言索引](README.md)

本 add-on 用於管理 **IOTRouter ET2200** RS485／Modbus 閘道，將 RS485 裝置的寄存器資料
解碼後，透過 **MQTT Discovery** 自動建立／更新 Home Assistant 感測器實體。

---

## 功能

### ET2200 閘道設定

- **網路介面**：基礎（路由優先、DNS）、乙太網、WiFi 熱點／客戶端、進階 Ping。
- **串口**：波特率、資料位、停止位、校驗、分幀間隔；串口心跳（採集指令）8 組。
- **IO**：DI / DO / AI / AO 設定。
- **網路連線（Socket 出口 0–3）**：TCP / UDP / MQTT 設定。
- **IO 邏輯**（8 組）、**系統**（系統資訊、固件更新、設備密碼、系統命令）。
- 可從「系統」頁的 **【重啟 add-on】** 重啟這個 add-on。
- add-on **不會自動修改** ET2200 的 Socket 連線設定，只讀取設定（用於 pub / sub 主題）。

### RS485 裝置與寄存器映射

- 支援多台 RS485 裝置，以 **從站位址**（1–247）識別；每台有可自訂的寄存器表。
- 每條寄存器可設定：位址、功能碼（01–04）、資料型別
  （uint16 / int16 / uint32 / int32 / float32 / float64 / bool）、縮放、偏移、小數位、
  單位、device_class、state_class、word order、sign mode。
- 支援「SHT30 負溫偏移」規則（寄存器 ≥10000 → `−(v−10000)×scale`）。
- 解碼時會依序嘗試起始位址候選：裝置起始位址 → 心跳學習值 → 最小寄存器位址 → 0，
  採用可解出最多值的組合，所以裝置主動上報或沒有心跳也能解碼。

### 接收路徑

1. **透過 HA 的 MQTT 整合（add-on 不內建 MQTT 客戶端）**
   - add-on **不包含任何 MQTT 客戶端**、也不直接連線任何 MQTT broker。
   - 透過 Home Assistant 的 WebSocket API 訂閱 ET2200 的 pub 主題（預設 `ET2200/+/+/pub/#`，
     可在「設定 → Discovery 設定」修改），並用 HA 的 `mqtt.publish` 服務發佈 Discovery 與狀態值。
     MQTT broker 的連線由 HA 的 MQTT 整合負責（HA 必須已設定 MQTT 整合）。
   - 因此 ET2200 的 MQTT Socket 要指向 **HA MQTT 整合所用的同一個 broker**。
2. **內建 TCP / UDP 接收**（選用）
   - 可於「設定」分頁開關；預設 TCP `19000/tcp`、UDP `19001/udp`。
   - 支援分段／黏包 TCP、CRC 重同步、ASCII HEX 封包後備。
3. **本機輪詢（每台裝置各自設定）**
   - 在 **RS485 裝置 → 編輯 / 寄存器** 內設定：
     - **本機輪詢**：是／否
     - **輪詢週期（秒）**：1–3600
     - **要輪詢的寄存器**：手動輸入 key 或位址（例如 `temperature` 或 `0,1`），逗號分隔；空白＝全部啟用寄存器
   - add-on 自己產生 Modbus RTU 讀取指令，經 HA 的 `mqtt.publish` 發佈到 ET2200 的 **sub** 主題；
     ET2200 送到 RS485 後，回覆由 **pub** 主題回來即解碼。
   - **不需要 ET2200 的串口心跳設定**。

> **重要限制**：RS485 匯流排只接在 ET2200 的 UART 上。ET2200 **至少要有一條已啟用的
> Socket（建議 MQTT）** 才能把 RS485 資料送出去；全部 Socket 停用時，任何外部程式
> （包含 add-on）都無法取得 RS485 資料。總覽會以紅字提示「ET2200 資料出口（Socket）全部停用」。

### 總覽與裝置顯示

- 「最近收到的原始幀」可 **展開 / 收摺**，4 秒自動刷新仍保持展開狀態。
- 每台 RS485 裝置卡片右側有 **「最新寄存器資料（自動捲動）」** 視窗：
  顯示時間、寄存器數值、原始 HEX、來源；保留最近 30 筆，**最新資料排列在最下方**，
  每次刷新自動捲到最底。
- 分頁列最右邊的 **【清除】** 按鈕：清除已接收幀、解碼次數、最近幀記錄、
  即時數值，以及所有裝置的寄存器歷史資料（不會刪除 HA 實體或 discovery）。

### 調適（Commissioning）

- 選擇現有 RS485 裝置後，輸入框會 **自動帶入目前的站號（2 位 HEX）＋一個空格**，
  接著手動輸入寄存器資料的 HEX 即可（例：`04 00 00 00 02`）。
- 按下 **送出** 後系統會：
  - 自動檢查 HEX 格式
  - 必要時自動補上站號；重複的站號自動去掉
  - CRC 不正確或缺少時自動補上 CRC
  - 顯示正規化後實際送出的 HEX
- 下方的 **「送出與回報視窗」只會顯示送出之後收到的回覆**（時間、HEX、來源）。
- 另提供：修改本機裝置定義的站號，以及 ET2200 串口參數（波特率、資料位、停止位、
  校驗、分幀間隔）的快速設定。

### 介面主題與語言

- 右上角 **🌙 / ☀️** 按鈕：切換 **淺色 / 深色** 主題。
- 右上角語言選單：**繁體中文、简体中文、English**。
- 設定儲存在瀏覽器 `localStorage`。
- 語言切換以主要介面字串為主；部分較長的說明文字或動態訊息可能仍顯示中文。

---

## 安裝

1. Home Assistant → **設定 → 應用程式 → 應用程式商店**。
2. 右上角 **⋮ → 存放庫**，加入這個 GitHub 儲存庫位址。
3. 找到 **IOTRouter ET2200 for HA** → 安裝 → 啟動 → 開啟「ET2200」側邊欄。

### Add-on 設定（Configuration）

| 選項 | 說明 |
|---|---|
| `et2200_host` | ET2200 的 IP（例：`192.168.11.106`）|
| `et2200_username` | ET2200 Web 登入帳號 |
| `et2200_password` | ET2200 Web 登入密碼 |
| `discovery_prefix` | Home Assistant MQTT Discovery 前綴，預設 `homeassistant` |
| `node_prefix` | 狀態 topic 前綴，預設 `et2200_for_ha` |

TCP／UDP 接收與每台裝置的輪詢設定在 add-on 網頁內配置；add-on 沒有 MQTT 客戶端，
而是使用 HA 本身的 MQTT 整合。儲存庫不包含站點特定的帳密。

### 網路埠

| 埠 | 用途 |
|---|---|
| `8099/tcp` | add-on 網頁（ingress；主機選擇性映射 `18099`）|
| `19000/tcp` | 選用 TCP RTU 接收 |
| `19001/udp` | 選用 UDP RTU 接收 |

---

## 資料流程概念

```
SHT30（RS485）── ET2200 UART ── ET2200 Socket（MQTT / TCP / UDP）
                                         │
                 add-on：接收 → 解碼 → MQTT Discovery + 狀態 → Home Assistant
                 add-on 本機輪詢：MQTT client → ET2200 sub topic → RS485 → reply → pub topic
```

- add-on 的 MQTT 連線（自動）與 ET2200 的 Socket MQTT 是兩個不同的 client，請指向 **同一個 broker**。
- 若 ET2200 用 MQTT 出口：在 ET2200「網路連線」設定 broker 位址，讓它和 HA 使用的 MQTT broker 相同即可。
- 若想使用 built-in TCP/UDP：在 ET2200「網路連線」將出口設為 TCP/UDP，
  指向 HA 主機及對應埠即可（TCP 19000、UDP 19001）。

---

## 開發與測試

```bash
python -m unittest discover -s tests
```

相依套件見 `et2200_for_ha/app/requirements.txt`。

## 介面操作

- 分頁列最右邊：**【重新整理】** 重新讀取 ET2200 與所有連線狀態；**【清除】** 清除接收幀、解碼次數與寄存器歷史資料。
- 「設定 → Discovery 設定」的 Discovery prefix / Node prefix 與 add-on 的 Configuration（YAML options）雙向同步：啟動時由 YAML 帶入，網頁儲存時寫回 add-on options。

## 授權與圖標

MIT License，詳見 [LICENSE](LICENSE)。

圖標／Logo 使用 IOTRouter 官方 Logo（來源：[IOTRouter 官方語雀首頁](https://iotrouter.yuque.com/r/organizations/homepage)）。
