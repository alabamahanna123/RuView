# Sleep Monitor — Contactless Overnight Monitoring via WiFi CSI

A standalone sleep monitoring system that uses a single ESP32-S3 to measure breathing rate, heart rate, motion, and fall detection — no wearables, no cameras, no cloud.

Data is displayed on a local web dashboard with AI-powered overnight analysis via Claude.

---

## What it measures

| Metric | Source | Update rate | Accuracy |
|--------|--------|-------------|----------|
| Breathing rate | On-chip DSP (bandpass 0.1–0.5 Hz) | ~1 s | ±2 bpm |
| Heart rate | On-chip DSP (bandpass 0.8–2.0 Hz) | ~1 s | Indicative only |
| Motion | RSSI delta threshold | ~1 s | Qualitative |
| Fall detection | Phase acceleration | ~1 s | Qualitative |
| Presence | Adaptive threshold | ~1 s | Not reliable in current firmware |

Normal sleep ranges used in the AI analysis are grounded in AASM guidelines (Berry et al. 2017) and validated CSI breathing detection methodology (PMC Nov 2024).

---

## Hardware required

| Item | Chip | Flash | Notes | Approx. cost |
|------|------|-------|-------|-------------|
| **ESP32-S3 DevKit (8MB flash)** | Xtensa dual-core 240MHz | 8MB | Required — single-core chips (ESP32, ESP32-C3) cannot run the DSP pipeline | ~$9 |
| USB-C cable | — | — | Data cable, not charge-only | ~$2 |
| Windows/Mac/Linux PC | — | — | To run the Python dashboard | — |

**Where to buy the ESP32-S3:**
- Search Amazon or AliExpress for: `ESP32-S3 DevKitC 8MB N8R8` or `ESP32-S3 WROOM-1 N8R8`
- The board must have **8MB flash** and **dual-core** — check the spec sheet before buying
- The SuperMini form factor (smaller board, 4MB flash) works but needs a different firmware build

**Not supported:** ESP32 (original), ESP32-C3, ESP32-C2 — all single-core, insufficient for the CSI DSP pipeline.

---

## Quick start (5 minutes)

### 1. Flash the firmware

Pre-built firmware binaries are attached to the [latest ESP32 release](https://github.com/ruvnet/RuView/releases) on GitHub (look for tags ending in `-esp32`).

Download these 4 files:
- `bootloader.bin`
- `partition-table.bin`
- `ota_data_initial.bin`
- `esp32-csi-node.bin`

Install esptool and flash (replace `COM5` with your port — Device Manager on Windows, `/dev/ttyUSB0` or `/dev/cu.*` on Mac/Linux):

```bash
pip install esptool

python -m esptool --chip esp32s3 --port COM5 --baud 460800 \
  --before default-reset --after hard-reset write-flash \
  --flash-mode dio --flash-freq 80m --flash-size 8MB \
  0x0     bootloader.bin \
  0x8000  partition-table.bin \
  0xf000  ota_data_initial.bin \
  0x20000 esp32-csi-node.bin
```

### 2. Install Python dependencies

```bash
git clone https://github.com/ruvnet/RuView.git
cd RuView
pip install -r requirements-sleep-monitor.txt
```

### 3. Add your Anthropic API key (optional — needed for AI analysis)

```bash
cp .env.example .env
# Edit .env and paste your key from console.anthropic.com
```

The dashboard and all sensor readings work without an API key. The key is only needed for the "Analyse Night" button.

### 4. Find your serial port

**Windows:** Open Device Manager → Ports (COM & LPT). Look for `USB-Enhanced-SERIAL CH343` or similar. Note the COM number.

**Mac/Linux:**
```bash
ls /dev/cu.* /dev/ttyUSB* 2>/dev/null
```

### 5. Update the port and run

Open `sleep_monitor.py` and set `SERIAL_PORT` at the top to match your port:

```python
SERIAL_PORT = "COM5"   # Windows example
# SERIAL_PORT = "/dev/cu.usbserial-0001"  # Mac example
# SERIAL_PORT = "/dev/ttyUSB0"            # Linux example
```

Then run:

```bash
python sleep_monitor.py
```

Open **http://127.0.0.1:8765** in your browser.

---

## Dashboard

The dashboard shows live readings updated every second via WebSocket:

- **Breathing Rate** — ring gauge, colour-coded: cyan = normal (12–20 bpm), amber = outside range
- **Heart Rate** — ring gauge, 40–100 bpm scale
- **Signal Strength** — RSSI in dBm (the stronger the signal, the better the sensing)
- **Motion** — still / movement, detected from frame-to-frame RSSI delta
- **Fall Detection** — triggers on rapid phase acceleration events

Three scrolling charts show breathing rate, heart rate, and breathing regularity (rolling standard deviation) over the last hour. Charts survive page refresh — history is pre-loaded from the local database.

### AI Analysis

Click **"Analyse Night"** to run an overnight analysis with Claude Haiku. It reads the last 8 hours of data, buckets it into 5-minute windows, flags anomalies beyond 2σ from the nightly mean, and returns a structured four-section report grounded in AASM clinical guidelines.

Requires `ANTHROPIC_API_KEY` in `.env`.

---

## Sensor placement

Place the ESP32-S3 on a bedside table, 0.5–1.5m from the sleeping position, at roughly mattress height. The antenna (usually the PCB trace along one edge) should face the bed, not a wall.

Signal quality (RSSI) above -70 dBm gives reliable breathing detection. Below -80 dBm the FFT may not have enough bandwidth.

---

## How it works

The ESP32-S3 runs a dual-core DSP pipeline:

- **Core 0 (WiFi):** Captures raw CSI frames from ambient WiFi packets, pushes them into a lock-free ring buffer
- **Core 1 (DSP):** Pops frames, extracts phase from I/Q pairs, applies bandpass IIR filters, runs zero-crossing BPM estimation, detects presence and fall events, broadcasts a Vitals packet over serial every ~1 second

The Python server (`sleep_monitor.py`) reads the serial output, applies an additional RSSI-FFT breathing rate estimate for continuous coverage between Vitals packets, writes everything to SQLite, and streams it to the browser over WebSocket.

The AI analysis layer (`analysis.py`) formats 8 hours of data into a structured prompt and streams a response from Claude Haiku.

---

## Diagnostic scripts

| Script | Purpose |
|--------|---------|
| `check_db.py` | Last Vitals reading from the database, recent HR values |
| `check_all.py` | Last 20 readings from all sources |
| `check_rate.py` | Vitals arrival rate diagnostic |
| `check_ws.py` | WebSocket broadcast test |
| `check_vts.py` | Vitals packet timing analysis |

Run any of them with `python check_db.py` from the repo root while the monitor is running (or stopped).

---

## Building firmware from source

Requires Docker (used to avoid installing the full ESP-IDF toolchain locally):

```bash
# Build
docker run --rm \
  -v "$(pwd)/firmware/esp32-csi-node:/project" \
  -w /project \
  espressif/idf:v5.4 \
  bash -c ". \$IDF_PATH/export.sh && idf.py build"

# Flash (after build)
python -m esptool --chip esp32s3 --port COM5 --baud 460800 \
  --before default-reset --after hard-reset write-flash \
  --flash-mode dio --flash-freq 80m --flash-size 8MB \
  0x0     firmware/esp32-csi-node/build/bootloader/bootloader.bin \
  0x8000  firmware/esp32-csi-node/build/partition_table/partition-table.bin \
  0xf000  firmware/esp32-csi-node/build/ota_data_initial.bin \
  0x20000 firmware/esp32-csi-node/build/esp32-csi-node.bin
```

On Windows with Git Bash, prefix the docker command with `MSYS_NO_PATHCONV=1`.

---

## Troubleshooting

**`Could not open COMx — port busy`**
Kill any other Python processes holding the port: `taskkill /F /IM python.exe` (Windows) or `pkill python` (Mac/Linux).

**BR and HR showing 0.0 after boot**
Normal — the DSP needs ~30–60 seconds of CSI frames to accumulate before it can compute. Wait and values will appear.

**HR not updating**
The heart rate comes exclusively from on-chip DSP Vitals packets. If you're not seeing it update, check that the device is booting correctly (no `stack overflow` in serial output) and that you're within 1.5m of the sensor.

**`pres=no` even when someone is present**
Known firmware behaviour. The presence field is unreliable in the current release — ignore it.

**WiFi connection fails at boot**
The device falls through to CSI-only mode and works without WiFi. The WiFi is only used for OTA firmware updates and UDP streaming — the serial-based sleep monitor does not require it.

**Charts blank after page refresh**
The dashboard pre-loads the last hour from the database. If it's blank, either the monitor just started and has no data yet, or the database is empty.

---

## Known limitations

- Breathing rate accuracy: ±2 bpm (WiFi CSI methodology)
- Heart rate is indicative only — not a medical-grade reading
- Single ESP32 has limited spatial resolution; best results within 1.5m
- WiFi CSI rate varies by environment — below ~0.4 Hz, the FFT breathing estimate becomes noisy; Vitals (on-chip DSP) is more reliable
- This is not a medical device and should not be used for clinical decision-making

---

## Architecture

```
ESP32-S3 (Core 0 + Core 1)
  └─ Serial (115200 baud)
       └─ sleep_monitor.py (Python / aiohttp)
            ├─ SQLite  →  data/sleep.db
            ├─ WebSocket  →  browser dashboard (:8765)
            └─ /api/analyse  →  analysis.py  →  Claude Haiku (SSE)
```

---

## Contributing

Bug reports and PRs welcome at [github.com/ruvnet/RuView/issues](https://github.com/ruvnet/RuView/issues).
