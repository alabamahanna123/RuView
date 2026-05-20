"""
Sleep monitor — reads ESP32 serial output directly, no WiFi needed.

Data sources:
  - "CSI cb #N: len=N rssi=-N ch=N"   ~6 Hz  → RSSI sliding window → breathing FFT
  - "Vitals: br=N.N hr=N.N ..."       ~30 s  → on-chip DSP breathing/HR

Endpoints:
  GET  /           → dashboard
  GET  /ws         → WebSocket real-time stream
  GET  /history    → JSON history
  POST /api/analyse → SSE overnight analysis (Claude)
"""

import asyncio
import collections
import json
import os
import re
import sqlite3
import time
from datetime import datetime
from pathlib import Path

# Load .env before any submodule (analysis.py) initialises the Anthropic client
from dotenv import load_dotenv
load_dotenv(Path(__file__).parent / ".env")

import numpy as np
import serial
from scipy.signal import butter, filtfilt

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

SERIAL_PORT  = "COM5"
SERIAL_BAUD  = 115200

DASH_HOST    = "127.0.0.1"
DASH_PORT    = 8765

DB_PATH      = Path("data/sleep.db")

RSSI_SAMPLE_RATE = 6.0
WINDOW_SECS      = 30
BREATHING_MIN_HZ = 0.1
BREATHING_MAX_HZ = 0.5

RE_CSI    = re.compile(r"csi_collector: CSI cb #(\d+).*len=(-?\d+).*rssi=(-?\d+)")
RE_VITALS = re.compile(
    r"Vitals: br=(\d+\.\d+) hr=(\d+\.\d+) motion=(\S+) pres=(\w+) fall=(\w+) persons=(\d+)"
)

# ---------------------------------------------------------------------------
# Signal processing
# ---------------------------------------------------------------------------

def butter_bandpass(low, high, fs, order=4):
    nyq = fs / 2.0
    return butter(order, [low / nyq, high / nyq], btype="band")


def extract_breathing_rate(rssi_buf: list) -> float | None:
    # rssi_buf is list of (ts, rssi) tuples
    if len(rssi_buf) < 20:
        return None
    span = rssi_buf[-1][0] - rssi_buf[0][0]
    if span < 4:
        return None
    fs = (len(rssi_buf) - 1) / span  # actual sample rate

    # Nyquist: we need fs > 2 * BREATHING_MAX_HZ (1.0 Hz minimum)
    # If sample rate too low, cap the filter ceiling just below Nyquist
    max_hz = min(BREATHING_MAX_HZ, fs * 0.45)
    if max_hz <= BREATHING_MIN_HZ:
        return None  # not enough bandwidth for breathing detection

    sig = np.array([r[1] for r in rssi_buf], dtype=np.float64)
    sig -= sig.mean()
    try:
        b, a = butter_bandpass(BREATHING_MIN_HZ, max_hz, fs)
        filtered = filtfilt(b, a, sig)
    except Exception as exc:
        print(f"[FFT] bandpass failed fs={fs:.2f} max_hz={max_hz:.3f}: {exc}")
        return None
    freqs = np.fft.rfftfreq(len(filtered), d=1.0 / fs)
    psd   = np.abs(np.fft.rfft(filtered)) ** 2
    mask  = (freqs >= BREATHING_MIN_HZ) & (freqs <= max_hz)
    if not mask.any():
        return None
    br = round(freqs[mask][np.argmax(psd[mask])] * 60.0, 1)
    print(f"[FFT] fs={fs:.2f}Hz  samples={len(rssi_buf)}  span={span:.1f}s  BR={br}")
    return br

# ---------------------------------------------------------------------------
# Database
# ---------------------------------------------------------------------------

def init_db(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path), check_same_thread=False)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS readings (
            id              INTEGER PRIMARY KEY AUTOINCREMENT,
            ts              REAL NOT NULL,
            breathing_rate  REAL,
            heart_rate      REAL,
            motion_flag     INTEGER NOT NULL DEFAULT 0,
            fall_flag       INTEGER NOT NULL DEFAULT 0,
            persons         INTEGER NOT NULL DEFAULT 0,
            rssi            INTEGER,
            source          TEXT
        )
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_ts ON readings (ts)")
    # Migrate existing databases that pre-date fall_flag / persons columns
    existing = {row[1] for row in conn.execute("PRAGMA table_info(readings)")}
    for col, defn in [("fall_flag", "INTEGER NOT NULL DEFAULT 0"),
                      ("persons",   "INTEGER NOT NULL DEFAULT 0")]:
        if col not in existing:
            conn.execute(f"ALTER TABLE readings ADD COLUMN {col} {defn}")
    conn.commit()
    return conn


def insert_reading(conn, row):
    conn.execute(
        "INSERT INTO readings "
        "(ts, breathing_rate, heart_rate, motion_flag, fall_flag, persons, rssi, source) "
        "VALUES (?,?,?,?,?,?,?,?)",
        (row["ts"], row.get("breathing_rate"), row.get("heart_rate"),
         row.get("motion_flag", 0), row.get("fall_flag", 0), row.get("persons", 0),
         row.get("rssi"), row.get("source")),
    )
    conn.commit()


def recent_readings(conn, seconds=3600):
    cutoff = time.time() - seconds
    cur = conn.execute(
        "SELECT ts, breathing_rate, heart_rate, motion_flag, fall_flag, persons, rssi "
        "FROM readings WHERE ts > ? ORDER BY ts", (cutoff,)
    )
    cols = [c[0] for c in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]

# ---------------------------------------------------------------------------
# Shared state
# ---------------------------------------------------------------------------

class State:
    def __init__(self):
        self.rssi_buf: collections.deque = collections.deque(maxlen=300)
        self.latest: dict = {}
        self.frame_count: int = 0
        self.last_db_write: float = 0
        self.ws_clients: set = set()
        self._prev_rssi: int | None = None

    def ingest_rssi(self, rssi: int, conn):
        self.frame_count += 1
        now = time.time()
        self.rssi_buf.append((now, rssi))

        motion_flag = 0
        if self._prev_rssi is not None and abs(rssi - self._prev_rssi) > 4:
            motion_flag = 1
        self._prev_rssi = rssi

        br = extract_breathing_rate(list(self.rssi_buf))

        now = time.time()
        self.latest.update({
            "ts": now,
            "rssi": rssi,
            "motion_flag": motion_flag,
            "frames": self.frame_count,
        })
        if br is not None:
            self.latest["breathing_rate"] = br
            self.latest["br_source"] = "rssi_fft"

        if now - self.last_db_write >= 1.0:
            insert_reading(conn, {
                "ts": now,
                "breathing_rate": self.latest.get("breathing_rate"),
                "heart_rate": self.latest.get("heart_rate"),
                "motion_flag": motion_flag,
                "rssi": rssi,
                "source": self.latest.get("br_source", "rssi_fft"),
            })
            self.last_db_write = now

    def ingest_vitals(self, br: float, hr: float, presence: bool,
                      fall: bool, persons: int, conn):
        now = time.time()
        self.latest.update({
            "ts": now,
            "vitals_ts": now,
            "breathing_rate": br if br > 0 else self.latest.get("breathing_rate"),
            "heart_rate": hr if hr > 0 else self.latest.get("heart_rate"),
            "presence": presence,
            "fall_flag": int(fall),
            "persons": persons,
            "br_source": "onboard_dsp",
        })
        insert_reading(conn, {
            "ts": now,
            "breathing_rate": br if br > 0 else None,
            "heart_rate": hr if hr > 0 else None,
            "motion_flag": self.latest.get("motion_flag", 0),
            "fall_flag": int(fall),
            "persons": persons,
            "rssi": self.latest.get("rssi"),
            "source": "onboard_dsp",
        })

# ---------------------------------------------------------------------------
# Serial reader
# ---------------------------------------------------------------------------

def read_serial(state: State, conn: sqlite3.Connection, loop: asyncio.AbstractEventLoop):
    import serial as _serial
    while True:
        try:
            print(f"Opening {SERIAL_PORT} at {SERIAL_BAUD} baud...")
            with _serial.Serial(SERIAL_PORT, SERIAL_BAUD, timeout=2) as ser:
                print("Serial port open. Waiting for data...")
                while True:
                    try:
                        raw = ser.readline()
                        if not raw:
                            continue
                        line = raw.decode("utf-8", errors="replace").strip()

                        m = RE_CSI.search(line)
                        if m:
                            csi_len = int(m.group(2))
                            rssi = int(m.group(3))
                            print(f"[CSI] len={csi_len} rssi={rssi}", flush=True)
                            loop.call_soon_threadsafe(lambda r=rssi: state.ingest_rssi(r, conn))
                            loop.call_soon_threadsafe(_broadcast_state, state)
                            continue

                        if line:
                            print(f"[SERIAL] {line[:120]}", flush=True)

                        m = RE_VITALS.search(line)
                        if m:
                            br      = float(m.group(1))
                            hr      = float(m.group(2))
                            pres    = m.group(4).upper() == "YES"
                            fall    = m.group(5).upper() == "YES"
                            persons = int(m.group(6))
                            loop.call_soon_threadsafe(
                                lambda b=br, h=hr, p=pres, f=fall, n=persons:
                                    state.ingest_vitals(b, h, p, f, n, conn)
                            )
                            loop.call_soon_threadsafe(_broadcast_state, state)

                    except Exception as exc:
                        print(f"Serial read error: {exc}")
                        time.sleep(1)
        except Exception as exc:
            print(f"Serial open failed ({exc}), retrying in 5s...")
            time.sleep(5)


def _broadcast_state(state: State):
    if not state.ws_clients or not state.latest:
        return
    msg = json.dumps({**state.latest, "ts": round(state.latest.get("ts", 0), 3)})
    dead = set()
    for ws in state.ws_clients:
        if not ws.closed:
            asyncio.ensure_future(ws.send_str(msg))
        else:
            dead.add(ws)
    state.ws_clients -= dead

# ---------------------------------------------------------------------------
# Dashboard HTML
# ---------------------------------------------------------------------------

DASHBOARD_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Sleep Monitor</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=DM+Mono:ital,wght@0,300;0,400;0,500;1,300&family=Newsreader:ital,wght@0,300;0,400;1,300;1,400&display=swap" rel="stylesheet">
<style>
  :root {
    --bg:        #0c1628;
    --bg-panel:  #112040;
    --bg-card:   #162545;
    --bg-card2:  #1a2d52;
    --border:    rgba(100,160,255,0.18);
    --blue:      #3b82f6;
    --blue-dim:  #1d4ed8;
    --cyan:      #67e8f9;
    --cyan-dim:  #22d3ee;
    --amber:     #fbbf24;
    --red:       #f87171;
    --green:     #34d399;
    --text:      #f0f5ff;
    --text-dim:  #8badd4;
    --text-mute: #3a5580;
    --glow-blue: 0 0 24px rgba(59,130,246,0.35);
    --glow-cyan: 0 0 20px rgba(103,232,249,0.3);
    --glow-amber:0 0 16px rgba(251,191,36,0.4);
  }

  * { box-sizing: border-box; margin: 0; padding: 0; }

  body {
    font-family: 'DM Mono', monospace;
    background: var(--bg);
    background-image:
      radial-gradient(ellipse 100% 60% at 50% 0%, rgba(59,130,246,0.22) 0%, transparent 65%),
      radial-gradient(ellipse 60% 40% at 85% 80%, rgba(103,232,249,0.07) 0%, transparent 60%);
    color: var(--text);
    min-height: 100vh;
    overflow-x: hidden;
  }

  /* Scanline overlay */
  body::before {
    content: '';
    position: fixed;
    inset: 0;
    background: repeating-linear-gradient(
      0deg,
      transparent,
      transparent 2px,
      rgba(0,0,0,0.08) 2px,
      rgba(0,0,0,0.08) 4px
    );
    pointer-events: none;
    z-index: 1000;
  }

  /* Noise texture */
  body::after {
    content: '';
    position: fixed;
    inset: 0;
    background-image: url("data:image/svg+xml,%3Csvg viewBox='0 0 200 200' xmlns='http://www.w3.org/2000/svg'%3E%3Cfilter id='n'%3E%3CfeTurbulence type='fractalNoise' baseFrequency='0.9' numOctaves='4' stitchTiles='stitch'/%3E%3C/filter%3E%3Crect width='100%25' height='100%25' filter='url(%23n)' opacity='0.04'/%3E%3C/svg%3E");
    pointer-events: none;
    z-index: 999;
    opacity: 0.5;
  }

  header {
    display: flex;
    align-items: center;
    justify-content: space-between;
    padding: 20px 32px;
    border-bottom: 1px solid var(--border);
    position: sticky;
    top: 0;
    background: rgba(5,8,16,0.95);
    backdrop-filter: blur(8px);
    z-index: 100;
  }

  .logo {
    font-size: 0.7rem;
    letter-spacing: 0.2em;
    text-transform: uppercase;
    color: var(--cyan);
    font-weight: 500;
  }

  .logo span {
    color: var(--text-dim);
    margin-left: 8px;
  }

  #conn-status {
    font-size: 0.65rem;
    letter-spacing: 0.12em;
    text-transform: uppercase;
    color: var(--text-dim);
    display: flex;
    align-items: center;
    gap: 8px;
  }

  .status-dot {
    width: 6px;
    height: 6px;
    border-radius: 50%;
    background: var(--text-mute);
    transition: background 0.3s, box-shadow 0.3s;
  }

  .status-dot.live {
    background: var(--cyan);
    box-shadow: var(--glow-cyan);
    animation: pulse-dot 2s infinite;
  }

  @keyframes pulse-dot {
    0%, 100% { opacity: 1; }
    50% { opacity: 0.5; }
  }

  main {
    padding: 28px 32px;
    max-width: 1600px;
    margin: 0 auto;
  }

  /* Stats row */
  .stats-row {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(155px, 1fr));
    gap: 16px;
    margin-bottom: 24px;
  }

  .card {
    background: var(--bg-card);
    border: 1px solid var(--border);
    border-radius: 16px;
    padding: 20px 22px;
    position: relative;
    overflow: hidden;
    transition: border-color 0.3s;
  }

  .card::after {
    content: '';
    position: absolute;
    inset: 0;
    border-radius: 16px;
    background: linear-gradient(135deg, rgba(255,255,255,0.03) 0%, transparent 60%);
    pointer-events: none;
  }

  .card.updated {
    border-color: rgba(103,232,249,0.25);
  }

  .card-label {
    font-size: 0.58rem;
    letter-spacing: 0.14em;
    text-transform: uppercase;
    color: var(--text-dim);
    margin-bottom: 14px;
  }

  /* Oura-style score ring card */
  .card-ring-layout {
    display: flex;
    align-items: center;
    gap: 14px;
  }

  .score-ring {
    flex-shrink: 0;
    width: 56px;
    height: 56px;
  }

  .score-ring circle.track {
    fill: none;
    stroke: rgba(255,255,255,0.06);
    stroke-width: 4;
  }

  .score-ring circle.fill {
    fill: none;
    stroke-width: 4;
    stroke-linecap: round;
    transform-origin: center;
    transform: rotate(-90deg);
    transition: stroke-dashoffset 1s ease, stroke 0.4s;
  }

  .card-value {
    font-size: 1.9rem;
    font-weight: 300;
    color: var(--text);
    line-height: 1;
    transition: color 0.4s;
  }

  .card-value.good  { color: var(--cyan); }
  .card-value.warn  { color: var(--amber); }
  .card-value.cyan  { color: var(--cyan); }
  .card-value.amber { color: var(--amber); }

  .card-unit {
    font-size: 0.65rem;
    color: var(--text-dim);
    margin-left: 3px;
    font-weight: 400;
  }

  .card-sub {
    font-size: 0.6rem;
    color: var(--text-mute);
    margin-top: 6px;
    letter-spacing: 0.04em;
  }

  /* Charts row */
  .charts-row {
    display: grid;
    grid-template-columns: repeat(3, 1fr);
    gap: 16px;
    margin-bottom: 24px;
  }

  @media (max-width: 900px) {
    .charts-row { grid-template-columns: 1fr; }
  }

  .chart-panel {
    background: var(--bg-card);
    border: 1px solid var(--border);
    border-radius: 16px;
    padding: 16px 20px;
  }

  .chart-header {
    display: flex;
    align-items: center;
    justify-content: space-between;
    margin-bottom: 12px;
  }

  .chart-title {
    font-size: 0.6rem;
    letter-spacing: 0.18em;
    text-transform: uppercase;
    color: var(--text-dim);
  }

  .chart-current {
    font-size: 0.75rem;
    font-weight: 400;
    color: var(--text-dim);
  }

  .chart-canvas {
    width: 100%;
    height: 140px;
    display: block;
  }

  .chart-desc {
    font-size: 0.56rem;
    color: var(--text-mute);
    letter-spacing: 0.06em;
    line-height: 1.5;
    margin-top: 9px;
    padding-top: 8px;
    border-top: 1px solid rgba(255,255,255,0.05);
  }

  .chart-desc strong {
    color: var(--text-dim);
    font-weight: 500;
  }

  /* Bottom grid: analysis full width */
  .bottom-grid {
    display: grid;
    grid-template-columns: 1fr;
    gap: 20px;
  }

  .panel {
    background: var(--bg-card);
    border: 1px solid var(--border);
    border-radius: 20px;
    display: flex;
    flex-direction: column;
    min-height: 320px;
    overflow: hidden;
  }

  /* Analysis panel gets Oura-style gradient header */
  .panel.analysis-panel {
    background: linear-gradient(160deg, #1a3a6a 0%, #162545 35%, var(--bg-card) 70%);
    border-color: rgba(100,160,255,0.28);
  }

  .panel-header {
    padding: 20px 24px 16px;
    border-bottom: 1px solid var(--border);
    display: flex;
    align-items: center;
    justify-content: space-between;
    flex-shrink: 0;
  }

  .panel-title {
    font-size: 0.58rem;
    letter-spacing: 0.16em;
    text-transform: uppercase;
    color: var(--text-dim);
  }

  .panel-body {
    padding: 24px;
    flex: 1;
    overflow-y: auto;
    scrollbar-width: thin;
    scrollbar-color: var(--border) transparent;
  }

  /* Analysis panel */
  .analysis-text {
    font-family: 'DM Mono', monospace;
    font-size: 0.78rem;
    font-weight: 300;
    line-height: 1.75;
    color: var(--text);
    word-break: break-word;
  }

  .analysis-section {
    margin-bottom: 1.6em;
  }

  .section-heading {
    display: block;
    font-family: 'DM Mono', monospace;
    font-size: 0.58rem;
    font-weight: 500;
    letter-spacing: 0.2em;
    text-transform: uppercase;
    color: var(--cyan);
    margin-bottom: 8px;
    padding-bottom: 6px;
    border-bottom: 1px solid rgba(103,232,249,0.15);
  }

  .section-body {
    font-family: 'DM Mono', monospace;
    font-size: 0.78rem;
    font-weight: 300;
    line-height: 1.75;
    color: var(--text);
    margin-bottom: 0.8em;
  }

  .section-body:last-child { margin-bottom: 0; }

  .analysis-text strong {
    color: var(--text);
    font-weight: 500;
  }

  .analysis-text .cursor {
    display: inline-block;
    width: 2px;
    height: 1em;
    background: var(--cyan);
    margin-left: 2px;
    vertical-align: text-bottom;
    animation: blink 0.8s infinite;
  }

  @keyframes blink {
    0%, 100% { opacity: 1; }
    50% { opacity: 0; }
  }

  .analysis-placeholder {
    font-family: 'DM Mono', monospace;
    font-size: 0.72rem;
    color: var(--text-dim);
    letter-spacing: 0.02em;
    line-height: 1.75;
  }

  .analysis-placeholder strong {
    color: var(--cyan);
    font-weight: 500;
  }

  .btn-analyse {
    background: transparent;
    border: 1px solid var(--cyan-dim);
    color: var(--cyan);
    font-family: 'DM Mono', monospace;
    font-size: 0.65rem;
    letter-spacing: 0.14em;
    text-transform: uppercase;
    padding: 7px 14px;
    cursor: pointer;
    border-radius: 2px;
    transition: border-color 0.2s, box-shadow 0.2s, color 0.2s;
  }

  .btn-analyse:hover {
    border-color: var(--cyan);
    box-shadow: var(--glow-cyan);
  }

  .btn-analyse:disabled {
    opacity: 0.35;
    cursor: not-allowed;
    box-shadow: none;
  }

  /* Timestamp footer */
  .footer-bar {
    display: flex;
    justify-content: space-between;
    padding: 12px 32px;
    border-top: 1px solid var(--border);
    font-size: 0.6rem;
    color: var(--text-mute);
    letter-spacing: 0.1em;
    margin-top: 24px;
  }
</style>
</head>
<body>

<header>
  <div class="logo">Sleep Monitor <span>/ CSI-WiFi</span></div>
  <div id="conn-status">
    <div class="status-dot" id="dot"></div>
    <span id="status-text">Connecting</span>
  </div>
</header>

<main>
  <!-- Stats row -->
  <div class="stats-row">
    <div class="card" id="card-br">
      <div class="card-label">Breathing Rate</div>
      <div class="card-ring-layout">
        <svg class="score-ring" viewBox="0 0 56 56">
          <circle class="track" cx="28" cy="28" r="24"/>
          <circle class="fill" id="ring-br" cx="28" cy="28" r="24"
            stroke="#67e8f9"
            stroke-dasharray="150.8"
            stroke-dashoffset="150.8"/>
        </svg>
        <div>
          <div class="card-value cyan" id="br-val">--<span class="card-unit">bpm</span></div>
          <div class="card-sub" id="br-src">&nbsp;</div>
        </div>
      </div>
    </div>
    <div class="card" id="card-hr">
      <div class="card-label">Heart Rate</div>
      <div class="card-ring-layout">
        <svg class="score-ring" viewBox="0 0 56 56">
          <circle class="track" cx="28" cy="28" r="24"/>
          <circle class="fill" id="ring-hr" cx="28" cy="28" r="24"
            stroke="#34d399"
            stroke-dasharray="150.8"
            stroke-dashoffset="150.8"/>
        </svg>
        <div>
          <div class="card-value" id="hr-val">--<span class="card-unit">bpm</span></div>
          <div class="card-sub" id="hr-age">&nbsp;</div>
        </div>
      </div>
    </div>
    <div class="card" id="card-rssi">
      <div class="card-label">Signal Strength</div>
      <div class="card-value" id="rssi-val">--<span class="card-unit">dBm</span></div>
      <div class="card-sub" id="rssi-sub">&nbsp;</div>
    </div>
    <div class="card" id="card-motion">
      <div class="card-label">Motion</div>
      <div class="card-value" id="motion-val">--</div>
      <div class="card-sub" id="persons-sub">&nbsp;</div>
    </div>
    <div class="card" id="card-fall">
      <div class="card-label">Fall Detection</div>
      <div class="card-value" id="fall-val">--</div>
      <div class="card-sub" id="frame-sub">&nbsp;</div>
    </div>
  </div>

  <!-- 3 charts -->
  <div class="charts-row">
    <div class="chart-panel">
      <div class="chart-header">
        <div class="chart-title" style="color:var(--cyan)">Breathing Rate</div>
        <div class="chart-current" id="br-current">-- bpm</div>
      </div>
      <canvas class="chart-canvas" id="canvas-br"></canvas>
      <div class="chart-desc">
        <strong>Normal sleep:</strong> 12–20 bpm &nbsp;·&nbsp;
        <strong>Deep NREM:</strong> 12–16 &nbsp;·&nbsp;
        <strong>REM:</strong> up to 20 &nbsp;·&nbsp;
        Below 8 bpm = apnea risk
      </div>
    </div>
    <div class="chart-panel">
      <div class="chart-header">
        <div class="chart-title" style="color:var(--green)">Heart Rate</div>
        <div class="chart-current" id="hr-current">-- bpm</div>
      </div>
      <canvas class="chart-canvas" id="canvas-hr"></canvas>
      <div class="chart-desc">
        <strong>Normal sleep:</strong> 40–70 bpm &nbsp;·&nbsp;
        Lowest during slow-wave deep sleep &nbsp;·&nbsp;
        Elevated HR during sleep may indicate stress or poor recovery
      </div>
    </div>
    <div class="chart-panel">
      <div class="chart-header">
        <div class="chart-title" style="color:#a78bfa">Breathing Regularity</div>
        <div class="chart-current" id="motion-current">--</div>
      </div>
      <canvas class="chart-canvas" id="canvas-motion"></canvas>
      <div class="chart-desc">
        Rolling standard deviation of last 20 breathing readings &nbsp;·&nbsp;
        <strong>SD &lt;2</strong> stable &nbsp;·&nbsp;
        <strong>SD 2–4</strong> moderate &nbsp;·&nbsp;
        <strong>SD &gt;4</strong> irregular rhythm
      </div>
    </div>
  </div>

  <!-- Analysis + Chat -->
  <div class="bottom-grid">

    <!-- AI Analysis -->
    <div class="panel analysis-panel">
      <div class="panel-header">
        <div class="panel-title">Overnight Analysis</div>
        <button class="btn-analyse" id="btn-analyse" onclick="runAnalysis()">Analyse Night</button>
      </div>
      <div class="panel-body" id="analysis-body">
        <div class="analysis-placeholder">
          Click "Analyse Night" to generate a report powered by Claude AI.<br><br>
          Analysis is grounded against the following published frameworks:<br><br>
          <strong>AASM Clinical Practice Guideline (2025)</strong> — current apnoea event thresholds and scoring criteria for central and obstructive sleep apnea.<br><br>
          <strong>AASM Sleep Staging Manual — Berry et al. (2017)</strong> — respiratory rate norms by sleep stage: 12–16 bpm in NREM slow-wave, up to 20 bpm in REM.<br><br>
          <strong>Saleh, Bertisch et al. — JCSM (2025)</strong> — sleep fragmentation index validated against polysomnography; links movement and arousal patterns to clinical outcomes including apnoea risk.<br><br>
          <strong>HRV in Sleep Apnea — PMC (2025)</strong> — comprehensive review linking reduced heart rate variability to OSA severity; sympathetic and parasympathetic markers during sleep.<br><br>
          <strong>WiFi CSI Breathing Monitoring — PMC (Nov 2024)</strong> — CSI ratio trajectory analysis for contactless breathing rate detection; methodology validation for this sensor type.<br><br>
          <strong>Sensor limitations:</strong> WiFi CSI breathing rate ±2 bpm accuracy; heart rate is indicative only and not a medical-grade reading.
        </div>
      </div>
    </div>

  </div>
</main>

<div class="footer-bar">
  <span id="ts-val">--</span>
  <span>Frame <span id="frame-val">--</span></span>
  <span>WS msgs: <span id="ws-count" style="color:var(--cyan)">0</span></span>
</div>

<script>
// ── History buffers ────────────────────────────────────────────────────────
const MAX_PTS     = 360;
const brHistory   = [];
const hrHistory   = [];
const motionBuf   = [];   // 0/1 per sample slot

// Pre-load last hour from DB so charts and cards survive page refresh
fetch('/history?secs=3600').then(r => r.json()).then(rows => {
  let lastBr = null, lastHr = null, lastRssi = null, lastSource = null, lastMotion = 0;
  rows.forEach(r => {
    if (r.breathing_rate != null) {
      brHistory.push(r.breathing_rate);
      if (brHistory.length > MAX_PTS) brHistory.shift();
      lastBr = r.breathing_rate;
      lastSource = r.source;
    }
    if (r.heart_rate != null && r.heart_rate > 0) {
      hrHistory.push(r.heart_rate);
      if (hrHistory.length > MAX_PTS) hrHistory.shift();
      lastHr = r.heart_rate;
    }
    if (r.rssi != null) lastRssi = r.rssi;
    lastMotion = r.motion_flag ? 1 : 0;
    motionBuf.push(r.motion_flag ? 1 : 0);
    if (motionBuf.length > MAX_PTS) motionBuf.shift();
  });
  if (rows.length) {
    drawCharts();
    // Populate cards immediately so values show before first WS message
    const seed = {};
    if (lastBr  != null) { seed.breathing_rate = lastBr; seed.br_source = lastSource || 'onboard_dsp'; }
    if (lastHr  != null) { seed.heart_rate = lastHr; }
    if (lastRssi != null) { seed.rssi = lastRssi; }
    seed.motion_flag = lastMotion;
    if (Object.keys(seed).length) updateCards(seed);
  }
}).catch(() => {});

// ── WebSocket ──────────────────────────────────────────────────────────────
const dot  = document.getElementById('dot');
const stxt = document.getElementById('status-text');

let _wsCount = 0;
let _ws;

function connectWS() {
  _ws = new WebSocket(`ws://${location.host}/ws`);
  _ws.onopen  = () => { dot.classList.add('live'); stxt.textContent = 'Live'; };
  _ws.onclose = () => {
    dot.classList.remove('live'); stxt.textContent = 'Reconnecting...';
    setTimeout(connectWS, 2000);
  };
  _ws.onmessage = e => {
  document.getElementById('ws-count').textContent = ++_wsCount;
  const d = JSON.parse(e.data);
  updateCards(d);
  if (d.breathing_rate != null) {
    brHistory.push(d.breathing_rate);
    if (brHistory.length > MAX_PTS) brHistory.shift();
    document.getElementById('br-current').textContent = d.breathing_rate.toFixed(1) + ' bpm';
  }
  if (d.heart_rate != null && d.heart_rate > 0) {
    hrHistory.push(d.heart_rate);
    if (hrHistory.length > MAX_PTS) hrHistory.shift();
    document.getElementById('hr-current').textContent = d.heart_rate.toFixed(1) + ' bpm';
  }
  motionBuf.push(d.motion_flag ? 1 : 0);
  if (motionBuf.length > MAX_PTS) motionBuf.shift();
  if (brHistory.length >= 3) {
    const w = brHistory.slice(-20);
    const m = w.reduce((a,b) => a+b, 0) / w.length;
    const sd = Math.sqrt(w.reduce((a,b) => a+(b-m)**2, 0) / w.length);
    const label = sd < 2 ? 'Stable' : sd < 4 ? 'Moderate' : sd < 6 ? 'Irregular' : 'Very irregular';
    document.getElementById('motion-current').textContent = label + '  SD ' + sd.toFixed(1);
  }
  drawCharts();
  };
}
connectWS();

// ── Vitals age ticker — updates "updated Xs ago" on HR card every second ──
window._lastVitalsTs = null;
setInterval(() => {
  const el = document.getElementById('hr-age');
  if (!el) return;
  if (!window._lastVitalsTs) { el.textContent = 'waiting for vitals…'; return; }
  const age = Math.round(Date.now() / 1000 - window._lastVitalsTs);
  const col = age > 20 ? 'var(--amber)' : age > 10 ? 'var(--text-dim)' : 'var(--green)';
  el.style.color = col;
  el.textContent = 'vitals ' + age + 's ago';
}, 1000);

// ── Card updates ───────────────────────────────────────────────────────────
function flashCard(id) {
  const el = document.getElementById(id);
  el.classList.remove('updated');
  void el.offsetWidth;
  el.classList.add('updated');
  setTimeout(() => el.classList.remove('updated'), 600);
}

function updateCards(d) {
  const br = d.breathing_rate;
  const hr = d.heart_rate;

  // Breathing — ring maps 6-30 bpm range
  const brEl = document.getElementById('br-val');
  if (br != null) {
    brEl.innerHTML = br.toFixed(1) + '<span class="card-unit">bpm</span>';
    const normal = br >= 12 && br <= 20;
    brEl.className = 'card-value ' + (normal ? 'cyan' : 'amber');
    document.getElementById('br-src').textContent =
      d.br_source === 'onboard_dsp' ? 'on-board DSP' : 'RSSI / FFT';
    const brPct  = Math.min(1, Math.max(0, (br - 6) / 24));
    const brCirc = 150.8;
    const brRing = document.getElementById('ring-br');
    brRing.style.strokeDashoffset = brCirc * (1 - brPct);
    brRing.setAttribute('stroke', normal ? '#67e8f9' : '#fbbf24');
    flashCard('card-br');
  }

  // Heart rate — ring maps 40-100 bpm range
  if (hr != null && hr > 0) {
    document.getElementById('hr-val').innerHTML =
      hr.toFixed(1) + '<span class="card-unit">bpm</span>';
    const hrPct  = Math.min(1, Math.max(0, (hr - 40) / 60));
    const hrCirc = 150.8;
    document.getElementById('ring-hr').style.strokeDashoffset = hrCirc * (1 - hrPct);
    if (d.vitals_ts) { window._lastVitalsTs = d.vitals_ts; flashCard('card-hr'); }
  }

  // RSSI
  if (d.rssi != null) {
    const rssi = d.rssi;
    const quality = rssi > -60 ? 'Excellent' : rssi > -70 ? 'Good' : rssi > -80 ? 'Fair' : 'Weak';
    document.getElementById('rssi-val').innerHTML =
      rssi + '<span class="card-unit">dBm</span>';
    document.getElementById('rssi-sub').textContent = quality;
    flashCard('card-rssi');
  }

  // Motion
  const motEl = document.getElementById('motion-val');
  if (d.motion_flag) {
    motEl.innerHTML = '<span style="color:var(--amber);text-shadow:var(--glow-amber)">Movement</span>';
  } else {
    motEl.innerHTML = '<span style="color:var(--green)">Still</span>';
  }
  const persons = d.persons ?? 0;
  document.getElementById('persons-sub').textContent =
    persons > 0 ? (persons === 1 ? '1 person detected' : persons + ' persons detected') : 'No presence';

  // Fall detection
  const fallEl = document.getElementById('fall-val');
  if (d.fall_flag) {
    fallEl.innerHTML = '<span style="color:var(--red);text-shadow:0 0 16px rgba(239,68,68,0.6)">FALL</span>';
    document.getElementById('card-fall').style.borderColor = 'rgba(239,68,68,0.5)';
  } else {
    fallEl.innerHTML = '<span style="color:var(--green)">Clear</span>';
    document.getElementById('card-fall').style.borderColor = '';
  }
  document.getElementById('frame-sub').textContent = 'Frame ' + (d.frames ?? '--');

  // Footer
  try { document.getElementById('ts-val').textContent =
    'Last: ' + new Date(d.ts * 1000).toLocaleTimeString('en-GB', {hour12: false}); } catch(e) {}
  document.getElementById('frame-val').textContent = d.frames ?? '--';
}

// ── Chart drawing ──────────────────────────────────────────────────────────
function drawLine(canvasId, data, color, gridLines, fixedMin, fixedMax) {
  const canvas = document.getElementById(canvasId);
  const ctx    = canvas.getContext('2d');
  const W = canvas.width  = canvas.offsetWidth;
  const H = canvas.height = canvas.offsetHeight;
  ctx.clearRect(0, 0, W, H);

  const LW = 42; // left margin for Y-axis labels

  if (data.length < 2) {
    ctx.fillStyle = 'rgba(74,96,128,0.3)';
    ctx.font = '9px DM Mono, monospace';
    ctx.textAlign = 'center';
    ctx.fillText('Waiting for data…', LW + (W - LW) / 2, H / 2);
    ctx.textAlign = 'left';
    return;
  }

  const min = fixedMin !== undefined ? fixedMin : Math.min(...data, ...gridLines) - 1;
  const max = fixedMax !== undefined ? fixedMax : Math.max(...data, ...gridLines) + 1;
  const plotData = data.map(v => Math.min(max, Math.max(min, v)));
  const PW     = W - LW;
  const PAD    = 10;                              // vertical breathing room
  const scaleX = PW / (MAX_PTS - 1);
  const scaleY = (H - PAD * 2) / (max - min || 1);
  const yPos   = v => (H - PAD) - (v - min) * scaleY;
  const offset = MAX_PTS - plotData.length;
  const avg    = plotData.reduce((a, b) => a + b, 0) / plotData.length;

  // Y-axis grid lines + labels
  ctx.font      = '9px DM Mono, monospace';
  ctx.textAlign = 'right';
  gridLines.forEach(v => {
    const y = yPos(v);
    if (y < 2 || y > H - 2) return;
    ctx.strokeStyle = 'rgba(255,255,255,0.11)';
    ctx.lineWidth   = 1;
    ctx.beginPath(); ctx.moveTo(LW, y); ctx.lineTo(W, y); ctx.stroke();
    ctx.fillStyle = 'rgba(139,173,212,0.65)';
    ctx.fillText(v, LW - 5, y + 3);
  });

  // Average line (dashed white)
  const avgY = yPos(avg);
  if (avgY > 2 && avgY < H - 2) {
    ctx.strokeStyle = 'rgba(255,255,255,0.22)';
    ctx.lineWidth   = 1;
    ctx.setLineDash([5, 5]);
    ctx.beginPath(); ctx.moveTo(LW, avgY); ctx.lineTo(W, avgY); ctx.stroke();
    ctx.setLineDash([]);
    ctx.fillStyle   = 'rgba(255,255,255,0.45)';
    ctx.textAlign   = 'left';
    ctx.fillText('avg ' + avg.toFixed(1), LW + 4, avgY - 3);
    ctx.textAlign   = 'right';
  }

  // Y-axis vertical rule
  ctx.strokeStyle = 'rgba(255,255,255,0.08)';
  ctx.lineWidth   = 1;
  ctx.beginPath(); ctx.moveTo(LW, 0); ctx.lineTo(LW, H); ctx.stroke();

  // Glow layer
  ctx.save();
  ctx.globalAlpha  = 0.18;
  ctx.shadowColor  = color;
  ctx.shadowBlur   = 12;
  ctx.strokeStyle  = color;
  ctx.lineWidth    = 8;
  ctx.beginPath();
  plotData.forEach((v, i) => {
    const x = LW + (offset + i) * scaleX, y = yPos(v);
    i === 0 ? ctx.moveTo(x, y) : ctx.lineTo(x, y);
  });
  ctx.stroke();
  ctx.restore();

  // Main line
  ctx.strokeStyle = color; ctx.lineWidth = 1.5;
  ctx.shadowColor = color; ctx.shadowBlur = 4;
  ctx.beginPath();
  plotData.forEach((v, i) => {
    const x = LW + (offset + i) * scaleX, y = yPos(v);
    i === 0 ? ctx.moveTo(x, y) : ctx.lineTo(x, y);
  });
  ctx.stroke();
  ctx.shadowBlur = 0;

  // Current value dot
  const lv = plotData[plotData.length - 1];
  const lx = LW + (offset + plotData.length - 1) * scaleX;
  const ly = yPos(lv);
  ctx.beginPath();
  ctx.arc(lx, ly, 3.5, 0, Math.PI * 2);
  ctx.fillStyle = color; ctx.shadowColor = color; ctx.shadowBlur = 10;
  ctx.fill();
  ctx.shadowBlur = 0;
}

function computeRollingSD(data, win) {
  const out = [];
  data.forEach((_, i) => {
    const slice = data.slice(Math.max(0, i - win + 1), i + 1);
    if (slice.length < 3) return;
    const m = slice.reduce((a,b) => a+b, 0) / slice.length;
    const sd = Math.sqrt(slice.reduce((a,b) => a+(b-m)**2, 0) / slice.length);
    out.push(Math.round(sd * 10) / 10);
  });
  return out;
}

function drawApnea(canvasId, brData) {
  const canvas = document.getElementById(canvasId);
  const ctx    = canvas.getContext('2d');
  const W = canvas.width  = canvas.offsetWidth;
  const H = canvas.height = canvas.offsetHeight;
  ctx.clearRect(0, 0, W, H);

  const LEG = 18; // bottom legend strip
  const PLOT_H = H - LEG;

  if (brData.length === 0) {
    ctx.fillStyle = 'rgba(74,96,128,0.3)';
    ctx.font = '9px DM Mono, monospace';
    ctx.textAlign = 'center';
    ctx.fillText('Waiting for data…', W / 2, PLOT_H / 2);
    ctx.textAlign = 'left';
    return;
  }

  const scaleX = W / MAX_PTS;
  const offset = MAX_PTS - brData.length;
  const barW   = Math.max(2, scaleX - 0.5);

  function brColor(br) {
    if (br == null)  return null;
    if (br < 8)      return { fill: 'rgba(239,68,68,0.95)',   glow: '#ef4444' };  // apnea risk
    if (br < 12)     return { fill: 'rgba(251,191,36,0.85)',  glow: '#fbbf24' };  // low
    if (br <= 20)    return { fill: 'rgba(52,211,153,0.75)',  glow: '#34d399' };  // normal
    if (br <= 24)    return { fill: 'rgba(251,146,60,0.85)',  glow: '#fb923c' };  // elevated
    return           { fill: 'rgba(248,113,113,0.95)',        glow: '#f87171' };  // high
  }

  // Normal baseline (subtle)
  ctx.fillStyle = 'rgba(52,211,153,0.06)';
  ctx.fillRect(0, 0, W, PLOT_H);

  brData.forEach((br, i) => {
    if (br == null || (br >= 12 && br <= 20)) return;  // normal = silent
    const c = brColor(br);
    if (!c) return;
    const x = (offset + i) * scaleX;
    ctx.fillStyle   = c.fill;
    ctx.shadowColor = c.glow;
    ctx.shadowBlur  = 4;
    ctx.fillRect(x, 0, barW, PLOT_H);
  });
  ctx.shadowBlur = 0;

  // Divider
  ctx.strokeStyle = 'rgba(255,255,255,0.06)';
  ctx.lineWidth   = 1;
  ctx.beginPath(); ctx.moveTo(0, PLOT_H); ctx.lineTo(W, PLOT_H); ctx.stroke();

  // Legend
  const legend = [
    { color: '#34d399', label: 'normal' },
    { color: '#fbbf24', label: '<12 low' },
    { color: '#ef4444', label: '<8 apnea risk' },
    { color: '#fb923c', label: '>20 elevated' },
    { color: '#f87171', label: '>24 high' },
  ];
  ctx.font = '7.5px DM Mono, monospace';
  let lx = 4;
  legend.forEach(item => {
    ctx.fillStyle = item.color;
    ctx.fillRect(lx, PLOT_H + 4, 7, 7);
    ctx.fillStyle = 'rgba(139,173,212,0.65)';
    ctx.fillText(item.label, lx + 9, PLOT_H + 12);
    lx += 9 + ctx.measureText(item.label).width + 8;
  });
}

function drawCharts() {
  drawLine('canvas-br',     brHistory,                    '#67e8f9', [8, 12, 20, 28], 0,  34);
  drawLine('canvas-hr',     hrHistory,                    '#34d399', [40, 50, 60, 70, 80, 90, 100],      35, 110);
  drawLine('canvas-motion', computeRollingSD(brHistory, 20), '#a78bfa', [1, 2, 3, 4, 5, 6, 7, 8],        0,  10);
}

window.addEventListener('resize', drawCharts);

// ── Markdown renderer ──────────────────────────────────────────────────────
function renderMd(text) {
  const normalised = text.replace(/([^\n])\n\*\*/g, '$1\n\n**');
  return normalised
    .split(/\n\n+/)
    .filter(p => p.trim())
    .map(p => {
      const line = p.trim().replace(/\n/g, ' ');
      const inlineBold = s => s.replace(/\*\*([^*]+)\*\*/g, '<strong>$1</strong>');
      // Paragraph that opens with **Heading** — heading on its own line, body beneath
      const headingMatch = line.match(/^\*\*([^*]+)\*\*[:\s]*(.*)/s);
      if (headingMatch) {
        const heading = headingMatch[1].trim();
        const body    = inlineBold(headingMatch[2].trim());
        if (body) {
          return `<div class="analysis-section"><span class="section-heading">${heading}</span><p class="section-body">${body}</p></div>`;
        }
        return `<span class="section-heading">${heading}</span>`;
      }
      return '<p class="section-body">' + inlineBold(line) + '</p>';
    })
    .join('');
}

// ── AI Analysis (SSE) ──────────────────────────────────────────────────────
function runAnalysis() {
  const btn  = document.getElementById('btn-analyse');
  const body = document.getElementById('analysis-body');
  btn.disabled = true;
  btn.textContent = 'Analysing...';

  body.innerHTML = '<div class="analysis-text" id="analysis-stream"></div>';
  const target = document.getElementById('analysis-stream');
  let buffer = '';

  fetch('/api/analyse', { method: 'POST' })
    .then(r => {
      if (!r.ok) throw new Error('Server error ' + r.status);
      const reader = r.body.getReader();
      const decoder = new TextDecoder();

      function read() {
        reader.read().then(({ done, value }) => {
          if (done) {
            target.innerHTML = renderMd(buffer) || buffer;
            btn.disabled = false;
            btn.textContent = 'Re-analyse';
            return;
          }
          const chunk = decoder.decode(value, { stream: true });
          chunk.split('\n').forEach(line => {
            if (line.startsWith('data: ')) {
              try { buffer += JSON.parse(line.slice(6)); } catch(e) { buffer += line.slice(6); }
              target.innerHTML = renderMd(buffer) + '<span class="cursor"></span>';
              body.scrollTop = body.scrollHeight;
            }
          });
          read();
        });
      }
      read();
    })
    .catch(err => {
      body.innerHTML = `<div class="analysis-placeholder">Error: ${err.message}</div>`;
      btn.disabled = false;
      btn.textContent = 'Retry';
    });
}

</script>
</body>
</html>"""

# ---------------------------------------------------------------------------
# Route handlers
# ---------------------------------------------------------------------------

async def dashboard_handler(request):
    from aiohttp import web
    return web.Response(
        text=DASHBOARD_HTML,
        content_type="text/html",
        headers={"Cache-Control": "no-store"},
    )


async def ws_handler(request):
    from aiohttp import web
    ws = web.WebSocketResponse()
    await ws.prepare(request)
    state: State = request.app["state"]
    state.ws_clients.add(ws)
    if state.latest:
        await ws.send_str(json.dumps({**state.latest, "ts": round(state.latest.get("ts", time.time()), 3)}))
    try:
        async for _ in ws:
            pass
    finally:
        state.ws_clients.discard(ws)
    return ws


async def history_handler(request):
    from aiohttp import web
    conn = request.app["conn"]
    secs = int(request.query.get("secs", 3600))
    return web.json_response(recent_readings(conn, secs))


async def analyse_handler(request):
    from aiohttp import web
    from analysis import overnight_analysis

    conn = request.app["conn"]
    resp = web.StreamResponse(
        status=200,
        headers={
            "Content-Type": "text/event-stream",
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        },
    )
    await resp.prepare(request)

    try:
        async for chunk in overnight_analysis(conn):
            await resp.write(f"data: {json.dumps(chunk)}\n\n".encode())
    except Exception as exc:
        await resp.write(f"data: {json.dumps('[Error: ' + str(exc) + ']')}\n\n".encode())

    await resp.write_eof()
    return resp


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

async def main():
    from aiohttp import web

    conn  = init_db(DB_PATH)
    state = State()
    loop  = asyncio.get_event_loop()

    # Pre-populate state from most recent DB readings so dashboard isn't blank after restart
    last_br = conn.execute(
        "SELECT breathing_rate, source FROM readings WHERE breathing_rate IS NOT NULL ORDER BY ts DESC LIMIT 1"
    ).fetchone()
    last_hr = conn.execute(
        "SELECT heart_rate FROM readings WHERE heart_rate IS NOT NULL AND heart_rate > 0 ORDER BY ts DESC LIMIT 1"
    ).fetchone()
    last_rssi = conn.execute("SELECT rssi FROM readings WHERE rssi IS NOT NULL ORDER BY ts DESC LIMIT 1").fetchone()
    if last_br:
        state.latest["breathing_rate"] = last_br[0]
        state.latest["br_source"] = last_br[1]
    if last_hr:
        state.latest["heart_rate"] = last_hr[0]
    if last_rssi:
        state.latest["rssi"] = last_rssi[0]

    loop.run_in_executor(None, read_serial, state, conn, loop)

    async def heartbeat():
        while True:
            await asyncio.sleep(1)
            if state.ws_clients and state.latest:
                msg = json.dumps({**state.latest, "ts": round(time.time(), 3)})
                dead = set()
                for ws in state.ws_clients:
                    if not ws.closed:
                        asyncio.ensure_future(ws.send_str(msg))
                    else:
                        dead.add(ws)
                state.ws_clients -= dead

    asyncio.ensure_future(heartbeat())

    app = web.Application()
    app["state"] = state
    app["conn"]  = conn
    app.router.add_get("/",           dashboard_handler)
    app.router.add_get("/ws",         ws_handler)
    app.router.add_get("/history",    history_handler)
    app.router.add_post("/api/analyse", analyse_handler)

    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, DASH_HOST, DASH_PORT).start()

    print(f"Dashboard: http://{DASH_HOST}:{DASH_PORT}")
    print("Press Ctrl+C to stop.")

    try:
        await asyncio.Event().wait()
    except (KeyboardInterrupt, asyncio.CancelledError):
        pass
    finally:
        await runner.cleanup()
        conn.close()


if __name__ == "__main__":
    asyncio.run(main())
