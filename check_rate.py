import sqlite3, time
conn = sqlite3.connect("data/sleep.db")
rows = conn.execute(
    "SELECT ts, heart_rate, breathing_rate FROM readings WHERE source='onboard_dsp' ORDER BY ts DESC LIMIT 10"
).fetchall()
print("Recent onboard_dsp readings (newest first):")
now = time.time()
prev_ts = None
for r in rows:
    gap = f"  gap={round(r[0]-prev_ts)}s" if prev_ts else ""
    print(f"  t-{round(now-r[0])}s  HR={r[1]}  BR={r[2]}{gap}")
    prev_ts = r[0]
