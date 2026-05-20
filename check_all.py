import sqlite3, time
conn = sqlite3.connect("data/sleep.db")
rows = conn.execute(
    "SELECT ts, heart_rate, breathing_rate, source FROM readings ORDER BY ts DESC LIMIT 20"
).fetchall()
print("Last 20 readings (all sources):")
for r in rows:
    print(f"  t-{round(time.time()-r[0])}s  HR={r[1]}  BR={r[2]}  src={r[3]}")
