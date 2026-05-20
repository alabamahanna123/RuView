import sqlite3, time
conn = sqlite3.connect("data/sleep.db")

row = conn.execute(
    "SELECT ts, heart_rate, breathing_rate FROM readings WHERE source='onboard_dsp' ORDER BY ts DESC LIMIT 1"
).fetchone()
if row:
    print(f"Last Vitals: t-{round(time.time()-row[0])}s  BR={row[2]}  HR={row[1]}")
else:
    print("No Vitals in DB")

# Show last 5 distinct HR values
rows = conn.execute(
    "SELECT ts, heart_rate FROM readings WHERE heart_rate IS NOT NULL AND heart_rate > 0 ORDER BY ts DESC LIMIT 20"
).fetchall()
print("\nRecent HR readings:")
seen = []
for r in rows:
    if r[1] not in seen:
        seen.append(r[1])
        print(f"  t-{round(time.time()-r[0])}s  HR={r[1]}")
    if len(seen) >= 5:
        break
