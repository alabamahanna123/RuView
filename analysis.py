"""
AI analysis layer — Claude Haiku integration.

Provides:
  - overnight_analysis(conn)  → async generator of SSE text chunks
"""

import json
import time
from pathlib import Path

import anthropic
from dotenv import dotenv_values

_env = dotenv_values(Path(__file__).parent / ".env")
_client = anthropic.Anthropic(api_key=_env.get("ANTHROPIC_API_KEY"))

SYSTEM_PROMPT = """\
You are a sleep health analyst reviewing sensor data from a WiFi-based bedroom monitor. \
The device measures breathing rate through radio-frequency interference and heart rate \
through on-chip signal processing.

Communication rules — non-negotiable:
- Write in British English throughout.
- Write for a general adult reader with no medical background. Explain what each number \
means in everyday terms. Avoid unexplained jargon; if a technical term is necessary, \
define it in plain English immediately after.
- Use clear, confident prose. No bullet points in narrative sections. Flowing paragraphs only.
- Never use em dashes. Use commas, colons, semicolons, or full stops instead.
- Be precise with numbers. Quote specific values and times.
- Structure your response with bold section headings using **Heading** format.
- Where a reading falls outside the normal range, explain clearly what that means for \
the person, not just that it is "outside range".
- Acknowledge sensor limitations honestly: breathing rate has ±2 bpm accuracy; \
heart rate from this device is a rough guide only, not a clinical reading.

Reference frameworks used in this analysis:
- AASM Clinical Practice Guideline (2025): current apnoea event thresholds and \
scoring criteria for central and obstructive sleep apnea.
- AASM Sleep Staging Manual, Berry et al. (2017): respiratory rate norms by sleep \
stage — 12-16 bpm in NREM slow-wave, up to 20 bpm in REM.
- Saleh, Bertisch et al., JCSM (2025): sleep fragmentation index validated against \
polysomnography; links movement and arousal patterns to apnoea risk and clinical outcomes.
- HRV in Sleep Apnea, PMC (2025): comprehensive review linking reduced HRV to OSA \
severity; use sympathetic/parasympathetic markers when interpreting heart rate data.
- WiFi CSI Breathing Monitoring, PMC (Nov 2024): CSI ratio trajectory analysis for \
contactless breathing rate detection; methodology validation for this sensor type.

What normal looks like during sleep (adult):
- Breathing rate: 12 to 20 breaths per minute. Slower (12-16) in deep sleep, \
slightly faster (up to 20) during dreaming sleep.
- Heart rate: 40 to 70 beats per minute during sleep, at its lowest in deep sleep.
- Movement: 30 to 40 position shifts across an 8-hour night is normal. More than \
60 suggests restless or fragmented sleep.
- Concern threshold: breathing dropping below 8 breaths per minute, or spiking above \
25 breaths per minute, sustained for more than 10 seconds may indicate a breathing \
interruption worth noting.
"""


def _format_night_data(conn) -> str:
    """Summarise the last 8 hours of readings into a structured prompt block."""
    import datetime
    cutoff = time.time() - 8 * 3600

    # Detect whether new columns exist (fall_flag, persons may be absent in old DBs)
    existing_cols = {row[1] for row in conn.execute("PRAGMA table_info(readings)")}
    has_fall = "fall_flag" in existing_cols and "persons" in existing_cols

    if has_fall:
        cur = conn.execute(
            "SELECT ts, breathing_rate, heart_rate, motion_flag, fall_flag, persons, rssi, source "
            "FROM readings WHERE ts > ? ORDER BY ts",
            (cutoff,),
        )
    else:
        cur = conn.execute(
            "SELECT ts, breathing_rate, heart_rate, motion_flag, 0, 0, rssi, source "
            "FROM readings WHERE ts > ? ORDER BY ts",
            (cutoff,),
        )

    rows = cur.fetchall()
    if not rows:
        return "No data recorded for the past 8 hours."

    # Bucket into 5-minute bins
    bins: dict[int, list] = {}
    for row in rows:
        ts = row[0]
        bucket = int(ts // 300)
        bins.setdefault(bucket, []).append(row)

    lines = ["TIME (UTC+0)   BR(bpm)  HR(bpm)  MOTION  FALL  PERSONS  RSSI   SOURCE"]
    motion_total = 0
    fall_events = []
    br_values = []
    hr_values = []

    for bucket in sorted(bins):
        chunk = bins[bucket]
        ts_avg = sum(r[0] for r in chunk) / len(chunk)
        t = datetime.datetime.utcfromtimestamp(ts_avg).strftime("%H:%M")

        br_vals = [r[1] for r in chunk if r[1] is not None]
        hr_vals = [r[2] for r in chunk if r[2] is not None and r[2] > 0]
        motion_sum = sum(r[3] for r in chunk if r[3])
        fall_sum   = sum(r[4] for r in chunk if r[4])
        persons_max = max((r[5] for r in chunk), default=0)
        rssi_list  = [r[6] for r in chunk if r[6]]
        rssi_avg   = int(sum(rssi_list) / len(rssi_list)) if rssi_list else 0
        source     = chunk[-1][7] or "rssi_fft"

        br_mean = round(sum(br_vals) / len(br_vals), 1) if br_vals else None
        hr_mean = round(sum(hr_vals) / len(hr_vals), 1) if hr_vals else None

        if br_mean:
            br_values.append(br_mean)
        if hr_mean:
            hr_values.append(hr_mean)
        motion_total += motion_sum
        if fall_sum:
            fall_events.append(t)

        br_str = f"{br_mean:5.1f}" if br_mean else "  ---"
        hr_str = f"{hr_mean:5.1f}" if hr_mean else "  ---"
        fall_str = "YES" if fall_sum else " no"
        lines.append(
            f"  {t}        {br_str}    {hr_str}   {motion_sum:3d}   {fall_str}    {persons_max:2d}  {rssi_avg:4d}   {source}"
        )

    # Summary stats
    if br_values:
        import statistics
        br_mean_night = round(sum(br_values) / len(br_values), 1)
        br_min = min(br_values)
        br_max = max(br_values)
        br_sd = round(statistics.stdev(br_values), 2) if len(br_values) > 1 else 0
    else:
        br_mean_night = br_min = br_max = br_sd = None

    if hr_values:
        hr_mean_night = round(sum(hr_values) / len(hr_values), 1)
    else:
        hr_mean_night = None

    lines.append("")
    lines.append("SUMMARY")
    if br_mean_night:
        lines.append(f"  Breathing: mean {br_mean_night} bpm, range {br_min}-{br_max}, SD {br_sd}")
    if hr_mean_night:
        lines.append(f"  Heart rate: mean {hr_mean_night} bpm")
    lines.append(f"  Motion events: {motion_total}")
    if fall_events:
        lines.append(f"  Fall alerts: {len(fall_events)} at {', '.join(fall_events)}")
    else:
        lines.append("  Fall alerts: none")
    lines.append(f"  Data points: {len(rows)} readings over {len(bins)} 5-min windows")

    # Anomaly flagging
    anomalies = []
    if br_mean_night and br_sd:
        threshold_hi = br_mean_night + 2 * br_sd
        threshold_lo = br_mean_night - 2 * br_sd
        for bucket in sorted(bins):
            chunk = bins[bucket]
            br_vals = [r[1] for r in chunk if r[1] is not None]
            if not br_vals:
                continue
            br_bin = sum(br_vals) / len(br_vals)
            if br_bin > threshold_hi or br_bin < threshold_lo:
                ts_avg = sum(r[0] for r in chunk) / len(chunk)
                t = datetime.datetime.utcfromtimestamp(ts_avg).strftime("%H:%M")
                anomalies.append(f"  {t}: BR {br_bin:.1f} bpm (2σ threshold: {threshold_lo:.1f}-{threshold_hi:.1f})")

    if anomalies:
        lines.append("")
        lines.append("ANOMALIES (>2σ from night mean):")
        lines.extend(anomalies)

    return "\n".join(lines)


def _seven_night_baseline(conn) -> str | None:
    """Compute 7-night rolling averages if sufficient history exists."""
    cutoff = time.time() - 7 * 24 * 3600
    cur = conn.execute(
        "SELECT breathing_rate, heart_rate FROM readings "
        "WHERE ts > ? AND breathing_rate IS NOT NULL",
        (cutoff,),
    )
    rows = cur.fetchall()
    if len(rows) < 50:
        return None

    br_vals = [r[0] for r in rows if r[0]]
    hr_vals = [r[1] for r in rows if r[1] and r[1] > 0]

    if not br_vals:
        return None

    import statistics
    br_mean = round(sum(br_vals) / len(br_vals), 1)
    br_sd = round(statistics.stdev(br_vals), 2) if len(br_vals) > 1 else 0
    hr_mean = round(sum(hr_vals) / len(hr_vals), 1) if hr_vals else None

    lines = [f"7-night baseline: BR {br_mean} ±{br_sd} bpm"]
    if hr_mean:
        lines.append(f"7-night baseline: HR {hr_mean} bpm")
    return ", ".join(lines)


async def overnight_analysis(conn):
    """Async generator yielding SSE-formatted text chunks from Claude."""
    night_data = _format_night_data(conn)
    baseline = _seven_night_baseline(conn)

    user_content = "Please provide an overnight sleep analysis based on the following sensor data.\n\n"
    user_content += "SENSOR DATA:\n" + night_data
    if baseline:
        user_content += "\n\nHISTORICAL BASELINE:\n" + baseline
    user_content += (
        "\n\nRespond with exactly four sections, each headed in bold. "
        "Be brief: one to two sentences per section maximum. No padding, no repetition.\n\n"
        "**Summary** — one sentence verdict on the overall night.\n"
        "**What the data shows** — two sentences max covering breathing, heart rate, and movement.\n"
        "**Worth noting** — one sentence on anything outside normal ranges, or 'Nothing unusual.'\n"
        "**Suggestion** — one concrete action.\n\n"
        "Prose only. No bullet points. No em dashes. Plain English."
    )

    with _client.messages.stream(
        model="claude-haiku-4-5-20251001",
        max_tokens=400,
        system=SYSTEM_PROMPT,
        messages=[{"role": "user", "content": user_content}],
    ) as stream:
        for text in stream.text_stream:
            yield text


