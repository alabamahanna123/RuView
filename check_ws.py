import asyncio, websockets, json, time

async def check():
    uri = "ws://127.0.0.1:8765/ws"
    async with websockets.connect(uri) as ws:
        last = {}
        start = time.time()
        count = 0
        while time.time() - start < 20:
            msg = await asyncio.wait_for(ws.recv(), timeout=5)
            d = json.loads(msg)
            count += 1
            br = d.get("breathing_rate")
            hr = d.get("heart_rate")
            src = d.get("br_source","?")
            changed = br != last.get("br") or hr != last.get("hr")
            if count <= 3 or changed:
                print(f"msg#{count} t={round(time.time()-start,1)}s  BR={br}  HR={hr}  src={src}  {'CHANGED' if changed else ''}")
            last = {"br": br, "hr": hr}
        print(f"\nTotal: {count} msgs in 20s")

asyncio.run(check())
