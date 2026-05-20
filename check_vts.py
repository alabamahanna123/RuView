import asyncio, websockets, json, time

async def check():
    uri = "ws://127.0.0.1:8765/ws"
    async with websockets.connect(uri) as ws:
        for _ in range(5):
            msg = await asyncio.wait_for(ws.recv(), timeout=5)
            d = json.loads(msg)
            vts = d.get("vitals_ts")
            age = round(time.time() - vts, 1) if vts else None
            print(f"vitals_ts={vts}  age={age}s  hr={d.get('heart_rate')}")

asyncio.run(check())
