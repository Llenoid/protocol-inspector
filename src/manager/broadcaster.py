import asyncio
from typing import Set, List
from fastapi import WebSocket

class BroadcasterService:
    def __init__(self, interval_ms: int = 100):
        self.active_connections: Set[WebSocket] = set()
        self.batch: List[dict] = []
        self.interval = interval_ms / 1000.0
        self._lock = asyncio.Lock()

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.add(websocket)

    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)

    async def push_event(self, data: dict):
        async with self._lock:
            self.batch.append(data)

    async def run_loop(self):
        """Flushes the bucket to all connected clients."""
        while True:
            await asyncio.sleep(self.interval)
            async with self._lock:
                if not self.batch or not self.active_connections:
                    continue
                payload = self.batch
                self.batch = []

            for ws in list(self.active_connections):
                try:
                    await ws.send_json({"type": "PACKET_BATCH", "data": payload})
                except:
                    self.disconnect(ws)
