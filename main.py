import asyncio
from datetime import datetime
from typing import Optional
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from src.models.packets import MQTTPacket, PacketField
from src.engine.mqtt_engine import MQTTEngine
from src.manager.orchestrator import SessionManager
from src.manager.broadcaster import BroadcasterService
from src.persistence.database import ProfileManager

app = FastAPI(title="PostmanX Backend")
broadcaster = BroadcasterService(interval_ms=100)
db = ProfileManager()
active_session: Optional[SessionManager] = None

@app.on_event("startup")
async def startup():
    asyncio.create_task(broadcaster.run_loop())

@app.websocket("/ws/events")
async def websocket_endpoint(websocket: WebSocket):
    await broadcaster.connect(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        broadcaster.disconnect(websocket)

@app.post("/connect/{profile_id}")
async def connect_to_broker(profile_id: int):
    global active_session
    
    profiles = db.get_profiles()
    profile = next((p for p in profiles if p['id'] == profile_id), None)
    
    if not profile:
        raise HTTPException(status_code=404, detail="Profile not found")

    try:
        reader, writer = await asyncio.open_connection(profile['host'], profile['port'])
        engine = MQTTEngine(reader, writer)
        active_session = SessionManager(engine, broadcaster, db)
        
        asyncio.create_task(active_session.start_session())
        db.update_last_connected(profile['name'])
        
        return {"status": "connected"}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/profiles")
async def get_profiles():
    return db.get_profiles()

@app.get("/history")
async def get_history():
    if active_session:
        return [p.to_dict() for p in active_session.history]
    return []

@app.post("/test/inject-mock-packet")
async def inject_mock_packet():
    """
    Question: How to trigger a mock connection/data?
    This route allows you to 'Push' a fake packet into the WebSocket 
    so you can see it in your WebSocket tester without a real broker.
    """
    mock_packet = MQTTPacket(
        timestamp=datetime.now(),
        direction="RX",
        packet_type="PUBLISH",
        raw_bytes=b"\x30\x0a\x00\x05topic\x68\x69", # Mock bytes
        length=10,
        details={"topic": "sensors/test", "payload": "hello", "packet_id": 5},
        fields=[
            PacketField("Header", 0, 1, "0x30", "Fixed Header"),
            PacketField("Length", 1, 1, 10, "Remaining Length"),
            PacketField("Topic", 2, 7, "sensors/test", "Topic Filter"),
            PacketField("Payload", 9, 1, "h", "Message Data")
        ]
    )
    
    # Manually push to the broadcaster as if the engine found it
    await broadcaster.push_event(mock_packet.to_dict())
    return {"status": "Mock packet injected into WebSocket stream"}
