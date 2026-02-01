import asyncio
from typing import Dict, List, Optional
from datetime import datetime
from src.manager import broadcaster
from src.persistence.database import ProfileManager
from src.engine.mqtt_engine import MQTTEngine
from src.models.packets import MQTTPacket
from src.manager.broadcaster import BroadcasterService

class SessionManager:
    def __init__(self, engine: MQTTEngine, broadcaster: BroadcasterService | None =None, db: ProfileManager | None =None):
        self.engine = engine
        self.broadcaster = broadcaster
        self.db = db
        self.history: List[MQTTPacket] = []
        self.is_active = False
        self.connection_error: Optional[str] = None
        self.pending_acks: Dict[int, MQTTPacket] = {}

    async def start_session(self):
        """
        Performs handshake and starts the background listening loop
        which feeds the history.
        """
        self.is_active = True
        try:
            # Identity/Handshake phase
            await self.engine.handshake()

            # Start the continuous monitoring loop
            while self.is_active:
                # This call waits (blocks) until a full packet arrives
                packet = await self.engine.parse_next()
                self._process_incoming_packet(packet)

        except asyncio.IncompleteReadError:
            self.connection_error = "Remote broker disconnected unexpectedly."
            self._handle_disconnect()
        except Exception as e:
            self.connection_error = f"Internal Error: {e}"
            self._handle_disconnect()
        finally:
            self.is_active = False

    def _process_incoming_packet(self, packet: MQTTPacket):
        """
        Routes incoming packets to logic handlers.
        """
        self.history.append(packet)

        if self.db:
            self.db.log_packet(packet.to_dict())

        if packet.packet_type == "PUBACK":
            # Extract PID from the details we parsed in the engine
            pid = packet.details.get("packet_id")
            if pid in self.pending_acks:
                # Match found! Update the original outgoing message
                original_msg = self.pending_acks.pop(pid)
                original_msg.details["status"] = "Confirmed"
                original_msg.details["confirmed_at"] = packet.timestamp

        if self.broadcaster:
            asyncio.create_task(self.broadcaster.push_event(packet.to_dict()))

    async def publish_secure(self, topic: str, payload: str):
        """
        A high-level action that handles the 'Pending' state before sending.
        """
        # Get next ID from engine
        pid = self.engine.packet_id_counter

        # Create the 'Pending' packet record for the UI
        outbound_pkt = MQTTPacket(
            timestamp=datetime.now(),
            direction="TX",
            packet_type="PUBLISH",
            raw_bytes=b"", # Optional: Could be filled by engine
            details={
                "topic": topic, 
                "payload": payload, 
                "packet_id": pid, 
                "status": "Pending"
            },
            length=0 
        )

        # Track it
        self.pending_acks[pid] = outbound_pkt
        self.history.append(outbound_pkt)

        # Tell the engine to actually put the bytes on the wire
        await self.engine.send(topic, payload)

    def _handle_disconnect(self):
        """Updates UI state for all pending work when the connection dies."""
        for pkt in self.pending_acks.values():
            pkt.details["status"] = "Failed (Disconnect)"
        self.pending_acks.clear()
