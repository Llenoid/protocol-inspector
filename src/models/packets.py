from dataclasses import dataclass, field
from datetime import datetime
from enum import IntEnum
from typing import Any

@dataclass
class PacketField:
    """Represents a specific segment of the binary data."""
    name: str
    offset: int
    length: int
    value: Any
    description: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "offset": self.offset,
            "length": self.length,
            "value": str(self.value),
            "description": self.description
        }

@dataclass
class MQTTPacket:
    """Represents a single 'event' in the Protocol Inspector"""
    timestamp: datetime
    direction: str    # "TX" (Sent) or "RX" (Received)
    packet_type: str # "CONNECT", "PUBLISH", "PINGRESP", etc.
    raw_bytes: bytes  # The actual hex data for deep inpection
    # 'Remaining Length' as reported by the protocol
    length: int
    # Details specific to the type (e.g., {"topic": "a/b", "payload": "..."})
    details: dict[str, Any] = field(default_factory=dict)
    # Low-level mapping for the 'X-ray' view
    # This allows a UI to highlight specific bytes
    fields: list[PacketField] = field(default_factory=list)

    def get_hex_view(self) -> str:
        """Utility for hte UI to show space-separated hex."""
        return " ".join(f"{b:02X}" for b in self.raw_bytes)

    def to_dict(self) -> dict[str, Any]:
        return {
            "timestamp": self.timestamp.isoformat(),
            "direction": self.direction,
            "type": self.packet_type,
            "length": self.length,
            "raw_bytes": list(self.raw_bytes),
            "details": self.details,
            "fields": [f.to_dict() for f in self.fields]
        }

class MQTTPacketType(IntEnum):
    """
    Standard MQTT 3.1.1 Packet Types.
    Using IntEnum allows us to use .name for UI labels and .value for logic.
    """
    CONNECT = 1
    CONNACK = 2
    PUBLISH = 3
    PUBACK = 4
    PUBREC = 5
    PUBREL = 6
    PUBCOMP = 7
    SUBSCRIBE = 8
    SUBACK = 9
    UNSUBSCRIBE = 10
    UNSUBACK = 11
    PINGREQ = 12
    PINGRESP = 13
    DISCONNECT = 14
