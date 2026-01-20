from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Dict

@dataclass
class PacketField:
    """Represents a specific segment of the binary data."""
    name: str
    offset: int
    length: int
    value: Any
    description: str = ""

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
