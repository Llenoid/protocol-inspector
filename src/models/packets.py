from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict


@dataclass
class MQTTPacket:
    """Represents a single 'event' in the Protocol Inspector"""
    timestamp: datetime
    direction: str    # "TX" (Sent) or "RX" (Received)
    packet_type: str # "CONNECT", "PUBLISH", "PINGRESP", etc.
    raw_bytes: bytes  # The actual hex data for deep inpection
    # Details specific to the type (e.g., {"topic": "a/b", "payload": "..."})
    details: Dict[str, Any]
    # 'Remaining Length' as reported by the protocol
    length: int
