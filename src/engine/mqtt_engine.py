from asyncio import StreamReader, StreamWriter
from datetime import datetime
import struct
from typing import override
from src.engine.base import BaseProtocolEngine, Payload
from src.models.packets import MQTTPacket


class MQTTEngine(BaseProtocolEngine[MQTTPacket]):

    def __init__(self, reader: StreamReader, writer: StreamWriter):
        super().__init__(reader, writer)
        self.packet_id_counter = 1  # Standard MQTT requirement
        self.protocol_name = "MQTT"
        self.protocol_level = 0x04 # 3.1.1

    @override
    async def handshake(self):
        """
        Implements the CONNECT packet send logic.
        Reflects a 'Clean Session' connection for the Toolkit.
        """
        # Variable Header: Name, Level(4), Flags(Clean Session=0x02), KeepAlive(60s)
        v_header = struct.pack("!H4sBBH", 4, b"MQTT", 4, 0x02, 60)

        # Payload: Client ID (Standard MQTT String)
        client_id = "DevToolkit_Pi4".encode('utf-8')
        payload = struct.pack("!H", len(client_id)) + client_id

        # Assembly with 1-byte length (assuming < 127 for handshake)
        rem_len = len(v_header) + len(payload)
        packet = b'\x10' + struct.pack("!B", rem_len) + v_header + payload

        if self.writer is None:
            return

        self.writer.write(packet)
        await self.writer.drain()

    @override
    async def send(self, destination: str, payload: Payload):
        """Implement the PUBLISH packet logic here."""
        pass

    @override
    async def parse_next(self) -> MQTTPacket:
        """
        The Framing Loop: Reads the stream and converts bytes to MQTTPacket objects.
        This follows the 'Pure Parser' pattern.
        """
        # Read Fixed Header Byte 1 (Type & Flags)
        fixed_header = await self.reader.readexactly(1)
        byte1 = fixed_header[0]

        # Decode the variable length (The core protocol challenge)
        remaining_length = await self.decode_remaining_length()

        # Read the variable header and payload based on length
        packet_body = await self.reader.readexactly(remaining_length)

        # Map the internal byte1 to a human-readable type
        types = {1: "CONNECT", 2: "CONNACK", 3: "PUBLISH", 4: "PUBACK", 
                 8: "SUBSCRIBE", 9: "SUBACK", 12: "PINGREQ", 13: "PINGRESP"}
        p_type_val = byte1 >> 4
        p_type_name = types.get(p_type_val, f"UNKNOWN({p_type_val})")

        # Build the immutable model for the UI/Session Manager
        return MQTTPacket(
            timestamp=datetime.now(),
            direction="RX",
            packet_type=p_type_name,
            raw_bytes=fixed_header + struct.pack("!B", remaining_length) + packet_body, # simplified raw view
            details={}, # Future logic: specialized parsing based on type
            length=remaining_length
        )

    async def decode_remaining_length(self) -> int:
        """
        TASK: Implement the MQTT variable-length integer decoding.
        Refer to the 'continuation bit' logic: 
        Keep reading bytes as long as the 7th bit is
        """
        multiplier = 1
        value = 0

        while True:
            # Read raw byte
            reader = self._get_reader()
            encoded_byte = await reader.readexactly(1)
            byte = encoded_byte[0]

            value, multiplier, is_done = self._process_byte(byte, multiplier, value)

            if is_done:
                return value

    @staticmethod
    def _process_byte(byte: int, multiplier: int, current_value: int) -> tuple[int, int, bool]:
        if multiplier >= 128**3:
            raise ValueError("Maximum length exceeded")

        new_value = current_value + (byte & 0x7F) * multiplier
        if (byte & 0x80) == 0:
            return new_value, multiplier, True

        new_multiplier = multiplier * 128

        return new_value, new_multiplier, False
