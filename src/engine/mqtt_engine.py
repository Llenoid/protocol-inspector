from asyncio import StreamReader, StreamWriter
from datetime import datetime
from operator import le
import struct
from typing import Any, List, override
from src.engine.base import BaseProtocolEngine, Payload
from src.models.packets import MQTTPacket, MQTTPacketType, PacketField


class MQTTEngine(BaseProtocolEngine[MQTTPacket]):

    def __init__(self, reader: StreamReader, writer: StreamWriter):
        super().__init__(reader, writer)
        self.packet_id_counter = 1  # Standard MQTT requirement
        self.protocol_name = "MQTT"
        self.protocol_level = 0x04 # 3.1.1
        self._cursor = 0

    def _add_field(self, fields: List[PacketField], name: str, length: int, value: Any, desc: str = ""):
        """
        Records a field's metadata and advances the byte cursor.
        """
        fields.append(PacketField(
            name=name,
            offset=self._cursor,
            length=length,
            value=value,
            description=desc
        ))
        self._cursor += length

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

        fields: List[PacketField] = []
        self._cursor = 0

        # Read Fixed Header Byte 1 (Type & Flags)
        fixed_header = await self.reader.readexactly(1)
        byte1 = fixed_header[0]

        # bitshift to get the type
        p_type_val = byte1 >> 4
        try:
            p_type_name = MQTTPacketType(p_type_val).name
        except ValueError:
            p_type_name = f"UNKNOWN({p_type_val})"

        self._add_field(fields, "Fixed Header", 1, hex(byte1), f"Type: {p_type_name}")

        # Decode the variable length (Byte 1 to 4)
        remaining_length, len_bytes = await self.decode_remaining_length_with_fields(fields)

        # Read the variable header and payload based on length
        packet_body = await self.reader.readexactly(remaining_length)

        # Parsing for Packet ID
        details = {}
        if p_type_val == MQTTPacketType.PUBACK:
            pid = struct.unpack("!H", packet_body)[0]
            self._add_field(fields,"Packet ID", 2, pid)
            details["packet_id"] = pid
        elif p_type_val == MQTTPacketType.PUBLISH:
            topic_len = struct.unpack("!H", packet_body[:2])[0]
            self._add_field(fields, "Topic Length", 2, topic_len)
            topic = packet_body[2:2+topic_len].decode('utf-8','ignore')
            self._add_field(fields, "Topic", topic_len, topic)

            payload_data = packet_body[2+topic_len:]
            self._add_field(fields, "Payload", len(payload_data), "Binary Data")

            details["topic"] = topic
            details["payload"] = payload_data.decode('utf-8', 'ignore')

        # Build the immutable model for the UI/Session Manager
        return MQTTPacket(
            timestamp=datetime.now(),
            direction="RX",
            packet_type=p_type_name,
            raw_bytes=fixed_header + len_bytes + body,
            details=details,
            length=remaining_length,
            fields=fields
        )

    async def decode_remaining_length_with_fields(self, fields: List[PacketField]) -> tuple[int, bytes]:
        """
        Implementation of the MQTT variable-length integer decoding
        that also populates the X-Ray 'fields' list
        """
        multiplier = 1
        value = 0
        length_bytes = bytearray()

        while True:
            # Read raw byte
            reader = self._get_reader()
            encoded_byte = await reader.readexactly(1)
            byte = encoded_byte[0]
            length_bytes.append(byte)

            value, multiplier, is_done = self._process_byte(byte, multiplier, value)

            if is_done:
                self._add_field(fields, "Remaining Length", len(length_bytes), value)
                return value, bytes(length_bytes)

    @staticmethod
    def _process_byte(byte: int, multiplier: int, current_value: int) -> tuple[int, int, bool]:
        if multiplier >= 128**3:
            raise ValueError("Maximum length exceeded")

        new_value = current_value + (byte & 0x7F) * multiplier
        if (byte & 0x80) == 0:
            return new_value, multiplier, True

        new_multiplier = multiplier * 128

        return new_value, new_multiplier, False
