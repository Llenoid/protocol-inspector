from abc import ABC, abstractmethod
from ast import TypeVar
from asyncio import StreamReader, StreamWriter
from typing import Callable, Protocol


class Packet(Protocol):
    ...

class Payload(Protocol):
    ...

class BaseProtocolEngine[T: Packet](ABC):
    def __init__(self, reader:StreamReader, writer: StreamWriter):
        self.reader = reader
        self.writer = writer
        self.on_packet_received: Callable[[T], None] | None = None

    def _get_reader(self) -> StreamReader:
        """Helper to satisfy type checkers that reader is not None."""
        if self.reader is None:
            raise RuntimeError("Engine transport not initialized. Call connect() first.")
        return self.reader

    @abstractmethod
    async def handshake(self):
        """Perform protocol-specific connection logic"""
        pass

    @abstractmethod
    async def send(self, destination: str, payload: Payload):
        """General send method (e.g., PUBLISH in MQTT)"""
        pass

    @abstractmethod
    async def parse_next(self) -> T:
        """Read bytes from the stream and return a structured Packet object."""
        pass
