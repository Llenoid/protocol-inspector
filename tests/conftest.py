import asyncio


class MockStreamReader:
    """
    Simulates asyncio.StreamReader for testing.
    Injects specific byte sequences into the engine.
    """

    def __init__(self, data: bytes = b""):
        self.data = data
        self.offset = 0

    async def readexactly(self, n: int) -> bytes:
        if self.offset + n > len(self.data):
            raise asyncio.IncompleteReadError(self.data[self.offset:],n)
        chunk = self.data[self.offset:self.offset + n]
        self.offset += n
        return chunk

class MockStreamWriter:
    """
    Simulates asyncio.StreamWriter to inspect outbound bytes.
    """
    def __init__(self):
        self.buffer = bytearray()

    def write(self, data: bytes):
        self.buffer.extend(data)

    async def drain(self):
        pass
