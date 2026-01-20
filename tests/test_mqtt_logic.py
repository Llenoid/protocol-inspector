import pytest
from unittest.mock import AsyncMock

from src.engine.mqtt_engine import MQTTEngine

# def test_variable_length():
#     # Process 321, 0xC1 0x02
#     # C1 11000001 = 64+1=65, there is a continuation bit
#     # 02 00000010 = 2 * 128 = 256, since there is a continuation bit
#     # 65 + 256 = 321 (total value)
#
#     # multiplier is 1,
#     value, multiplier, is_done = MQTTEngine._mqtt_decode_byte(0xC1, 0, 1)
#     assert val == 0

def test_simple_decode():
    result, multiplier, done = MQTTEngine._process_byte(0x7F, 1, 0)
    assert done is True
    assert result == 127


def test_multi_byte_decode():
    byte_1 = 0x80
    byte_2 = 0x01

    val_1, multiplier, done = MQTTEngine._process_byte(byte_1, 1, 0)
    assert done is False
    assert multiplier == 128
    assert val_1 == 0

    val_2, multiplier, done = MQTTEngine._process_byte(byte_2, multiplier, val_1)
    assert done is True
    assert multiplier == 128
    assert val_2 == 128


def test_first_byte_exceeds():
    # check when first byte has continuation bit and has value more than 128
    byte_1 = 0xC1
    byte_2 = 0x02

    val_1, multiplier, done = MQTTEngine._process_byte(byte_1, 1, 0)
    assert done is False
    assert multiplier == 128
    assert val_1 == 65
    val_2, multiplier, done = MQTTEngine._process_byte(byte_2, multiplier, val_1)
    assert done is True
    assert multiplier == 128
    assert val_2 == 321


def test_max_length_exceeded():
    # We check if the multiplier exceeds the multiplier for the 4th byte
    multiplier = 128**3
    byte_4 = 0x80

    with pytest.raises(ValueError, match="Maximum length exceeded"):
        MQTTEngine._process_byte(byte_4, multiplier, 0)

@pytest.mark.asyncio
async def  test_decode_remaining_length():
    reader = AsyncMock()
    writer = AsyncMock()
    reader.readexactly.side_effect = [b'\x80', b'\x80', b'\x01']

    engine = MQTTEngine(writer=writer,reader=reader)
    val = await engine.decode_remaining_length()

    assert val == 16384

    assert reader.readexactly.call_count == 3

@pytest.mark.parametrize("byte_sequence, expected_value", [
    ([0x7F], 127),
    ([0x80, 0x01], 128),
    ([0xC1, 0x01], 193)
])
def test_various_bytes(byte_sequence, expected_value):
    total = 0
    multiplier = 1
    done = False

    for i, b in enumerate(byte_sequence):
        total, multiplier, done = MQTTEngine._process_byte(b, multiplier, total)

        # If it's not the last byte in the sequence, done should be False
        if i < len(byte_sequence) - 1:
            assert done is False

    # After the loop finishes, the final byte MUST have set done to True
    assert done is True
    assert total == expected_value
