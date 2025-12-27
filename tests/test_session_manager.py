import pytest
import asyncio
from src.manager.orchestrator import SessionManager
from src.engine.mqtt_engine import MQTTEngine
from src.models.packets import MQTTPacket
from tests.conftest import MockStreamReader, MockStreamWriter

@pytest.mark.asyncio
async def test_qos1_reconciliation_flow_success():
    """
    Step-by-step test to understand the Orchestrator's brain.
    """
    # SETUP: Create a PUBACK packet for ID #5
    # Binary: [0x40 (Type 4)] [0x02 (Len)] [0x00 0x05 (PID 5)]
    puback_data = b"\x40\x02\x00\x05"
    reader = MockStreamReader(puback_data)
    writer = MockStreamWriter()

    engine = MQTTEngine(reader, writer)
    manager = SessionManager(engine)

    # EXECUTE: Simulate sending a message first
    # We manually set the engine counter to 5 for this test
    engine.packet_id_counter = 5
    await manager.publish_secure("sensors/weight", "10.5kg")

    # VERIFY: Is it pending?
    assert len(manager.pending_acks) == 1
    assert manager.pending_acks[5].details["status"] == "Pending"

    # EXECUTE: Now run the engine to 'discover' the PUBACK from the reader
    # We call parse_next manually to simulate one 'tick' of the loop
    incoming_packet = await engine.parse_next()

    # Note: In the real engine, details are extracted during parse_next
    # For this test, we ensure the details mapping works
    incoming_packet.details["packet_id"] = 5 

    # RECONCILE: Tell the manager to process the found packet
    manager._process_incoming_packet(incoming_packet)

    # FINAL VERIFY:
    # The map should be empty (reconciled)
    assert len(manager.pending_acks) == 0
    # The original message in history should now be 'Confirmed'
    assert manager.history[0].details["status"] == "Confirmed"
    print("\nSUCCESS: QoS 1 message reconciled successfully!")

@pytest.mark.asyncio
async def test_qos1_duplicate_acknowledgment():
    """
    Scenario: The broker sends the same PUBACK twice.
    Outcome: The first confirms, the second is just logged.
    """
    puback_data = b"\x40\x02\x00\x0A" + b"\x40\x02\x00\x0A"
    reader = MockStreamReader(puback_data)
    writer = MockStreamWriter()

    engine = MQTTEngine(reader, writer)
    manager = SessionManager(engine)

    engine.packet_id_counter = 10
    await manager.publish_secure("sensors/weight", "20kg")

    # First Receipt
    pkt1 = await engine.parse_next()
    pkt1.details["packet_id"] = 10
    manager._process_incoming_packet(pkt1)
    assert len(manager.pending_acks) == 0

    # Second Receipt
    pkt2 = await engine.parse_next()
    pkt2.details["packet_id"] = 10
    manager._process_incoming_packet(pkt2)

    assert len(manager.history) == 3 # [PUB TX, PUBACK RX, PUBACK RX]
    assert manager.history[0].details["status"] == "Confirmed"

@pytest.mark.asyncio
async def test_qos1_disconnect_failure():
    puback_data = b""
    reader = MockStreamReader(puback_data)
    writer = MockStreamWriter()

    engine = MQTTEngine(reader, writer)
    manager = SessionManager(engine)

    # We don't send a packet here using engine.packet_id_counter = 1
    await manager.publish_secure("sensors/weight", "5kg")
    # Simulate that we disconnected and haven't received the packet
    manager._handle_disconnect()

    assert len(manager.pending_acks) == 0
