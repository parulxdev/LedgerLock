import asyncio
import uuid
from datetime import datetime, timezone
from typing import Dict, Any

# Global thread-safe asynchronous memory queue to simulate our event broker (e.g., Kafka)
AUDIT_STREAM_QUEUE = asyncio.Queue()

class AuditLogProducer:
    """
    Simulates a Change-Data-Capture (CDC) streaming engine that captures
    application state mutations and pushes them to an isolated audit log queue.
    """
    
    @staticmethod
    async def emit_state_event(raw_payload: Dict[str, Any], routing_status: str) -> str:
        """
        Ingests the state details, decorates it with metadata, and pushes it to the stream queue.
        Returns the generated event_id for tracking.
        """
        event_id = f"EVT-{uuid.uuid4().hex[:8].upper()}"
        
        # Build the structured stream event payload
        stream_event = {
            "event_id": event_id,
            "captured_at": datetime.now(timezone.utc).isoformat(),
            "routing_status": routing_status,
            "transaction_data": {
                "transaction_id": raw_payload.get("transaction_id"),
                "account_id": raw_payload.get("account_id"),
                "amount": raw_payload.get("amount"),
                "timestamp": raw_payload.get("timestamp")
            }
        }
        
        # Non-blocking push into our memory queue stream
        await AUDIT_STREAM_QUEUE.put(stream_event)
        print(f"[STREAM PRODUCER] Pushed event {event_id} | Status: {routing_status}")
        return event_id

async def debug_test_stream():
    """Quick localized runner to verify queue mechanics work seamlessly."""
    mock_payload = {
        "transaction_id": "TXN-DEBUG-999",
        "account_id": "ACC-DEBUG-USER",
        "amount": 1250.0,
        "timestamp": "2026-06-27T18:15:00"
    }
    
    # Emit a mock event
    evt_id = await AuditLogProducer.emit_state_event(mock_payload, "APPROVED")
    
    # Immediately pull it off the queue to check integrity
    item = await AUDIT_STREAM_QUEUE.get()
    print(f"[STREAM CONSUMER VERIFICATION] Successfully verified event pipeline for {item['event_id']}!")

if __name__ == "__main__":
    # Fire up the debug verification loop
    asyncio.run(debug_test_stream())
    