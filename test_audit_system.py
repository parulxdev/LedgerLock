import os
import pytest
import asyncio
from stream_producer import AuditLogProducer, AUDIT_STREAM_QUEUE
from recon_engine import ReconciliationEngine
from exception_store import ExceptionStoreManager
from audit_agents import audit_agent_app

# Mark all tests in this file as asynchronous
pytestmark = pytest.mark.asyncio

async def test_stream_producer_push():
    """Verifies that the producer decorates raw logs and places them on the queue."""
    # Ensure queue is clear before test
    while not AUDIT_STREAM_QUEUE.empty():
        AUDIT_STREAM_QUEUE.get_nowait()
        
    mock_payload = {
        "transaction_id": "TXN-TEST-101",
        "account_id": "ACC-TEST-USER",
        "amount": 500.0
    }
    
    event_id = await AuditLogProducer.emit_state_event(mock_payload, "APPROVED")
    
    assert event_id.startswith("EVT-")
    assert AUDIT_STREAM_QUEUE.qsize() == 1
    
    # Clean up item from queue
    item = await AUDIT_STREAM_QUEUE.get()
    assert item["event_id"] == event_id
    assert item["routing_status"] == "APPROVED"
    assert item["transaction_data"]["transaction_id"] == "TXN-TEST-101"

async def test_reconciliation_and_exception_isolation():
    """Asserts that the reconciliation engine isolates variance exceptions properly."""
    # Clean exception store state
    ExceptionStoreManager.get_all_exceptions().clear()
    
    mock_payload = {
        "transaction_id": "TXN-TEST-VAR-202",
        "amount": 12000.0
    }
    # Simulate a stream event indicating an approved state that doesn't exist in the database
    await AuditLogProducer.emit_state_event(mock_payload, "APPROVED")
    
    # Run the worker engine single drain step
    recon_result = await ReconciliationEngine.reconcile_next_event()
    
    assert recon_result["reconciliation_status"] == "EXCEPTION"
    
    # Ensure it resides within the isolated exception store cache
    exceptions = ExceptionStoreManager.get_all_exceptions()
    assert "TXN-TEST-VAR-202" in exceptions
    assert exceptions["TXN-TEST-VAR-202"]["severity"] == "CRITICAL"

async def test_multi_agent_graph_execution_and_file_export():
    """Verifies that the LangGraph workflow orchestrates state, grades risk, and drops assets."""
    mock_exception_dossier = {
        "transaction_id": "TXN-TEST-GRAPH-303",
        "event_id": "EVT-T99",
        "failure_reason": "State-to-Disk variance detected.",
        "severity": "CRITICAL",
        "raw_payload": {"amount": 3500.0, "account_id": "ACC-TEST"},
        "isolated_at": "2026-06-27T18:30:00"
    }
    
    initial_state = {
        "exception_item": mock_exception_dossier,
        "retrieved_db_context": "",
        "severity_rating": "",
        "agent_logs": [],
        "final_report_path": ""
    }
    
    # Synchronously execute the compiled LangGraph pipeline
    final_state = audit_agent_app.invoke(initial_state)
    
    # Assert nodes modified state properties correctly
    assert "investigation dossier" in final_state["retrieved_db_context"].lower()
    assert "critical risk" in final_state["severity_rating"].lower()
    assert len(final_state["agent_logs"]) >= 3
    
    # Assert physical document was dropped on system disk storage
    report_path = final_state["final_report_path"]
    assert os.path.exists(report_path)
    
    # Verify file can be read cleanly and contains data keys
    with open(report_path, "r", encoding="utf-8") as f:
        content = f.read()
        assert "TXN-TEST-GRAPH-303" in content
        assert "LedgerLock Forensic Compliance Incident Brief" in content

    # Local Clean up test artifact from disk
    if os.path.exists(report_path):
        os.remove(report_path)
        