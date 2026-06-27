import os
import sqlite3
import pytest
from graph import app

# =====================================================================
# FIXTURES: SETUP & TEARDOWN ENVIRONMENTS
# =====================================================================
@pytest.fixture(autouse=True)
def setup_test_databases():
    """
    Ensures that relational database tables are reset or clean 
    before each isolated integration test executes.
    """
    conn = sqlite3.connect("ledgerlock.db")
    cursor = conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS transactions")
    cursor.execute("DROP TABLE IF EXISTS account_security")
    # Make sure columns align with your velocity queries in graph.py
    cursor.execute("""
        CREATE TABLE transactions (
            txn_id TEXT PRIMARY KEY,
            sender_id TEXT,
            amount REAL,
            timestamp TEXT
        )
    """)
    conn.commit()
    conn.close()
    yield

# =====================================================================
# 1. INTEGRATION TEST: DATA MATRIX BOUNDARY CONTRACT VIOLATIONS
# =====================================================================
def test_schema_contract_rejection():
    """Verifies that bad or non-conforming types get rejected at the boundary."""
    thread_config = {"configurable": {"thread_id": "test_session_schema_fail"}}
    
    # Intentionally malformed: negative amount and missing transaction_id
    malformed_payload = {
        "account_id": "ACC-VALID-ID-123",
        "amount": -50.0,
        "timestamp": "2026-06-27T12:00:00"
    }
    
    final_state = app.invoke({"raw_payload": malformed_payload, "logs": []}, thread_config)
    assert final_state["routing_status"] == "REJECTED"


# =====================================================================
# 2. INTEGRATION TEST: AUTOMATIC APPROVAL TRAJECTORY
# =====================================================================
def test_standard_clearance_pathway():
    """Verifies that low risk metrics automatically get approved."""
    thread_config = {"configurable": {"thread_id": "test_session_clean_clear"}}
    
    safe_payload = {
        "transaction_id": "TXN-CLEAN-001",
        "account_id": "ACC-SAFE-USER",
        "amount": 250.0,
        "timestamp": "2026-06-27T12:00:00"
    }
    
    final_state = app.invoke({"raw_payload": safe_payload, "logs": []}, thread_config)
    assert final_state["routing_status"] == "APPROVED"


# =====================================================================
# 3. INTEGRATION TEST: ASYNCHRONOUS MFA INTERRUPT & RESUMPTION
# =====================================================================
def test_asynchronous_mfa_pause_and_resume():
    """Verifies the state graph freezes at MFA checkpoint and resumes perfectly."""
    thread_config = {"configurable": {"thread_id": "test_session_mfa_lifecycle"}}
    
    suspicious_payload = {
        "transaction_id": "TXN-MFA-002",
        "account_id": "ACC-RETAIL-USER",
        "amount": 5500.0,  # Exceeds standard MAX_ALLOWED_VOLUME (5000.0)
        "timestamp": "2026-06-27T12:01:00"
    }
    
    # 1. First invocation: Run the pipeline up to the interrupt doorstep
    paused_state = app.invoke({"raw_payload": suspicious_payload, "logs": []}, thread_config)
    
    # Verify it paused successfully at the gate
    assert paused_state["routing_status"] == "MFA_CHALLENGE"
    next_scheduled_nodes = app.get_state(thread_config).next
    assert "mfa_escalation" in next_scheduled_nodes
    
    # Add the authentication code token to the payload dictionary
    suspicious_payload["mfa_token"] = "442991"
    
    # 2. Update the state's raw_payload inside checkpoint memory directly without restricting to an older node
    app.update_state(
        thread_config,
        {
            "raw_payload": suspicious_payload,
            "routing_status": "MFA_CHALLENGE"  # Keep status aligned so the edge knows where it is
        }
    )
    
    # 3. Second invocation: Resume execution by passing None.
    resumed_state = app.invoke(None, thread_config)
    
    # Verify the graph successfully evaluated the token and changed state to APPROVED
    assert resumed_state["routing_status"] == "APPROVED"

# =====================================================================
# 4. INTEGRATION TEST: LOCKDOWN CIRCUIT-BREAKER ENFORCEMENT
# =====================================================================
def test_lockdown_circuit_breaker():
    """Verifies that an intense velocity attack is hard-locked in the DB layer."""
    thread_config = {"configurable": {"thread_id": "test_session_attack_vectors"}}
    
    critical_attack_payload = {
        "transaction_id": "TXN-LOCK-003",
        "account_id": "ACC-MALICIOUS-SCRIPT",
        "amount": 999999.0,  # Drastically breaks threshold
        "timestamp": "2026-06-27T12:02:00"
    }
    
    final_state = app.invoke({"raw_payload": critical_attack_payload, "logs": []}, thread_config)
    assert final_state["routing_status"] == "LOCKDOWN_ENFORCED"
    
    # Confirm security record change in SQLite
    conn = sqlite3.connect("ledgerlock.db")
    cursor = conn.cursor()
    cursor.execute("SELECT status FROM account_security WHERE account_id = ?", ("ACC-MALICIOUS-SCRIPT",))
    row = cursor.fetchone()
    conn.close()
    
    assert row is not None
    assert row[0] == "FROZEN"