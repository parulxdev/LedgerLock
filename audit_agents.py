import sqlite3
import os
from typing import Dict, Any, List, TypedDict
from langgraph.graph import StateGraph, END

# Define the shared memory structure passed between our Forensic Agents
class ForensicAgentState(TypedDict):
    exception_item: Dict[str, Any]    # The raw variance data under investigation
    retrieved_db_context: str          # Consolidated context payload collected for the downstream LLM
    severity_rating: str               # Assessed Risk Level (LOW, MEDIUM, CRITICAL)
    agent_logs: List[str]              # Historical execution trace steps
    final_report_path: str             # File path to the written forensic brief

# =====================================================================
# SYSTEM EXECUTION TOOLS
# =====================================================================

def execute_ledger_interrogation(transaction_id: str) -> str:
    """Secure diagnostic tool that queries ledgerlock.db to pull disk truth."""
    conn = sqlite3.connect("ledgerlock.db")
    cursor = conn.cursor()
    try:
        cursor.execute("SELECT * FROM transactions WHERE txn_id = ?", (transaction_id,))
        txn_row = cursor.fetchone()
        
        if txn_row:
            return f"DATABASE TRACE: Match found in core ledger table. Txn ID {txn_row[0]} is physically written."
        
        cursor.execute("SELECT account_id, status, triggered_by FROM account_security")
        security_records = cursor.fetchall()
        for record in security_records:
            if record[1] == "FROZEN":
                return f"DATABASE TRACE: Target Account [{record[0]}] status is FROZEN. Circuit breaker active. Reason: {record[2]}."
                
        return f"DATABASE TRACE: Transaction ID {transaction_id} is completely absent from database storage."
    except sqlite3.OperationalError:
        return "DATABASE TRACE: SQLite tracking tables are uninitialized in this environment runner."
    finally:
        conn.close()

# =====================================================================
# 1. CORE AGENT NODE DEFINITIONS
# =====================================================================

def data_auditor_node(state: ForensicAgentState) -> ForensicAgentState:
    """Data Auditor Agent: Ingests variance records and runs database interrogation tools."""
    logs = list(state.get("agent_logs", []))
    item = state["exception_item"]
    tx_id = item.get("transaction_id", "UNKNOWN")
    
    logs.append(f"[Data Auditor] Starting aggregation sequence for exception reference: {tx_id}")
    db_trace = execute_ledger_interrogation(tx_id)
    logs.append(f"[Data Auditor] Database trace tool executed successfully.")
    
    compiled_context = (
        f"=== INVESTIGATION DOSSIER FOR TXN: {tx_id} ===\n"
        f"• Stream Event ID: {item.get('event_id')}\n"
        f"• Isolated Timestamp: {item.get('isolated_at')}\n"
        f"• Primary Failure Reason: {item.get('failure_reason')}\n"
        f"• Raw Payload Dump: {item.get('raw_payload')}\n"
        f"• Hardware Storage Audit: {db_trace}\n"
        f"=============================================="
    )
    
    return {
        **state,
        "retrieved_db_context": compiled_context,
        "agent_logs": logs
    }

def forensic_compliance_node(state: ForensicAgentState) -> ForensicAgentState:
    """
    Forensic Compliance Agent: Evaluates risk grading and autogenerates 
    a professional Markdown brief file on disk.
    """
    logs = list(state.get("agent_logs", []))
    context = state["retrieved_db_context"]
    tx_id = state["exception_item"].get("transaction_id", "UNKNOWN")
    
    logs.append("[Forensic Compliance] Scanning dossier text logs for system risk vectors...")
    
    # Day 7 Evaluation Formula Matrix
    if "completely absent" in context.lower() or "variance detected" in context.lower():
        calculated_severity = "CRITICAL RISK (Data Discrepancy / Potential Exploit)"
    elif "mfa_challenge" in context.lower() or "pending token" in context.lower():
        calculated_severity = "MEDIUM RISK (Unverified Mid-Flight State Async Interrupt)"
    else:
        calculated_severity = "LOW RISK (Mitigated Incident)"
        
    logs.append(f"[Forensic Compliance] Risk applied: {calculated_severity}")
    
    # DAY 8 COMPLIANCE EXPORT TASK: Build the Markdown file string
    markdown_report = (
        f"# ⚖️ LedgerLock Forensic Compliance Incident Brief\n\n"
        f"## 🛠️ Executive Summary\n"
        f"- **Target Transaction ID:** `{tx_id}`\n"
        f"- **Assessed Risk Profile:** `{calculated_severity}`\n"
        f"- **Document Generated At:** `2026-06-27 (Automated System Trace)`\n\n"
        f"## 📂 Gathered Investigative Dossier Context\n"
        f"```text\n"
        f"{context}\n"
        f"```\n\n"
        f"## ⚙️ Multi-Agent Automated Audit Trail Logs\n"
    )
    for log in logs:
        markdown_report += f"- {log}\n"
        
    markdown_report += f"\n---\n*CONFIDENTIAL FINANCIAL AUDIT PAPERWORK — GENERATED BY LEDGERLOCK SYSTEM ASSISTANT V3*"

    # Write the compiled file out to disk
    filename = f"forensic_brief_{tx_id}.md"
    with open(filename, "w", encoding="utf-8") as f:
        f.write(markdown_report)
        
    logs.append(f"[Forensic Compliance Document Engine] Written incident asset file to: {filename}")
    
    return {
        **state,
        "severity_rating": calculated_severity,
        "final_report_path": os.path.abspath(filename),
        "agent_logs": logs
    }

# =====================================================================
# 2. STATE GRAPH COMPILATION
# =====================================================================

builder = StateGraph(ForensicAgentState)
builder.add_node("data_auditor", data_auditor_node)
builder.add_node("forensic_compliance", forensic_compliance_node)

builder.set_entry_point("data_auditor")
builder.add_edge("data_auditor", "forensic_compliance")
builder.add_edge("forensic_compliance", END)

audit_agent_app = builder.compile()

if __name__ == "__main__":
    critical_mock_exception = {
        "transaction_id": "TXN-SEC-881",
        "event_id": "EVT-9901A",
        "failure_reason": "State-to-Disk variance detected. App routing: APPROVED, DB status: MISSING",
        "raw_payload": {"amount": 7200.0, "account_id": "ACC-HIGH-RISK"},
        "isolated_at": "2026-06-27T18:22:00"
    }
    
    initial_state: ForensicAgentState = {
        "exception_item": critical_mock_exception,
        "retrieved_db_context": "",
        "severity_rating": "",
        "agent_logs": [],
        "final_report_path": ""
    }
    
    output = audit_agent_app.invoke(initial_state)
    print("\n--- DAY 8 REPORT RUN SUCCESSFUL ---")
    print(f"SAVED EXPORT PATH: {output['final_report_path']}\n")