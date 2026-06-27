import sqlite3
from typing import Dict, Any, List
from typing_extensions import TypedDict
from datetime import datetime, timedelta
from pydantic import ValidationError
from langgraph.graph import StateGraph, END
from langgraph.checkpoint.sqlite import SqliteSaver
from models import TransactionRequest

# =====================================================================
# 1. SHARED GRAPH STATE DEFINITION
# =====================================================================
class GuardrailState(TypedDict):
    raw_payload: Dict[str, Any]       # The unverified incoming JSON payload
    validated_txn: Any                # Holds the parsed Pydantic model object
    risk_score: float                 # Calculated risk metric (0.0 to 1.0)
    routing_status: str               # Tracker: PROCEED, APPROVED, MFA_CHALLENGE, LOCKDOWN, REJECTED
    logs: List[str]                   # Internal execution audit trail logs

# =====================================================================
# 2. DESIGNING GRAPH NODES (Modular Security Layers)
# =====================================================================

def validate_payload_node(state: GuardrailState) -> GuardrailState:
    """
    Boundary Ingestion Gate:
    Validates incoming dictionary payloads against strict Pydantic type contracts.
    """
    updated_logs = list(state.get("logs", []))
    updated_logs.append("[Boundary Gate] Inspecting payload structure via Pydantic contract.")
    
    try:
        # Enforce application boundary validation
        txn = TransactionRequest(**state["raw_payload"])
        return {
            **state,
            "validated_txn": txn,
            "routing_status": "PROCEED",
            "logs": updated_logs
        }
    except ValidationError as e:
        updated_logs.append(f"[Boundary Gate Exception] Schema contract breach: {str(e)}")
        return {
            **state,
            "routing_status": "REJECTED",
            "logs": updated_logs
        }


def analyze_velocity_node(state: GuardrailState) -> GuardrailState:
    """
    Anti-Fraud Aggregation Node:
    Queries the persistent database ledger to track historical frequency 
    and transaction volumes over windowed lookback periods.
    """
    updated_logs = list(state["logs"])
    updated_logs.append("[Velocity Core] Analyzing historical ledger transactions inside ledgerlock.db.")
    
    txn: TransactionRequest = state["validated_txn"]
    account_id = txn.account_id
    current_amount = txn.amount
    
    # Anti-Fraud Risk Threshold Configurations
    LOOKBACK_MINUTES = 10
    MAX_ALLOWED_VOLUME = 5000.0   # Cumulative limit inside window
    MAX_ALLOWED_COUNT = 3         # Absolute transaction count limit inside window
    
    time_window_start = (datetime.utcnow() - timedelta(minutes=LOOKBACK_MINUTES)).strftime('%Y-%m-%d %H:%M:%S')
    cumulative_volume = current_amount
    transaction_count = 1  
    
    try:
        # Reach directly into Project 1's Relational Vault
        conn = sqlite3.connect('ledgerlock.db')
        cursor = conn.cursor()
        
        query = """
            SELECT SUM(amount), COUNT(txn_id) 
            FROM transactions 
            WHERE sender_id = ? AND timestamp >= ?
        """
        cursor.execute(query, (account_id, time_window_start))
        row = cursor.fetchone()
        
        if row and row[0] is not None:
            cumulative_volume += row[0]
            transaction_count += row[1]
            
        conn.close()
        updated_logs.append(
            f"[Velocity Core] Aggregation computed -> Total Volume: EUR {cumulative_volume}, Hits: {transaction_count}"
        )
    except sqlite3.OperationalError as e:
        # Fallback handling if ledgerlock.db hasn't been initialized yet
        updated_logs.append(f"[Velocity Warning] Persistent database connection bypassed: {str(e)}")
    
    # Rule Evaluation Matrix Engine
    risk_score = 0.0
    status = "PROCEED"
    
    if transaction_count > MAX_ALLOWED_COUNT * 2 or cumulative_volume > MAX_ALLOWED_VOLUME * 2:
        risk_score = 1.0
        status = "LOCKDOWN"  
        updated_logs.append("[Velocity Core] CRITICAL TRAFFIC ANOMALY: Routing immediately to Lockdown.")
    elif transaction_count > MAX_ALLOWED_COUNT or cumulative_volume > MAX_ALLOWED_VOLUME:
        risk_score = 0.6
        status = "MFA_CHALLENGE"  
        updated_logs.append("[Velocity Core] SUSPICIOUS PROFILE FLAGGED: Escalating workflow to step-up verification.")
    else:
        risk_score = 0.1
        status = "APPROVED"
        updated_logs.append("[Velocity Core] Metric parameters clear. Proceeding to automatic approval.")
        
    return {
        **state,
        "risk_score": risk_score,
        "routing_status": status,
        "logs": updated_logs
    }


def mfa_challenge_node(state: GuardrailState) -> GuardrailState:
    """
    Asynchronous Intercept Verification Node:
    Evaluates out-of-band user security codes once the workflow execution has been resumed.
    """
    updated_logs = list(state["logs"])
    updated_logs.append("[MFA Core] Thread resumed. Evaluating user out-of-band authentication tokens.")
    
    user_input_token = state.get("raw_payload", {}).get("mfa_token", None)
    EXPECTED_TOKEN = "442991"  # Simulated secure transaction code
    
    if user_input_token == EXPECTED_TOKEN:
        updated_logs.append("[MFA Core] Token confirmed. Authorization cleared.")
        return {
            **state,
            "routing_status": "APPROVED",
            "logs": updated_logs
        }
    else:
        updated_logs.append("[MFA Exception] Token mismatch error. Transaction declined.")
        return {
            **state,
            "routing_status": "REJECTED",
            "logs": updated_logs
        }


def lockdown_enforcer_node(state: GuardrailState) -> GuardrailState:
    """
    Lockdown Containment Engine:
    Acts as a circuit breaker by modifying user states in the database
    to permanently isolate accounts and protect ledger liquidity.
    """
    updated_logs = list(state["logs"])
    updated_logs.append("[Lockdown Engine] Systemic circuit breaker tripped. Hardening vault protocols.")
    
    txn: TransactionRequest = state["validated_txn"]
    account_id = txn.account_id
    
    try:
        conn = sqlite3.connect('ledgerlock.db')
        cursor = conn.cursor()
        
        # Enforce an active structural profile containment freeze inside the vault
        cursor.execute(
            "CREATE TABLE IF NOT EXISTS account_security (account_id TEXT PRIMARY KEY, status TEXT)"
        )
        cursor.execute(
            "INSERT OR REPLACE INTO account_security (account_id, status) VALUES (?, 'FROZEN')",
            (account_id,)
        )
        conn.commit()
        conn.close()
        updated_logs.append(f"[Lockdown Engine] Account security profile '{account_id}' updated to FROZEN in disk database.")
    except Exception as e:
        updated_logs.append(f"[Lockdown Error] Internal containment logging failed: {str(e)}")
        
    return {
        **state,
        "routing_status": "LOCKDOWN_ENFORCED",
        "logs": updated_logs
    }

# =====================================================================
# 3. CONDITIONAL ROUTING EDGES
# =====================================================================
def route_post_validation(state: GuardrailState) -> str:
    if state["routing_status"] == "REJECTED":
        return "end"
    return "analyze"

def route_post_velocity(state: GuardrailState) -> str:
    status = state["routing_status"]
    if status == "LOCKDOWN":
        return "lockdown"
    elif status == "APPROVED":
        return "end"
    return "mfa"

# =====================================================================
# 4. COMPILING THE STATE MACHINE WITH CHECKPOINT PERSISTENCE
# =====================================================================
# Initialize local SQLite storage for state snapshots
conn = sqlite3.connect("guardrail_state.db", check_same_thread=False)
memory = SqliteSaver(conn)

# Declare StateGraph and link our schema dictionary structure
workflow = StateGraph(GuardrailState)

# Mount logical nodes
workflow.add_node("validate_ingest", validate_payload_node)
workflow.add_node("velocity_check", analyze_velocity_node)
workflow.add_node("mfa_escalation", mfa_challenge_node)
workflow.add_node("lockdown_enforcer", lockdown_enforcer_node)

# Map entrance boundary
workflow.set_entry_point("validate_ingest")

# Hook up conditional execution logic pathways
workflow.add_conditional_edges(
    "validate_ingest",
    route_post_validation,
    {
        "end": END,
        "analyze": "velocity_check"
    }
)

workflow.add_conditional_edges(
    "velocity_check",
    route_post_velocity,
    {
        "end": END,
        "mfa": "mfa_escalation",
        "lockdown": "lockdown_enforcer"
    }
)

# Terminating links
workflow.add_edge("mfa_escalation", END)
workflow.add_edge("lockdown_enforcer", END)

# Compile into an actionable workflow engine with an intercept point at the MFA boundary
app = workflow.compile(
    checkpointer=memory,
    interrupt_before=["mfa_escalation"]
)