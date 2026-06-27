import asyncio
import sqlite3
from typing import Dict, Any, Tuple
from stream_producer import AUDIT_STREAM_QUEUE, AuditLogProducer
from exception_store import ExceptionStoreManager  # Import our Day 3 Store

class ReconciliationEngine:
    """
    Background worker engine that consumes streamed application states 
    and validates them against persistent database storage.
    """
    
    @staticmethod
    def verify_db_record(transaction_id: str) -> Tuple[bool, str]:
        """Queries ground-truth database to check if transaction was written."""
        conn = sqlite3.connect("ledgerlock.db")
        cursor = conn.cursor()
        try:
            cursor.execute("SELECT txn_id FROM transactions WHERE txn_id = ?", (transaction_id,))
            row = cursor.fetchone()
            if row:
                return True, "COMMITTED"
            
            cursor.execute(
                "SELECT status FROM account_security WHERE account_id = (SELECT sender_id FROM transactions WHERE txn_id = ?)",
                (transaction_id,)
            )
            sec_row = cursor.fetchone()
            if sec_row and sec_row[0] == "FROZEN":
                return False, "ACCOUNT_FROZEN"
                
            return False, "MISSING"
        except sqlite3.OperationalError:
            return False, "DB_UNINITIALIZED"
        finally:
            conn.close()

    @classmethod
    async def reconcile_next_event(cls) -> Dict[str, Any]:
        """Pulls event off queue, matches with DB, and routes anomalies to Exception Store."""
        event = await AUDIT_STREAM_QUEUE.get()
        tx_data = event["transaction_data"]
        tx_id = tx_data.get("transaction_id")
        routing_status = event["routing_status"]
        
        exists, db_status = cls.verify_db_record(tx_id)
        reconciliation_status = "UNRESOLVED"
        reason = ""
        
        if routing_status == "APPROVED" and exists:
            reconciliation_status = "MATCHED"
            reason = "Transaction completely cleared and written to ledger."
        elif routing_status == "LOCKDOWN_ENFORCED":
            reconciliation_status = "MATCHED"
            reason = "Circuit-breaker successfully engaged and isolated malicious attempt."
        elif routing_status == "MFA_CHALLENGE":
            reconciliation_status = "EXCEPTION"
            reason = "Asynchronous interrupt loop pending token signature verification."
        else:
            reconciliation_status = "EXCEPTION"
            reason = f"State-to-Disk variance detected. App routing: {routing_status}, DB status: {db_status}"

        result = {
            "event_id": event["event_id"],
            "transaction_id": tx_id,
            "reconciliation_status": reconciliation_status,
            "reason": reason
        }
        
        print(f"[RECON ENGINE] Processed {event['event_id']} | Result: {reconciliation_status}")
        
        # LINK DAY 2 TO DAY 3: Isolate if it's a variance exception
        ExceptionStoreManager.isolate_variance(result, event)
        
        AUDIT_STREAM_QUEUE.task_done()
        return result

async def debug_test_recon():
    """Simulation script to verify end-to-end streaming-to-exception isolation."""
    print("[DEBUG] Pre-loading mock variance streams...")
    await AuditLogProducer.emit_state_event({"transaction_id": "TXN-RECON-001"}, "APPROVED")
    await AuditLogProducer.emit_state_event({"transaction_id": "TXN-RECON-002"}, "MFA_CHALLENGE")
    
    print("[DEBUG] Executing reconciliation loops...")
    await ReconciliationEngine.reconcile_next_event()
    await ReconciliationEngine.reconcile_next_event()
    
    # Check if things are sitting safely in the exception vault
    current_exceptions = ExceptionStoreManager.get_all_exceptions()
    print(f"\n[DEBUG] Outstanding Exception Store Count: {len(current_exceptions)}")

if __name__ == "__main__":
    asyncio.run(debug_test_recon())