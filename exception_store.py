import asyncio
from typing import Dict, Any

# In-memory structured cache simulating a high-priority operational Exception Data Store
UNRECONCILED_EXCEPTION_STORE: Dict[str, Dict[str, Any]] = {}

class ExceptionStoreManager:
    """
    Manages isolation, triage, and state storage for all failed 
    or un-reconciled financial transactional variances.
    """
    
    @classmethod
    def isolate_variance(cls, recon_result: Dict[str, Any], raw_event_details: Dict[str, Any]) -> None:
        """
        Stores flagged transactional anomalies into an isolated queue structure 
        for automated forensic review.
        """
        tx_id = recon_result.get("transaction_id")
        recon_status = recon_result.get("reconciliation_status")
        
        # Only isolate items that failed to pass standard ledger matching checks
        if recon_status in ["EXCEPTION", "UNRESOLVED"]:
            UNRECONCILED_EXCEPTION_STORE[tx_id] = {
                "transaction_id": tx_id,
                "event_id": recon_result.get("event_id"),
                "failure_reason": recon_result.get("reason"),
                "severity": "CRITICAL" if "variance detected" in recon_result.get("reason", "").lower() else "MEDIUM",
                "raw_payload": raw_event_details.get("transaction_data", {}),
                "isolated_at": raw_event_details.get("captured_at")
            }
            print(f"[EXCEPTION STORE] Isolated anomaly for {tx_id} | Severity: {UNRECONCILED_EXCEPTION_STORE[tx_id]['severity']}")
        else:
            print(f"[EXCEPTION STORE] Passed matching check for {tx_id}. No isolation required.")

    @classmethod
    def get_all_exceptions(cls) -> Dict[str, Dict[str, Any]]:
        """Returns all outstanding unresolved transaction variances."""
        return UNRECONCILED_EXCEPTION_STORE