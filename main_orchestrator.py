import asyncio
from stream_producer import AuditLogProducer
from recon_engine import ReconciliationEngine
from exception_store import ExceptionStoreManager
from audit_agents import audit_agent_app

class MasterSystemOrchestrator:
    """
    Central operational loop responsible for binding our event stream pipeline,
    reconciliation workers, and the LangGraph investigative agent framework.
    """
    
    @classmethod
    async def bootstrap_simulation(cls):
        print("====================================================================")
        print("🚀 STARTING LEDGERLOCK CORE SYSTEM SIMULATION (PROJECT 3 EXECUTOR)")
        print("====================================================================\n")
        
        # --- PHASE 1: SEED AND SIMULATE ASYNC EVENT STREAM TRAFFIC ---
        print("[PHASE 1] Generating multi-flavor application transactional stream events...")
        
        # Event A: Standard Approved Transaction (Will conflict with disk if missing)
        await AuditLogProducer.emit_state_event(
            {"transaction_id": "TXN-ORCH-001", "amount": 1200.00, "account_id": "ACC-USER-A"}, 
            "APPROVED"
        )
        
        # Event B: Suspicious Transaction Flagged with Mid-Flight Multi-Factor Interrupt
        await AuditLogProducer.emit_state_event(
            {"transaction_id": "TXN-ORCH-002", "amount": 9500.00, "account_id": "ACC-USER-B"}, 
            "MFA_CHALLENGE"
        )
        
        print("\n--- Stream Initialization Complete. Ingestion Queue Seeded. ---\n")
        
        # --- PHASE 2: RUN BACKGROUND RECONCILIATION ENGINE ---
        print("[PHASE 2] Initializing background verification worker cycles...")
        # Drain both incoming event packets sequentially
        await ReconciliationEngine.reconcile_next_event()
        await ReconciliationEngine.reconcile_next_event()
        
        print("\n--- Queue Drain Cycles Concluded. State Sync Assessed. ---\n")
        
        # --- PHASE 3: HARVEST EXCEPTIONS & DEPLOY MULTI-AGENT SWARM ---
        print("[PHASE 3] Checking Exception Isolation Store for outstanding variances...")
        active_exceptions = ExceptionStoreManager.get_all_exceptions()
        
        if not active_exceptions:
            print("[SYSTEM REPORT] Clean Sweep! No transactional anomalies isolated today.")
            return
            
        print(f"[SYSTEM REPORT] Identified {len(active_exceptions)} critical anomalies requiring triage.")
        
        # Iterate over each flagged exception item and route it directly into LangGraph
        for tx_id, exception_dossier in list(active_exceptions.items()):
            print(f"\n🤖 Deploying Autonomous Investigative Team for target target: {tx_id}")
            
            # Formulate the initial shared state container schema
            initial_graph_state = {
                "exception_item": exception_dossier,
                "retrieved_db_context": "",
                "severity_rating": "",
                "agent_logs": [],
                "final_report_path": ""
            }
            
            # Run the compiled LangGraph agent workflow application container synchronously
            final_output_state = audit_agent_app.invoke(initial_graph_state)
            
            # Print localized agent run summaries
            print(f"  └─ Verified Risk Profile: {final_output_state['severity_rating']}")
            print(f"  └─ Forensic Asset Generated: {final_output_state['final_report_path']}")

        print("\n====================================================================")
        print("🏁 LEDGERLOCK ARCHITECTURE RUN SUCCESSFUL — CORE CYCLE ENDED")
        print("====================================================================")

if __name__ == "__main__":
    # Bootstrap our end-to-end event loop engine execution context
    asyncio.run(MasterSystemOrchestrator.bootstrap_simulation())