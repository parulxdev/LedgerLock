from database.connection import get_db_connection
from security.hasher import generate_hash

def run_audit():
    """
    Scans the transactions table and verifies the hash chain.
    If a link is broken, it flags the issue.
    """
    conn = get_db_connection()
    cursor = conn.cursor()
    
    # Get all transactions ordered by time to verify the chain
    cursor.execute("SELECT * FROM transactions ORDER BY timestamp ASC")
    transactions = cursor.fetchall()
    
    prev_hash = None
    
    for txn in transactions:
        # txn tuple structure based on schema: 
        # (id, sender, receiver, amount, timestamp, desc, p_hash, c_hash)
        current_txn_data = {
            "sender_id": txn[1],
            "receiver_id": txn[2],
            "amount": txn[3],
            "prev_hash": prev_hash
        }
        
        calculated_hash = generate_hash(current_txn_data)
        
        # Verify
        if txn[7] != calculated_hash:
            print(f" AUDIT FAILURE: Transaction ID {txn[0]} has been tampered with!")
            return False
        
        prev_hash = txn[7]
        
    print("AUDIT SUCCESS: All transactions are secure and the chain is intact.")
    return True

if __name__ == "__main__":
    run_audit()