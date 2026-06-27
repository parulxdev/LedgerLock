import hashlib
import json

def generate_hash(data_dict):
    """
    Creates a SHA-256 hash from a dictionary of transaction data.
    We use sort_keys=True to ensure the hash is identical even if 
    dictionary keys are passed in a different order.
    """
    # Convert dict to a sorted JSON string, then to bytes
    encoded_data = json.dumps(data_dict, sort_keys=True).encode('utf-8')
    
    # Return the secure hexadecimal digest
    return hashlib.sha256(encoded_data).hexdigest()

def verify_transaction_chain(current_txn, prev_txn):
    """
    Validates the integrity of a transaction by re-calculating the hash.
    If the data was tampered with, this will not match the stored hash.
    """
    if prev_txn is None:
        return True # The genesis (first) block is always valid
        
    # Re-calculate hash using the data in the current transaction
    # and the previous hash record
    data_to_verify = {
        "sender": current_txn['sender_id'],
        "receiver": current_txn['receiver_id'],
        "amount": current_txn['amount'],
        "prev_hash": prev_txn['current_hash']
    }
    
    return generate_hash(data_to_verify) == current_txn['current_hash']