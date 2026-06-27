-- Enable strict enforcement where possible in SQLite
CREATE TABLE IF NOT EXISTS users (
    user_id INTEGER PRIMARY KEY AUTOINCREMENT,
    username TEXT NOT NULL,
    balance REAL NOT NULL DEFAULT 0.0 CHECK(balance >= 0)
);

CREATE TABLE IF NOT EXISTS transactions (
    txn_id INTEGER PRIMARY KEY AUTOINCREMENT,
    sender_id INTEGER NOT NULL,
    receiver_id INTEGER NOT NULL,
    amount REAL NOT NULL CHECK(amount > 0),
    timestamp DATETIME DEFAULT CURRENT_TIMESTAMP,
    description TEXT,
    prev_hash TEXT,
    current_hash TEXT,
    FOREIGN KEY(sender_id) REFERENCES users(user_id) ON DELETE RESTRICT,
    FOREIGN KEY(receiver_id) REFERENCES users(user_id) ON DELETE RESTRICT,
    CHECK(sender_id <> receiver_id) -- Self-Transaction Prevention [cite: 14, 69]
);

CREATE TABLE IF NOT EXISTS audit_logs (
    log_id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_type TEXT,
    details TEXT,
    timestamp DATETIME DEFAULT CURRENT_TIMESTAMP
);