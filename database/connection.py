import sqlite3
import os

def get_db_connection():
    # Connect to the database file
    conn = sqlite3.connect('ledgerlock.db')
    
    # CRITICAL: Enable foreign key support [cite: 24, 103]
    conn.execute("PRAGMA foreign_keys = ON;")
    return conn

def initialize_db():
    schema_path = os.path.join(os.path.dirname(__file__), 'schema.sql')
    with open(schema_path, 'r') as f:
        schema = f.read()
    
    conn = get_db_connection()
    conn.executescript(schema)
    conn.commit()
    conn.close()
    print("Database initialized and security constraints applied.")

if __name__ == "__main__":
    initialize_db()