"""PostgreSQL persistence for operational state; not for streaming telemetry or secrets."""
import json
import os

DATABASE_URL = os.getenv('RELAY_DATABASE_URL', '').strip()

def enabled():
    return bool(DATABASE_URL)

def _connection():
    import psycopg
    return psycopg.connect(DATABASE_URL, connect_timeout=10)

def initialize():
    if not enabled():
        return
    with _connection() as conn:
        conn.execute('CREATE TABLE IF NOT EXISTS relay_state (name TEXT PRIMARY KEY, payload JSONB NOT NULL)')

def load(name):
    if not enabled():
        raise RuntimeError('Database not configured')
    with _connection() as conn:
        row = conn.execute('SELECT payload FROM relay_state WHERE name = %s', (name,)).fetchone()
        return None if row is None else row[0]

def save(name, payload):
    if not enabled():
        raise RuntimeError('Database not configured')
    # One transaction: database commits before callers update in-memory state.
    text = json.dumps(payload, ensure_ascii=False)
    with _connection() as conn:
        conn.execute('INSERT INTO relay_state(name,payload) VALUES (%s,%s::jsonb) '
                     'ON CONFLICT(name) DO UPDATE SET payload=EXCLUDED.payload', (name, text))
