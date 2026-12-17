import sqlite3
from datetime import datetime, timezone
from pathlib import Path

from config.spark import ROOT, WAREHOUSE

DB_PATH = (
    ROOT / "data" / "control" / f"{WAREHOUSE.name}.sqlite"
)

DB_PATH.parent.mkdir(parents=True, exist_ok=True)

def now():
    return datetime.now(timezone.utc).isoformat()

def initialize():

    with sqlite3.connect(DB_PATH) as conn:

        conn.execute("""
            create table if not exists batch_ledger (
                batch_id TEXT NOT NULL,
                stage TEXT NOT NULL,
                status TEXT NOT NULL,
                attempts INTEGER NOT NULL,
                started_at TEXT,
                finished_at TEXT,
                error_message TEXT,
                
                PRIMARY KEY (batch_id, stage)
            )
        """)

def start_stage(batch_id, stage):

    with sqlite3.connect(DB_PATH) as conn:

        conn.execute("""
            insert into batch_ledger (
                batch_id, stage, status,
                attempts, started_at
            )
            values (?, ?, 'RUNNING', 1, ?)
            
            on conflict (batch_id, stage) do update set
                status = 'RUNNING',
                attempts = batch_ledger.attempts + 1,
                started_at = excluded.started_at,
                finished_at = NULL,
                error_message = NULL
        """, (batch_id, stage, now()))

def finish_stage(batch_id, stage, success, error = None):

    status = "SUCCESS" if success else "FAILED"

    with sqlite3.connect(DB_PATH) as conn:

        conn.execute("""
            update batch_ledger
            
            set status = ?, finished_at = ?, error_message = ?
            
            where batch_id = ? and stage = ?
        """, (status, now(), error, batch_id, stage))

def show_ledger():

    initialize()

    with sqlite3.connect(DB_PATH) as conn:

        rows = conn.execute("""
            select batch_id, stage, status, attempts, started_at, finished_at, error_message
            from batch_ledger
            order by batch_id, stage
        """).fetchall()

        for row in rows:
            print(row)

if __name__ == "__main__":
    show_ledger()