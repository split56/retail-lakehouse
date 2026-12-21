import sqlite3
import os

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

def ledger_path():
    warehouse = Path(
        os.environ.get(
            "LAKEHOUSE_WAREHOUSE",
            ROOT / "data" / "warehouse"
        )
    ).resolve()

    return (
        ROOT / "data" / "control" / f"{warehouse.name}.sqlite"
    )

def is_completed(batch_id, final_stage):
    path = ledger_path()
    if not path.exists():
        return False

    with sqlite3.connect(
        path.as_uri() + "?mode=ro",
        uri=True
    ) as connection:

        result = connection.execute(
            """
            select status from batch_ledger
            where batch_id = ? and stage = ?
            order by started_at desc
            limit 1
            """,
            (batch_id, final_stage)
        ).fetchone()

    return result is not None and result[0] == "SUCCESS"