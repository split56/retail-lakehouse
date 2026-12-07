# testing small size data generation for synergy

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LANDING = ROOT / "data" / "landing"

def order(oid, customer, product, qty, price, business_date,version = 1,
          status = "completed", event_time = "2026-12-04T10:00:00Z"):
    return {
        "event_id": f"O{oid}-V{version}",
        "schema_version":1,
        "event_type":"order_upsert",
        "order_id":oid,
        "customer_id": customer,
        "product_id": product,
        "quantity": qty,
        "unit_price": str(price),
        "order_date": business_date,
        "source_version": version,
        "status":status,
        "event_time":event_time
    }

def refund(rid, oid, amount, refund_date):
    return {
        "event_id": rid,
        "schema_version":1,
        "event_type":"refund",
        "refund_id": rid,
        "order_id":oid,
        "refund_amount": str(amount),
        "refund_date": refund_date,
        "event_time":refund_date + "T12:00:00Z"
    }

def write_jsonl(batch, filename, records):
    directory = LANDING / batch
    directory.mkdir(parents=True, exist_ok=True)

    with open( directory / filename, "w", encoding="utf-8") as file:
        for record in records:
            file.write(json.dumps(record) + "\n")


o1 = order(
    1001, 101, 201, 2, 50, "2026-12-01",
    event_time="2026-12-01T10:00:00Z"
)

o2 = order(
    1002, 102, 202, 1, 200, "2026-12-01",
    event_time="2026-12-01T11:00:00Z"
)

o3 = order(
    1003, 101, 203, 3, 20, "2026-12-02",
    event_time="2026-12-02T10:00:00Z"
)

write_jsonl(
    "batch_001", "orders.json", [o1, o2, o3]
)

write_jsonl(
    "batch_001", "refunds.json", []
)

write_jsonl(
    "batch_002", "orders.json",
    [
        order(
            1001, 101, 201, 2, 40,
            "2026-12-01", version=2
        ),
        order(
            1004, 102, 203, 1, 50,
            "2026-12-03"
        ),
        o1
    ]
)

write_jsonl(
    "batch_002", "refunds.json",
    [refund("R001", 1001, 30, "2026-12-04")]
)

write_jsonl(
    "batch_003", "orders.json",
    [
        order(
            1003, 101, 203, 3, 20,
            "2026-12-03", version=2
        ),
        order(
            1004, 102, 203, 1, 50,
            "2026-12-03", version=2,
            status="cancelled"
        ),
        order(
            1005, 103, 201, -2, 50,
            "2026-12-04"
        ),
        order(
            1006, 103, 201, 1, 40,
            "2026-12-01"
        )
    ]
)

write_jsonl(
    "batch_003", "refunds.json",
    [refund("R002", 1001, 10, "2026-12-05")]
)

print("All three test batches generated.")